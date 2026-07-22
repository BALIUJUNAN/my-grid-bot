"""
OKX 现货网格交易机器人 — 云端稳定挂机生产版

核心特性：
  - 域名防护：强制使用 https://aws.okx.com 避开 Cloudflare 502 拦截
  - 云端保活：内置轻量 HTTP 心跳服务器（支持 GET / HEAD），满足 Render 探活需求
  - 智能恢复：云端重启/部署时不盲目撤单，自动与 OKX 挂单对齐并补挂离线成交的反向单
  - 信号协同：主线程与 Bot 监控线程平滑协同，SIGTERM 关机时不破坏交易所挂单
  - 异常治理：分类处理可重试网络错误与不可重试的无害订单异常，日志干净清晰
"""

import ccxt
import time
import signal
import sys
import os
import json
import logging
import threading
from http.server import HTTPServer, BaseHTTPRequestHandler
from datetime import datetime, timezone
from dotenv import load_dotenv

load_dotenv()

# ──────────────────────────────────────────────
# 防关机 HTTP 心跳服务器（Render 探活）
# ──────────────────────────────────────────────
_http_server = None


def start_dummy_web_server():
    global _http_server
    port = int(os.environ.get("PORT", 8080))

    class SimpleHandler(BaseHTTPRequestHandler):
        def do_GET(self):
            self.send_response(200)
            self.end_headers()
            self.wfile.write(b"OKX Grid Bot is running!")

        def do_HEAD(self):
            self.send_response(200)
            self.end_headers()

        def log_message(self, format, *args):
            pass  # 屏蔽默认 HTTP 请求日志

    _http_server = HTTPServer(("0.0.0.0", port), SimpleHandler)
    _http_server.serve_forever()


threading.Thread(target=start_dummy_web_server, daemon=True).start()

# ──────────────────────────────────────────────
# 日志配置
# ──────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[
        logging.StreamHandler(sys.stdout),
        logging.FileHandler("grid_bot.log", encoding="utf-8"),
    ],
)
logger = logging.getLogger("GridBot")

try:
    os.chmod("grid_bot.log", 0o600)
except OSError:
    pass

# ──────────────────────────────────────────────
# 核心配置参数
# ──────────────────────────────────────────────
SYMBOL = "BTC/USDT"
LOWER_PRICE = 60000
UPPER_PRICE = 70000
GRID_NUM = 10
INVESTMENT = 400
FEE_BUFFER = 0.002
IGNORE_INITIAL_BTC = True  # 模拟实盘零底仓开局
STATE_FILE = "grid_bot_state.json"
ORDER_TIMEOUT = 48 * 3600

# ──────────────────────────────────────────────
# 状态文件可选加密
# ──────────────────────────────────────────────
def _get_state_key() -> bytes | None:
    key = os.environ.get("GRID_BOT_STATE_KEY", "")
    return key.encode("utf-8") if key else None


def _encrypt(data: bytes, key: bytes) -> bytes:
    return bytes(b ^ key[i % len(key)] for i, b in enumerate(data))


def _decrypt(data: bytes, key: bytes) -> bytes:
    return _encrypt(data, key)

# ──────────────────────────────────────────────
# 优雅退出控制
# ──────────────────────────────────────────────
class GracefulExit:
    def __init__(self):
        self._stop_event = threading.Event()
        signal.signal(signal.SIGINT, self._on_signal)
        signal.signal(signal.SIGTERM, self._on_signal)

    def _on_signal(self, signum, _frame):
        logger.info("收到退出信号 (%s)，准备优雅停止…", signum)
        self._stop_event.set()

    def stop(self):
        self._stop_event.set()

    @property
    def should_stop(self):
        return self._stop_event.is_set()

# ──────────────────────────────────────────────
# API 异常分类与调用封装
# ──────────────────────────────────────────────
_RETRYABLE_ERRORS = (
    ccxt.NetworkError,
    ccxt.ExchangeNotAvailable,
    ccxt.RequestTimeout,
)

_FATAL_ERRORS = (
    ccxt.AuthenticationError,
    ccxt.PermissionDenied,
    ccxt.InsufficientFunds,
)

_NONRETRY_ERRORS = (
    ccxt.OrderNotFound,
    ccxt.InvalidOrder,
    ccxt.BadRequest,
)


class _BalanceCache:
    """余额查询缓存，2 秒 TTL，下单后失效"""

    TTL = 2.0

    def __init__(self):
        self._data: dict = {}
        self._ts: float = 0.0

    def get(self, exchange) -> dict | None:
        if time.time() - self._ts < self.TTL and self._data:
            return self._data
        result, err = api_call(exchange, "fetch_balance")
        if err or not result:
            return self._data if self._data else {}
        self._data = result
        self._ts = time.time()
        return self._data

    def invalidate(self):
        self._ts = 0.0


def api_call(exchange, method, *args, max_retries=3, **kwargs):
    """带错误分类与指数退避的 API 调用"""
    last_err = None
    for attempt in range(1, max_retries + 1):
        try:
            result = getattr(exchange, method)(*args, **kwargs)
            return result, None
        except _FATAL_ERRORS as e:
            logger.error("致命错误 (%s.%s): %s", type(e).__name__, method, e)
            return None, e
        except _NONRETRY_ERRORS as e:
            logger.info("订单已不存在或无效 (%s.%s): %s", type(e).__name__, method, e)
            return None, e
        except _RETRYABLE_ERRORS as e:
            last_err = e
            logger.warning("网络重试 (%d/%d %s): %s", attempt, max_retries, method, e)
            if attempt < max_retries:
                time.sleep(2**attempt)
        except Exception as e:
            last_err = e
            logger.warning("未知异常 (%s.%s): %s", method, type(e).__name__, str(e))
            if attempt < max_retries:
                time.sleep(2**attempt)
    return None, last_err

# ──────────────────────────────────────────────
# 网格机器人主体
# ──────────────────────────────────────────────
class GridBot:
    def __init__(
        self,
        symbol=SYMBOL,
        lower=LOWER_PRICE,
        upper=UPPER_PRICE,
        grid_num=GRID_NUM,
        investment=INVESTMENT,
        fee_buffer=FEE_BUFFER,
        state_file=STATE_FILE,
    ):
        self.symbol = symbol
        self.lower_price = lower
        self.upper_price = upper
        self.grid_num = grid_num
        self.investment = investment
        self.fee_buffer = fee_buffer
        self.state_file = state_file

        self.price_gap: float = 0.0
        self.buy_order_usdt: float = 0.0
        self.sell_order_usdt: float = 0.0
        self.n_buy_grids: int = 0
        self.n_sell_grids: int = 0

        self.active_orders: dict = {}
        self._balance_cache = _BalanceCache()
        self.exit_ctl = GracefulExit()

    # ── 生命周期 ──────────────────────────────

    def start(self):
        """启动入口"""
        self._load_state()
        if self.exit_ctl.should_stop:
            return

        exchange = self._init_exchange()
        self._load_market_info(exchange)
        if self.exit_ctl.should_stop:
            return

        # 与 OKX 挂单对齐，补挂离线期间成交的反向单
        self._reconcile_with_exchange(exchange)
        if self.exit_ctl.should_stop:
            self._save_state()
            return

        if self.active_orders:
            logger.info("检测到 %d 个已有在线订单，跳过初始化铺单，直接进入监控。",
                        len(self.active_orders))
        else:
            current_price = self._fetch_current_price(exchange)
            if self.exit_ctl.should_stop:
                return
            self._calc_capital_split(current_price)
            if self.exit_ctl.should_stop:
                return
            self._init_grids(exchange, current_price)
            if self.exit_ctl.should_stop:
                self._save_state()
                return

            logger.info(
                "网格已就绪: 下 %d 买单 / 上 %d 卖单, "
                "间距 %s, 每笔买单 %s USDT, 每笔卖单 %s USDT",
                self.n_buy_grids, self.n_sell_grids,
                exchange.price_to_precision(self.symbol, self.price_gap),
                exchange.price_to_precision(self.symbol, self.buy_order_usdt),
                exchange.price_to_precision(self.symbol, self.sell_order_usdt),
            )

        self._monitor(exchange)
        self._save_state()
        logger.info("机器人已优雅停止，在线挂单已保留在 OKX。")

    # ── 初始化 ────────────────────────────────

    def _init_exchange(self):
        api_key = os.environ.get("OKX_API_KEY", "")
        secret = os.environ.get("OKX_API_SECRET", "")
        password = os.environ.get("OKX_API_PASSWORD", "")

        testnet = os.environ.get("OKX_TESTNET", "0") == "1"
        if testnet:
            logger.info("模式: OKX 模拟盘 (Demo Trading)")
        else:
            logger.info("模式: OKX 实盘")

        proxy = os.environ.get("HTTP_PROXY", "")
        exchange_config = {
            "apiKey": api_key,
            "secret": secret,
            "password": password,
            "enableRateLimit": True,
            "urls": {
                "api": {
                    "public": "https://aws.okx.com",
                    "private": "https://aws.okx.com",
                }
            },
            "options": {"defaultType": "spot", "demo": testnet},
        }
        if proxy:
            exchange_config["proxies"] = {"http": proxy, "https": proxy}
            logger.info("使用代理: %s", proxy)
        else:
            logger.info("未配置代理，直接连接")

        exchange = ccxt.okx(exchange_config)
        if testnet:
            exchange.set_sandbox_mode(True)
        return exchange

    def _load_market_info(self, exchange):
        logger.info("加载 %s 市场精度与费率…", self.symbol)
        markets, err = api_call(exchange, "load_markets")
        if err:
            raise RuntimeError(f"无法加载市场信息: {err}")

        market = markets[self.symbol]
        self._price_precision = market["precision"]["price"]
        self._amount_precision = market["precision"]["amount"]
        self._min_amount = market["limits"]["amount"]["min"]

        fees = market.get("fees", {})
        spot_fees = fees.get("spot", {})
        self._taker_fee_rate = spot_fees.get("taker", 0.001)
        logger.info("OKX 现货 taker 手续费率: %.4f%%", self._taker_fee_rate * 100)

    def _fetch_current_price(self, exchange):
        ticker, err = api_call(exchange, "fetch_ticker", self.symbol)
        if err:
            raise RuntimeError(f"无法获取当前价格: {err}")
        return ticker["last"]

    def _calc_capital_split(self, current_price):
        self.price_gap = (self.upper_price - self.lower_price) / self.grid_num
        self.n_buy_grids = int((current_price - self.lower_price) / self.price_gap)
        self.n_buy_grids = max(0, min(self.n_buy_grids, self.grid_num))
        self.n_sell_grids = self.grid_num - self.n_buy_grids

        effective_investment = self.investment * (1 - self.fee_buffer)
        buy_side_usdt = effective_investment * self.n_buy_grids / self.grid_num
        sell_side_usdt = effective_investment * self.n_sell_grids / self.grid_num

        self.buy_order_usdt = buy_side_usdt / self.n_buy_grids if self.n_buy_grids > 0 else 0
        self.sell_order_usdt = sell_side_usdt / self.n_sell_grids if self.n_sell_grids > 0 else 0

        logger.info("资金分配: 买单侧 %.2f USDT (%d 格), 卖单侧 %.2f USDT (%d 格)",
                    buy_side_usdt, self.n_buy_grids, sell_side_usdt, self.n_sell_grids)

    def _init_grids(self, exchange, current_price):
        logger.info("初始化网格挂单，当前价格: %s", current_price)
        balance, err = api_call(exchange, "fetch_balance")
        if err:
            raise RuntimeError(f"无法获取账户余额: {err}")

        usdt_free = balance.get("USDT", {}).get("free", 0) if balance else 0
        btc_free = balance.get("BTC", {}).get("free", 0) if balance else 0

        if IGNORE_INITIAL_BTC:
            btc_free = 0

        can_sell = btc_free > 0
        grids = [self.lower_price + i * self.price_gap for i in range(self.grid_num + 1)]

        if not can_sell:
            logger.warning(
                "账户无 BTC 底仓 (可用余额: %s BTC)。"
                "当前模式：【单边买单网格】— 仅挂下方买单。"
                "上方卖单网格将暂时空缺，直到买单成交积累足够 BTC。",
                btc_free,
            )

        for price in grids:
            if self.exit_ctl.should_stop:
                logger.info("铺单阶段收到退出信号，停止继续挂单。")
                break
            if price < current_price:
                self._try_place_buy(exchange, price)
            elif price > current_price and can_sell:
                self._try_place_sell(exchange, price, btc_free)

        logger.info("初始化完成，活跃订单 %d 个。", len(self.active_orders))

    def _calc_grid_prices(self):
        return [self.lower_price + i * self.price_gap for i in range(self.grid_num + 1)]

    def _try_place_buy(self, exchange, price):
        amount = self.buy_order_usdt / price
        amount_fmt = exchange.amount_to_precision(self.symbol, amount)
        price_fmt = exchange.price_to_precision(self.symbol, price)
        amount_float = float(amount_fmt)

        if amount_float < self._min_amount:
            return

        order, err = api_call(
            exchange, "create_limit_buy_order",
            self.symbol, amount_float, float(price_fmt),
        )
        if order:
            self.active_orders[price] = {
                "type": "buy",
                "order_id": order["id"],
                "amount": amount_float,
                "created_at": time.time(),
            }
            self._balance_cache.invalidate()
            logger.info("挂买单成功 @ %s, 数量 %s BTC", price_fmt, amount_fmt)

    def _try_place_sell(self, exchange, price, btc_free=0):
        amount = self.sell_order_usdt / price
        amount_fmt = exchange.amount_to_precision(self.symbol, amount)
        price_fmt = exchange.price_to_precision(self.symbol, price)
        amount_float = float(amount_fmt)

        if amount_float < self._min_amount or (btc_free > 0 and btc_free < amount_float):
            return

        order, err = api_call(
            exchange, "create_limit_sell_order",
            self.symbol, amount_float, float(price_fmt),
        )
        if order:
            self.active_orders[price] = {
                "type": "sell",
                "order_id": order["id"],
                "amount": amount_float,
                "created_at": time.time(),
            }
            self._balance_cache.invalidate()
            logger.info("挂卖单成功 @ %s, 数量 %s BTC", price_fmt, amount_fmt)

    # ── 监控循环 ──────────────────────────────

    def _monitor(self, exchange):
        logger.info("进入监控循环…")
        if self.exit_ctl.should_stop:
            return

        heartbeat_interval = 60
        last_heartbeat = time.time()

        while not self.exit_ctl.should_stop:
            try:
                self._check_orders(exchange)
            except Exception as e:
                logger.error("监控循环异常: %s", e)

            now = time.time()
            if now - last_heartbeat >= heartbeat_interval:
                logger.info(
                    "[心跳] 运行中 | 活跃订单 %d 个",
                    len(self.active_orders),
                )
                last_heartbeat = now

            # Use Event.wait so SIGTERM is handled promptly without busy-looping
            self.exit_ctl._stop_event.wait(timeout=3)

    def _check_orders(self, exchange):
        snapshot = list(self.active_orders.items())

        for grid_price, info in snapshot:
            if self.exit_ctl.should_stop:
                break

            order_id = info["order_id"]
            order_type = info["type"]
            price_fmt = exchange.price_to_precision(self.symbol, grid_price)

            order, err = api_call(exchange, "fetch_order", order_id, self.symbol)
            if err:
                if isinstance(err, (ccxt.OrderNotFound, ccxt.InvalidOrder)):
                    self.active_orders.pop(grid_price, None)
                    self._save_state()
                continue

            status = order.get("status", "open")

            if status == "closed":
                filled = order.get("filled", 0)
                cost = order.get("cost", 0)
                logger.info("成交通知! %s @ %s, 数量 %s BTC", order_type, price_fmt, filled)
                self.active_orders.pop(grid_price, None)
                self._on_filled(exchange, grid_price, order_type, filled, cost)
                self._save_state()

            elif status == "partially_filled":
                filled = order.get("filled", 0)
                avg_price = order.get("average", 0) or order.get("price", 0)
                filled_cost = filled * avg_price if avg_price > 0 else 0
                api_call(exchange, "cancel_order", order_id, self.symbol)
                self.active_orders.pop(grid_price, None)
                self._on_filled(exchange, grid_price, order_type, filled, filled_cost)
                self._save_state()

            elif status == "canceled":
                logger.info("订单 %s 已取消，移除追踪。", order_id)
                self.active_orders.pop(grid_price, None)
                self._save_state()

            # 检查订单是否超时
            created_at = info.get("created_at", 0)
            if created_at and (time.time() - created_at) > ORDER_TIMEOUT:
                logger.warning("订单 %s (%s @ %s) 超时 %.1f 小时，撤销中…",
                               order_id, order_type, price_fmt,
                               (time.time() - created_at) / 3600)
                api_call(exchange, "cancel_order", order_id, self.symbol)
                self.active_orders.pop(grid_price, None)
                self._save_state()

    def _on_filled(self, exchange, filled_price, order_type, filled_amount, filled_cost=0):
        if order_type == "buy":
            next_price = filled_price + self.price_gap
            if next_price > self.upper_price:
                return

            available_btc = filled_amount * (1 - self._taker_fee_rate)
            amount_fmt = exchange.amount_to_precision(self.symbol, available_btc)
            price_fmt = exchange.price_to_precision(self.symbol, next_price)

            if float(amount_fmt) < self._min_amount:
                return

            balance = self._balance_cache.get(exchange)
            btc_free = balance.get("BTC", {}).get("free", 0) if balance else 0
            if btc_free < float(amount_fmt):
                logger.warning("反向卖单: BTC 可用余额 %s < 所需 %s，跳过",
                               btc_free, amount_fmt)
                return

            order, err = api_call(
                exchange, "create_limit_sell_order",
                self.symbol, float(amount_fmt), float(price_fmt),
            )
            if order:
                self.active_orders[next_price] = {
                    "type": "sell",
                    "order_id": order["id"],
                    "amount": float(amount_fmt),
                    "created_at": time.time(),
                }
                self._balance_cache.invalidate()
                logger.info("反向挂卖单 @ %s, 数量 %s BTC", price_fmt, amount_fmt)

        elif order_type == "sell":
            next_price = filled_price - self.price_gap
            if next_price < self.lower_price:
                return

            if filled_cost > 0:
                actual_usdt = filled_cost * (1 - self._taker_fee_rate)
                amount = actual_usdt / next_price
            else:
                return

            amount_fmt = exchange.amount_to_precision(self.symbol, amount)
            price_fmt = exchange.price_to_precision(self.symbol, next_price)

            if float(amount_fmt) < self._min_amount:
                return

            balance = self._balance_cache.get(exchange)
            usdt_free = balance.get("USDT", {}).get("free", 0) if balance else 0
            needed_usdt = float(amount_fmt) * float(price_fmt)
            if usdt_free < needed_usdt:
                logger.warning("反向买单: USDT 可用余额 %s < 所需 %s，跳过",
                               usdt_free, f"{needed_usdt:.2f}")
                return

            order, err = api_call(
                exchange, "create_limit_buy_order",
                self.symbol, float(amount_fmt), float(price_fmt),
            )
            if order:
                self.active_orders[next_price] = {
                    "type": "buy",
                    "order_id": order["id"],
                    "amount": float(amount_fmt),
                    "created_at": time.time(),
                }
                self._balance_cache.invalidate()
                logger.info("反向挂买单 @ %s, 数量 %s BTC", price_fmt, amount_fmt)

    # ── 状态持久化 ────────────────────────────

    def _save_state(self):
        state = {
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "orders": self.active_orders,
        }
        raw = json.dumps(state, ensure_ascii=False, indent=2).encode("utf-8")
        key = _get_state_key()
        if key:
            raw = _encrypt(raw, key)

        tmp = self.state_file + ".tmp"
        with open(tmp, "wb") as f:
            f.write(raw)
        os.replace(tmp, self.state_file)

    def _load_state(self):
        if not os.path.exists(self.state_file):
            logger.info("无历史状态文件，全新启动。")
            return
        try:
            with open(self.state_file, "rb") as f:
                raw = f.read()
            key = _get_state_key()
            if key:
                raw = _decrypt(raw, key)
            state = json.loads(raw.decode("utf-8"))
            restored = state.get("orders", {})
            if restored:
                self.active_orders = {float(k): v for k, v in restored.items()}
                logger.info("从历史状态恢复 %d 个活跃订单 (上次保存: %s)。",
                            len(self.active_orders), state.get("timestamp", "未知"))
        except Exception:
            pass

    def _reconcile_with_exchange(self, exchange):
        """
        拉取 OKX 实时挂单，精准处理离线期间的变化：

        1. 本地有但 OKX 上不存在的订单：
           a. 若已成交/部分成交 → 补挂反向单
           b. 若已取消/不存在 → 清理追踪
        2. OKX 上有但本地没有的 → 加入追踪（避免重复挂单）
        """
        logger.info("同步 OKX 在线订单与离线状态…")
        all_orders, err = api_call(exchange, "fetch_open_orders", self.symbol, limit=100)
        if err:
            logger.warning("拉取 OKX 订单失败: %s", err)
            return

        if not all_orders:
            # OKX 上无未成交订单，检查本地追踪的订单是否离线成交
            self._reconcile_offline_fills(exchange)
            return

        okx_orders_by_id = {o["id"]: o for o in all_orders}
        local_ids = {v["order_id"] for v in self.active_orders.values()}

        # 检查本地追踪但 OKX 上不存在的订单
        for price, info in list(self.active_orders.items()):
            order_id = info["order_id"]
            if order_id not in okx_orders_by_id:
                # 可能是成交了、被取消了、或者不存在了
                order_detail, fetch_err = api_call(exchange, "fetch_order", order_id, self.symbol)
                if not fetch_err and order_detail:
                    status = order_detail.get("status")
                    if status in ("closed", "partially_filled"):
                        filled = order_detail.get("filled", 0)
                        cost = order_detail.get("cost", 0)
                        logger.info("离线期间已成交: %s @ %s，自动补挂反向单…",
                                    info["type"], price)
                        self.active_orders.pop(price, None)
                        self._on_filled(exchange, price, info["type"], filled, cost)
                    else:
                        logger.info("订单 %s 状态为 %s，从追踪中移除。",
                                    order_id, status)
                        self.active_orders.pop(price, None)
                else:
                    self.active_orders.pop(price, None)

        # 将 OKX 上的在线订单加载回本地
        new_ids = {v["order_id"] for v in self.active_orders.values()}
        added = 0
        for order in all_orders:
            if order["id"] not in new_ids:
                price = float(order["price"])
                order_type = "buy" if order["side"] == "buy" else "sell"
                amount = float(order.get("amount", 0))
                self.active_orders[price] = {
                    "type": order_type,
                    "order_id": order["id"],
                    "amount": amount,
                    "created_at": order.get("timestamp", time.time() * 1000) / 1000,
                }
                added += 1
                logger.info("恢复追踪: %s 订单 @ %s, 数量 %s",
                            order_type,
                            exchange.price_to_precision(self.symbol, price),
                            exchange.amount_to_precision(self.symbol, amount))

        logger.info("同步完成: 当前在线挂单 %d 个 (恢复 %d 个)。",
                    len(self.active_orders), added)

    def _reconcile_offline_fills(self, exchange):
        """检查本地追踪的订单是否在离线期间被成交"""
        for price, info in list(self.active_orders.items()):
            order_detail, err = api_call(exchange, "fetch_order", info["order_id"], self.symbol)
            if err:
                self.active_orders.pop(price, None)
                continue
            status = order_detail.get("status")
            if status in ("closed", "partially_filled"):
                filled = order_detail.get("filled", 0)
                cost = order_detail.get("cost", 0)
                logger.info("离线期间已成交: %s @ %s，自动补挂反向单…",
                            info["type"], price)
                self.active_orders.pop(price, None)
                self._on_filled(exchange, price, info["type"], filled, cost)
            else:
                self.active_orders.pop(price, None)

# ──────────────────────────────────────────────
# 入口
# ──────────────────────────────────────────────
if __name__ == "__main__":
    skip_confirm = os.environ.get("SKIP_CONFIRM", "0") == "1"
    if not skip_confirm and not sys.stdin.isatty():
        skip_confirm = True

    if not skip_confirm:
        confirm = input("确认理解风险并继续? (yes/no): ").strip().lower()
        if confirm != "yes":
            print("已取消。")
            sys.exit(0)

    bot = GridBot()
    bot_thread = threading.Thread(target=bot.start, daemon=True)
    bot_thread.start()

    try:
        # Event.wait() keeps the main thread responsive to SIGTERM
        bot.exit_ctl._stop_event.wait()
    except KeyboardInterrupt:
        logger.info("收到键盘中断，正在停止…")
        bot.stop()

    bot_thread.join(timeout=30)
    if _http_server:
        _http_server.shutdown()
    logger.info("进程已安全退出。")
