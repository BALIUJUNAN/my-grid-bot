"""
OKX 现货网格交易机器人 — 安全审计修复版

修复项：
  V01  API 密钥从环境变量读取
  V02  资金按当前价格位置动态划分买单侧 / 卖单侧
  V03  挂卖单前检查 BTC 可用余额
  V04  使用 ccxt 内置精度格式化方法
  V05  反向挂单前检查网格区间边界
  V06  处理 partially_filled / canceled 状态
  V07  封装为类，无全局可变状态
  V08  可重试错误与致命错误分类处理
  V09  成交后根据实际 filled 数量重新计算挂单量
  V10  手续费改为总投入预留缓冲，不预扣每格资金

二次审计修复：
  - _calc_capital_split 接收 current_price 参数，修复 n_buy_grids 恒为 0 的致命 bug
  - _load_state JSON 键反序列化时转换回 float，避免 TypeError
  - 部分成交时计算 filled_cost 并传入 _on_filled
  - _try_place_sell 复用初始化时查询的余额，避免重复 API 调用
  - 手续费率从市场信息动态读取，不再硬编码 0.001
  - 订单超时 48 小时自动撤销

三次审计修复：
  - V11: 卖单反向挂买单前扣除 taker 手续费
  - V12: 卖单数量改为按实际价格动态计算（固定 USDT 等值）
  - V13: 部分成交 avg_price 缺失时用 order.price 作为备用
  - 反向挂单前余额校验（_on_filled 中两边都加了 fetch_balance）
  - 模拟盘/实盘通过 OKX_TESTNET=1 环境变量控制
  - 退出时自动撤销所有活跃订单
  - 日志文件权限设为 600
  - 无底仓时明确提示"单边买单网格"模式
  - 卖单反向 filled_cost=0 时放弃挂单而非回退到固定值
  - 余额查询缓存（2 秒 TTL），下单成功后失效缓存
  - 状态文件可选加密（环境变量 GRID_BOT_STATE_KEY）
  - 手动撤销订单后不再自动补挂（保守策略，防止用户意图被覆盖）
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
from datetime import datetime
from dotenv import load_dotenv

load_dotenv()  # 启动时自动加载 .env 文件中的环境变量

# --- 给 Render 免费 Web Service 用的防关机心跳端口 ---
_http_server = None  # 模块级引用，供主线程 shutdown 使用

def start_dummy_web_server():
    global _http_server
    port = int(os.environ.get("PORT", 8080))
    class SimpleHandler(BaseHTTPRequestHandler):
        def do_GET(self):
            self.send_response(200)
            self.end_headers()
            self.wfile.write(b"Bot is running!")

        def do_HEAD(self):
            self.send_response(200)
            self.end_headers()
    _http_server = HTTPServer(("0.0.0.0", port), SimpleHandler)
    _http_server.serve_forever()

threading.Thread(target=start_dummy_web_server, daemon=True).start()
# ----------------------------------------------------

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

# 尝试设置日志文件权限为 600（仅所有者可读写）
try:
    os.chmod("grid_bot.log", 0o600)
except OSError:
    pass  # Windows 或权限不足时忽略


# ──────────────────────────────────────────────
# 状态文件加密（可选）
# ──────────────────────────────────────────────
def _get_state_key() -> bytes | None:
    """
    从环境变量 GRID_BOT_STATE_KEY 获取加密密钥。
    未设置时不加密（明文存储），设置后使用 XOR 加密。
    密钥长度建议 16/32 字节，可任意字符串。
    """
    key = os.environ.get("GRID_BOT_STATE_KEY", "")
    return key.encode("utf-8") if key else None


def _encrypt(data: bytes, key: bytes) -> bytes:
    """XOR 加密：每个字节与 key 循环异或"""
    return bytes(b ^ key[i % len(key)] for i, b in enumerate(data))


def _decrypt(data: bytes, key: bytes) -> bytes:
    """XOR 解密：与加密相同操作"""
    return _encrypt(data, key)  # XOR 自反

# ──────────────────────────────────────────────
# 核心参数
# ──────────────────────────────────────────────
SYMBOL = "BTC/USDT"
LOWER_PRICE = 60000  # 网格区间下限
UPPER_PRICE = 70000  # 网格区间上限
GRID_NUM = 10        # 网格数量
INVESTMENT = 400     # 投入总金额 (USDT)
FEE_BUFFER = 0.002   # 总投入预留手续费缓冲 (0.2%)
IGNORE_INITIAL_BTC = True  # True: 模拟实盘零底仓开局（忽略模拟盘送的 1 BTC，仅挂买单）
STATE_FILE = "grid_bot_state.json"  # 状态持久化文件
ORDER_TIMEOUT = 48 * 3600  # 订单超时 (秒)，超过此时间未成交则撤销


# ──────────────────────────────────────────────
# 优雅退出
# ──────────────────────────────────────────────
class GracefulExit:
    def __init__(self):
        self._stop = False
        signal.signal(signal.SIGINT, self._on_signal)
        signal.signal(signal.SIGTERM, self._on_signal)

    def _on_signal(self, signum, _frame):
        logger.info("收到退出信号 (%s)，准备停止…", signum)
        self._stop = True

    def stop(self):
        """主动停止（由外部调用）"""
        self._stop = True

    @property
    def should_stop(self):
        return self._stop


# ──────────────────────────────────────────────
# 带重试与错误分类的 API 调用
# ──────────────────────────────────────────────
# ccxt 内置的、可安全重试的错误类型
_RETRYABLE_ERRORS = (
    ccxt.NetworkError,
    ccxt.ExchangeNotAvailable,
    ccxt.RequestTimeout,
)

# 不可重试的致命错误
_FATAL_ERRORS = (
    ccxt.AuthenticationError,
    ccxt.PermissionDenied,
    ccxt.InsufficientFunds,  # 余额不足属于逻辑错误，不应无限重试
)

# 不可重试但无害的错误（如订单已被成交/撤销，无需重试）
_NONRETRY_ERRORS = (
    ccxt.OrderNotFound,
)


class _BalanceCache:
    """
    余额查询缓存，减少 fetch_balance 调用频率。

    余额是高频变动数据，但同一秒内多次查询结果相同。
    缓存有效期设为 2 秒，既降低 API 负载又不影响正确性。
    """

    TTL = 2.0  # 缓存有效期（秒）

    def __init__(self):
        self._data: dict = {}
        self._ts: float = 0.0

    def get(self, exchange) -> dict | None:
        """返回缓存的余额，过期则刷新"""
        if time.time() - self._ts < self.TTL and self._data:
            return self._data

        result, err = api_call(exchange, "fetch_balance")
        if err or not result:
            # 查询失败时返回旧缓存（若有），否则返回空字典
            return self._data if self._data else {}

        self._data = result
        self._ts = time.time()
        return self._data

    def invalidate(self):
        """强制使缓存失效（下单成功后调用，因为余额已变化）"""
        self._ts = 0.0


def api_call(exchange, method, *args, max_retries=3, **kwargs):
    """
    带错误分类与指数退避的 API 调用。

    返回 (result, error):
      - 成功 → (result, None)
      - 可重试且耗尽 → (None, exc)
      - 致命错误 → (None, exc)
    """
    last_err = None
    for attempt in range(1, max_retries + 1):
        try:
            result = getattr(exchange, method)(*args, **kwargs)
            return result, None
        except _FATAL_ERRORS as e:
            logger.error("致命错误 (%s.%s): %s", type(e).__name__, method, e)
            return None, e
        except _RETRYABLE_ERRORS as e:
            last_err = e
            logger.warning(
                "网络错误 (第 %d/%d 次 %s): %s", attempt, max_retries, method, e
            )
            if attempt < max_retries:
                time.sleep(2**attempt)
        except _NONRETRY_ERRORS as e:
            logger.info("订单已不存在 (%s): %s", method, e)
            return None, e
        except Exception as e:
            last_err = e
            logger.error("未知错误 (%s.%s): %s", method, type(e).__name__, e, exc_info=True)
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

        # 运行时计算值
        self.price_gap: float = 0.0
        self.buy_order_usdt: float = 0.0   # 每笔买单投入的 USDT
        self.sell_order_usdt: float = 0.0  # 每笔卖单锁定的 USDT 等值
        self.n_buy_grids: int = 0          # 当前价格下方网格数
        self.n_sell_grids: int = 0         # 当前价格上方网格数

        # 活跃订单: { grid_price: {"type": "buy"|"sell", "order_id": str, "amount": float, "created_at": float} }
        self.active_orders: dict = {}

        # 退出时是否只撤销本轮新挂的订单（reconcile 恢复的不撤）
        self._fresh_orders_only: bool = True

        # 余额缓存（减少 fetch_balance 调用）
        self._balance_cache = _BalanceCache()

        # 退出控制
        self.exit_ctl = GracefulExit()

    # ── 生命周期 ──────────────────────────────

    def start(self):
        """启动机器人（主入口）"""
        # 恢复上次持久化的状态
        self._load_state()
        if self.exit_ctl.should_stop:
            self._save_state()
            return

        exchange = self._init_exchange()
        self._load_market_info(exchange)
        if self.exit_ctl.should_stop:
            self._save_state()
            return

        # 每次启动先清掉 OKX 上所有未成交订单，确保没有上一轮残留
        # 无论上次是正常退出还是被 SIGTERM 中断，都从干净状态开始
        self._cancel_all_orders_on_exchange(exchange)

        # 从 OKX 拉取在线订单并和本地状态对齐
        # 解决 Render 等云环境磁盘临时、重启后状态丢失导致的重复挂单问题
        self._reconcile_with_exchange(exchange)
        if self.exit_ctl.should_stop:
            self._save_state()
            return

        # 如果已有活跃订单，跳过初始化铺单，直接进入监控
        if self.active_orders:
            logger.info(
                "检测到 %d 个已有在线订单，跳过网格初始化，直接进入监控。",
                len(self.active_orders),
            )
        else:
            # 先获取当前价格，再计算资金分配
            current_price = self._fetch_current_price(exchange)
            if self.exit_ctl.should_stop:
                self._save_state()
                return
            self._calc_capital_split(current_price)
            if self.exit_ctl.should_stop:
                self._save_state()
                return
            self._init_grids(exchange, current_price)
            if self.exit_ctl.should_stop:
                self._save_state()
                return

            logger.info(
                "网格已就绪: 下 %d 买单 / 上 %d 卖单, "
                "间距 %s, 每笔买单 %s USDT, 每笔卖单 %s USDT",
                self.n_buy_grids,
                self.n_sell_grids,
                exchange.price_to_precision(self.symbol, self.price_gap),
                exchange.price_to_precision(self.symbol, self.buy_order_usdt),
                exchange.price_to_precision(self.symbol, self.sell_order_usdt),
            )

        # 进入监控前检查：启动阶段收到退出信号则不进入，也不撤销订单
        # （订单留在 OKX 上，下次重启由 reconcile 接管）
        if self.exit_ctl.should_stop:
            logger.info("启动阶段收到退出信号，跳过监控，不撤销订单。")
            self._save_state()
            logger.info("机器人已正常停止。")
            return

        self._monitor(exchange)

        # 仅在实际运行监控后收到退出信号时才撤销订单
        if self.exit_ctl.should_stop:
            self._cancel_all_orders(exchange)

        self._save_state()
        logger.info("机器人已正常停止。")

    def _cancel_all_orders(self, exchange):
        """退出时撤销所有未成交挂单（仅撤销本轮新挂的，reconcile 恢复的不撤）"""
        if not self.active_orders:
            return

        # 最终安全网：退出信号已触发时，不撤销 reconcile 恢复的订单
        if self.exit_ctl.should_stop and not self._fresh_orders_only:
            logger.info(
                "退出信号已触发，检测到 %d 个从 OKX 恢复的订单，不撤销。",
                len(self.active_orders),
            )
            return

        if not self._fresh_orders_only:
            # 有从 OKX 恢复的旧订单，不清退，留给下次 reconcile 继续追踪
            logger.info(
                "检测到 %d 个从 OKX 恢复的订单，退出时不撤销（保留在交易所）。",
                len(self.active_orders),
            )
            return

        logger.info("正在撤销 %d 个活跃订单…", len(self.active_orders))
        snapshot = list(self.active_orders.items())

        for grid_price, info in snapshot:
            order_id = info["order_id"]
            order_type = info["type"]
            price_fmt = exchange.price_to_precision(self.symbol, grid_price)

            _, err = api_call(exchange, "cancel_order", order_id, self.symbol)
            if err:
                logger.warning("撤销订单 %s (%s @ %s) 失败: %s", order_id, order_type, price_fmt, err)
            else:
                logger.info("已撤销 %s 订单 @ %s", order_type, price_fmt)

        self.active_orders.clear()
        self._save_state()
        logger.info("所有订单已撤销。")

    def _cancel_all_orders_on_exchange(self, exchange):
        """启动时取消 OKX 上所有未成交订单（不区分来源，确保干净状态）"""
        logger.info("启动时清理 OKX 上所有未成交订单…")
        orders, err = api_call(exchange, "fetch_open_orders", self.symbol, limit=100)
        if err:
            logger.warning("拉取未成交订单失败: %s（跳过启动清理）", err)
            return
        if not orders:
            logger.info("OKX 上无未成交订单，无需清理。")
            return

        logger.info("发现 %d 个未成交订单，正在撤销…", len(orders))
        for order in orders:
            if self.exit_ctl.should_stop:
                logger.info("清理阶段收到退出信号，停止继续撤销。")
                return
            _, err = api_call(exchange, "cancel_order", order["id"], self.symbol)
            if err:
                logger.warning("撤销订单 %s 失败: %s", order["id"], err)
            else:
                logger.info(
                    "已撤销 %s 订单 @ %s",
                    "buy" if order["side"] == "buy" else "sell",
                    order["price"],
                )
        logger.info("启动清理完成。")

    # ── 初始化 ────────────────────────────────

    def _init_exchange(self):
        api_key = os.environ.get("OKX_API_KEY", "")
        secret = os.environ.get("OKX_API_SECRET", "")
        password = os.environ.get("OKX_API_PASSWORD", "")

        if not all((api_key, secret, password)):
            logger.warning(
                "未检测到 OKX API 密钥环境变量 (OKX_API_KEY / OKX_API_SECRET / "
                "OKX_API_PASSWORD)。将以只读模式运行（仅演示，不下单）。"
            )

        # 模拟盘/实盘区分
        testnet = os.environ.get("OKX_TESTNET", "0") == "1"
        if testnet:
            logger.info("使用 OKX 模拟盘 (demo trading)")
        else:
            logger.info("使用 OKX 实盘 — 请确认风险！")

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
            exchange_config["proxies"] = {
                "http": proxy,
                "https": proxy,
            }
            logger.info("使用代理: %s", proxy)
        else:
            logger.info("未配置代理，直接连接")

        exchange = ccxt.okx(exchange_config)
        if testnet:
            exchange.set_sandbox_mode(True)  # 添加 x-simulated-trading: 1 header，切换到模拟盘

        return exchange

    def _load_market_info(self, exchange):
        """加载交易对精度与最小交易量"""
        logger.info("加载市场信息 %s…", self.symbol)
        markets, err = api_call(exchange, "load_markets")
        if err:
            raise RuntimeError(f"无法加载市场信息: {err}")

        market = markets[self.symbol]
        self._price_precision = market["precision"]["price"]
        self._amount_precision = market["precision"]["amount"]
        self._min_amount = market["limits"]["amount"]["min"]
        self._min_cost = market["limits"].get("cost", {}).get("min", 0)

        # 从市场信息获取实际手续费率（maker/taker）
        fees = market.get("fees", {})
        spot_fees = fees.get("spot", {})
        self._taker_fee_rate = spot_fees.get("taker", 0.001)
        logger.info("OKX 现货 taker 手续费率: %.4f%%", self._taker_fee_rate * 100)

    def _fetch_current_price(self, exchange):
        """获取当前市场价格"""
        ticker, err = api_call(exchange, "fetch_ticker", self.symbol)
        if err:
            raise RuntimeError(f"无法获取当前价格: {err}")
        return ticker["last"]

    def _calc_capital_split(self, current_price):
        """
        根据当前价格在网格中的位置，将总投入分为买单侧 (USDT) 和卖单侧 (BTC)。

        网格区间 [LOWER, UPPER] 被分为 GRID_NUM 格，每格间距 price_gap。
        当前价格下方有 n_buy_grids 格需要挂买单，上方有 n_sell_grids 格需要挂卖单。
        """
        self.price_gap = (self.upper_price - self.lower_price) / self.grid_num

        # 当前价格下方 / 上方各有多少完整网格
        self.n_buy_grids = int((current_price - self.lower_price) / self.price_gap)
        self.n_buy_grids = max(0, min(self.n_buy_grids, self.grid_num))
        self.n_sell_grids = self.grid_num - self.n_buy_grids

        # 用于网格的总资金（扣除手续费缓冲）
        effective_investment = self.investment * (1 - self.fee_buffer)

        # 买单侧资金（USDT）与卖单侧资金（BTC 等值 USDT）
        buy_side_usdt = effective_investment * self.n_buy_grids / self.grid_num
        sell_side_usdt = effective_investment * self.n_sell_grids / self.grid_num

        # 每笔买单 / 卖单的 USDT 等值
        self.buy_order_usdt = (
            buy_side_usdt / self.n_buy_grids if self.n_buy_grids > 0 else 0
        )
        self.sell_order_usdt = (
            sell_side_usdt / self.n_sell_grids if self.n_sell_grids > 0 else 0
        )

        logger.info(
            "资金分配: 买单侧 %s USDT (%d 格), 卖单侧 %s USDT (%d 格)",
            f"{buy_side_usdt:.2f}",
            self.n_buy_grids,
            f"{sell_side_usdt:.2f}",
            self.n_sell_grids,
        )

    # ── 网格初始化 ────────────────────────────

    def _init_grids(self, exchange, current_price):
        """
        根据当前市场价格，在下方网格挂买单，在上方网格挂卖单。
        挂卖单前必须检查 BTC 余额是否充足。
        """
        logger.info("初始化网格铺单…")
        logger.info("当前价格: %s", current_price)

        # 一次性查询余额，后续挂卖单复用
        balance, err = api_call(exchange, "fetch_balance")
        if err:
            raise RuntimeError(f"无法获取账户余额: {err}")

        usdt_free = balance.get("USDT", {}).get("free", 0) if balance else 0
        btc_free = balance.get("BTC", {}).get("free", 0) if balance else 0

        # 如果开启了忽略初始 BTC 开关，将识别到的 BTC 设为 0（模拟纯 USDT 实盘开局）
        if IGNORE_INITIAL_BTC:
            logger.info("已开启 IGNORE_INITIAL_BTC，强制忽略模拟盘多余 BTC 余额。")
            btc_free = 0

        logger.info("账户识别可用余额: USDT=%s, BTC=%s", usdt_free, btc_free)

        grids = self._calc_grid_prices()
        can_sell = btc_free > 0  # 是否有 BTC 可用于挂卖单

        if not can_sell:
            logger.warning(
                "账户无 BTC 底仓 (可用余额: %s BTC)。"
                "当前模式：【单边买单网格】— 仅挂下方买单，等待价格下跌成交后逐步建立底仓。"
                "上方卖单网格将暂时空缺，直到买单成交积累足够 BTC。",
                btc_free,
            )
        else:
            logger.info(
                "账户有 BTC 底仓 (可用余额: %s BTC)。当前模式：【双边完整网格】",
                btc_free,
            )

        for price in grids:
            if price < current_price:
                self._try_place_buy(exchange, price)
            elif price > current_price and can_sell:
                self._try_place_sell(exchange, price, btc_free)
            else:
                logger.debug(
                    "网格 %s: 等于当前价或无法挂卖单，跳过",
                    exchange.price_to_precision(self.symbol, price),
                )

            # 启动阶段收到退出信号则中止铺单
            if self.exit_ctl.should_stop:
                logger.info("铺单阶段收到退出信号，停止继续挂单。")
                break

        logger.info("初始化完成，活跃订单 %d 个。", len(self.active_orders))

    def _calc_grid_prices(self):
        """返回 [LOWER, LOWER+gap, …, UPPER] 共 GRID_NUM+1 个价格刻度"""
        return [
            self.lower_price + i * self.price_gap for i in range(self.grid_num + 1)
        ]

    def _try_place_buy(self, exchange, price):
        """尝试在指定价格挂买单"""
        amount = self.buy_order_usdt / price
        amount_fmt = exchange.amount_to_precision(self.symbol, amount)
        price_fmt = exchange.price_to_precision(self.symbol, price)
        amount_float = float(amount_fmt)

        if amount_float < self._min_amount:
            logger.warning(
                "买单 %s: 计算数量 %s < 最小交易量 %s，跳过",
                price_fmt,
                amount_fmt,
                self._min_amount,
            )
            return

        logger.info("挂买单 @ %s, 数量 %s BTC", price_fmt, amount_fmt)

        order, err = api_call(
            exchange,
            "create_limit_buy_order",
            self.symbol,
            amount_float,
            float(price_fmt),
        )
        if err:
            logger.error("买单 %s 下单失败: %s", price_fmt, err)
            return
        if order:
            self.active_orders[price] = {
                "type": "buy",
                "order_id": order["id"],
                "amount": amount_float,
                "created_at": time.time(),
            }
            self._balance_cache.invalidate()  # 余额已变化，失效缓存

    def _try_place_sell(self, exchange, price, btc_free=0):
        """尝试在指定价格挂卖单（挂单前检查 BTC 余额）"""
        # V12: 根据实际卖单价格动态计算 BTC 数量，而非使用固定值
        amount = self.sell_order_usdt / price
        amount_fmt = exchange.amount_to_precision(self.symbol, amount)
        price_fmt = exchange.price_to_precision(self.symbol, price)
        amount_float = float(amount_fmt)

        if amount_float < self._min_amount:
            logger.warning(
                "卖单 %s: 计算数量 %s < 最小交易量 %s，跳过",
                price_fmt,
                amount_fmt,
                self._min_amount,
            )
            return

        # 使用传入的余额检查，避免重复调用 fetch_balance
        if btc_free > 0 and btc_free < amount_float:
            logger.warning(
                "卖单 %s: BTC 可用余额 %s < 所需 %s，跳过",
                price_fmt,
                btc_free,
                amount_float,
            )
            return

        logger.info("挂卖单 @ %s, 数量 %s BTC", price_fmt, amount_fmt)

        order, err = api_call(
            exchange,
            "create_limit_sell_order",
            self.symbol,
            amount_float,
            float(price_fmt),
        )
        if err:
            logger.error("卖单 %s 下单失败: %s", price_fmt, err)
            return
        if order:
            self.active_orders[price] = {
                "type": "sell",
                "order_id": order["id"],
                "amount": amount_float,
                "created_at": time.time(),
            }
            self._balance_cache.invalidate()  # 余额已变化，失效缓存

    # ── 监控循环 ──────────────────────────────

    def _monitor(self, exchange):
        """核心监控循环：检查订单状态 → 成交则反向挂单"""
        logger.info("进入监控循环…")

        # 入口再检查一次，防止信号在 guard 和 _monitor 调用之间到达
        if self.exit_ctl.should_stop:
            return

        while not self.exit_ctl.should_stop:
            try:
                self._check_orders(exchange)
            except Exception as e:
                logger.error("监控循环异常: %s", e, exc_info=True)

            time.sleep(3)

    def _check_orders(self, exchange):
        """遍历活跃订单，根据状态做相应处理"""
        snapshot = list(self.active_orders.items())

        for grid_price, info in snapshot:
            order_id = info["order_id"]
            order_type = info["type"]
            price_fmt = exchange.price_to_precision(self.symbol, grid_price)

            order, err = api_call(exchange, "fetch_order", order_id, self.symbol)
            if err:
                logger.warning("查询订单 %s 失败: %s，跳过本次检查", order_id, err)
                continue

            status = order.get("status", "open")

            if status == "closed":
                filled = order.get("filled", 0)
                cost = order.get("cost", 0)
                logger.info(
                    "成交! %s @ %s, 成交量 %s BTC, 成交额 %s USDT",
                    order_type,
                    price_fmt,
                    filled,
                    cost,
                )
                self.active_orders.pop(grid_price, None)
                self._on_filled(exchange, grid_price, order_type, filled, cost)
                self._save_state()

            elif status == "partially_filled":
                filled = order.get("filled", 0)
                avg_price = order.get("average", 0) or order.get("price", 0)
                filled_cost = filled * avg_price if avg_price > 0 else 0
                logger.info(
                    "部分成交: %s @ %s, 已成交 %s BTC (均价 %s, 成交额 %s USDT)，"
                    "撤销剩余部分",
                    order_type,
                    price_fmt,
                    filled,
                    avg_price,
                    filled_cost,
                )
                # 撤销未成交部分
                api_call(exchange, "cancel_order", order_id, self.symbol)
                self.active_orders.pop(grid_price, None)
                # 基于实际成交数量和成交额反向挂单
                self._on_filled(exchange, grid_price, order_type, filled, filled_cost)
                self._save_state()

            elif status == "canceled":
                # 用户可能通过其他渠道手动撤销了挂单，此处不重新挂单（保守策略：
                # 若强制补挂，可能与用户的止损/手动调整意图冲突）。
                logger.info(
                    "订单 %s 已被取消，移除追踪（不会自动补挂）。"
                    "如需恢复网格，请重启机器人。",
                    order_id,
                )
                self.active_orders.pop(grid_price, None)
                self._save_state()

            # status == "open": 继续等待

            # 检查订单是否超时
            created_at = info.get("created_at", 0)
            if created_at and (time.time() - created_at) > ORDER_TIMEOUT:
                logger.warning(
                    "订单 %s (%s @ %s) 超时 %.1f 小时，撤销中…",
                    order_id,
                    order_type,
                    price_fmt,
                    (time.time() - created_at) / 3600,
                )
                api_call(exchange, "cancel_order", order_id, self.symbol)
                self.active_orders.pop(grid_price, None)
                self._save_state()

    def _on_filled(
        self, exchange, filled_price, order_type, filled_amount, filled_cost=0
    ):
        """
        订单成交后的回调：在下一个网格反向挂单。

        Parameters
        ----------
        filled_amount : float
            实际成交的 BTC 数量（含手续费扣减后实际到账量）
        filled_cost : float
            实际成交的 USDT 金额（用于买单反向挂卖单时的动态计算）
        """
        if order_type == "buy":
            next_price = filled_price + self.price_gap
            # V05: 边界检查 — 不超过网格上限
            if next_price > self.upper_price:
                logger.warning(
                    "买单成交后反向价格 %s 超出网格上限 %s，跳过挂卖单",
                    exchange.price_to_precision(self.symbol, next_price),
                    self.upper_price,
                )
                return

            # V09: 用实际成交额计算可卖的 BTC 数量（扣除 taker 手续费后）
            available_btc = filled_amount * (1 - self._taker_fee_rate)
            amount_fmt = exchange.amount_to_precision(self.symbol, available_btc)
            price_fmt = exchange.price_to_precision(self.symbol, next_price)

            if float(amount_fmt) < self._min_amount:
                logger.warning(
                    "反向卖单数量 %s < 最小交易量，跳过", amount_fmt
                )
                return

            # 余额校验：确认有足够 BTC 可卖（使用缓存）
            balance = self._balance_cache.get(exchange)
            btc_free = balance.get("BTC", {}).get("free", 0) if balance else 0
            if btc_free < float(amount_fmt):
                logger.warning(
                    "反向卖单: BTC 可用余额 %s < 所需 %s，跳过",
                    btc_free, amount_fmt,
                )
                return

            logger.info("反向挂卖单 @ %s, 数量 %s BTC", price_fmt, amount_fmt)

            order, err = api_call(
                exchange,
                "create_limit_sell_order",
                self.symbol,
                float(amount_fmt),
                float(price_fmt),
            )
            if err:
                logger.error("反向卖单失败: %s", err)
                return
            if order:
                self.active_orders[next_price] = {
                    "type": "sell",
                    "order_id": order["id"],
                    "amount": float(amount_fmt),
                    "created_at": time.time(),
                }
                self._balance_cache.invalidate()

        elif order_type == "sell":
            next_price = filled_price - self.price_gap
            # V05: 边界检查 — 不低于网格下限
            if next_price < self.lower_price:
                logger.warning(
                    "卖单成交后反向价格 %s 低于网格下限 %s，跳过挂买单",
                    exchange.price_to_precision(self.symbol, next_price),
                    self.lower_price,
                )
                return

            # V09/V11: 用实际到账 USDT（扣除卖出手续费）作为买单投入
            if filled_cost > 0:
                actual_usdt = filled_cost * (1 - self._taker_fee_rate)
                amount = actual_usdt / next_price
            else:
                logger.warning(
                    "卖单反向挂买单: 成交额未知 (filled_cost=0)，"
                    "跳过本次反向挂单（等待下次成交后再恢复）"
                )
                return
            amount_fmt = exchange.amount_to_precision(self.symbol, amount)
            price_fmt = exchange.price_to_precision(self.symbol, next_price)

            if float(amount_fmt) < self._min_amount:
                logger.warning(
                    "反向买单数量 %s < 最小交易量，跳过", amount_fmt
                )
                return

            # 余额校验：确认有足够 USDT 可买（使用缓存）
            balance = self._balance_cache.get(exchange)
            usdt_free = balance.get("USDT", {}).get("free", 0) if balance else 0
            needed_usdt = float(amount_fmt) * float(price_fmt)
            if usdt_free < needed_usdt:
                logger.warning(
                    "反向买单: USDT 可用余额 %s < 所需 %s，跳过",
                    usdt_free, f"{needed_usdt:.2f}",
                )
                return

            logger.info("反向挂买单 @ %s, 数量 %s BTC", price_fmt, amount_fmt)

            order, err = api_call(
                exchange,
                "create_limit_buy_order",
                self.symbol,
                float(amount_fmt),
                float(price_fmt),
            )
            if err:
                logger.error("反向买单失败: %s", err)
                return
            if order:
                self.active_orders[next_price] = {
                    "type": "buy",
                    "order_id": order["id"],
                    "amount": float(amount_fmt),
                    "created_at": time.time(),
                }
                self._balance_cache.invalidate()

    # ── 状态持久化 ────────────────────────────

    def _save_state(self):
        """将活跃订单写入 JSON 文件（支持可选加密）"""
        state = {
            "timestamp": datetime.utcnow().isoformat(),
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
        logger.debug("状态已保存 (%d 个订单, %s)。",
                     len(self.active_orders), "加密" if key else "明文")

    def _load_state(self):
        """从 JSON 文件恢复活跃订单（支持可选解密，JSON 键为字符串需转回 float）"""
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
                # JSON 序列化后 float 键变为 str，恢复时需转回 float
                self.active_orders = {float(k): v for k, v in restored.items()}
                logger.info(
                    "从历史状态恢复 %d 个活跃订单 (上次保存: %s, %s)。",
                    len(self.active_orders),
                    state.get("timestamp", "未知"),
                    "加密" if key else "明文",
                )
        except Exception as e:
            logger.warning("读取历史状态失败: %s (将全新启动)", e)

    def _reconcile_with_exchange(self, exchange):
        """
        从 OKX 拉取所有未成交订单，和本地 active_orders 对齐。

        解决云环境（Render 等）磁盘临时、重启后状态文件丢失的问题：
          - OKX 上还有的订单 → 加入本地追踪，不再重复挂单
          - 本地有但 OKX 上已不存在的 → 清理（已被成交/撤销/超时）
        """
        logger.info("正在从 OKX 拉取未成交订单以对齐状态…")
        all_orders, err = api_call(exchange, "fetch_open_orders", self.symbol, limit=100)
        if err:
            logger.warning("拉取在线订单失败: %s（将按本地状态继续）", err)
            return

        if not all_orders:
            logger.info("OKX 上无未成交订单。")
            return

        okx_order_ids = {o["id"]: o for o in all_orders}
        local_ids = {v["order_id"] for v in self.active_orders.values()}

        # 本地有但 OKX 上已不存在的 → 清理
        to_remove = []
        for price, info in list(self.active_orders.items()):
            if info["order_id"] not in okx_order_ids:
                logger.info(
                    "订单 %s (%s @ %s) 在 OKX 上已不存在，从追踪中移除。",
                    info["order_id"], info["type"],
                    exchange.price_to_precision(self.symbol, price),
                )
                to_remove.append(price)
        for p in to_remove:
            del self.active_orders[p]

        # OKX 上有但本地没有的 → 加入追踪
        added = 0
        for order in all_orders:
            if order["id"] not in local_ids:
                price = float(order["price"])
                order_type = "buy" if order["side"] == "buy" else "sell"
                amount = float(order.get("amount", 0))
                self.active_orders[price] = {
                    "type": order_type,
                    "order_id": order["id"],
                    "amount": amount,
                    "created_at": order.get("timestamp", time.time()) / 1000,
                }
                added += 1
                logger.info(
                    "恢复追踪: %s 订单 @ %s, 数量 %s",
                    order_type,
                    exchange.price_to_precision(self.symbol, price),
                    exchange.amount_to_precision(self.symbol, amount),
                )

        if added > 0:
            self._fresh_orders_only = False  # 有从 OKX 恢复的订单，退出时不要全撤

        logger.info(
            "订单对齐完成: 本地 %d, OKX 上 %d, 新增追踪 %d, 清理 %d。",
            len(self.active_orders), len(okx_order_ids), added, len(to_remove),
        )


# ──────────────────────────────────────────────
# 入口
# ──────────────────────────────────────────────
if __name__ == "__main__":
    print(__doc__.strip())
    print()
    print("提示: 请通过环境变量设置 OKX_API_KEY / OKX_API_SECRET / OKX_API_PASSWORD")
    print("      建议先在 OKX 模拟盘验证，再考虑实盘。")
    print()
    print("可选: 设置 GRID_BOT_STATE_KEY 环境变量可加密状态文件（XOR 加密）。")
    print("      设置 OKX_TESTNET=1 使用模拟盘。")
    print()
    # 云端环境（如 Render）无交互终端，跳过手动确认
    skip_confirm = os.environ.get("SKIP_CONFIRM", "0") == "1"
    if not skip_confirm:
        confirm = input("确认理解风险并继续? (yes/no): ").strip().lower()
        if confirm != "yes":
            print("已取消。")
            sys.exit(0)

    bot = GridBot()

    # ── 架构说明 ──
    # 主线程：运行 HTTP 心跳服务器（Render 探活用），阻塞等待 bot 线程结束。
    # daemon 线程：运行 GridBot（主循环 + 信号处理）。
    # SIGTERM 时 signal handler 设置 should_stop，bot 线程感知后优雅退出，
    # 主线程随之关闭 HTTP 服务器并结束进程。
    # 这样避免了 daemon 线程被 sys.exit() 强杀的问题。

    bot_thread = threading.Thread(target=bot.start, daemon=True)
    bot_thread.start()

    try:
        bot_thread.join()  # 阻塞等待 bot 线程结束
    except KeyboardInterrupt:
        logger.info("收到键盘中断，正在停止…")
        bot.stop()
        bot_thread.join(timeout=30)

    if _http_server:
        _http_server.shutdown()  # 关闭心跳服务器
    logger.info("HTTP 心跳服务器已停止，进程退出。")
