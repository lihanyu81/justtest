"""Main arbitrage trading bot for edgeX and Lighter exchanges."""
import asyncio
import signal
import logging
import os
import sys
import time
import requests
import traceback
from datetime import datetime, timedelta
from decimal import Decimal
from typing import Tuple

from lighter.signer_client import SignerClient
from edgex_sdk import Client, WebSocketManager

from .data_logger import DataLogger
from .order_book_manager import OrderBookManager
from .websocket_manager import WebSocketManagerWrapper
from .order_manager import OrderManager
from .position_tracker import PositionTracker

# Telegram configuration (read from environment variables)
TELEGRAM_BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
TELEGRAM_GROUP_ID = os.getenv("TELEGRAM_GROUP_ID", "").strip()
ACCOUNT_LABEL = (os.getenv("ACCOUNT_LABEL", "") or "A1").strip()


def _next_telegram_slot_ts() -> float:
    """Next :00 or :30 timestamp >= now."""
    t = time.localtime()
    now = datetime(t.tm_year, t.tm_mon, t.tm_mday, t.tm_hour, t.tm_min, t.tm_sec)
    base = now.replace(minute=0, second=0, microsecond=0)
    slot0 = base
    slot30 = base.replace(minute=30)
    next_hour = base + timedelta(hours=1)
    if now <= slot0:
        return slot0.timestamp()
    if now <= slot30:
        return slot30.timestamp()
    return next_hour.timestamp()


_telegram_no_config_logged = False


def send_telegram(text: str, logger=None) -> bool:
    """Send message to Telegram group. Returns True on success."""
    global _telegram_no_config_logged
    if not TELEGRAM_BOT_TOKEN or not TELEGRAM_GROUP_ID:
        if logger and not _telegram_no_config_logged:
            _telegram_no_config_logged = True
            logger.warning(
                "Telegram 未配置: 请在 .env 中设置 TELEGRAM_BOT_TOKEN、TELEGRAM_GROUP_ID"
            )
        return False
    url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendMessage"
    try:
        r = requests.post(
            url,
            json={"chat_id": TELEGRAM_GROUP_ID, "text": text, "disable_web_page_preview": True},
            timeout=10,
        )
        data = r.json() if r.text else {}
        ok = r.ok and data.get("ok") is True
        if not ok and logger:
            logger.warning("Telegram send failed (HTTP %s): %s", r.status_code, (data.get("description") or r.text)[:200])
        return bool(ok)
    except Exception as e:
        if logger:
            logger.warning("Telegram send error: %s", e)
        return False


class Config:
    """Simple config class to wrap dictionary for edgeX client."""
    def __init__(self, config_dict):
        for key, value in config_dict.items():
            setattr(self, key, value)


class EdgexArb:
    """Arbitrage trading bot: makes post-only orders on edgeX, and market orders on Lighter."""

    def __init__(self, ticker: str, order_quantity: Decimal,
                 fill_timeout: int = 5, max_position: Decimal = Decimal('0'),
                 long_ex_threshold: Decimal = Decimal('10'),
                 short_ex_threshold: Decimal = Decimal('10')):
        """Initialize the arbitrage trading bot."""
        self.ticker = ticker
        self.order_quantity = order_quantity
        self.fill_timeout = fill_timeout
        self.max_position = max_position
        self.stop_flag = False
        self._cleanup_done = False

        self.long_ex_threshold = long_ex_threshold
        self.short_ex_threshold = short_ex_threshold

        # Setup logger
        self._setup_logger()

        # Initialize modules
        self.data_logger = DataLogger(exchange="edgex", ticker=ticker, logger=self.logger)
        self.order_book_manager = OrderBookManager(self.logger)
        self.ws_manager = WebSocketManagerWrapper(self.order_book_manager, self.logger)
        self.order_manager = OrderManager(self.order_book_manager, self.logger)

        # Initialize clients (will be set later)
        self.edgex_client = None
        self.edgex_ws_manager = None
        self.lighter_client = None

        # Configuration
        self.lighter_base_url = "https://mainnet.zklighter.elliot.ai"
        self.account_index = int(os.getenv('LIGHTER_ACCOUNT_INDEX'))
        self.api_key_index = int(os.getenv('LIGHTER_API_KEY_INDEX'))
        self.edgex_account_id = os.getenv('EDGEX_ACCOUNT_ID')
        self.edgex_stark_private_key = os.getenv('EDGEX_STARK_PRIVATE_KEY')
        self.edgex_base_url = os.getenv('EDGEX_BASE_URL', 'https://pro.edgex.exchange')
        self.edgex_ws_url = os.getenv('EDGEX_WS_URL', 'wss://quote.edgex.exchange')

        # Contract/market info (will be set during initialization)
        self.edgex_contract_id = None
        self.edgex_tick_size = None
        self.lighter_market_index = None
        self.base_amount_multiplier = None
        self.price_multiplier = None
        self.tick_size = None

        # Position tracker (will be initialized after clients)
        self.position_tracker = None

        # Threshold series: Lighter买一-edgeX卖一 (long) / edgeX买一-Lighter卖一 (short); 1s sampling
        self.history_long: list = []
        self.history_short: list = []
        self.min_samples = 100
        self.threshold_offset = 10
        self.min_balance_usdt = 10
        self.position_zero_threshold = Decimal("0.0001")
        self.flatten_sleep_sec = 4
        self.flatten_max_attempts = 60
        self._current_th_long: float = 0.0
        self._current_th_short: float = 0.0
        self.total_btc_traded: Decimal = Decimal("0")
        self.total_pnl: Decimal = Decimal("0")

        self._exit_reason = None
        self._next_telegram_ts = 0.0

        # Setup callbacks
        self._setup_callbacks()

    def _setup_logger(self):
        """Setup logging configuration."""
        os.makedirs("logs", exist_ok=True)
        self.log_filename = f"logs/edgex_{self.ticker}_log.txt"

        self.logger = logging.getLogger(f"arbitrage_bot_{self.ticker}")
        self.logger.setLevel(logging.INFO)
        self.logger.handlers.clear()

        # Disable verbose logging from external libraries
        logging.getLogger('urllib3').setLevel(logging.WARNING)
        logging.getLogger('requests').setLevel(logging.WARNING)
        logging.getLogger('websockets').setLevel(logging.WARNING)

        # Create file handler
        file_handler = logging.FileHandler(self.log_filename)
        file_handler.setLevel(logging.INFO)

        # Create console handler
        console_handler = logging.StreamHandler(sys.stdout)
        console_handler.setLevel(logging.INFO)

        # 时间精确到毫秒
        _datefmt = "%Y-%m-%d %H:%M:%S"
        _file_fmt = "%(asctime)s.%(msecs)03d - %(name)s - %(levelname)s - %(message)s"
        _console_fmt = "%(asctime)s.%(msecs)03d %(levelname)s:%(name)s:%(message)s"
        file_formatter = logging.Formatter(_file_fmt, datefmt=_datefmt)
        console_formatter = logging.Formatter(_console_fmt, datefmt=_datefmt)

        file_handler.setFormatter(file_formatter)
        console_handler.setFormatter(console_formatter)

        # Add handlers
        self.logger.addHandler(file_handler)
        self.logger.addHandler(console_handler)
        self.logger.propagate = False

    def _setup_callbacks(self):
        """Setup callback functions for order updates."""
        self.ws_manager.set_callbacks(
            on_lighter_order_filled=self._handle_lighter_order_filled,
            on_edgex_order_update=self._handle_edgex_order_update
        )
        self.order_manager.set_callbacks(
            on_order_filled=self._handle_lighter_order_filled,
            check_should_cancel_edgex_order=self._should_cancel_edgex_order,
        )

    def _should_cancel_edgex_order(self, side: str) -> bool:
        """True 表示价差不满足优势范围，应取消 EdgeX 挂单。"""
        ex_bid, ex_ask = self.order_book_manager.get_edgex_bbo()
        li_bid, li_ask = self.order_book_manager.get_lighter_bbo()
        if ex_bid is None or ex_ask is None or li_bid is None or li_ask is None:
            return False
        diff_long = float(li_bid - ex_ask)
        diff_short = float(ex_bid - li_ask)
        if side.lower() == "buy":
            return diff_long <= self._current_th_long
        return diff_short <= self._current_th_short

    async def _balance_position_with_lighter(self) -> bool:
        """用 Lighter 市价单（激进限价）平衡净仓位，使净仓趋近于 0。成功返回 True。"""
        if not self.position_tracker or not self.order_manager.lighter_client:
            return False
        net = self.position_tracker.get_net_position()
        if abs(net) <= self.position_zero_threshold:
            return True
        side = "sell" if net > 0 else "buy"
        size = abs(net)
        self.logger.info(
            "仓位不平衡，Lighter 市价平衡: %s %s (净仓 %s)",
            side,
            size,
            net,
        )
        try:
            oid = await self.order_manager.place_lighter_flatten_order(side, size)
            if oid:
                self.logger.info("Lighter 平衡单已提交: %s", oid)
                await asyncio.sleep(self.flatten_sleep_sec)
                return True
        except Exception as e:
            self.logger.error("Lighter 平衡单失败: %s", e)
        return False

    def _handle_lighter_order_filled(self, order_data: dict):
        """Handle Lighter order fill."""
        try:
            order_data["avg_filled_price"] = (
                Decimal(order_data["filled_quote_amount"]) /
                Decimal(order_data["filled_base_amount"])
            )
            if order_data["is_ask"]:
                order_data["side"] = "SHORT"
                order_type = "OPEN"
                if self.position_tracker:
                    self.position_tracker.update_lighter_position(
                        -Decimal(order_data["filled_base_amount"]))
            else:
                order_data["side"] = "LONG"
                order_type = "CLOSE"
                if self.position_tracker:
                    self.position_tracker.update_lighter_position(
                        Decimal(order_data["filled_base_amount"]))

            client_order_index = order_data["client_order_id"]
            self.logger.info(
                f"[{client_order_index}] [{order_type}] [Lighter] [FILLED]: "
                f"{order_data['filled_base_amount']} @ {order_data['avg_filled_price']}")

            # Log trade to CSV
            self.data_logger.log_trade_to_csv(
                exchange='lighter',
                side=order_data['side'],
                price=str(order_data['avg_filled_price']),
                quantity=str(order_data['filled_base_amount'])
            )

            qty = Decimal(str(order_data['filled_base_amount']))
            ex_price = self.order_manager.current_lighter_price
            li_price = order_data['avg_filled_price']
            if order_data['is_ask']:
                trade_pnl = (li_price - ex_price) * qty
            else:
                trade_pnl = (ex_price - li_price) * qty
            self.total_btc_traded += qty
            self.total_pnl += trade_pnl
            self.logger.info(
                "📊 累计成交 %s BTC | 累计盈亏 %s USDT (本笔 %s USDT)",
                self.total_btc_traded,
                self.total_pnl.quantize(Decimal("0.01")),
                trade_pnl.quantize(Decimal("0.01")),
            )

            # Mark execution as complete
            self.order_manager.lighter_order_filled = True
            self.order_manager.order_execution_complete = True

        except Exception as e:
            self.logger.error(f"Error handling Lighter order result: {e}")

    def _handle_edgex_order_update(self, order: dict):
        """Handle EdgeX order update from WebSocket."""
        try:
            if order.get('contractId') != self.edgex_contract_id:
                return

            if order.get('clientOrderId') != self.order_manager.get_edgex_client_order_id():
                return

            order_id = order.get('id')
            status = order.get('status')
            side = order.get('side', '').lower()
            filled_size = Decimal(order.get('cumMatchSize', '0'))
            size = Decimal(order.get('size', '0'))
            price = order.get('price', '0')

            if side == 'buy':
                order_type = "OPEN"
            else:
                order_type = "CLOSE"

            if status == 'CANCELED' and filled_size > 0:
                status = 'FILLED'

            # Update order status
            self.order_manager.update_edgex_order_status(status)

            # Handle filled orders
            if status == 'FILLED' and filled_size > 0:
                if side == 'buy':
                    if self.position_tracker:
                        self.position_tracker.update_edgex_position(filled_size)
                else:
                    if self.position_tracker:
                        self.position_tracker.update_edgex_position(-filled_size)

                self.logger.info(
                    f"[{order_id}] [{order_type}] [EdgeX] [{status}]: {filled_size} @ {price}")

                if filled_size > 0.0001:
                    # Log EdgeX trade to CSV
                    self.data_logger.log_trade_to_csv(
                        exchange='edgeX',
                        side=side,
                        price=str(price),
                        quantity=str(filled_size)
                    )

                # Trigger Lighter order placement
                self.order_manager.handle_edgex_order_update({
                    'order_id': order_id,
                    'side': side,
                    'status': status,
                    'size': size,
                    'price': price,
                    'contract_id': self.edgex_contract_id,
                    'filled_size': filled_size
                })
            elif status != 'FILLED':
                if status == 'OPEN':
                    self.logger.info(f"[{order_id}] [{order_type}] [EdgeX] [{status}]: {size} @ {price}")
                else:
                    self.logger.info(
                        f"[{order_id}] [{order_type}] [EdgeX] [{status}]: {filled_size} @ {price}")

        except Exception as e:
            self.logger.error(f"Error handling EdgeX order update: {e}")

    def shutdown(self, signum=None, frame=None):
        """Graceful shutdown handler."""
        # Prevent multiple shutdown calls
        if self.stop_flag:
            return

        self.stop_flag = True
        if self._exit_reason is None and signum is not None:
            self._exit_reason = "user"

        if signum is not None:
            self.logger.info("\n🛑 Stopping...")
        else:
            self.logger.info("🛑 Stopping...")

        # Shutdown WebSocket connections
        try:
            if self.ws_manager:
                self.ws_manager.shutdown()
        except Exception as e:
            self.logger.error(f"Error shutting down WebSocket manager: {e}")

        # Close data logger
        try:
            if self.data_logger:
                self.data_logger.close()
        except Exception as e:
            self.logger.error(f"Error closing data logger: {e}")

        # Close logging handlers
        for handler in self.logger.handlers[:]:
            try:
                handler.close()
                self.logger.removeHandler(handler)
            except Exception:
                pass

        # Note: Async cleanup will be handled in run() finally block

    async def _shutdown_flatten_positions(self):
        """Market flatten both sides until both positions are ~0."""
        if not self.position_tracker or not self.order_manager.edgex_client or not self.order_manager.lighter_client:
            return
        self.logger.info("🛑 Flattening positions (market close both sides)…")
        for attempt in range(1, self.flatten_max_attempts + 1):
            try:
                ex = await self.position_tracker.get_edgex_position()
                li = await self.position_tracker.get_lighter_position()
            except Exception as e:
                self.logger.warning(f"⚠️ Flatten: get positions failed: {e}")
                await asyncio.sleep(self.flatten_sleep_sec)
                continue
            ex_abs = abs(ex)
            li_abs = abs(li)
            if ex_abs <= self.position_zero_threshold and li_abs <= self.position_zero_threshold:
                self.logger.info("✅ Flatten done. Both positions ~0.")
                return
            self.logger.info(
                f"   Flatten attempt {attempt}/{self.flatten_max_attempts} | "
                f"EdgeX {ex:.4f} Lighter {li:.4f}")
            if ex_abs > self.position_zero_threshold:
                side_ex = "sell" if ex > 0 else "buy"
                oid = await self.order_manager.place_edgex_market_order(side_ex, ex_abs)
                if oid:
                    self.logger.info(f"   EdgeX flatten {side_ex} {ex_abs} orderId={oid}")
            if li_abs > self.position_zero_threshold:
                side_li = "sell" if li > 0 else "buy"
                oid = await self.order_manager.place_lighter_flatten_order(side_li, li_abs)
                if oid:
                    self.logger.info(f"   Lighter flatten {side_li} {li_abs}")
            await asyncio.sleep(self.flatten_sleep_sec)
        self.logger.warning("⚠️ Flatten max attempts reached, exiting.")

    async def _async_cleanup(self):
        """Async cleanup for aiohttp sessions and other async resources."""
        if self._cleanup_done:
            return

        self._cleanup_done = True

        # Disconnect WebSocket first to stop traffic, then close REST client (aiohttp)
        try:
            if self.edgex_ws_manager:
                self.edgex_ws_manager.disconnect_all()
                self.logger.info("🔌 EdgeX WebSocket disconnected")
        except Exception as e:
            self.logger.error(f"Error disconnecting EdgeX WebSocket manager: {e}")

        connector = None
        try:
            if self.edgex_client:
                ac = getattr(self.edgex_client, "async_client", None)
                if ac and getattr(ac, "_session", None) and not getattr(ac._session, "closed", True):
                    connector = getattr(ac._session, "connector", None)
            if self.edgex_client:
                await asyncio.wait_for(
                    self.edgex_client.close(),
                    timeout=10.0
                )
                self.logger.info("🔌 EdgeX client closed")
        except asyncio.TimeoutError:
            self.logger.warning("⚠️ Timeout closing EdgeX client, forcing shutdown")
        except Exception as e:
            self.logger.error(f"Error closing EdgeX client: {e}")

        if connector and not getattr(connector, "closed", True):
            try:
                await connector.close()
            except Exception:
                pass
        await asyncio.sleep(0.5)

    def setup_signal_handlers(self):
        """Setup signal handlers for graceful shutdown."""
        signal.signal(signal.SIGINT, self.shutdown)
        signal.signal(signal.SIGTERM, self.shutdown)

    def initialize_lighter_client(self):
        """Initialize the Lighter client."""
        if self.lighter_client is None:
            api_key_private_key = os.getenv('API_KEY_PRIVATE_KEY')
            if not api_key_private_key:
                raise Exception("API_KEY_PRIVATE_KEY environment variable not set")

            self.lighter_client = SignerClient(
                url=self.lighter_base_url,
                private_key=api_key_private_key,
                account_index=self.account_index,
                api_key_index=self.api_key_index,
            )

            err = self.lighter_client.check_client()
            if err is not None:
                raise Exception(f"CheckClient error: {err}")

            self.logger.info("✅ Lighter client initialized successfully")
        return self.lighter_client

    def initialize_edgex_client(self):
        """Initialize the EdgeX client."""
        if not self.edgex_account_id or not self.edgex_stark_private_key:
            raise ValueError(
                "EDGEX_ACCOUNT_ID and EDGEX_STARK_PRIVATE_KEY must be set in environment variables")

        self.edgex_client = Client(
            base_url=self.edgex_base_url,
            account_id=int(self.edgex_account_id),
            stark_private_key=self.edgex_stark_private_key
        )

        self.edgex_ws_manager = WebSocketManager(
            base_url=self.edgex_ws_url,
            account_id=int(self.edgex_account_id),
            stark_pri_key=self.edgex_stark_private_key
        )

        self.logger.info("✅ EdgeX client initialized successfully")
        return self.edgex_client

    def get_lighter_market_config(self) -> Tuple[int, int, int, Decimal]:
        """Get Lighter market configuration."""
        url = f"{self.lighter_base_url}/api/v1/orderBooks"
        headers = {"accept": "application/json"}

        try:
            response = requests.get(url, headers=headers, timeout=10)
            response.raise_for_status()

            if not response.text.strip():
                raise Exception("Empty response from Lighter API")

            data = response.json()

            if "order_books" not in data:
                raise Exception("Unexpected response format")

            for market in data["order_books"]:
                if market["symbol"] == self.ticker:
                    price_multiplier = pow(10, market["supported_price_decimals"])
                    return (market["market_id"],
                            pow(10, market["supported_size_decimals"]),
                            price_multiplier,
                            Decimal("1") / (Decimal("10") ** market["supported_price_decimals"]))
            raise Exception(f"Ticker {self.ticker} not found")

        except Exception as e:
            self.logger.error(f"⚠️ Error getting market config: {e}")
            raise

    async def get_edgex_contract_info(self) -> Tuple[str, Decimal]:
        """Get EdgeX contract ID and tick size."""
        if not self.edgex_client:
            raise Exception("EdgeX client not initialized")

        response = await self.edgex_client.get_metadata()
        data = response.get('data', {})
        if not data:
            raise ValueError("Failed to get EdgeX metadata")

        contract_list = data.get('contractList', [])
        if not contract_list:
            raise ValueError("Failed to get EdgeX contract list")

        current_contract = None
        for c in contract_list:
            if c.get('contractName') == self.ticker + 'USD':
                current_contract = c
                break

        if not current_contract:
            raise ValueError(f"Failed to get contract ID for ticker {self.ticker}")

        contract_id = current_contract.get('contractId')
        min_quantity = Decimal(current_contract.get('minOrderSize'))
        tick_size = Decimal(current_contract.get('tickSize'))

        if self.order_quantity < min_quantity:
            raise ValueError(
                f"Order quantity is less than min quantity: {self.order_quantity} < {min_quantity}")

        return contract_id, tick_size

    async def trading_loop(self):
        """Main trading loop implementing the strategy."""
        self.logger.info(f"🚀 Starting arbitrage bot for {self.ticker}")

        # Initialize clients
        try:
            self.initialize_lighter_client()
            self.initialize_edgex_client()

            # Get contract info
            self.edgex_contract_id, self.edgex_tick_size = await self.get_edgex_contract_info()
            (self.lighter_market_index, self.base_amount_multiplier,
             self.price_multiplier, self.tick_size) = self.get_lighter_market_config()

            self.logger.info(
                f"Contract info loaded - EdgeX: {self.edgex_contract_id}, "
                f"Lighter: {self.lighter_market_index}")

        except Exception as e:
            self.logger.error(f"❌ Failed to initialize: {e}")
            return

        # Initialize position tracker
        self.position_tracker = PositionTracker(
            self.ticker,
            self.edgex_client,
            self.edgex_contract_id,
            self.lighter_base_url,
            self.account_index,
            self.logger
        )

        # Configure modules
        self.order_manager.set_edgex_config(
            self.edgex_client, self.edgex_contract_id, self.edgex_tick_size)
        self.order_manager.set_lighter_config(
            self.lighter_client, self.lighter_market_index,
            self.base_amount_multiplier, self.price_multiplier, self.tick_size)

        self.ws_manager.set_edgex_ws_manager(self.edgex_ws_manager, self.edgex_contract_id)
        self.ws_manager.set_lighter_config(
            self.lighter_client, self.lighter_market_index, self.account_index)

        # Setup EdgeX websocket
        try:
            await self.ws_manager.setup_edgex_websocket()
            self.logger.info("✅ EdgeX WebSocket connection established")

            # Wait for initial order book data
            self.logger.info("⏳ Waiting for initial EdgeX order book data...")
            timeout = 10
            start_time = time.time()
            while not self.order_book_manager.edgex_order_book_ready and not self.stop_flag:
                if time.time() - start_time > timeout:
                    self.logger.warning(
                        f"⚠️ Timeout waiting for WebSocket order book data after {timeout}s")
                    break
                await asyncio.sleep(0.5)

            if self.order_book_manager.edgex_order_book_ready:
                self.logger.info("✅ WebSocket order book data received")
            else:
                self.logger.warning("⚠️ WebSocket order book not ready, will use REST API fallback")

        except Exception as e:
            self.logger.error(f"❌ Failed to setup EdgeX websocket: {e}")
            return

        # Setup Lighter websocket
        try:
            self.ws_manager.start_lighter_websocket()
            self.logger.info("✅ Lighter WebSocket task started")

            # Wait for initial Lighter order book data
            self.logger.info("⏳ Waiting for initial Lighter order book data...")
            timeout = 10
            start_time = time.time()
            while (not self.order_book_manager.lighter_order_book_ready and
                   not self.stop_flag):
                if time.time() - start_time > timeout:
                    self.logger.warning(
                        f"⚠️ Timeout waiting for Lighter WebSocket order book data after {timeout}s")
                    break
                await asyncio.sleep(0.5)

            if self.order_book_manager.lighter_order_book_ready:
                self.logger.info("✅ Lighter WebSocket order book data received")
            else:
                self.logger.warning("⚠️ Lighter WebSocket order book not ready")

        except Exception as e:
            self.logger.error(f"❌ Failed to setup Lighter websocket: {e}")
            return

        await asyncio.sleep(5)

        # Get initial positions
        self.position_tracker.edgex_position = await self.position_tracker.get_edgex_position()
        self.position_tracker.lighter_position = await self.position_tracker.get_lighter_position()

        msg = f"【edgeX Maker套利】【{ACCOUNT_LABEL}】套利程序已启动 | {time.strftime('%Y-%m-%d %H:%M:%S')}"
        if send_telegram(msg, self.logger):
            self.logger.info("📤 Telegram: 套利程序已启动")
        else:
            self.logger.warning("Telegram 启动通知未发送，请检查 .env 中 TELEGRAM_BOT_TOKEN、TELEGRAM_GROUP_ID")

        # Main trading loop: 1s sampling, collect 100 then trade on avg+10
        cycle_interval = 1.0
        balance_check_interval = 10
        last_balance_check = 0.0
        position_balance_interval = 60
        last_position_balance_check = 0.0

        while not self.stop_flag:
            cycle_start = time.time()
            try:
                ex_best_bid, ex_best_ask = await asyncio.wait_for(
                    self.order_manager.fetch_edgex_bbo_prices(),
                    timeout=5.0
                )
            except asyncio.TimeoutError:
                self.logger.warning("⚠️ Timeout fetching EdgeX BBO prices")
                await asyncio.sleep(cycle_interval)
                continue
            except Exception as e:
                self.logger.error(f"⚠️ Error fetching EdgeX BBO prices: {e}")
                await asyncio.sleep(cycle_interval)
                continue

            lighter_bid, lighter_ask = self.order_book_manager.get_lighter_bbo()
            if not all([lighter_bid, lighter_ask, ex_best_bid, ex_best_ask]):
                await asyncio.sleep(cycle_interval)
                continue

            diff_long = float(lighter_bid - ex_best_ask)
            diff_short = float(ex_best_bid - lighter_ask)
            self.history_long.append(diff_long)
            self.history_short.append(diff_short)

            n = len(self.history_long)
            if n < self.min_samples:
                if n % 20 == 0 or n == 1:
                    self.logger.info(f"📊 Collecting… {n}/{self.min_samples}")
                await asyncio.sleep(max(0, cycle_interval - (time.time() - cycle_start)))
                continue

            avg_long = sum(self.history_long) / len(self.history_long)
            avg_short = sum(self.history_short) / len(self.history_short)
            if n == self.min_samples:
                self.logger.info(
                    f"📊 Ready. avg(long)={avg_long:.2f} avg(short)={avg_short:.2f} "
                    f"thresholds avg+{self.threshold_offset}"
                )
                self._next_telegram_ts = _next_telegram_slot_ts()
            th_long = avg_long + self.threshold_offset
            th_short = avg_short + self.threshold_offset

            long_ex = diff_long > th_long
            short_ex = diff_short > th_short

            if time.time() >= self._next_telegram_ts:
                try:
                    eb = await self.position_tracker.get_edgex_balance()
                    lb = await self.position_tracker.get_lighter_balance()
                    ex_pos = self.position_tracker.get_current_edgex_position()
                    li_pos = self.position_tracker.get_current_lighter_position()
                    eb_s = f"{eb:.2f}" if eb is not None else "—"
                    lb_s = f"{lb:.2f}" if lb is not None else "—"
                    txt = (
                        f"【edgeX Maker套利】【{ACCOUNT_LABEL}】整点/半点\n"
                        f"EdgeX 可用 {eb_s} U 仓位 {ex_pos:.4f}\n"
                        f"Lighter 可用 {lb_s} U 仓位 {li_pos:.4f}\n"
                        f"累计成交 {self.total_btc_traded} BTC 累计盈亏 {self.total_pnl:.2f} U\n"
                        f"{time.strftime('%Y-%m-%d %H:%M:%S')}"
                    )
                    if send_telegram(txt, self.logger):
                        self.logger.info("📤 Telegram: 整点/半点已发送")
                except Exception as e:
                    self.logger.warning("⚠️ Telegram 整点/半点失败: %s", e)
                self._next_telegram_ts = _next_telegram_slot_ts()

            self.data_logger.log_bbo_to_csv(
                maker_bid=ex_best_bid,
                maker_ask=ex_best_ask,
                lighter_bid=lighter_bid,
                lighter_ask=lighter_ask,
                long_maker=long_ex,
                short_maker=short_ex,
                long_maker_threshold=Decimal(str(th_long)),
                short_maker_threshold=Decimal(str(th_short)),
            )

            if time.time() - last_balance_check >= balance_check_interval:
                last_balance_check = time.time()
                try:
                    eb = await self.position_tracker.get_edgex_balance()
                    lb = await self.position_tracker.get_lighter_balance()
                    if eb is not None and lb is not None and (eb < self.min_balance_usdt or lb < self.min_balance_usdt):
                        self.logger.warning(
                            f"⚠️ Low balance: EdgeX {eb:.2f} U, Lighter {lb:.2f} U "
                            f"(min {self.min_balance_usdt} U). Normal exit.")
                        self._exit_reason = "low_balance"
                        self.stop_flag = True
                        break
                except Exception as e:
                    self.logger.warning(f"⚠️ Balance check failed: {e}")

            if self.stop_flag:
                break

            if self.position_tracker.get_current_edgex_position() < self.max_position and long_ex:
                self._current_th_long = th_long
                self._current_th_short = th_short
                self._log_trigger_bbo("long", ex_best_bid, ex_best_ask, lighter_bid, lighter_ask, diff_long, avg_long)
                await self._execute_long_trade()
                n = await self.order_manager.cancel_all_edgex_open_orders()
                if n > 0:
                    self.logger.info("交易机会结束，已取消 %s 个 EdgeX 未成交挂单", n)
            elif self.position_tracker.get_current_edgex_position() > -1 * self.max_position and short_ex:
                self._current_th_long = th_long
                self._current_th_short = th_short
                self._log_trigger_bbo("short", ex_best_bid, ex_best_ask, lighter_bid, lighter_ask, diff_short, avg_short)
                await self._execute_short_trade()
                n = await self.order_manager.cancel_all_edgex_open_orders()
                if n > 0:
                    self.logger.info("交易机会结束，已取消 %s 个 EdgeX 未成交挂单", n)

            if self.stop_flag:
                break

            if time.time() - last_position_balance_check >= position_balance_interval:
                last_position_balance_check = time.time()
                try:
                    self.position_tracker.edgex_position = await asyncio.wait_for(
                        self.position_tracker.get_edgex_position(), timeout=3.0
                    )
                    self.position_tracker.lighter_position = await asyncio.wait_for(
                        self.position_tracker.get_lighter_position(), timeout=3.0
                    )
                    net = self.position_tracker.get_net_position()
                    if abs(net) > self.position_zero_threshold:
                        self.logger.info("每分钟仓位检查：净仓 %s 不平衡，Lighter 市价平衡", net)
                        await self._balance_position_with_lighter()
                except Exception as e:
                    self.logger.warning("⚠️ 每分钟仓位检查失败: %s", e)

            elapsed = time.time() - cycle_start
            await asyncio.sleep(max(0, cycle_interval - elapsed))

    def _log_trigger_bbo(self, side: str, ex_bid, ex_ask, li_bid, li_ask, diff: float, avg: float):
        """Log BBO and average advantage when seizing an order opportunity."""
        self.logger.info(
            "📌 下单机会(%s) | EdgeX 买一 %s 卖一 %s | Lighter 买一 %s 卖一 %s | 瞬时优势 %.2f 平均优势 %.2f",
            side,
            ex_bid,
            ex_ask,
            li_bid,
            li_ask,
            diff,
            avg,
        )

    async def _execute_long_trade(self):
        """Execute a long trade (buy on EdgeX, sell on Lighter)."""
        if self.stop_flag:
            return

        # Update positions
        try:
            self.position_tracker.edgex_position = await asyncio.wait_for(
                self.position_tracker.get_edgex_position(),
                timeout=3.0
            )
            if self.stop_flag:
                return
            self.position_tracker.lighter_position = await asyncio.wait_for(
                self.position_tracker.get_lighter_position(),
                timeout=3.0
            )
        except asyncio.TimeoutError:
            if self.stop_flag:
                return
            self.logger.warning("⚠️ Timeout getting positions")
            return
        except Exception as e:
            if self.stop_flag:
                return
            self.logger.error(f"⚠️ Error getting positions: {e}")
            return

        if self.stop_flag:
            return

        self.logger.info(
            f"EdgeX position: {self.position_tracker.edgex_position} | "
            f"Lighter position: {self.position_tracker.lighter_position}")

        if abs(self.position_tracker.get_net_position()) > self.order_quantity * 2:
            self.logger.error(
                f"❌ Position diff is too large: {self.position_tracker.get_net_position()}")
            ex_p = self.position_tracker.edgex_position
            li_p = self.position_tracker.lighter_position
            imb = (
                f"【edgeX Maker套利】【{ACCOUNT_LABEL}】仓位不平衡，请检查仓位\n"
                f"EdgeX {ex_p:.4f} Lighter {li_p:.4f} 净 {ex_p + li_p:.4f}\n"
                f"{time.strftime('%Y-%m-%d %H:%M:%S')}"
            )
            send_telegram(imb, self.logger)
            self._exit_reason = "position_imbalance"
            self.stop_flag = True
            return

        self.order_manager.order_execution_complete = False
        self.order_manager.waiting_for_lighter_fill = False

        try:
            side = 'buy'
            order_filled = await self.order_manager.place_edgex_post_only_order(
                side, self.order_quantity, self.stop_flag)
            if not order_filled or self.stop_flag:
                return
        except Exception as e:
            if self.stop_flag:
                return
            self.logger.error(f"⚠️ Error in trading loop: {e}")
            self.logger.error(f"⚠️ Full traceback: {traceback.format_exc()}")
            self._exit_reason = "exception"
            self.stop_flag = True
            return

        start_time = time.time()
        while not self.order_manager.order_execution_complete and not self.stop_flag:
            if self.order_manager.waiting_for_lighter_fill:
                await self.order_manager.place_lighter_market_order(
                    self.order_manager.current_lighter_side,
                    self.order_manager.current_lighter_quantity,
                    self.order_manager.current_lighter_price,
                    self.stop_flag
                )
                break

            await asyncio.sleep(0.01)
            if time.time() - start_time > 180:
                self.logger.error("❌ Timeout waiting for trade completion")
                break

    async def _execute_short_trade(self):
        """Execute a short trade (sell on EdgeX, buy on Lighter)."""
        if self.stop_flag:
            return

        # Update positions
        try:
            self.position_tracker.edgex_position = await asyncio.wait_for(
                self.position_tracker.get_edgex_position(),
                timeout=3.0
            )
            if self.stop_flag:
                return
            self.position_tracker.lighter_position = await asyncio.wait_for(
                self.position_tracker.get_lighter_position(),
                timeout=3.0
            )
        except asyncio.TimeoutError:
            if self.stop_flag:
                return
            self.logger.warning("⚠️ Timeout getting positions")
            return
        except Exception as e:
            if self.stop_flag:
                return
            self.logger.error(f"⚠️ Error getting positions: {e}")
            return

        if self.stop_flag:
            return

        self.logger.info(
            f"EdgeX position: {self.position_tracker.edgex_position} | "
            f"Lighter position: {self.position_tracker.lighter_position}")

        if abs(self.position_tracker.get_net_position()) > self.order_quantity * 2:
            self.logger.error(
                f"❌ Position diff is too large: {self.position_tracker.get_net_position()}")
            ex_p = self.position_tracker.edgex_position
            li_p = self.position_tracker.lighter_position
            imb = (
                f"【edgeX Maker套利】【{ACCOUNT_LABEL}】仓位不平衡，请检查仓位\n"
                f"EdgeX {ex_p:.4f} Lighter {li_p:.4f} 净 {ex_p + li_p:.4f}\n"
                f"{time.strftime('%Y-%m-%d %H:%M:%S')}"
            )
            send_telegram(imb, self.logger)
            self._exit_reason = "position_imbalance"
            self.stop_flag = True
            return

        self.order_manager.order_execution_complete = False
        self.order_manager.waiting_for_lighter_fill = False

        try:
            side = 'sell'
            order_filled = await self.order_manager.place_edgex_post_only_order(
                side, self.order_quantity, self.stop_flag)
            if not order_filled or self.stop_flag:
                return
        except Exception as e:
            if self.stop_flag:
                return
            self.logger.error(f"⚠️ Error in trading loop: {e}")
            self.logger.error(f"⚠️ Full traceback: {traceback.format_exc()}")
            self._exit_reason = "exception"
            self.stop_flag = True
            return

        start_time = time.time()
        while not self.order_manager.order_execution_complete and not self.stop_flag:
            if self.order_manager.waiting_for_lighter_fill:
                await self.order_manager.place_lighter_market_order(
                    self.order_manager.current_lighter_side,
                    self.order_manager.current_lighter_quantity,
                    self.order_manager.current_lighter_price,
                    self.stop_flag
                )
                break

            await asyncio.sleep(0.01)
            if time.time() - start_time > 180:
                self.logger.error("❌ Timeout waiting for trade completion")
                break

    async def run(self):
        """Run the arbitrage bot."""
        self.setup_signal_handlers()

        try:
            await self.trading_loop()
        except KeyboardInterrupt:
            self.logger.info("\n🛑 Received interrupt signal...")
            if self._exit_reason is None:
                self._exit_reason = "user"
        except asyncio.CancelledError:
            self.logger.info("\n🛑 Task cancelled...")
            if self._exit_reason is None:
                self._exit_reason = "user"
        except Exception as e:
            self.logger.error(f"Trading loop exception: {e}")
            self.logger.error(traceback.format_exc())
            if self._exit_reason is None:
                self._exit_reason = "exception"
        finally:
            self.logger.info("🔄 Cleaning up...")
            self.logger.info(
                "📊 本周期累计成交 %s BTC | 累计盈亏 %s USDT",
                self.total_btc_traded,
                self.total_pnl.quantize(Decimal("0.01")),
            )
            reason = getattr(self, "_exit_reason", None)
            if reason == "low_balance":
                suffix = "（可用余额不足）"
            elif reason == "user":
                suffix = "（人工干预）"
            elif reason == "position_imbalance":
                suffix = "（仓位异常）"
            elif reason == "exception":
                suffix = "（异常退出）"
            else:
                suffix = ""
            close_msg = (
                f"【edgeX Maker套利】【{ACCOUNT_LABEL}】程序已关闭{suffix}\n"
                f"累计成交 {self.total_btc_traded} BTC 累计盈亏 {self.total_pnl:.2f} U | "
                f"{time.strftime('%Y-%m-%d %H:%M:%S')}"
            )
            if send_telegram(close_msg, self.logger):
                self.logger.info("📤 Telegram: 程序已关闭已发送")
            try:
                await self._shutdown_flatten_positions()
            except Exception as e:
                self.logger.error(f"Error during flatten: {e}")
            self.shutdown()
            try:
                await asyncio.wait_for(self._async_cleanup(), timeout=15.0)
            except asyncio.TimeoutError:
                self.logger.warning("⚠️ Cleanup timeout, forcing exit")
            except Exception as e:
                self.logger.error(f"Error during cleanup: {e}")
            await asyncio.sleep(0.25)
