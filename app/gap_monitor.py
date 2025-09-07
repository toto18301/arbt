import asyncio
import csv
import json
import os
import time
import websockets

# =======================
# TUNABLE SETTINGS
# =======================
PAIR = "BTC/USDT"

# Taker fees (basis points). 10 bps = 0.10%
BINANCE_TAKER_BPS = 10
KRAKEN_TAKER_BPS = 26

# Buffers (more conservative -> fewer signals, more realistic)
SLIPPAGE_BUFFER_BPS = 5    # 0.05%
SAFETY_BUFFER_BPS = 5      # 0.05%

# Opportunity filters
MIN_NET_BPS = 10           # 0.10% net after all costs
PROFIT_FLOOR_USD = 0.05    # only log/print if expected $ >= this
TRADE_SIZE_USD = 15        # simple fixed demo size

# Console cadence
STATUS_EVERY_SEC = 5
PRINT_EVERY_SEC = 2        # print at most once every 2 seconds

# Endpoints (top-of-book streams)
BINANCE_WS = "wss://stream.binance.com:9443/ws/btcusdt@bookTicker"
KRAKEN_WS = "wss://ws.kraken.com"

# Log file
LOG_PATH = os.path.join(os.path.dirname(__file__), "..", "data", "logs", "trades.csv")
# =======================


def pct_to_bps(pct: float) -> float:
    return pct * 100.0


def now_ms() -> int:
    return int(time.time() * 1000)


def ensure_log_header(path: str):
    os.makedirs(os.path.dirname(os.path.abspath(path)), exist_ok=True)
    if not os.path.exists(path) or os.path.getsize(path) == 0:
        with open(path, "w", newline="", encoding="utf-8") as f:
            w = csv.writer(f)
            w.writerow([
                "ts_ms", "pair", "direction", "binance_px", "kraken_px",
                "gross_pct", "net_bps", "net_pct", "size_usd", "expected_pnl_usd"
            ])


class PriceState:
    def __init__(self):
        # Binance top-of-book
        self.b_bid = None
        self.b_bid_sz = None
        self.b_ask = None
        self.b_ask_sz = None

        # Kraken top-of-book
        self.k_bid = None
        self.k_bid_sz = None
        self.k_ask = None
        self.k_ask_sz = None

        self._last_status = 0
        self._last_print = 0
        ensure_log_header(LOG_PATH)

    def ready(self):
        # Ready when both sides have both bid and ask
        return (
            self.b_bid is not None and self.b_ask is not None and
            self.k_bid is not None and self.k_ask is not None
        )

    def costs_bps(self, direction: str) -> int:
        # direction: "B2K" (buy Binance, sell Kraken) or "K2B"
        if direction == "B2K":
            return BINANCE_TAKER_BPS + KRAKEN_TAKER_BPS + SLIPPAGE_BUFFER_BPS + SAFETY_BUFFER_BPS
        else:
            return KRAKEN_TAKER_BPS + BINANCE_TAKER_BPS + SLIPPAGE_BUFFER_BPS + SAFETY_BUFFER_BPS

    def compute(self):
        """Return dict with gross%, net bps, best direction, and used prices.

        Uses top-of-book: buy on ask, sell on bid. Percent is relative to the
        buy-side price for realistic ROI.
        """
        if not self.ready() or self.b_ask <= 0 or self.b_bid <= 0 or self.k_ask <= 0 or self.k_bid <= 0:
            return None

        # Direction: B2K = Buy Binance (ask), Sell Kraken (bid)
        buy_b2k = self.b_ask
        sell_b2k = self.k_bid
        gross_b2k_pct = (sell_b2k - buy_b2k) / buy_b2k * 100.0

        # Direction: K2B = Buy Kraken (ask), Sell Binance (bid)
        buy_k2b = self.k_ask
        sell_k2b = self.b_bid
        gross_k2b_pct = (sell_k2b - buy_k2b) / buy_k2b * 100.0

        net_b2k_bps = pct_to_bps(gross_b2k_pct) - self.costs_bps("B2K")
        net_k2b_bps = pct_to_bps(gross_k2b_pct) - self.costs_bps("K2B")

        if net_b2k_bps >= net_k2b_bps:
            direction = "B2K"
            net_bps = net_b2k_bps
            gross_pct = gross_b2k_pct
            buy_px = buy_b2k
            sell_px = sell_b2k
        else:
            direction = "K2B"
            net_bps = net_k2b_bps
            gross_pct = gross_k2b_pct
            buy_px = buy_k2b
            sell_px = sell_k2b

        return {
            "direction": direction,
            "binance": (self.b_bid + self.b_ask) / 2.0 if self.b_bid and self.b_ask else None,
            "kraken": (self.k_bid + self.k_ask) / 2.0 if self.k_bid and self.k_ask else None,
            "gross_pct": gross_pct,
            "net_bps": net_bps,
            "net_pct": net_bps / 100.0,
            "buy_px": buy_px,
            "sell_px": sell_px,
        }

    def can_fill(self, direction: str, size_usd: float) -> bool:
        """Check if top-of-book sizes can fill the requested USD notional."""
        if direction == "B2K":
            if not (self.b_ask and self.b_ask_sz and self.k_bid and self.k_bid_sz):
                return False
            qty = size_usd / self.b_ask
            return self.b_ask_sz >= qty and self.k_bid_sz >= qty
        else:  # K2B
            if not (self.k_ask and self.k_ask_sz and self.b_bid and self.b_bid_sz):
                return False
            qty = size_usd / self.k_ask
            return self.k_ask_sz >= qty and self.b_bid_sz >= qty

    def maybe_status(self):
        now = time.time()
        if now - self._last_status >= STATUS_EVERY_SEC:
            self._last_status = now
            b_str = (
                f"bid {self.b_bid:,.2f}({self.b_bid_sz:.6f}) / ask {self.b_ask:,.2f}({self.b_ask_sz:.6f})"
                if self.b_bid and self.b_ask else "n/a"
            )
            k_str = (
                f"bid {self.k_bid:,.2f}({self.k_bid_sz:.6f}) / ask {self.k_ask:,.2f}({self.k_ask_sz:.6f})"
                if self.k_bid and self.k_ask else "n/a"
            )
            print(f"[status] {PAIR}  Binance: {b_str} | Kraken: {k_str}", flush=True)

    def log_opportunity(self, s: dict, expected_profit: float):
        with open(LOG_PATH, "a", newline="", encoding="utf-8") as f:
            w = csv.writer(f)
            w.writerow([
                now_ms(), PAIR, s["direction"], f"{s['binance']:.8f}", f"{s['kraken']:.8f}",
                f"{s['gross_pct']:.6f}", f"{s['net_bps']:.2f}", f"{s['net_pct']:.6f}",
                f"{TRADE_SIZE_USD:.2f}", f"{expected_profit:.4f}"
            ])

    def maybe_print_opportunity(self, s: dict, expected_profit: float):
        # throttle console prints to once every PRINT_EVERY_SEC seconds
        now = time.time()
        if now - self._last_print < PRINT_EVERY_SEC:
            return
        self._last_print = now

        if s["direction"] == "B2K":
            dir_text = "BUY Binance(ask) / SELL Kraken(bid)"
        else:
            dir_text = "BUY Kraken(ask)  / SELL Binance(bid)"

        print(
            f"WOULD TRADE  [{PAIR}]  {dir_text}  |  "
            f"net: {s['net_bps']:+.1f} bps  (gross {s['gross_pct']:+.3f}%)  |  "
            f"size: ${TRADE_SIZE_USD:.2f}  ->  expected PnL: ${expected_profit:.2f}  |  "
            f"B bid/ask: {self.b_bid:,.2f}/{self.b_ask:,.2f}  K bid/ask: {self.k_bid:,.2f}/{self.k_ask:,.2f}",
            flush=True
        )


async def binance_task(state: PriceState):
    """Consume Binance bookTicker for BTCUSDT: best bid/ask and sizes."""
    while True:
        try:
            print("[connect] Binance (bookTicker)", flush=True)
            async with websockets.connect(BINANCE_WS, ping_interval=15, ping_timeout=20) as ws:
                print(".. Connected to Binance", flush=True)
                async for raw in ws:
                    data = json.loads(raw)
                    # Expected fields: b(best bid px), B(best bid qty), a(best ask px), A(best ask qty)
                    try:
                        b = float(data.get("b"))
                        Bsz = float(data.get("B"))
                        a = float(data.get("a"))
                        Asz = float(data.get("A"))
                        state.b_bid = b
                        state.b_bid_sz = Bsz
                        state.b_ask = a
                        state.b_ask_sz = Asz
                        state.maybe_status()
                    except Exception:
                        pass
        except Exception as e:
            print(f"[Binance] reconnecting after error: {e}", flush=True)
            await asyncio.sleep(1.0)


async def kraken_task(state: PriceState):
    """Use Kraken ticker channel for top-of-book bid/ask and sizes."""
    sub_msg = {
        "event": "subscribe",
        "pair": ["XBT/USDT"],
        "subscription": {"name": "ticker"}
    }
    while True:
        try:
            print("[connect] Kraken (ticker)", flush=True)
            async with websockets.connect(KRAKEN_WS, ping_interval=15, ping_timeout=20) as ws:
                print(".. Connected to Kraken (subscribing)", flush=True)
                await ws.send(json.dumps(sub_msg))
                async for raw in ws:
                    data = json.loads(raw)

                    if isinstance(data, dict):
                        if data.get("event") == "subscriptionStatus":
                            print(f"[Kraken] status: {data.get('status')} | pair={data.get('pair')}", flush=True)
                        continue

                    # Ticker message: [chanId, { a:[ask, wlv, lv], b:[bid, wlv, lv], ... }, "ticker", "XBT/USDT"]
                    if (
                        isinstance(data, list) and len(data) >= 4 and
                        data[2] == "ticker" and data[3] == "XBT/USDT" and isinstance(data[1], dict)
                    ):
                        book = data[1]
                        try:
                            a = float(book["a"][0])
                            a_sz = float(book["a"][2]) if len(book["a"]) > 2 else None
                            b = float(book["b"][0])
                            b_sz = float(book["b"][2]) if len(book["b"]) > 2 else None
                            state.k_ask = a
                            state.k_ask_sz = a_sz
                            state.k_bid = b
                            state.k_bid_sz = b_sz
                            state.maybe_status()
                        except Exception:
                            pass
        except Exception as e:
            print(f"[Kraken] reconnecting after error: {e}", flush=True)
            await asyncio.sleep(1.0)


async def opportunity_watcher(state: PriceState):
    """Evaluate ~4x/second; log EVERY positive; print at most once every PRINT_EVERY_SEC."""
    while True:
        await asyncio.sleep(0.25)
        if not state.ready():
            continue
        s = state.compute()
        if not s:
            continue

        expected_profit = TRADE_SIZE_USD * (s["net_pct"] / 100.0)
        if (
            s["net_bps"] >= MIN_NET_BPS and
            expected_profit >= PROFIT_FLOOR_USD and
            state.can_fill(s["direction"], TRADE_SIZE_USD)
        ):
            state.log_opportunity(s, expected_profit)
            state.maybe_print_opportunity(s, expected_profit)


async def main():
    print("Starting gap monitor (Binance vs Kraken) with depth checks", flush=True)
    state = PriceState()
    await asyncio.gather(
        binance_task(state),
        kraken_task(state),
        opportunity_watcher(state),
    )


if __name__ == "__main__":
    asyncio.run(main())

