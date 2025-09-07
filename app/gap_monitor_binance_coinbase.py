import asyncio
import csv
import json
import os
import time
import websockets

# =======================
# TUNABLE SETTINGS
# =======================
PAIR = "BTC/USDT"          # We monitor BTC vs a USDT (or USD) quote

# Coinbase product to subscribe.
# Try "BTC-USDT" first; if it doesn't stream for you, switch to "BTC-USD".
COINBASE_PRODUCT = "BTC-USD"

# If comparing Binance(USDT) with Coinbase(USD), map USD->USDT with this factor.
# Keep at 1.0 for neutral, or use ~0.9995 for an extra safety margin.
USD_TO_USDT = 1.0

# Taker fees (basis points). 10 bps = 0.10%
BINANCE_TAKER_BPS = 10
COINBASE_TAKER_BPS = 60  # conservative starter; adjust per your tier

# Buffers (more conservative -> fewer signals, more realistic)
SLIPPAGE_BUFFER_BPS = 5
SAFETY_BUFFER_BPS = 5

# Opportunity filters
MIN_NET_BPS = 10           # 0.10% net after all costs
PROFIT_FLOOR_USD = 0.05    # only log/print if expected $ >= this
TRADE_SIZE_USD = 15        # simple fixed demo size

# Console cadence
STATUS_EVERY_SEC = 5
PRINT_EVERY_SEC = 2        # print at most once every 2 seconds

# Endpoints
BINANCE_WS = "wss://stream.binance.com:9443/ws/btcusdt@bookTicker"
COINBASE_WS = "wss://advanced-trade-ws.coinbase.com"

# Log file
LOG_PATH = os.path.join(os.path.dirname(__file__), "..", "data", "logs", "trades_binance_coinbase.csv")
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
                "ts_ms","pair","direction","binance_px","coinbase_px",
                "gross_pct","net_bps","net_pct","size_usd","expected_pnl_usd","cb_product"
            ])


class PriceState:
    def __init__(self):
        # Binance top-of-book
        self.b_bid = None
        self.b_bid_sz = None
        self.b_ask = None
        self.b_ask_sz = None

        # Coinbase top-of-book
        self.c_bid = None
        self.c_bid_sz = None
        self.c_ask = None
        self.c_ask_sz = None

        self.cb_product = COINBASE_PRODUCT
        self._last_status = 0
        self._last_print = 0
        ensure_log_header(LOG_PATH)

    def ready(self):
        return (
            self.b_bid is not None and self.b_ask is not None and
            self.c_bid is not None and self.c_ask is not None
        )

    def costs_bps(self, direction: str) -> int:
        # direction: "B2C" (buy Binance, sell Coinbase) or "C2B"
        if direction == "B2C":
            return BINANCE_TAKER_BPS + COINBASE_TAKER_BPS + SLIPPAGE_BUFFER_BPS + SAFETY_BUFFER_BPS
        else:
            return COINBASE_TAKER_BPS + BINANCE_TAKER_BPS + SLIPPAGE_BUFFER_BPS + SAFETY_BUFFER_BPS

    def _c_px_adj(self, px: float) -> float:
        # If Coinbase is USD-quoted, map USD->USDT with the factor
        if self.cb_product.endswith("-USD"):
            return px * USD_TO_USDT
        return px

    def compute(self):
        """Return dict with gross%, net bps, and best direction using top-of-book."""
        if not self.ready() or self.b_ask <= 0 or self.b_bid <= 0 or self.c_ask <= 0 or self.c_bid <= 0:
            return None

        # B2C: Buy Binance(ask, USDT), Sell Coinbase(bid, USD or USDT -> adjusted)
        buy_b2c = self.b_ask
        sell_b2c = self._c_px_adj(self.c_bid)
        gross_b2c_pct = (sell_b2c - buy_b2c) / buy_b2c * 100.0

        # C2B: Buy Coinbase(ask), Sell Binance(bid)
        buy_c2b = self._c_px_adj(self.c_ask)
        sell_c2b = self.b_bid
        gross_c2b_pct = (sell_c2b - buy_c2b) / buy_c2b * 100.0

        net_b2c_bps = pct_to_bps(gross_b2c_pct) - self.costs_bps("B2C")
        net_c2b_bps = pct_to_bps(gross_c2b_pct) - self.costs_bps("C2B")

        if net_b2c_bps >= net_c2b_bps:
            direction = "B2C"
            net_bps = net_b2c_bps
            gross_pct = gross_b2c_pct
        else:
            direction = "C2B"
            net_bps = net_c2b_bps
            gross_pct = gross_c2b_pct

        return {
            "direction": direction,
            "binance": (self.b_bid + self.b_ask) / 2.0 if self.b_bid and self.b_ask else None,
            "coinbase": (self._c_px_adj(self.c_bid) + self._c_px_adj(self.c_ask)) / 2.0 if self.c_bid and self.c_ask else None,
            "gross_pct": gross_pct,
            "net_bps": net_bps,
            "net_pct": net_bps / 100.0,
            "cb_product": self.cb_product,
        }

    def can_fill(self, direction: str, size_usd: float) -> bool:
        """Check if top-of-book sizes can fill the requested USD notional.

        If sizes are missing from a venue (e.g., Coinbase ticker may omit sizes),
        we do not block the opportunity and return True (best-effort estimate).
        """
        if direction == "B2C":
            if not (self.b_ask and self.c_bid):
                return False
            qty = size_usd / self.b_ask
            if self.b_ask_sz is not None and self.c_bid_sz is not None:
                return self.b_ask_sz >= qty and self.c_bid_sz >= qty
            return True
        else:  # C2B
            if not (self.c_ask and self.b_bid):
                return False
            qty = size_usd / self._c_px_adj(self.c_ask)
            if self.c_ask_sz is not None and self.b_bid_sz is not None:
                return self.c_ask_sz >= qty and self.b_bid_sz >= qty
            return True

    def maybe_status(self):
        now = time.time()
        if now - self._last_status >= STATUS_EVERY_SEC:
            self._last_status = now
            b_str = (
                f"bid {self.b_bid:,.2f}({self.b_bid_sz:.6f}) / ask {self.b_ask:,.2f}({self.b_ask_sz:.6f})"
                if self.b_bid and self.b_ask else "n/a"
            )
            c_str = (
                f"bid {self.c_bid:,.2f}({self.c_bid_sz:.6f}) / ask {self.c_ask:,.2f}({self.c_ask_sz:.6f})"
                if self.c_bid and self.c_ask else "n/a"
            )
            print(f"[status] {PAIR}  Binance: {b_str} | Coinbase({self.cb_product}): {c_str}", flush=True)

    def log_opportunity(self, s: dict, expected_profit: float):
        with open(LOG_PATH, "a", newline="", encoding="utf-8") as f:
            w = csv.writer(f)
            w.writerow([
                now_ms(), PAIR, s["direction"], f"{s['binance']:.8f}", f"{s['coinbase']:.8f}",
                f"{s['gross_pct']:.6f}", f"{s['net_bps']:.2f}", f"{s['net_pct']:.6f}",
                f"{TRADE_SIZE_USD:.2f}", f"{expected_profit:.4f}", s["cb_product"]
            ])

    def maybe_print_eval(self, s: dict, expected_profit: float):
        """Print evaluation every PRINT_EVERY_SEC, with net after all factors.

        If positive and passes filters, prefix with 'WOULD TRADE'.
        """
        now = time.time()
        if now - self._last_print < PRINT_EVERY_SEC:
            return
        self._last_print = now

        if s["direction"] == "B2C":
            dir_text = "BUY Binance(ask) / SELL Coinbase(bid)"
        else:
            dir_text = "BUY Coinbase(ask) / SELL Binance(bid)"

        would = (
            s["net_bps"] >= MIN_NET_BPS and
            expected_profit >= PROFIT_FLOOR_USD and
            self.can_fill(s["direction"], TRADE_SIZE_USD)
        )
        prefix = "WOULD TRADE | " if would else ""

        print(
            f"{prefix}[{PAIR}]  {dir_text}  |  "
            f"net: {s['net_bps']:+.1f} bps ({s['net_pct']:+.3f}%)  |  "
            f"size: ${TRADE_SIZE_USD:.2f} -> exp PnL: ${expected_profit:.2f}  |  "
            f"B bid/ask: {self.b_bid:,.2f}/{self.b_ask:,.2f}  C bid/ask: {self.c_bid:,.2f}/{self.c_ask:,.2f} ({self.cb_product})",
            flush=True
        )


async def binance_task(state: PriceState):
    while True:
        try:
            print("[connect] Binance (bookTicker)", flush=True)
            async with websockets.connect(BINANCE_WS, ping_interval=15, ping_timeout=20) as ws:
                print(".. Connected to Binance", flush=True)
                async for raw in ws:
                    data = json.loads(raw)
                    try:
                        state.b_bid = float(data.get("b"))
                        state.b_bid_sz = float(data.get("B"))
                        state.b_ask = float(data.get("a"))
                        state.b_ask_sz = float(data.get("A"))
                        state.maybe_status()
                    except Exception:
                        pass
        except Exception as e:
            print(f"[Binance] reconnecting after error: {e}", flush=True)
            await asyncio.sleep(1.0)


async def coinbase_task(state: PriceState):
    """Coinbase Advanced Trade WS using ticker (best bid/ask), lighter than level2."""
    # Prefer BTC-USD first; BTC-USDT may not be supported in some regions
    prefer = ["BTC-USD", "BTC-USDT"]
    idx = 0

    while True:
        product = prefer[idx]
        # Subscribe to ticker (best bid/ask, possibly sizes) and market_trades (optional liveness)
        sub_ticker = {"type": "subscribe", "channel": "ticker", "product_ids": [product]}
        sub_trades = {"type": "subscribe", "channel": "market_trades", "product_ids": [product]}
        try:
            print(f"[connect] Coinbase (ticker + market_trades {product})", flush=True)
            async with websockets.connect(
                COINBASE_WS,
                ping_interval=15,
                ping_timeout=20,
                max_size=2 * 1024 * 1024,
            ) as ws:
                print(f".. Connected to Coinbase ({product})", flush=True)
                await ws.send(json.dumps(sub_ticker))
                await ws.send(json.dumps(sub_trades))
                state.cb_product = product

                fallback_after = 10.0  # switch product if silent >10s
                last_any = time.time()

                while True:
                    try:
                        raw = await asyncio.wait_for(ws.recv(), timeout=fallback_after)
                    except asyncio.TimeoutError:
                        print(f"[Coinbase] no data for {product} >{fallback_after}s, switching...", flush=True)
                        idx = min(idx + 1, len(prefer) - 1)
                        break

                    last_any = time.time()
                    data = json.loads(raw)

                    # ticker handling (best bid/ask, optional sizes)
                    if isinstance(data, dict) and data.get("channel") == "ticker":
                        for ev in data.get("events", []):
                            for t in ev.get("tickers", []):
                                pid = t.get("product_id", product)
                                if pid != product:
                                    continue
                                try:
                                    # best_* fields are strings per docs
                                    bb = t.get("best_bid")
                                    ba = t.get("best_ask")
                                    bbs = t.get("best_bid_size")
                                    bas = t.get("best_ask_size")
                                    if bb and ba:
                                        state.c_bid = float(bb)
                                        state.c_ask = float(ba)
                                        state.c_bid_sz = float(bbs) if bbs is not None else None
                                        state.c_ask_sz = float(bas) if bas is not None else None
                                        state.maybe_status()
                                except Exception:
                                    pass

                    # market_trades optional (ignored for book, but keeps alive/status)
                    if isinstance(data, dict) and data.get("channel") == "market_trades":
                        events = data.get("events", [])
                        for ev in events:
                            trades = ev.get("trades", [])
                            if trades:
                                try:
                                    state.cb_product = trades[-1].get("product_id", product)
                                except Exception:
                                    pass

        except Exception as e:
            print(f"[Coinbase] reconnecting after error: {e}", flush=True)
            await asyncio.sleep(1.0)
            # retry same product on reconnect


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
        # Always print evaluation line (throttled)
        state.maybe_print_eval(s, expected_profit)
        # Log positives to CSV
        if (
            s["net_bps"] >= MIN_NET_BPS and
            expected_profit >= PROFIT_FLOOR_USD and
            state.can_fill(s["direction"], TRADE_SIZE_USD)
        ):
            state.log_opportunity(s, expected_profit)


async def main():
    print("Starting Binance ↔ Coinbase gap monitor with depth checks", flush=True)
    state = PriceState()
    await asyncio.gather(
        binance_task(state),
        coinbase_task(state),
        opportunity_watcher(state),
    )


if __name__ == "__main__":
    asyncio.run(main())
