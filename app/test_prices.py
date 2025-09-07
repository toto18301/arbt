import asyncio
import websockets
import json

# Binance WebSocket for BTC/USDT trades
BINANCE_WS = "wss://stream.binance.com:9443/ws/btcusdt@trade"

# Kraken WebSocket for BTC/USDT trades
KRAKEN_WS = "wss://ws.kraken.com"

async def binance_price():
    async with websockets.connect(BINANCE_WS) as ws:
        print("✅ Connected to Binance")
        while True:
            msg = await ws.recv()
            data = json.loads(msg)
            price = float(data["p"])
            print(f"[Binance] BTC/USDT: {price}")

async def kraken_price():
    async with websockets.connect(KRAKEN_WS) as ws:
        print("✅ Connected to Kraken")
        # Subscribe to BTC/USDT trades (Kraken calls it XBT/USDT)
        subscribe_message = {
            "event": "subscribe",
            "pair": ["XBT/USDT"],
            "subscription": {"name": "trade"},
        }
        await ws.send(json.dumps(subscribe_message))

        while True:
            msg = await ws.recv()
            data = json.loads(msg)

            # Trade messages are lists, not dicts
            if isinstance(data, list) and len(data) > 1 and data[1][0]:
                price = float(data[1][0][0])
                print(f"[Kraken ] BTC/USDT: {price}")

async def main():
    await asyncio.gather(
        binance_price(),
        kraken_price(),
    )

if __name__ == "__main__":
    asyncio.run(main())
