import asyncio
import websockets
import random
import json
import time
from fastapi import FastAPI
from fastapi.responses import JSONResponse


USE_MOCK = False

BINANCE_WS_URL = "wss://stream.binance.com:9443/ws/{}@trade"
SYMBOLS = ["btcusdt", "ethusdt", "bnbusdt", "xrpusdt", "solusdt"]
queues = {symbol: asyncio.Queue() for symbol in SYMBOLS}
reconnects_total = {symbol: 0 for symbol in SYMBOLS}
errors_total = {symbol: 0 for symbol in SYMBOLS}
data_messages_total = {symbol: 0 for symbol in SYMBOLS}
data_lag_seconds = {symbol: 0.0 for symbol in SYMBOLS}

app = FastAPI()
HEALTH_LAG_SEC = 10

async def listen_pair(symbol):
    url = BINANCE_WS_URL.format(symbol)
    delay = 1
    max_delay = 32
    while True:
        try:
            async with websockets.connect(
                url,
                ping_interval=20,
                ping_timeout=10
            ) as ws:
                print(f"[{symbol}] Connected")
                delay = 1
                async for msg in ws:
                    await queues[symbol].put(msg)
        except Exception as e:
            errors_total[symbol] += 1
            print(f"[{symbol}] Error: {e}")
            reconnects_total[symbol] += 1
            jitter = random.uniform(0, 1)
            sleep_time = min(delay, max_delay) + jitter
            print(f"[{symbol}] Reconnecting in {sleep_time:.1f} sec")
            await asyncio.sleep(sleep_time)
            delay = min(delay * 2, max_delay)

async def mock_feed(symbol):
    while True:
        event_time = int(time.time() * 1000)
        msg = json.dumps({
            "e": "trade",
            "E": event_time,
            "s": symbol.upper(),
            "t": random.randint(1000000, 9999999),
            "p": str(round(random.uniform(10, 50000), 2)),
            "q": str(round(random.uniform(0.01, 5), 4)),
            "T": event_time,
        })
        await queues[symbol].put(msg)
        await asyncio.sleep(random.uniform(0.05, 0.2))

async def writer(symbol):
    while True:
        msg = await queues[symbol].get()
        data_messages_total[symbol] += 1
        try:
            data = json.loads(msg)
            event_time = data.get("T")
            if event_time:
                lag = time.time() - (event_time / 1000)
                data_lag_seconds[symbol] = lag
        except Exception as e:
            print(f"[{symbol}] Writer error: {e}")

@app.get("/health")
async def health():
    now = time.time()
    result = {}
    all_ok = True
    for symbol in SYMBOLS:
        lag = data_lag_seconds[symbol]
        is_ok = lag < HEALTH_LAG_SEC
        result[symbol] = {"ok": is_ok, "lag": lag}
        if not is_ok:
            all_ok = False
    status = "ok" if all_ok else "degraded"
    return JSONResponse({"status": status, "symbols": result})

@app.get("/metrics")
async def metrics():
    result = []
    for symbol in SYMBOLS:
        result.append({
            "symbol": symbol,
            "data_messages_total": data_messages_total[symbol],
            "data_lag_seconds": data_lag_seconds[symbol],
            "reconnects_total": reconnects_total[symbol],
            "errors_total": errors_total[symbol],
        })
    return result

async def start_workers():
    tasks = []
    for symbol in SYMBOLS:
        if USE_MOCK:
            tasks.append(asyncio.create_task(mock_feed(symbol)))
        else:
            tasks.append(asyncio.create_task(listen_pair(symbol)))
    for symbol in SYMBOLS:
        tasks.append(asyncio.create_task(writer(symbol)))
    await asyncio.gather(*tasks)

@app.on_event("startup")
async def startup_event():
    asyncio.create_task(start_workers())

if __name__ == "__main__":
    import uvicorn
    uvicorn.run("main:app", host="0.0.0.0", port=8000, reload=True)
