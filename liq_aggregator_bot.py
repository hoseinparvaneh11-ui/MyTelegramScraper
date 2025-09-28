# liq_aggregator_bot.py
# Requires: websockets, aiohttp, requests
# pip install websockets aiohttp requests
import asyncio
import json
import time
from collections import deque, defaultdict
import aiohttp
import websockets
import requests

# ---------- CONFIG ----------
TELEGRAM_TOKEN = "8284509120:AAEln4I1o4nY7eAGSMHsimrcdaxM9OHJ1xI"
CHAT_ID = "6235190197"
THRESHOLD = 7_000_000
CHECK_INTERVAL = 60        # how often to evaluate (seconds)
AGG_WINDOW = 15 * 60      # 15 minutes in seconds
SYMBOLS = ["BTC", "ETH"]  # assets (we'll match pairs like BTCUSDT / BTC_USDT)
# Gate REST endpoints for futures liquidates (we'll poll)
GATE_CONTRACTS = {
    "BTC": "BTC_USDT",
    "ETH": "ETH_USDT"
}
# Bybit symbols to subscribe (usdt contracts)
BYBIT_PAIRS = {"BTC":"BTCUSDT","ETH":"ETHUSDT"}
# Binance uses futures symbols like btcusdt, ethusdt (lowercase in stream)
BINANCE_SYMBOLS = {"BTC":"BTCUSDT","ETH":"ETHUSDT"}

# ---------- state ----------
# For each asset keep deque of (timestamp, usd_amount)
events = {sym: deque() for sym in SYMBOLS}

# helper: send telegram via Bot API (simple POST)
def send_telegram(text):
    url = f"https://api.telegram.org/bot{TELEGRAM_TOKEN}/sendMessage"
    try:
        resp = requests.post(url, json={"chat_id": CHAT_ID, "text": text})
        if resp.status_code != 200:
            print("Telegram send failed:", resp.status_code, resp.text)
    except Exception as e:
        print("Telegram exception:", e)

# helper: add event (timestamp: now)
def add_event(symbol, usd_amount):
    ts = int(time.time())
    events[symbol].append((ts, usd_amount))
    # optional debug print
    print(f"[EVENT] {symbol} +${usd_amount:,.2f} at {time.strftime('%Y-%m-%d %H:%M:%S', time.localtime(ts))}")

# cleanup old events older than AGG_WINDOW
def cleanup_events():
    cutoff = int(time.time()) - AGG_WINDOW
    for sym in SYMBOLS:
        dq = events[sym]
        while dq and dq[0][0] < cutoff:
            dq.popleft()

# compute aggregate USD in last AGG_WINDOW for each symbol
def agg_last_window():
    cleanup_events()
    res = {}
    for sym in SYMBOLS:
        res[sym] = sum(x[1] for x in events[sym])
    return res

# ---------------- Handlers for exchanges ----------------

# Binance: listen to the universal forceOrder array stream
# docs: wss://fstream.binance.com/ws/!forceOrder@arr  (futures USDT-M)
async def binance_ws_listener():
    uri = "wss://fstream.binance.com/ws/!forceOrder@arr"
    print("Binance WS connecting...")
    while True:
        try:
            async with websockets.connect(uri, ping_interval=20) as ws:
                print("Binance WS connected")
                async for msg in ws:
                    try:
                        data = json.loads(msg)
                        # The arr stream may send an array of force orders or object with 'data'
                        # Try to find event entries and parse symbol, price, qty, side
                        payloads = []
                        if isinstance(data, dict) and "data" in data:
                            # single event
                            payloads = [data["data"]]
                        elif isinstance(data, list):
                            payloads = data
                        elif isinstance(data, dict) and "o" in data:
                            payloads = [data]
                        else:
                            # sometimes nested; just continue
                            continue

                        for p in payloads:
                            # Binance futures forceOrder snapshot fields may vary; attempt to find symbol, price, qty
                            # Common fields: 's' (symbol), 'p' (price), 'q' (quantity) OR nested in 'o'
                            s = None
                            price = None
                            qty = None
                            if "o" in p and isinstance(p["o"], dict):
                                o = p["o"]
                                s = o.get("s") or o.get("symbol")
                                price = o.get("p") or o.get("price")
                                qty = o.get("q") or o.get("origQty") or o.get("qty")
                            else:
                                s = p.get("s") or p.get("symbol") or p.get("S")
                                price = p.get("p") or p.get("price")
                                qty = p.get("q") or p.get("q")
                            if not s or not price or not qty:
                                continue
                            # normalize: symbol like BTCUSDT
                            for sym in SYMBOLS:
                                if s.upper().startswith(sym):
                                    try:
                                        usd = float(price) * float(qty)
                                    except:
                                        continue
                                    add_event(sym, usd)
                    except Exception as e:
                        print("Binance parse error:", e)
        except Exception as e:
            print("Binance WS error:", e)
        await asyncio.sleep(5)

# Bybit: subscribe to liquidations.<pair> via v5 public stream
async def bybit_ws_listener():
    # URL به آدرس جدید v5 تغییر کرده است
    uri = "wss://stream.bybit.com/v5/public/linear"
    # موضوع اشتراک (topic) نیز به فرمت جدید تغییر کرده است
    subs = [f"liquidations.{BYBIT_PAIRS[sym]}" for sym in SYMBOLS]
    print("Bybit WS connecting...")
    while True:
        try:
            async with websockets.connect(uri, ping_interval=20) as ws:
                print("Bybit WS connected, subscribing:", subs)
                sub_msg = {"op": "subscribe", "args": subs}
                await ws.send(json.dumps(sub_msg))
                async for msg in ws:
                    try:
                        data = json.loads(msg)
                        # پیام‌های موفقیت‌آمیز اشتراک را نادیده می‌گیریم
                        if "success" in data and data.get("success"):
                            continue
                        
                        # داده‌های لیکوئیدیشن در کلید 'data' قرار دارند
                        if "topic" in data and "data" in data:
                            # 'data' در اینجا یک لیست است
                            for item in data['data']:
                                sym_name = item.get("symbol")
                                price = item.get("price")
                                qty = item.get("size")

                                if not sym_name or not price or not qty:
                                    continue
                                
                                # پیدا کردن نماد اصلی (BTC یا ETH)
                                for sym_key in SYMBOLS:
                                    if sym_name.startswith(sym_key):
                                        try:
                                            usd = float(price) * float(qty)
                                            add_event(sym_key, usd)
                                        except (ValueError, TypeError):
                                            continue
                                        break # بعد از پیدا کردن، از حلقه داخلی خارج شو
                    except Exception as e:
                        print("Bybit parse error:", e)
        except Exception as e:
            print("Bybit WS error:", e)
        # در صورت قطع شدن اتصال، بعد از 5 ثانیه دوباره تلاش کن
        await asyncio.sleep(5)

# Gate: poll REST liquidates endpoint for each contract periodically
async def gate_poller():
    # URL پایه به آدرس جدید و صحیح API تغییر کرده است
    base_url = "https://api.gateio.ws/api/v4/futures/usdt/liq_orders"
    print("Gate poller started")
    session_timeout = aiohttp.ClientTimeout(total=10)
    async with aiohttp.ClientSession(timeout=session_timeout) as session:
        while True:
            try:
                for sym in SYMBOLS:
                    contract = GATE_CONTRACTS.get(sym)
                    if not contract:
                        continue
                    # پارامترها مانند گذشته ارسال می‌شوند
                    params = {"contract": contract, "limit": 100} # limit را به 100 افزایش دادم تا داده‌های بیشتری دریافت کنیم
                    try:
                        async with session.get(base_url, params=params) as resp:
                            if resp.status != 200:
                                print(f"Gate response status for {sym}: {resp.status}")
                                continue
                            data = await resp.json()
                            if isinstance(data, list):
                                for item in data:
                                    # طبق مستندات جدید، نام فیلد قیمت 'fill_price' است
                                    price = item.get("fill_price")
                                    size = item.get("size") # سایز بر حسب تعداد قرارداد است
                                    if not price or not size:
                                        continue

                                    try:
                                        # محاسبه ارزش دلاری: قیمت * سایز
                                        # در Gate.io هر قرارداد BTC_USDT معادل 1 دلار است.
                                        # پس size همان ارزش دلاری است.
                                        usd = float(size)
                                        # timestamp از خود داده خوانده می‌شود تا دقیق‌تر باشد
                                        ts = item.get("time") 
                                        
                                        # اینجا یک تغییر کوچک دادم: به جای اینکه زمان فعلی را ثبت کنیم،
                                        # رویدادها را بر اساس زمانی که واقعا اتفاق افتاده‌اند، فیلتر می‌کنیم.
                                        # اگر رویداد در بازه زمانی ما بود، آن را اضافه می‌کنیم.
                                        if int(time.time()) - AGG_WINDOW <= ts:
                                             add_event(sym, usd)
                                    except (ValueError, TypeError):
                                        continue
                    except Exception as e:
                        print("Gate request error:", e)
                # هر 30 ثانیه یکبار API را چک می‌کنیم
                await asyncio.sleep(30)
            except Exception as e:
                print("Gate poller main error:", e)

# main aggregator task: every CHECK_INTERVAL evaluate last 15m and send telegram if threshold exceeded
async def aggregator_task():
    print("Aggregator running")
    while True:
        try:
            await asyncio.sleep(CHECK_INTERVAL)
            agg = agg_last_window()
            for sym, total in agg.items():
                print(f"[AGG] {sym} total last 15m = ${total:,.2f}")
                if total >= THRESHOLD:
                    text = f"⚠️ Liquidation alert ({sym})\n15m total (long+short approx): ${total:,.0f}\nThreshold: ${THRESHOLD:,.0f}"
                    send_telegram(text)
                    print("Alert sent for", sym)
                    # after alert, optional: clear events for that symbol to avoid repeated alerts in immediate loop
                    events[sym].clear()
        except Exception as e:
            print("Aggregator error:", e)

# run all tasks
async def main():
    tasks = [
        asyncio.create_task(binance_ws_listener()),
        asyncio.create_task(bybit_ws_listener()),
        asyncio.create_task(gate_poller()),
        asyncio.create_task(aggregator_task())
    ]
    await asyncio.gather(*tasks)

if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("Stopping...")
