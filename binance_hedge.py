#!/usr/bin/env python3
# -*- coding: utf-8 -*-
'''
Hedge execution template (Binance Futures, improved)
---------------------------------------------------
✅ 支持双向套利判断（A_long_B_short & B_long_A_short）
✅ 自动计算实时利润率、扣除费用与滑点
✅ 输出详细debug行便于验证
✅ 修复 aiohttp SSL 验证错误
✅ WebSocket 自动断线重连
'''

import os
import asyncio
import time
import hmac
import hashlib
import json
from urllib.parse import urlencode
from datetime import datetime
from dotenv import load_dotenv
import aiohttp
import websockets
import ssl
import certifi

#----------------------
# Config
#----------------------
load_dotenv('.env')
API_KEY = os.getenv('API_KEY')
API_SECRET = os.getenv('API_SECRET')

USE_TESTNET = False
if USE_TESTNET:
    BASE_REST = 'https://testnet.binancefuture.com'
    WS_BASE = 'wss://stream.binancefuture.com/stream'
else:
    BASE_REST = 'https://papi.binance.com'
    WS_BASE = 'wss://fstream.binance.com/stream'

base = 'KAITO'
SYMBOL_A = base+'USDT'
SYMBOL_B = base+'USDC'
LEVERAGE = 5

NOTIONAL_USD = 100
USE_NOTIONAL = True
EXEC_MODE = 'MARKET'       # MARKET or LIMIT_IOC
LIMIT_OFFSET_PCT = 0.03/100

# Profit threshold settings
MIN_PROFIT_PCT = 0.001          # 0.1% minimum effective profit threshold
EST_ROUNDTRIP_COST_PCT = 0.001  # 0.1% est. fees+slippage
MAX_ACCEPTABLE_LOSS_PCT = -0.002  # 最大可接受亏损 0.2%

ORDER_TIMEOUT = 6.0
MAX_RETRIES = 2
DRY_RUN = False   # True = 不会下单，只打印执行意图

#------------
# Utilities
#------------
def sign(params: dict, secret: str) -> str:
    query = urlencode(params, doseq=True)
    return hmac.new(secret.encode('utf-8'), query.encode('utf-8'), hashlib.sha256).hexdigest()

async def rest_request(session, method, path, params=None, signed=False, ssl_context=None):
    url = BASE_REST + path
    headers = {"X-MBX-APIKEY": API_KEY}
    params = params or {}
    if signed:
        params['timestamp'] = int(time.time() * 1000)
        params['signature'] = sign(params, API_SECRET)
    try:
        ssl_ctx = ssl_context or True
        if method == "GET":
            async with session.get(url, params=params, timeout=ORDER_TIMEOUT, headers=headers, ssl=ssl_ctx) as resp:
                text = await resp.text()
                return resp.status, text
        elif method == "POST":
            async with session.post(url, params=params, timeout=ORDER_TIMEOUT, headers=headers, ssl=ssl_ctx) as resp:
                text = await resp.text()
                return resp.status, text
        elif method == "DELETE":
            async with session.delete(url, params=params, timeout=ORDER_TIMEOUT, headers=headers, ssl=ssl_ctx) as resp:
                text = await resp.text()
                return resp.status, text
        else:
            return 500, json.dumps({"error": "unsupported method"})
    except Exception as e:
        return 500, json.dumps({"error": str(e)})

async def get_symbol_price(session, symbol, ssl_context=None):
    status, text = await rest_request(session, "GET", "/fapi/v1/ticker/bookTicker", params={"symbol": symbol}, ssl_context=ssl_context)
    if status == 200:
        data = json.loads(text)
        return float(data['b']), float(data['a'])
    else:
        return None, None

async def place_order_market(session, symbol, side, qty, reduce_only=False, ssl_context=None):
    params = {
        "symbol": symbol,
        "side": side,
        "type": "MARKET",
        "quantity": qty,
        "reduceOnly": "true" if reduce_only else "false",
        "newOrderRespType": "FULL",
        "recvWindow": 5000
    }
    return await rest_request(session, "POST", "/papi/v1/um/order", params=params, signed=True, ssl_context=ssl_context)

async def place_order_limit_ioc(session, symbol, side, qty, price, reduce_only=False, ssl_context=None):
    params = {
        "symbol": symbol,
        "side": side,
        "type": "LIMIT",
        "timeInForce": "IOC",
        "quantity": qty,
        "price": "{:.8f}".format(price),
        "reduceOnly": "true" if reduce_only else "false",
        "newOrderRespType": "FULL",
        "recvWindow": 5000
    }
    return await rest_request(session, "POST", "/papi/v1/um/order", params=params, signed=True, ssl_context=ssl_context)

async def get_account_position(session, symbol, ssl_context=None):
    status, text = await rest_request(session, "GET", "/papi/v1/um/positionRisk", signed=True, ssl_context=ssl_context)
    if status == 200:
        arr = json.loads(text)
        for p in arr:
            if p['symbol'] == symbol:
                return p
    return None

def notional_to_qty(notional_usd, price):
    return notional_usd / price

# ---------------------------
# WebSocket 自动重连生成器
# ---------------------------
async def connect_ws(session, ssl_context):
    stream = f"{SYMBOL_A.lower()}@bookTicker/{SYMBOL_B.lower()}@bookTicker"
    ws_url = f"{WS_BASE}?streams={stream}"
    print("WS URL:", ws_url)

    while True:
        try:
            async with websockets.connect(ws_url, ping_interval=20, ping_timeout=10, ssl=ssl_context) as ws:
                print("✅ Connected to combined bookTicker stream")
                async for raw in ws:
                    yield raw
        except (websockets.ConnectionClosed, websockets.ConnectionClosedError, asyncio.TimeoutError) as e:
            print(f"⚠️ WebSocket disconnected: {e}, reconnecting in 2s...")
            await asyncio.sleep(2)
        except Exception as e:
            print(f"❌ Unexpected WebSocket error: {e}, reconnecting in 5s...")
            await asyncio.sleep(5)

# ---------------------------
# Hedge logic
# ---------------------------
async def hedger_loop():
    ssl_context = ssl.create_default_context()
    ssl_context.load_verify_locations(certifi.where())

    async with aiohttp.ClientSession() as session:
        # 初始化价格
        b_a, a_a = await get_symbol_price(session, SYMBOL_A, ssl_context)
        b_b, a_b = await get_symbol_price(session, SYMBOL_B, ssl_context)
        print("init prices:", SYMBOL_A, b_a, a_a, SYMBOL_B, b_b, a_b)

        async for raw in connect_ws(session, ssl_context):
            try:
                payload = json.loads(raw)
                data = payload.get("data") or payload
            except:
                continue

            s = data.get("s")
            bid = float(data.get("b"))
            ask = float(data.get("a"))

            if s == SYMBOL_A:
                bid_a, ask_a = bid, ask
            elif s == SYMBOL_B:
                bid_b, ask_b = bid, ask
            else:
                continue

            if not ('bid_a' in locals() and 'bid_b' in locals()):
                continue

            # -----------------------
            # 套利触发逻辑（允许亏损 <= 0.2%）
            # -----------------------
            profit_ab_pct = (bid_b - ask_a) / ask_a
            profit_ba_pct = (bid_a - ask_b) / ask_b

            eff_profit_ab = profit_ab_pct - EST_ROUNDTRIP_COST_PCT
            eff_profit_ba = profit_ba_pct - EST_ROUNDTRIP_COST_PCT

            trigger = False
            trigger_dir = None

            if eff_profit_ab >= MIN_PROFIT_PCT or eff_profit_ab >= MAX_ACCEPTABLE_LOSS_PCT:
                trigger = True
                trigger_dir = "A_long_B_short"
            elif eff_profit_ba >= MIN_PROFIT_PCT or eff_profit_ba >= MAX_ACCEPTABLE_LOSS_PCT:
                trigger = True
                trigger_dir = "B_long_A_short"

            now = datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S")

            # -----------------------
            # 执行订单逻辑
            # -----------------------
            if trigger:
                print("✅ Spread trigger met:", trigger_dir)
                print(f"[{now}] {SYMBOL_A} ask {ask_a:.6f} bid {bid_a:.6f} | "
                      f"{SYMBOL_B} ask {ask_b:.6f} bid {bid_b:.6f} | "
                      f"profit_ab={profit_ab_pct:.6%} eff={eff_profit_ab:.6%} | "
                      f"profit_ba={profit_ba_pct:.6%} eff={eff_profit_ba:.6%} | "
                      f"trigger={trigger} dir={trigger_dir}")

                mid_a = (bid_a + ask_a) / 2
                mid_b = (bid_b + ask_b) / 2
                qty_a = int(notional_to_qty(NOTIONAL_USD, mid_a))
                qty_b = int(notional_to_qty(NOTIONAL_USD, mid_b))

                if DRY_RUN:
                    print(f"[DRY_RUN] Would execute {trigger_dir} "
                          f"BUY {SYMBOL_A if trigger_dir=='A_long_B_short' else SYMBOL_B} "
                          f"SELL {SYMBOL_B if trigger_dir=='A_long_B_short' else SYMBOL_A}")
                else:
                    if EXEC_MODE == "MARKET":
                        if trigger_dir == "A_long_B_short":
                            tasks = [
                                place_order_market(session, SYMBOL_A, "BUY", round(qty_a, 8), ssl_context=ssl_context),
                                place_order_market(session, SYMBOL_B, "SELL", round(qty_b, 8), ssl_context=ssl_context)
                            ]
                        else:
                            tasks = [
                                place_order_market(session, SYMBOL_B, "BUY", round(qty_b, 8), ssl_context=ssl_context),
                                place_order_market(session, SYMBOL_A, "SELL", round(qty_a, 8), ssl_context=ssl_context)
                            ]
                        res = await asyncio.gather(*tasks, return_exceptions=True)
                        # print("Order results:", res)

                    elif EXEC_MODE == "LIMIT_IOC":
                        price_a = mid_a * (1 + LIMIT_OFFSET_PCT)
                        price_b = mid_b * (1 - LIMIT_OFFSET_PCT)
                        if trigger_dir == "A_long_B_short":
                            tasks = [
                                place_order_limit_ioc(session, SYMBOL_A, "BUY", round(qty_a, 8), price_a,
                                                      ssl_context=ssl_context),
                                place_order_limit_ioc(session, SYMBOL_B, "SELL", round(qty_b, 8), price_b,
                                                      ssl_context=ssl_context)
                            ]
                        else:
                            tasks = [
                                place_order_limit_ioc(session, SYMBOL_B, "BUY", round(qty_b, 8), price_b,
                                                      ssl_context=ssl_context),
                                place_order_limit_ioc(session, SYMBOL_A, "SELL", round(qty_a, 8), price_a,
                                                      ssl_context=ssl_context)
                            ]
                        res = await asyncio.gather(*tasks, return_exceptions=True)
                        # print("Order results:", res)

                    await asyncio.sleep(0.5)
                    pos_a = await get_account_position(session, SYMBOL_A, ssl_context=ssl_context)
                    pos_b = await get_account_position(session, SYMBOL_B, ssl_context=ssl_context)
                    print("Position snapshots:", pos_a and pos_a.get('positionAmt'), pos_b and pos_b.get('positionAmt'))

                await asyncio.sleep(2.0)

# ---------------------------
# Run
# ---------------------------
if __name__ == "__main__":
    try:
        asyncio.run(hedger_loop())
    except KeyboardInterrupt:
        print("Interrupted by user")

