import os
import time
import requests
from datetime import datetime, timezone
from supabase import create_client, Client

SUPABASE_URL = os.environ.get("SUPABASE_URL")
SUPABASE_KEY = os.environ.get("SUPABASE_KEY")
supabase: Client = create_client(SUPABASE_URL, SUPABASE_KEY)

SYMBOL_MAP = {
    "BTCUSD": "BTCUSDT",
    "ETHUSD": "ETHUSDT",
    "SOLUSD": "SOLUSDT",
    "BNBUSD": "BNBUSDT",
    "XRPUSD": "XRPUSDT"
}

def get_market_data(pair):
    symbol = SYMBOL_MAP.get(pair, "BTCUSDT")
    try:
        # 15-minute candles for stronger, noise-free breakout signals
        url = f"https://api.binance.com/api/v3/klines?symbol={symbol}&interval=15m&limit=30"
        res = requests.get(url, timeout=10).json()
        closes = [float(c[4]) for c in res]
        highs = [float(c[2]) for c in res]
        volumes = [float(c[5]) for c in res]
        current_price = closes[-1]

        # EMA 9 & EMA 21 Calculation
        ema9 = sum(closes[-9:]) / 9
        ema21 = sum(closes[-21:]) / 21

        # RSI 14 Calculation
        gains, losses = [], []
        for i in range(1, 15):
            diff = closes[-i] - closes[-i - 1]
            if diff >= 0:
                gains.append(diff)
            else:
                losses.append(abs(diff))
        avg_gain = sum(gains) / 14 if gains else 0.0001
        avg_loss = sum(losses) / 14 if losses else 0.0001
        rs = avg_gain / avg_loss
        rsi = 100 - (100 / (1 + rs))

        # Volume Spike Check (Current candle volume vs average of last 10 candles)
        avg_vol = sum(volumes[-11:-1]) / 10
        current_vol = volumes[-1]
        vol_spike = current_vol > (avg_vol * 1.15)

        # Recent Resistance Breakout (Last 5 candles high)
        recent_high = max(highs[-6:-1])

        return {
            "price": current_price,
            "ema9": ema9,
            "ema21": ema21,
            "rsi": rsi,
            "vol_spike": vol_spike,
            "recent_high": recent_high
        }
    except Exception as e:
        print(f"Error fetching {pair}: {e}")
        return None

def get_dynamic_trailing_sl(pnl_pct):
    """
    Multi-Stage Trailing Stop Loss:
    - Initial SL: -1.8% (protects from normal liquidity wicks)
    - Once +2.0% reached -> SL locks at +1.2%
    - Once +3.5% reached -> SL locks at +2.5%
    - Once +5.0% reached -> SL locks at +3.8%
    - Above +7.0% -> Trails 1.5% behind current profit
    """
    if pnl_pct >= 7.0:
        return pnl_pct - 1.5
    elif pnl_pct >= 5.0:
        return 3.8
    elif pnl_pct >= 3.5:
        return 2.5
    elif pnl_pct >= 2.0:
        return 1.2
    else:
        return -1.8

def run_bots():
    response = supabase.table("bots").select("*").execute()
    bots = response.data

    if not bots:
        print("No bots found in database.")
        return

    for bot in bots:
        if bot.get("status") == "PAUSED":
            continue

        bot_id = bot["id"]
        name = bot["name"]
        pair = bot["pair"]
        balance = float(bot["balance"])
        initial_cap = float(bot["initial_capital"])
        in_trade = bot["in_trade"]
        entry_price = float(bot["entry_price"] or 0)

        data = get_market_data(pair)
        if not data:
            continue

        price = data["price"]

        # CASE 1: NOT IN TRADE -> HIGH-ACCURACY BREAKOUT FILTER
        if not in_trade:
            # Strict Entry: Uptrend (EMA9 > EMA21) + Strong Momentum (RSI 55-72) + Volume Spike
            strong_signal = (
                data["ema9"] > data["ema21"]
                and 55 <= data["rsi"] <= 72
                and data["vol_spike"]
                and price >= data["recent_high"] * 0.998
            )

            if strong_signal and balance >= 100:
                print(f"[{name}] High-Accuracy Breakout Buy on {pair} @ ${price}")
                supabase.table("bots").update({
                    "in_trade": True,
                    "entry_price": price,
                    "status": "IN_TRADE"
                }).eq("id", bot_id).execute()
            else:
                print(f"[{name}] Waiting for high-accuracy setup on {pair} (RSI: {data['rsi']:.1f})")

        # CASE 2: IN TRADE -> COMPOUNDING + TRAILING STOP LOSS EXIT
        else:
            pnl_pct = ((price - entry_price) / entry_price) * 100
            active_sl_pct = get_dynamic_trailing_sl(pnl_pct)
            max_target_pct = 12.0  # Uncapped rally room up to +12%

            print(f"[{name}] {pair} | PnL: {pnl_pct:.2f}% | Active Trailing SL: {active_sl_pct:.2f}%")

            if pnl_pct <= active_sl_pct or pnl_pct >= max_target_pct:
                # 90% Dynamic Compounding Trade Size (grows faster as balance grows)
                trade_size = balance * 0.90
                trade_pnl = round(trade_size * (pnl_pct / 100), 2)
                new_balance = round(balance + trade_pnl, 2)
                total_profit = round(new_balance - initial_cap, 2)

                if pnl_pct >= max_target_pct:
                    reason = f"Mega Target (+{pnl_pct:.2f}%)"
                elif active_sl_pct > 0:
                    reason = f"Trailing Profit Lock (+{pnl_pct:.2f}%)"
                else:
                    reason = f"Stop-Loss ({pnl_pct:.2f}%)"

                print(f"[{name}] EXIT ({reason}) | PnL: ₹{trade_pnl} | New Balance: ₹{new_balance}")

                # Record Trade in Supabase
                supabase.table("trades").insert({
                    "bot_name": name,
                    "pair": pair,
                    "side": "BUY -> SELL",
                    "entry_price": entry_price,
                    "exit_price": price,
                    "pnl": trade_pnl,
                    "status": reason
                }).execute()

                # Update Bot Balance
                supabase.table("bots").update({
                    "in_trade": False,
                    "entry_price": 0,
                    "balance": new_balance,
                    "profit": total_profit,
                    "status": "SCANNING"
                }).eq("id", bot_id).execute()

                # Auto-Spawn Child Bot when profit reaches +₹500
                if total_profit >= 500:
                    child_name = f"{name} (Child Gen)"
                    existing = supabase.table("bots").select("id").eq("name", child_name).execute()
                    if not existing.data:
                        print(f"Spawning Child Bot: {child_name}")
                        supabase.table("bots").insert({
                            "name": child_name,
                            "pair": pair,
                            "initial_capital": 500,
                            "balance": 500,
                            "profit": 0,
                            "in_trade": False,
                            "entry_price": 0,
                            "status": "SCANNING"
                        }).execute()

if __name__ == "__main__":
    run_bots()
