import os
import time
import requests
from supabase import create_client, Client

SUPABASE_URL = os.environ.get("SUPABASE_URL")
SUPABASE_KEY = os.environ.get("SUPABASE_KEY")
supabase: Client = create_client(SUPABASE_URL, SUPABASE_KEY)

DELTA_BASE_URL = "https://api.india.delta.exchange"

# Delta Exchange India Top Perpetual Pairs
COIN_POOL = [
    "BTCUSD",
    "ETHUSD",
    "SOLUSD",
    "BNBUSD",
    "XRPUSD",
    "DOGEUSD",
    "ADAUSD",
    "AVAXUSD"
]

def get_delta_candles(symbol, resolution, count=30):
    now = int(time.time())
    sec_per_candle = 3600 if resolution == "1h" else 900
    start = now - (count + 10) * sec_per_candle
    url = f"{DELTA_BASE_URL}/v2/history/candles"
    params = {
        "resolution": resolution,
        "symbol": symbol,
        "start": start,
        "end": now
    }
    res = requests.get(url, params=params, timeout=10).json()
    candles = res.get("result", [])
    # Sort oldest to newest
    candles.sort(key=lambda x: x["time"])
    return candles

def get_market_data(pair):
    try:
        # 1. 1-Hour Macro Trend Filter (Girte market mein buy rokne ke liye)
        c1h = get_delta_candles(pair, "1h", 25)
        if len(c1h) < 21:
            return None
        closes_1h = [float(c["close"]) for c in c1h]
        ema9_1h = sum(closes_1h[-9:]) / 9
        ema21_1h = sum(closes_1h[-21:]) / 21
        macro_bullish = ema9_1h > ema21_1h

        # 2. 15-Minute Entry & Momentum Data
        c15m = get_delta_candles(pair, "15m", 30)
        if len(c15m) < 21:
            return None
        closes = [float(c["close"]) for c in c15m]
        highs = [float(c["high"]) for c in c15m]
        volumes = [float(c["volume"]) for c in c15m]
        current_price = closes[-1]

        ema9 = sum(closes[-9:]) / 9
        ema21 = sum(closes[-21:]) / 21

        # RSI 14
        gains, losses = [], []
        for i in range(1, 15):
            diff = closes[-i] - closes[-i - 1]
            if diff >= 0:
                gains.append(diff)
            else:
                losses.append(abs(diff))
        avg_gain = sum(gains) / 14 if gains else 0.0001
        avg_loss = sum(losses) / 14 if losses else 0.0001
        rsi = 100 - (100 / (1 + (avg_gain / avg_loss)))

        avg_vol = sum(volumes[-11:-1]) / 10
        vol_ratio = volumes[-1] / (avg_vol if avg_vol > 0 else 1)
        recent_high = max(highs[-6:-1])

        return {
            "price": current_price,
            "macro_bullish": macro_bullish,
            "ema9": ema9,
            "ema21": ema21,
            "rsi": rsi,
            "vol_ratio": vol_ratio,
            "recent_high": recent_high
        }
    except Exception as e:
        print(f"Delta API error for {pair}: {e}")
        return None

def get_trailing_sl_from_peak(peak_pnl):
    """
    Uncapped Trailing Stop-Loss:
    - Initial SL: -1.8%
    - Peak >= +2.0% -> SL locks at +1.2%
    - Peak >= +4.0% -> SL locks at +2.8%
    - Peak >= +8.0% -> Trails 2.5% behind peak (no upper limit!)
    """
    if peak_pnl >= 8.0:
        return peak_pnl - 2.5
    elif peak_pnl >= 4.0:
        return 2.8
    elif peak_pnl >= 2.0:
        return 1.2
    else:
        return -1.8

def pick_diversified_coin(all_bots):
    counts = {pair: 0 for pair in COIN_POOL}
    for b in all_bots:
        if b.get("status") not in ("DEAD", "PAUSED") and b.get("pair") in counts:
            counts[b["pair"]] += 1
    return min(counts, key=counts.get)

def run_bots():
    response = supabase.table("bots").select("*").execute()
    bots = response.data
    if not bots:
        print("No bots found in Supabase.")
        return

    for bot in bots:
        status = bot.get("status", "SCANNING")
        if status in ("PAUSED", "DEAD"):
            continue

        bot_id = bot["id"]
        name = bot["name"]
        pair = bot["pair"]
        balance = float(bot["balance"] or 0)
        initial_cap = float(bot["initial_capital"] or 500)
        withdrawable = float(bot.get("withdrawable_profit") or 0)
        peak_pnl = float(bot.get("peak_pnl_pct") or 0)
        xp = int(bot.get("xp") or 0)
        in_trade = bool(bot["in_trade"])
        entry_price = float(bot["entry_price"] or 0)

        # SURVIVAL RULE: Balance < ₹150 hone par bot DEAD ho jayega
        if balance < 150 and not in_trade:
            print(f"[{name}] Balance ₹{balance} < ₹150 -> Bot DEAD.")
            supabase.table("bots").update({"status": "DEAD"}).eq("id", bot_id).execute()
            continue

        data = get_market_data(pair)
        if not data:
            continue
        price = data["price"]

        # CASE 1: HIGH-ACCURACY ENTRY SCANNING
        if not in_trade:
            # Self-Learning Adaptive Filter (XP < 0 hone par strict defensive mode)
            min_vol = 1.35 if xp < 0 else 1.15
            min_rsi = 58 if xp < 0 else 54

            strong_signal = (
                data["macro_bullish"]
                and data["ema9"] > data["ema21"]
                and min_rsi <= data["rsi"] <= 72
                and data["vol_ratio"] >= min_vol
                and price >= data["recent_high"] * 0.998
            )

            if strong_signal:
                print(f"[{name}] (XP:{xp}) DELTA BUY {pair} @ ${price}")
                supabase.table("bots").update({
                    "in_trade": True,
                    "entry_price": price,
                    "peak_pnl_pct": 0,
                    "status": "IN_TRADE"
                }).eq("id", bot_id).execute()
            else:
                print(f"[{name}] Scanning {pair} @ ${price} | 1H Bull:{data['macro_bullish']} | RSI:{data['rsi']:.1f} | XP:{xp}")

        # CASE 2: IN TRADE -> TRAILING STOP-LOSS & PROFIT SPLIT
        else:
            pnl_pct = ((price - entry_price) / entry_price) * 100
            new_peak = max(peak_pnl, pnl_pct)
            active_sl = get_trailing_sl_from_peak(new_peak)

            print(f"[{name}] {pair} | PnL:{pnl_pct:.2f}% | Peak:{new_peak:.2f}% | Active SL:{active_sl:.2f}%")

            if pnl_pct <= active_sl:
                trade_size = balance * 0.85
                trade_pnl = round(trade_size * (pnl_pct / 100), 2)

                if trade_pnl > 0:
                    # 30% Safe Withdrawal Vault, 70% Compounding in Bot
                    vault_cut = round(trade_pnl * 0.30, 2)
                    bot_cut = round(trade_pnl - vault_cut, 2)
                    new_withdrawable = round(withdrawable + vault_cut, 2)
                    new_balance = round(balance + bot_cut, 2)
                    new_xp = min(xp + 1, 10)
                    reason = f"Trailing Profit Lock (+{pnl_pct:.2f}%)"
                else:
                    new_withdrawable = withdrawable
                    new_balance = round(balance + trade_pnl, 2)
                    new_xp = max(xp - 1, -3)
                    reason = f"Stop-Loss ({pnl_pct:.2f}%)"

                new_status = "DEAD" if new_balance < 150 else "SCANNING"
                total_profit = round((new_balance + new_withdrawable) - initial_cap, 2)

                # Save Trade History
                supabase.table("trades").insert({
                    "bot_name": name,
                    "pair": pair,
                    "side": "BUY -> SELL",
                    "entry_price": entry_price,
                    "exit_price": price,
                    "pnl": trade_pnl,
                    "status": reason
                }).execute()

                # AUTO-SPAWN DIVERSIFIED CHILD BOT (Funded from Parent's own ₹500 profit)
                if new_balance >= (initial_cap + 500) and new_status != "DEAD":
                    child_pair = pick_diversified_coin(bots)
                    child_name = f"{name.split(' (')[0]} Child ({child_pair})"
                    new_balance = round(new_balance - 500, 2)
                    print(f"[{name}] Spawning Child Bot: {child_name} on {child_pair}")
                    supabase.table("bots").insert({
                        "name": child_name,
                        "pair": child_pair,
                        "initial_capital": 500,
                        "balance": 500,
                        "profit": 0,
                        "withdrawable_profit": 0,
                        "peak_pnl_pct": 0,
                        "xp": 0,
                        "in_trade": False,
                        "entry_price": 0,
                        "status": "SCANNING"
                    }).execute()

                # Update Bot in Supabase
                supabase.table("bots").update({
                    "in_trade": False,
                    "entry_price": 0,
                    "peak_pnl_pct": 0,
                    "balance": new_balance,
                    "withdrawable_profit": new_withdrawable,
                    "profit": total_profit,
                    "xp": new_xp,
                    "status": new_status
                }).eq("id", bot_id).execute()

            else:
                if new_peak > peak_pnl:
                    supabase.table("bots").update({"peak_pnl_pct": round(new_peak, 2)}).eq("id", bot_id).execute()

if __name__ == "__main__":
    run_bots()
