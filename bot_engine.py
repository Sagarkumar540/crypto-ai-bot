import os
import time
import math
from datetime import datetime, timezone
import requests
from supabase import create_client, Client

SUPABASE_URL = os.environ.get("SUPABASE_URL")
SUPABASE_KEY = os.environ.get("SUPABASE_KEY")
supabase: Client = create_client(SUPABASE_URL, SUPABASE_KEY)

# One-Time Delta Exchange India Real Account Bridge (Future Ready)
DELTA_API_KEY = os.environ.get("DELTA_API_KEY", "")
DELTA_API_SECRET = os.environ.get("DELTA_API_SECRET", "")
LIVE_TRADING = os.environ.get("LIVE_TRADING", "false").lower() == "true"

DELTA_BASE_URL = "https://api.india.delta.exchange"
BINANCE_BASE_URL = "https://api.binance.com"

# Global Daily Limits (Automatically distributed among all alive bots)
MAX_DAILY_TRADES_TOTAL = 12       # Total max new trades per day across ALL bots
DAILY_MAX_LOSS_PCT = 3.5          # Daily Kill-Switch: stops new entries if daily loss > 3.5%

COIN_POOL = [
    "BTCUSD", "ETHUSD", "SOLUSD", "BNBUSD",
    "XRPUSD", "DOGEUSD", "ADAUSD", "AVAXUSD"
]

BINANCE_MAP = {
    "BTCUSD": "BTCUSDT", "ETHUSD": "ETHUSDT", "SOLUSD": "SOLUSDT", "BNBUSD": "BNBUSDT",
    "XRPUSD": "XRPUSDT", "DOGEUSD": "DOGEUSDT", "ADAUSD": "ADAUSDT", "AVAXUSD": "AVAXUSDT"
}

def get_candles(pair, resolution, count=30, api_delay=0.35):
    time.sleep(api_delay)  # Dynamic rate-limit protection based on active bot count
    try:
        now = int(time.time())
        sec = 3600 if resolution == "1h" else 900
        start = now - (count + 10) * sec
        url = f"{DELTA_BASE_URL}/v2/history/candles"
        res = requests.get(url, params={"resolution": resolution, "symbol": pair, "start": start, "end": now}, timeout=8).json()
        candles = res.get("result", [])
        if len(candles) >= 21:
            candles.sort(key=lambda x: x["time"])
            return [{"close": float(c["close"]), "high": float(c["high"]), "volume": float(c["volume"])} for c in candles]
    except Exception:
        pass

    # Automatic Binance Public API Fallback (Zero downtime)
    try:
        symbol = BINANCE_MAP.get(pair, "BTCUSDT")
        url = f"{BINANCE_BASE_URL}/api/v3/klines"
        res = requests.get(url, params={"symbol": symbol, "interval": resolution, "limit": count}, timeout=8).json()
        if isinstance(res, list) and len(res) >= 21:
            return [{"close": float(c[4]), "high": float(c[2]), "volume": float(c[5])} for c in res]
    except Exception as e:
        print(f"Data fetch failed for {pair}: {e}")
    return []

def get_market_data(pair, api_delay=0.35):
    try:
        c1h = get_candles(pair, "1h", 25, api_delay)
        c15m = get_candles(pair, "15m", 30, api_delay)
        if len(c1h) < 21 or len(c15m) < 21:
            return None

        closes_1h = [c["close"] for c in c1h]
        macro_bullish = (sum(closes_1h[-9:]) / 9) > (sum(closes_1h[-21:]) / 21)

        closes = [c["close"] for c in c15m]
        highs = [c["high"] for c in c15m]
        volumes = [c["volume"] for c in c15m]
        current_price = closes[-1]

        ema9 = sum(closes[-9:]) / 9
        ema21 = sum(closes[-21:]) / 21

        gains, losses = [], []
        for i in range(1, 15):
            diff = closes[-i] - closes[-i - 1]
            (gains if diff >= 0 else losses).append(abs(diff))
        avg_gain = (sum(gains) / 14) or 0.0001
        avg_loss = (sum(losses) / 14) or 0.0001
        rsi = 100 - (100 / (1 + (avg_gain / avg_loss)))

        avg_vol = (sum(volumes[-11:-1]) / 10) or 1
        vol_ratio = volumes[-1] / avg_vol
        recent_high = max(highs[-6:-1])

        return {
            "price": current_price, "macro_bullish": macro_bullish,
            "ema9": ema9, "ema21": ema21, "rsi": rsi,
            "vol_ratio": vol_ratio, "recent_high": recent_high
        }
    except Exception as e:
        print(f"Market error {pair}: {e}")
        return None

def get_trailing_sl_from_peak(peak_pnl):
    if peak_pnl >= 8.0:
        return peak_pnl - 2.5
    elif peak_pnl >= 4.0:
        return 2.8
    elif peak_pnl >= 2.0:
        return 1.2
    return -1.8

def pick_diversified_coin(all_bots):
    counts = {pair: 0 for pair in COIN_POOL}
    for b in all_bots:
        if b.get("status") not in ("DEAD", "PAUSED") and b.get("pair") in counts:
            counts[b["pair"]] += 1
    return min(counts, key=counts.get)

def get_today_stats(bots):
    today_str = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    trades = supabase.table("trades").select("*").gte("created_at", f"{today_str}T00:00:00Z").execute().data or []
    bot_trade_counts = {}
    today_pnl = 0.0
    for t in trades:
        bname = t.get("bot_name", "")
        bot_trade_counts[bname] = bot_trade_counts.get(bname, 0) + 1
        today_pnl += float(t.get("pnl") or 0)

    total_capital = sum(float(b.get("balance") or 0) for b in bots if b.get("status") != "DEAD") or 1000.0
    daily_loss_pct = (-today_pnl / total_capital) * 100 if today_pnl < 0 else 0.0
    return len(trades), bot_trade_counts, daily_loss_pct

def run_bots():
    bots = supabase.table("bots").select("*").execute().data or []
    if not bots:
        return

    active_bots = [b for b in bots if b.get("status") not in ("PAUSED", "DEAD")]
    num_active = max(len(active_bots), 1)

    # Dynamic API delay & Equal Daily Quota Distribution across all active bots
    dynamic_api_delay = min(0.25 * num_active, 2.5)
    per_bot_daily_quota = max(1, math.floor(MAX_DAILY_TRADES_TOTAL / num_active))
    total_today_trades, bot_trade_counts, daily_loss_pct = get_today_stats(bots)

    print(f"Fleet: {num_active} active bots | Delay: {dynamic_api_delay:.2f}s | Quota/Bot: {per_bot_daily_quota}/day | Today Loss: {daily_loss_pct:.2f}%")

    # PRIORITY 1: Always check IN_TRADE bots FIRST so Stop-Loss never misses due to API limits!
    ordered_bots = sorted(active_bots, key=lambda b: 0 if b.get("in_trade") else 1)

    for bot in ordered_bots:
        bot_id = bot["id"]
        name = bot["name"]
        pair = bot["pair"]
        balance = float(bot.get("balance") or 0)
        initial_cap = float(bot.get("initial_capital") or 500)
        withdrawable = float(bot.get("withdrawable_profit") or 0)
        peak_pnl = float(bot.get("peak_pnl_pct") or 0)
        xp = int(bot.get("xp") or 0)
        in_trade = bool(bot.get("in_trade"))
        entry_price = float(bot.get("entry_price") or 0)

        if balance < 150 and not in_trade:
            supabase.table("bots").update({"status": "DEAD"}).eq("id", bot_id).execute()
            continue

        data = get_market_data(pair, api_delay=dynamic_api_delay)
        if not data:
            continue
        price = data["price"]

        # PRIORITY EXIT CHECK (Stop-Loss & Trailing Profit Lock)
        if in_trade:
            pnl_pct = ((price - entry_price) / entry_price) * 100
            new_peak = max(peak_pnl, pnl_pct)
            active_sl = get_trailing_sl_from_peak(new_peak)

            print(f"[EXIT CHECK] {name} ({pair}) | PnL: {pnl_pct:.2f}% | Peak: {new_peak:.2f}% | SL: {active_sl:.2f}%")

            if pnl_pct <= active_sl:
                trade_size = balance * 0.85
                trade_pnl = round(trade_size * (pnl_pct / 100), 2)

                if trade_pnl > 0:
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

                supabase.table("trades").insert({
                    "bot_name": name, "pair": pair, "side": "BUY -> SELL",
                    "entry_price": entry_price, "exit_price": price,
                    "pnl": trade_pnl, "status": reason
                }).execute()

                if new_balance >= (initial_cap + 500) and new_status != "DEAD":
                    child_pair = pick_diversified_coin(bots)
                    child_name = f"{name.split(' (')[0]} Child ({child_pair})"
                    new_balance = round(new_balance - 500, 2)
                    supabase.table("bots").insert({
                        "name": child_name, "pair": child_pair,
                        "initial_capital": 500, "balance": 500, "profit": 0,
                        "withdrawable_profit": 0, "peak_pnl_pct": 0, "xp": 0,
                        "in_trade": False, "entry_price": 0, "status": "SCANNING"
                    }).execute()

                supabase.table("bots").update({
                    "in_trade": False, "entry_price": 0, "peak_pnl_pct": 0,
                    "balance": new_balance, "withdrawable_profit": new_withdrawable,
                    "profit": total_profit, "xp": new_xp, "status": new_status
                }).eq("id", bot_id).execute()
            elif new_peak > peak_pnl:
                supabase.table("bots").update({"peak_pnl_pct": round(new_peak, 2)}).eq("id", bot_id).execute()

        # PRIORITY 2: NEW ENTRY SCANNING (Only if within Daily Loss & Distributed Quota)
        else:
            if daily_loss_pct >= DAILY_MAX_LOSS_PCT:
                print(f"[KILL-SWITCH] Daily loss {daily_loss_pct:.2f}% reached limit. Pausing new entries today.")
                continue
            if total_today_trades >= MAX_DAILY_TRADES_TOTAL or bot_trade_counts.get(name, 0) >= per_bot_daily_quota:
                print(f"[QUOTA FULL] {name} reached its daily distributed trade quota ({per_bot_daily_quota}).")
                continue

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
                supabase.table("bots").update({
                    "in_trade": True, "entry_price": price,
                    "peak_pnl_pct": 0, "status": "IN_TRADE"
                }).eq("id", bot_id).execute()
                total_today_trades += 1
                bot_trade_counts[name] = bot_trade_counts.get(name, 0) + 1

if __name__ == "__main__":
    run_bots()
