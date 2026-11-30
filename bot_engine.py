import os
import time
import math
import hmac
import hashlib
import json
from datetime import datetime, timezone
import requests
from supabase import create_client, Client

SUPABASE_URL = os.environ.get("SUPABASE_URL")
SUPABASE_KEY = os.environ.get("SUPABASE_KEY")
supabase: Client = create_client(SUPABASE_URL, SUPABASE_KEY)

# One-Time Delta Exchange India Real Account Bridge
DELTA_API_KEY = os.environ.get("DELTA_API_KEY", "")
DELTA_API_SECRET = os.environ.get("DELTA_API_SECRET", "")
LIVE_TRADING = os.environ.get("LIVE_TRADING", "false").lower() == "true"

DELTA_BASE_URL = "https://api.india.delta.exchange"
BINANCE_BASE_URL = "https://api.binance.com"

# Delta Exchange India Real Charges (0.05% Entry + 0.05% Exit + 18% GST + Slippage)
TAKER_FEE_RATE = 0.0005
GST_RATE = 0.18
SLIPPAGE_BUFFER = 0.0004

MAX_DAILY_TRADES_TOTAL = 12
DAILY_MAX_LOSS_PCT = 3.5

COIN_POOL = [
    "BTCUSD", "ETHUSD", "SOLUSD", "BNBUSD",
    "XRPUSD", "DOGEUSD", "ADAUSD", "AVAXUSD"
]

BINANCE_MAP = {
    "BTCUSD": "BTCUSDT", "ETHUSD": "ETHUSDT", "SOLUSD": "SOLUSDT", "BNBUSD": "BNBUSDT",
    "XRPUSD": "XRPUSDT", "DOGEUSD": "DOGEUSDT", "ADAUSD": "ADAUSDT", "AVAXUSD": "AVAXUSDT"
}

def calculate_delta_net_pnl(trade_size, pnl_pct):
    gross_pnl = trade_size * (pnl_pct / 100.0)
    round_trip_fee = trade_size * (TAKER_FEE_RATE * 2)
    gst_on_fee = round_trip_fee * GST_RATE
    slippage_cost = trade_size * SLIPPAGE_BUFFER
    total_charges = round(round_trip_fee + gst_on_fee + slippage_cost, 2)
    return round(gross_pnl - total_charges, 2), total_charges

def send_delta_real_order(symbol, side, size_inr, stop_loss_price=None):
    """Places real order on Delta Exchange India with exchange-side 0.01s Stop-Loss."""
    if not LIVE_TRADING or not DELTA_API_KEY or not DELTA_API_SECRET:
        return {"mode": "PAPER", "status": "SIMULATED_OK"}
    try:
        timestamp = str(int(time.time()))
        method = "POST"
        path = "/v2/orders"
        payload = {
            "product_symbol": symbol,
            "size": max(1, int(size_inr / 100)),
            "side": side.lower(),
            "order_type": "market_order"
        }
        if stop_loss_price:
            payload["bracket_stop_loss_price"] = str(round(stop_loss_price, 2))
            payload["bracket_stop_loss_limit_price"] = str(round(stop_loss_price * 0.997, 2))

        body = json.dumps(payload)
        sig_data = method + timestamp + path + body
        signature = hmac.new(DELTA_API_SECRET.encode(), sig_data.encode(), hashlib.sha256).hexdigest()
        headers = {
            "api-key": DELTA_API_KEY,
            "timestamp": timestamp,
            "signature": signature,
            "Content-Type": "application/json"
        }
        return requests.post(DELTA_BASE_URL + path, headers=headers, data=body, timeout=6).json()
    except Exception as e:
        print(f"Delta Live Order Error: {e}")
        return None

def get_fast_live_prices():
    """Fetches real-time prices for all pairs in 1 single API call (Ultra-Fast 10s tick check)."""
    prices = {}
    try:
        res = requests.get(f"{DELTA_BASE_URL}/v2/tickers", timeout=5).json()
        for item in res.get("result", []):
            sym = item.get("symbol")
            if sym in COIN_POOL:
                prices[sym] = float(item.get("close") or item.get("mark_price") or 0)
        if len(prices) >= 4:
            return prices
    except Exception:
        pass

    try:
        res = requests.get(f"{BINANCE_BASE_URL}/api/v3/ticker/price", timeout=5).json()
        rev_map = {v: k for k, v in BINANCE_MAP.items()}
        for item in res:
            if item.get("symbol") in rev_map:
                prices[rev_map[item["symbol"]]] = float(item["price"])
    except Exception as e:
        print(f"Fast price fetch error: {e}")
    return prices

def get_candles(pair, resolution, count=30):
    try:
        now = int(time.time())
        sec = 3600 if resolution == "1h" else 300
        start = now - (count + 10) * sec
        res = requests.get(
            f"{DELTA_BASE_URL}/v2/history/candles",
            params={"resolution": resolution, "symbol": pair, "start": start, "end": now},
            timeout=6
        ).json()
        candles = res.get("result", [])
        if len(candles) >= 21:
            candles.sort(key=lambda x: x["time"])
            return [{"close": float(c["close"]), "high": float(c["high"]), "low": float(c["low"]), "volume": float(c["volume"])} for c in candles]
    except Exception:
        pass

    try:
        symbol = BINANCE_MAP.get(pair, "BTCUSDT")
        res = requests.get(
            f"{BINANCE_BASE_URL}/api/v3/klines",
            params={"symbol": symbol, "interval": resolution, "limit": count},
            timeout=6
        ).json()
        if isinstance(res, list) and len(res) >= 21:
            return [{"close": float(c[4]), "high": float(c[2]), "low": float(c[3]), "volume": float(c[5])} for c in res]
    except Exception:
        pass
    return []

def analyze_market_regime(pair):
    """Bank-Style Adaptive Regime Detector: Switches automatically between TRENDING & SIDEWAYS strategy."""
    c1h = get_candles(pair, "1h", 25)
    c5m = get_candles(pair, "5m", 30)
    if len(c1h) < 21 or len(c5m) < 21:
        return None

    closes_1h = [c["close"] for c in c1h]
    ema9_1h = sum(closes_1h[-9:]) / 9
    ema21_1h = sum(closes_1h[-21:]) / 21
    trend_strength_pct = abs((ema9_1h - ema21_1h) / ema21_1h) * 100
    macro_bullish = ema9_1h > ema21_1h

    closes = [c["close"] for c in c5m]
    highs = [c["high"] for c in c5m]
    lows = [c["low"] for c in c5m]
    volumes = [c["volume"] for c in c5m]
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
    recent_low = min(lows[-10:-1])

    # Automatic Strategy Switching (Regime Detection)
    regime = "TRENDING" if trend_strength_pct >= 0.35 else "SIDEWAYS"

    return {
        "price": current_price,
        "regime": regime,
        "macro_bullish": macro_bullish,
        "ema9": ema9,
        "ema21": ema21,
        "rsi": rsi,
        "vol_ratio": vol_ratio,
        "recent_high": recent_high,
        "recent_low": recent_low
    }

def get_dynamic_trailing_sl(peak_pnl, regime):
    """Tighter profit-lock in Sideways markets; Uncapped rally rider in Trending markets."""
    if regime == "SIDEWAYS":
        if peak_pnl >= 1.8:
            return peak_pnl - 0.5   # Locks profit fast before sideways reversal
        elif peak_pnl >= 1.0:
            return 0.4
        return -1.4
    else:
        if peak_pnl >= 8.0:
            return peak_pnl - 2.0
        elif peak_pnl >= 4.0:
            return 2.8
        elif peak_pnl >= 1.8:
            return 1.1
        return -1.6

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

def close_trade(bot, all_bots, exit_price, pnl_pct, reason_prefix):
    bot_id = bot["id"]
    name = bot["name"]
    pair = bot["pair"]
    balance = float(bot.get("balance") or 0)
    initial_cap = float(bot.get("initial_capital") or 500)
    withdrawable = float(bot.get("withdrawable_profit") or 0)
    xp = int(bot.get("xp") or 0)
    entry_price = float(bot.get("entry_price") or 0)

    trade_size = balance * 0.85
    net_pnl, total_charges = calculate_delta_net_pnl(trade_size, pnl_pct)
    send_delta_real_order(pair, "sell", trade_size)

    if net_pnl > 0:
        vault_cut = round(net_pnl * 0.30, 2)
        bot_cut = round(net_pnl - vault_cut, 2)
        new_withdrawable = round(withdrawable + vault_cut, 2)
        new_balance = round(balance + bot_cut, 2)
        new_xp = min(xp + 1, 10)
        reason = f"{reason_prefix} (+{pnl_pct:.2f}% | Fee ₹{total_charges})"
    else:
        new_withdrawable = withdrawable
        new_balance = round(balance + net_pnl, 2)
        new_xp = max(xp - 1, -3)
        reason = f"Stop-Loss ({pnl_pct:.2f}% | Fee ₹{total_charges})"

    new_status = "DEAD" if new_balance < 150 else "SCANNING"
    total_profit = round((new_balance + new_withdrawable) - initial_cap, 2)

    supabase.table("trades").insert({
        "bot_name": name, "pair": pair, "side": "BUY -> SELL",
        "entry_price": entry_price, "exit_price": exit_price,
        "pnl": net_pnl, "fees_paid": total_charges, "status": reason
    }).execute()

    if new_balance >= (initial_cap + 500) and new_status != "DEAD":
        child_pair = pick_diversified_coin(all_bots)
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

def run_cycle():
    bots = supabase.table("bots").select("*").execute().data or []
    if not bots:
        return

    active_bots = [b for b in bots if b.get("status") not in ("PAUSED", "DEAD")]
    num_active = max(len(active_bots), 1)
    per_bot_daily_quota = max(1, math.floor(MAX_DAILY_TRADES_TOTAL / num_active))
    total_today_trades, bot_trade_counts, daily_loss_pct = get_today_stats(bots)

    # Step A: Full 5m + 1h Adaptive Regime Scan & Entry
    market_cache = {}
    ordered_bots = sorted(active_bots, key=lambda b: 0 if b.get("in_trade") else 1)

    for bot in ordered_bots:
        bot_id = bot["id"]
        name = bot["name"]
        pair = bot["pair"]
        balance = float(bot.get("balance") or 0)
        xp = int(bot.get("xp") or 0)
        in_trade = bool(bot.get("in_trade"))
        entry_price = float(bot.get("entry_price") or 0)
        peak_pnl = float(bot.get("peak_pnl_pct") or 0)

        if balance < 150 and not in_trade:
            supabase.table("bots").update({"status": "DEAD"}).eq("id", bot_id).execute()
            continue

        if pair not in market_cache:
            market_cache[pair] = analyze_market_regime(pair)
            time.sleep(0.25)
        data = market_cache[pair]
        if not data:
            continue

        price = data["price"]
        regime = data["regime"]

        if in_trade:
            pnl_pct = ((price - entry_price) / entry_price) * 100
            new_peak = max(peak_pnl, pnl_pct)
            active_sl = get_dynamic_trailing_sl(new_peak, regime)

            # Intra-Candle Reversal Guard: If profit hit +1.5% and drops 0.6% from peak, exit immediately!
            wick_reversal = (new_peak >= 1.5 and (new_peak - pnl_pct) >= 0.6)

            if pnl_pct <= active_sl or wick_reversal:
                tag = "Wick Profit Guard" if wick_reversal else f"{regime} Trail Lock"
                close_trade(bot, bots, price, pnl_pct, tag)
            elif new_peak > peak_pnl:
                supabase.table("bots").update({"peak_pnl_pct": round(new_peak, 2)}).eq("id", bot_id).execute()
        else:
            if daily_loss_pct >= DAILY_MAX_LOSS_PCT:
                continue
            if total_today_trades >= MAX_DAILY_TRADES_TOTAL or bot_trade_counts.get(name, 0) >= per_bot_daily_quota:
                continue

            min_vol = 1.35 if xp < 0 else 1.15
            if regime == "TRENDING":
                # Breakout Momentum Strategy
                signal = (
                    data["macro_bullish"]
                    and data["ema9"] > data["ema21"]
                    and 54 <= data["rsi"] <= 72
                    and data["vol_ratio"] >= min_vol
                    and price >= data["recent_high"] * 0.998
                )
            else:
                # Sideways Mean-Reversion Strategy (Buy oversold dip near support, avoid fake breakouts)
                signal = (
                    data["rsi"] <= 34
                    and price <= data["recent_low"] * 1.003
                    and data["vol_ratio"] >= 1.1
                )

            if signal:
                trade_size = balance * 0.85
                sl_pct = 0.014 if regime == "SIDEWAYS" else 0.016
                send_delta_real_order(pair, "buy", trade_size, stop_loss_price=price * (1 - sl_pct))
                supabase.table("bots").update({
                    "in_trade": True, "entry_price": price,
                    "peak_pnl_pct": 0, "status": "IN_TRADE"
                }).eq("id", bot_id).execute()
                total_today_trades += 1
                bot_trade_counts[name] = bot_trade_counts.get(name, 0) + 1

    # Step B: Ultra-Fast 10-Second Live Tick Guard (Runs 15 times = 2.5 mins of continuous protection)
    for _ in range(15):
        time.sleep(10)
        open_bots = supabase.table("bots").select("*").eq("in_trade", True).execute().data or []
        if not open_bots:
            break
        live_prices = get_fast_live_prices()
        for bot in open_bots:
            pair = bot["pair"]
            price = live_prices.get(pair)
            if not price:
                continue
            entry_price = float(bot.get("entry_price") or 0)
            peak_pnl = float(bot.get("peak_pnl_pct") or 0)
            if entry_price <= 0:
                continue

            pnl_pct = ((price - entry_price) / entry_price) * 100
            new_peak = max(peak_pnl, pnl_pct)
            regime = market_cache.get(pair, {}).get("regime", "TRENDING")
            active_sl = get_dynamic_trailing_sl(new_peak, regime)
            wick_reversal = (new_peak >= 1.5 and (new_peak - pnl_pct) >= 0.6)

            if pnl_pct <= active_sl or wick_reversal:
                tag = "10s Wick Lock" if wick_reversal else "10s Fast Trail Lock"
                close_trade(bot, bots, price, pnl_pct, tag)
            elif new_peak > peak_pnl:
                supabase.table("bots").update({"peak_pnl_pct": round(new_peak, 2)}).eq("id", bot["id"]).execute()

if __name__ == "__main__":
    run_cycle()
