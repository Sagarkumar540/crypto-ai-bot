import os
import time
import hmac
import hashlib
import json
from datetime import datetime, timezone, timedelta
import requests
from supabase import create_client, Client

# ==============================================================================
# 1. CLOUD & DELTA EXCHANGE INDIA LIFETIME CONFIGURATION
# ==============================================================================
SUPABASE_URL = os.environ.get("SUPABASE_URL")
SUPABASE_KEY = os.environ.get("SUPABASE_KEY")
supabase: Client = create_client(SUPABASE_URL, SUPABASE_KEY)

# One-Time Delta Exchange India Real Account Bridge (Activate via GitHub Secrets)
DELTA_API_KEY = os.environ.get("DELTA_API_KEY", "")
DELTA_API_SECRET = os.environ.get("DELTA_API_SECRET", "")
LIVE_TRADING = os.environ.get("LIVE_TRADING", "false").lower() == "true"
USD_INR_RATE = float(os.environ.get("USD_INR_RATE", "86.0"))

DELTA_BASE_URL = "https://api.india.delta.exchange"
BINANCE_BASE_URL = "https://api.binance.com"

HTTP = requests.Session()
HTTP.headers.update({"User-Agent": "DeltaAutonomousQuantBrain/4.0"})

# Delta Exchange India Real Fee Structure
MAKER_FEE_RATE = 0.0002          # 0.02% LIMIT_MAKER (Post-Only Entry / TP)
TAKER_FEE_RATE = 0.0005          # 0.05% MARKET (Stop-Loss / Emergency Exit)
GST_RATE = 0.18                  # 18% GST on Exchange Fees
SLIPPAGE_BUFFER = 0.0003         # 0.03% Slippage Buffer on Market Exits

# Lifetime Safety, Diversification & Self-Scaling Constants (NO DAILY TRADE CAP!)
MAX_FLEET_BOTS = 15              # Hard Cap: 1 Coin = 1 Bot across Top 15 Liquid Pairs
SL_COOLDOWN_MINUTES = 15         # Anti-revenge cooldown ONLY after a Stop-Loss
BOT_DAILY_CIRCUIT_LOSS_PCT = 3.0 # 12h pause ONLY if daily realized loss >= 3%
CIRCUIT_PAUSE_HOURS = 12
SURVIVAL_DRAWDOWN_PCT = 10.0     # Cut risk to 0.5% until 50% of drawdown recovers
ZOMBIE_HOURS = 36                # Close stagnant trade after 36h
MAX_SAME_DIR_EXPOSURE = 0.50     # Anti-Crash 50% Combined Fleet Margin Cap
SURVIVAL_MIN_BALANCE = 150.0     # Below ₹150 -> Bot marked DEAD
MAX_CYCLE_SECONDS = 210          # Hard stop at 3.5 mins (zero cron overlap risk)

FALLBACK_COINS = [
    "BTCUSD", "ETHUSD", "SOLUSD", "BNBUSD", "XRPUSD",
    "DOGEUSD", "ADAUSD", "AVAXUSD", "LINKUSD", "DOTUSD",
    "LTCUSD", "UNIUSD", "BCHUSD", "NEARUSD", "SUIUSD"
]


# ==============================================================================
# 2. CAPITAL-ADAPTIVE 4-TIER ENGINE (AUTO-SCALES UP & DOWN WITH BALANCE)
# ==============================================================================
def get_capital_tier(balance, fleet_full=False):
    """
    Dynamically adapts risk, leverage, spread filter, liquidity depth, vault lock,
    and TWAP order splitting as a bot's capital grows or shrinks.
    """
    if balance >= 100000:
        tier = {
            "name": "WHALE",
            "base_risk_pct": 0.75,
            "max_leverage": 2,
            "max_spread_pct": 0.08,
            "vault_share": 0.45,
            "pool_depth": 8,
            "split_chunks": 3
        }
    elif balance >= 25000:
        tier = {
            "name": "PRO",
            "base_risk_pct": 1.00,
            "max_leverage": 2,
            "max_spread_pct": 0.10,
            "vault_share": 0.35,
            "pool_depth": 10,
            "split_chunks": 2
        }
    elif balance >= 2500:
        tier = {
            "name": "GROWTH",
            "base_risk_pct": 1.25,
            "max_leverage": 3,
            "max_spread_pct": 0.12,
            "vault_share": 0.30,
            "pool_depth": 15,
            "split_chunks": 1
        }
    else:
        tier = {
            "name": "MICRO",
            "base_risk_pct": 1.50,
            "max_leverage": 3,
            "max_spread_pct": 0.15,
            "vault_share": 0.25,
            "pool_depth": 15,
            "split_chunks": 1
        }

    # Once all 15 coins have 1 specialist bot, stop spawning and send +10% extra profit to Safe Vault
    if fleet_full:
        tier["vault_share"] = min(0.50, round(tier["vault_share"] + 0.10, 2))
    return tier


# ==============================================================================
# 3. RETRY-SAFE & SCHEMA-SAFE DATABASE HELPERS
# ==============================================================================
def log_decision(payload):
    """Strict JSON Audit Log visible in GitHub Actions."""
    print(json.dumps(payload, default=str))


def db_retry(fn, retries=3):
    for attempt in range(retries):
        try:
            return fn()
        except Exception as e:
            if attempt == retries - 1:
                raise e
            time.sleep(1.0 * (attempt + 1))
    return None


def safe_update_bot(bot_row, updates):
    valid = {k: v for k, v in updates.items() if k in bot_row}
    if not valid:
        return
    db_retry(lambda: supabase.table("bots").update(valid).eq("id", bot_row["id"]).execute())
    bot_row.update(valid)


def safe_insert_bot(all_bots, new_bot):
    if all_bots:
        valid_cols = set(all_bots[0].keys()) - {"id", "created_at"}
        payload = {k: v for k, v in new_bot.items() if k in valid_cols}
    else:
        payload = new_bot
    res = db_retry(lambda: supabase.table("bots").insert(payload).execute())
    if res and getattr(res, "data", None):
        all_bots.append(res.data[0])
    else:
        all_bots.append(payload)


def safe_insert_trade(bot_name, pair, side, entry_price, exit_price, pnl, fees_paid, status):
    record = {
        "bot_name": bot_name,
        "pair": pair,
        "side": side,
        "entry_price": round(float(entry_price), 6),
        "exit_price": round(float(exit_price), 6),
        "pnl": round(float(pnl), 2),
        "fees_paid": round(float(fees_paid), 2),
        "status": status
    }
    try:
        db_retry(lambda: supabase.table("trades").insert(record).execute())
    except Exception:
        record.pop("fees_paid", None)
        db_retry(lambda: supabase.table("trades").insert(record).execute())


def parse_iso_utc(ts_str):
    if not ts_str:
        return None
    try:
        return datetime.fromisoformat(str(ts_str).replace("Z", "+00:00"))
    except Exception:
        return None


def parse_memory(raw_mem):
    if isinstance(raw_mem, dict):
        return raw_mem
    if isinstance(raw_mem, str):
        try:
            data = json.loads(raw_mem)
            return data if isinstance(data, dict) else {}
        except Exception:
            return {}
    return {}


# ==============================================================================
# 4. DELTA EXCHANGE REAL FEES & PRODUCTION LIVE EXECUTION BRIDGE (TWAP READY)
# ==============================================================================
def calculate_net_pnl(notional_inr, pnl_pct, exit_is_maker=False):
    """Exact Delta Exchange India Net P&L after Maker/Taker fees, 18% GST & Slippage."""
    gross_pnl = notional_inr * (pnl_pct / 100.0)
    entry_fee = notional_inr * MAKER_FEE_RATE
    exit_fee = notional_inr * (MAKER_FEE_RATE if exit_is_maker else TAKER_FEE_RATE)
    total_fee = entry_fee + exit_fee
    gst = total_fee * GST_RATE
    slippage = 0.0 if exit_is_maker else (notional_inr * SLIPPAGE_BUFFER)
    total_charges = round(total_fee + gst + slippage, 2)
    return round(gross_pnl - total_charges, 2), total_charges


def delta_signed_request(method, path, payload=None):
    if not LIVE_TRADING or not DELTA_API_KEY or not DELTA_API_SECRET:
        return {"success": True, "mode": "PAPER"}
    try:
        timestamp = str(int(time.time()))
        body = json.dumps(payload, separators=(",", ":")) if payload else ""
        sig_data = method.upper() + timestamp + path + body
        signature = hmac.new(DELTA_API_SECRET.encode(), sig_data.encode(), hashlib.sha256).hexdigest()
        headers = {
            "api-key": DELTA_API_KEY,
            "timestamp": timestamp,
            "signature": signature,
            "Content-Type": "application/json"
        }
        url = DELTA_BASE_URL + path
        if method.upper() == "POST":
            return HTTP.post(url, headers=headers, data=body, timeout=8).json()
        return HTTP.get(url, headers=headers, timeout=8).json()
    except Exception as e:
        print(f"Delta Signed API Error ({path}): {e}")
        return {"success": False, "error": str(e)}


def send_delta_order(symbol, side, notional_inr, ticker_info=None, order_type="LIMIT_MAKER", price=None, sl_price=None, leverage=2, split_chunks=1):
    """
    Production Delta Exchange India Order Bridge:
    - Sets isolated leverage before entry
    - Uses Post-Only LIMIT_MAKER at best_bid/best_ask (avoids book-cross rejections)
    - Uses TWAP order splitting for PRO/WHALE tiers (reduces large-order slippage)
    - Uses MARKET only for Stop-Loss / emergency exits
    """
    if not LIVE_TRADING or not DELTA_API_KEY or not DELTA_API_SECRET:
        return {"success": True, "mode": "PAPER", "filled_ratio": 1.0}

    t_info = ticker_info or {}
    product_id = t_info.get("product_id")
    ref_price = float(price or t_info.get("price") or 0)
    contract_val = float(t_info.get("contract_value") or 0)

    notional_usd = notional_inr / max(USD_INR_RATE, 1.0)
    if ref_price > 0 and contract_val > 0:
        total_contracts = max(1, int(notional_usd / (ref_price * contract_val)))
    else:
        total_contracts = max(1, int(notional_inr / 100.0))

    if product_id and sl_price:
        delta_signed_request("POST", f"/v2/products/{product_id}/orders/leverage", {"leverage": str(leverage)})

    # Only split when order is large enough to divide cleanly into chunks
    chunks = split_chunks if (order_type == "LIMIT_MAKER" and split_chunks > 1 and total_contracts >= split_chunks * 2) else 1
    chunk_size = max(1, total_contracts // chunks)
    remainder = total_contracts - (chunk_size * chunks)

    filled_contracts = 0
    last_res = None
    for i in range(chunks):
        sz = chunk_size + (remainder if i == chunks - 1 else 0)
        payload = {
            "product_symbol": symbol,
            "size": sz,
            "side": side.lower(),
            "order_type": "limit_order" if order_type == "LIMIT_MAKER" else "market_order"
        }
        if order_type == "LIMIT_MAKER" and ref_price > 0:
            if side.lower() == "buy":
                maker_px = float(t_info.get("bid") or (ref_price * 0.9998))
            else:
                maker_px = float(t_info.get("ask") or (ref_price * 1.0002))
            payload["limit_price"] = str(round(maker_px, 4))
            payload["post_only"] = True

        if sl_price:
            payload["bracket_stop_loss_price"] = str(round(sl_price, 4))
            offset = 0.997 if side.lower() == "buy" else 1.003
            payload["bracket_stop_loss_limit_price"] = str(round(sl_price * offset, 4))

        last_res = delta_signed_request("POST", "/v2/orders", payload)
        if last_res and last_res.get("success", False):
            filled_contracts += sz
        if chunks > 1 and i < chunks - 1:
            time.sleep(1.2)

    if filled_contracts > 0:
        return {"success": True, "filled_ratio": filled_contracts / max(total_contracts, 1), "raw": last_res}
    return last_res or {"success": False, "error": "Order rejected"}


# ==============================================================================
# 5. DYNAMIC TOP-15 LIQUID POOL & TECHNICAL INDICATORS
# ==============================================================================
def fetch_live_market_snapshot():
    """
    Dynamically discovers the Top 15 highest 24h-volume Perpetual pairs on
    Delta Exchange India with tight spreads (<= 0.15%), Funding Rates & OI.
    Seamless Binance fallback ensures 100% uptime.
    """
    tickers = {}
    top_pairs = []

    try:
        res = HTTP.get(f"{DELTA_BASE_URL}/v2/tickers", timeout=7).json()
        items = res.get("result", [])
        candidates = []
        for item in items:
            sym = item.get("symbol", "")
            ctype = str(item.get("contract_type", "")).lower()
            if not sym.endswith("USD") or ("perpetual" not in ctype and sym not in FALLBACK_COINS):
                continue

            price = float(item.get("close") or item.get("mark_price") or 0)
            vol_usd = float(item.get("turnover_usd") or item.get("volume") or 0)
            quotes = item.get("quotes") or {}
            bid = float(quotes.get("best_bid") or price)
            ask = float(quotes.get("best_ask") or price)
            spread_pct = ((ask - bid) / ask * 100.0) if (ask > 0 and bid > 0 and ask >= bid) else 0.0
            funding_rate = float(item.get("funding_rate") or 0)
            oi = float(item.get("oi_value_usd") or item.get("oi") or 0)
            contract_value = float(item.get("contract_value") or 0)
            product_id = item.get("product_id")

            info = {
                "price": price,
                "bid": bid,
                "ask": ask,
                "volume": vol_usd,
                "spread_pct": spread_pct,
                "funding_rate": funding_rate,
                "oi": oi,
                "contract_value": contract_value,
                "product_id": product_id,
                "source": "DELTA"
            }
            tickers[sym] = info
            if price > 0 and vol_usd > 0 and spread_pct <= 0.15:
                candidates.append((vol_usd, sym))

        candidates.sort(reverse=True)
        top_pairs = [sym for _, sym in candidates[:MAX_FLEET_BOTS]]
        if len(top_pairs) >= 5:
            return tickers, top_pairs
    except Exception as e:
        print(f"Delta snapshot fallback triggered: {e}")

    try:
        res = HTTP.get(f"{BINANCE_BASE_URL}/api/v3/ticker/24hr", timeout=7).json()
        candidates = []
        if isinstance(res, list):
            for item in res:
                raw_sym = item.get("symbol", "")
                if not raw_sym.endswith("USDT"):
                    continue
                pair = raw_sym.replace("USDT", "USD")
                price = float(item.get("lastPrice") or 0)
                vol_usd = float(item.get("quoteVolume") or 0)
                bid = float(item.get("bidPrice") or price)
                ask = float(item.get("askPrice") or price)
                spread_pct = ((ask - bid) / ask * 100.0) if (ask > 0 and bid > 0 and ask >= bid) else 0.0

                info = {
                    "price": price,
                    "bid": bid,
                    "ask": ask,
                    "volume": vol_usd,
                    "spread_pct": spread_pct,
                    "funding_rate": 0.0,
                    "oi": 0.0,
                    "contract_value": 0.0,
                    "product_id": None,
                    "source": "BINANCE_FALLBACK"
                }
                tickers[pair] = info
                if pair in FALLBACK_COINS or (price > 0 and vol_usd > 50_000_000 and spread_pct <= 0.15):
                    candidates.append((vol_usd, pair))
        candidates.sort(reverse=True)
        top_pairs = [sym for _, sym in candidates[:MAX_FLEET_BOTS]] or FALLBACK_COINS[:MAX_FLEET_BOTS]
    except Exception as e:
        print(f"Binance snapshot error: {e}")
        top_pairs = FALLBACK_COINS[:MAX_FLEET_BOTS]

    return tickers, top_pairs


def get_candles(pair, resolution, count=48):
    now = int(time.time())
    sec = 3600 if resolution == "1h" else 300
    try:
        start = now - (count + 8) * sec
        res = HTTP.get(
            f"{DELTA_BASE_URL}/v2/history/candles",
            params={"resolution": resolution, "symbol": pair, "start": start, "end": now},
            timeout=6
        ).json()
        candles = res.get("result", [])
        if len(candles) >= 24:
            candles.sort(key=lambda x: x["time"])
            return [{
                "time": int(c["time"]),
                "open": float(c["open"]),
                "high": float(c["high"]),
                "low": float(c["low"]),
                "close": float(c["close"]),
                "volume": float(c["volume"])
            } for c in candles]
    except Exception:
        pass

    try:
        bsym = pair.replace("USD", "USDT")
        res = HTTP.get(
            f"{BINANCE_BASE_URL}/api/v3/klines",
            params={"symbol": bsym, "interval": resolution, "limit": count},
            timeout=6
        ).json()
        if isinstance(res, list) and len(res) >= 24:
            return [{
                "time": int(c[0] // 1000),
                "open": float(c[1]),
                "high": float(c[2]),
                "low": float(c[3]),
                "close": float(c[4]),
                "volume": float(c[5])
            } for c in res]
    except Exception:
        pass
    return []


def compute_ema(values, period):
    if not values:
        return 0.0
    if len(values) < period:
        return sum(values) / len(values)
    k = 2.0 / (period + 1)
    ema = sum(values[:period]) / period
    for v in values[period:]:
        ema = (v * k) + (ema * (1.0 - k))
    return ema


def compute_atr(candles, period=14):
    if len(candles) < period + 2:
        return 0.0
    trs = []
    for i in range(1, len(candles)):
        h, l, pc = candles[i]["high"], candles[i]["low"], candles[i - 1]["close"]
        trs.append(max(h - l, abs(h - pc), abs(l - pc)))
    return sum(trs[-period:]) / period


def compute_rsi(closes, period=14):
    if len(closes) < period + 1:
        return 50.0
    gains, losses = [], []
    for i in range(1, period + 1):
        diff = closes[-i] - closes[-i - 1]
        (gains if diff >= 0 else losses).append(abs(diff))
    avg_gain = (sum(gains) / period) or 1e-6
    avg_loss = (sum(losses) / period) or 1e-6
    return 100.0 - (100.0 / (1.0 + avg_gain / avg_loss))


# ==============================================================================
# 6. BLACK-SWAN GUARD, REGIME CLASSIFIER, 10-PT CONFLUENCE & SELF-EVOLUTION
# ==============================================================================
def analyze_pair(pair, ticker_info):
    """
    Runs Black-Swan & Data Sanity Guard first, then HTF (1H + synthetic 4H) +
    LTF (5m) Regime Classification & Institutional Stop-Hunt Trap Detection.
    """
    if not ticker_info or ticker_info.get("price", 0) <= 0:
        return {"emergency": True, "reason": "Stale or zero ticker price"}

    spread_pct = ticker_info.get("spread_pct", 0.0)
    if spread_pct > 0.15:
        return {"emergency": True, "reason": f"Abnormal spread {spread_pct:.3f}% > 0.15%"}

    c1h = get_candles(pair, "1h", 48)
    c5m = get_candles(pair, "5m", 45)
    if len(c1h) < 24 or len(c5m) < 25:
        return {"emergency": True, "reason": "Insufficient candle history"}

    latest = c5m[-1]
    now_ts = int(time.time())
    if latest["volume"] <= 0 or (now_ts - latest["time"]) > 1800:
        return {"emergency": True, "reason": "Zero volume or stale candle feed (>30m)"}

    candle_move_pct = abs(latest["close"] - latest["open"]) / max(latest["open"], 1e-6) * 100.0
    if candle_move_pct > 8.0:
        return {"emergency": True, "reason": f"Black-Swan 5m move {candle_move_pct:.2f}% > 8%"}

    closes_1h = [c["close"] for c in c1h]
    ema9_1h = compute_ema(closes_1h, 9)
    ema21_1h = compute_ema(closes_1h, 21)
    trend_strength_1h = abs((ema9_1h - ema21_1h) / max(ema21_1h, 1e-6)) * 100.0

    c4h_closes = [closes_1h[i] for i in range(3, len(closes_1h), 4)]
    ema_fast_4h = compute_ema(c4h_closes, 3) if len(c4h_closes) >= 6 else ema9_1h
    ema_slow_4h = compute_ema(c4h_closes, 6) if len(c4h_closes) >= 6 else ema21_1h

    if ema9_1h > ema21_1h and ema_fast_4h >= ema_slow_4h * 0.998:
        htf_bias = "Bullish"
    elif ema9_1h < ema21_1h and ema_fast_4h <= ema_slow_4h * 1.002:
        htf_bias = "Bearish"
    else:
        htf_bias = "Neutral"

    closes = [c["close"] for c in c5m]
    highs = [c["high"] for c in c5m]
    lows = [c["low"] for c in c5m]
    vols = [c["volume"] for c in c5m]
    price = ticker_info["price"] or closes[-1]

    ema9 = compute_ema(closes, 9)
    ema21 = compute_ema(closes, 21)
    rsi = compute_rsi(closes, 14)
    atr = compute_atr(c5m, 14)
    atr_prev = compute_atr(c5m[:-10], 14) or atr
    atr_ratio = (atr / atr_prev) if atr_prev > 0 else 1.0
    atr_pct = (atr / max(price, 1e-6)) * 100.0

    avg_vol = (sum(vols[-16:-1]) / 15) or 1.0
    vol_ratio = vols[-1] / avg_vol
    swing_high = max(highs[-16:-1])
    swing_low = min(lows[-16:-1])

    body = abs(latest["close"] - latest["open"]) or (price * 0.0002)
    upper_wick = latest["high"] - max(latest["open"], latest["close"])
    lower_wick = min(latest["open"], latest["close"]) - latest["low"]

    bearish_sweep = (latest["high"] > swing_high and latest["close"] < swing_high and upper_wick > 1.8 * body and vol_ratio >= 1.3)
    bullish_sweep = (latest["low"] < swing_low and latest["close"] > swing_low and lower_wick > 1.8 * body and vol_ratio >= 1.3)

    funding_rate = ticker_info.get("funding_rate", 0.0)
    extreme_long_funding = funding_rate > 0.08
    extreme_short_funding = funding_rate < -0.08

    if atr_ratio >= 2.1 or atr_pct >= 1.8:
        regime = "High_Volatility"
    elif bearish_sweep or bullish_sweep:
        regime = "Manipulation_Trap"
    elif trend_strength_1h >= 0.28 and htf_bias != "Neutral":
        regime = "Trending"
    else:
        regime = "Ranging"

    return {
        "emergency": False,
        "price": price,
        "regime": regime,
        "htf_bias": htf_bias,
        "ema9": ema9,
        "ema21": ema21,
        "rsi": rsi,
        "atr": atr,
        "atr_pct": atr_pct,
        "vol_ratio": vol_ratio,
        "swing_high": swing_high,
        "swing_low": swing_low,
        "bearish_sweep": bearish_sweep,
        "bullish_sweep": bullish_sweep,
        "funding_rate": funding_rate,
        "extreme_long_funding": extreme_long_funding,
        "extreme_short_funding": extreme_short_funding,
        "spread_pct": spread_pct,
        "volume_usd": ticker_info.get("volume", 0.0)
    }


def get_evolution_setup(evo_mem, regime):
    default = {"pnls": [], "weight": 1.0, "risk_mult": 1.0, "pf": 1.5, "win_rate": 50.0}
    raw = evo_mem.get(regime)
    data = dict(raw) if isinstance(raw, dict) else dict(default)
    for k, v in default.items():
        data.setdefault(k, v)
    return data


def record_evolution_trade(evo_mem, regime, net_pnl):
    """Lifetime Self-Evolution Loop: Audits every 20 closed trades per setup."""
    setup = get_evolution_setup(evo_mem, regime)
    pnls = (setup["pnls"] + [round(float(net_pnl), 2)])[-20:]
    setup["pnls"] = pnls

    wins = [x for x in pnls if x > 0]
    losses = [abs(x) for x in pnls if x < 0]
    setup["win_rate"] = round((len(wins) / len(pnls)) * 100.0, 1) if pnls else 50.0

    gross_profit = sum(wins)
    gross_loss = sum(losses)
    pf = round(gross_profit / gross_loss, 2) if gross_loss > 0 else (3.0 if gross_profit > 0 else 1.0)
    setup["pf"] = pf

    if len(pnls) >= 20:
        if pf < 1.25:
            setup["weight"] = 0.5
            setup["risk_mult"] = 0.25   # Micro-risk testing until PF > 1.5
        elif pf > 1.8:
            setup["weight"] = 1.0
            setup["risk_mult"] = 1.20   # Boosted allocation (scaled cleanly to Capital Tier)
        elif pf >= 1.5:
            setup["weight"] = 1.0
            setup["risk_mult"] = 1.00

    evo_mem[regime] = setup
    return evo_mem


def update_survival_state(evo_mem, new_balance, new_ath):
    """Enters SURVIVAL (0.5% risk) at >= 10% drawdown; exits only after 50% recovery."""
    state = evo_mem.get("_survival")
    if not isinstance(state, dict):
        state = {"active": False, "trough": new_balance}

    drawdown_pct = ((new_ath - new_balance) / max(new_ath, 1.0)) * 100.0
    if not state["active"]:
        if drawdown_pct >= SURVIVAL_DRAWDOWN_PCT:
            state["active"] = True
            state["trough"] = new_balance
    else:
        state["trough"] = min(float(state.get("trough", new_balance)), new_balance)
        recovery_target = state["trough"] + 0.5 * (new_ath - state["trough"])
        if new_balance >= recovery_target or drawdown_pct < 2.0:
            state["active"] = False
            state["trough"] = new_balance

    evo_mem["_survival"] = state
    return evo_mem


def evaluate_entry_signal(data, evo_mem, tier):
    """
    10-Point Confluence Scoring + Capital-Tier Spread Guard + 4x Fee Clearance + Funding Guard.
    """
    if data["spread_pct"] > tier["max_spread_pct"]:
        return None

    regime = data["regime"]
    htf_bias = data["htf_bias"]
    price = data["price"]
    atr = max(data["atr"], price * 0.004)
    setup_evo = get_evolution_setup(evo_mem, regime)
    evo_weight = setup_evo["weight"]

    direction = None
    htf_pts = 0.0
    liq_pts = 0.0
    vol_pts = 0.0
    reason_parts = []

    if regime == "Manipulation_Trap":
        if data["bullish_sweep"]:
            direction = "LONG"
            liq_pts = 3.0
            htf_pts = 3.0 if htf_bias != "Bearish" else 2.0
            vol_pts = 2.0 if data["vol_ratio"] >= 1.3 else 1.0
            reason_parts.append("Bullish stop-hunt sweep reclaimed")
        elif data["bearish_sweep"]:
            direction = "SHORT"
            liq_pts = 3.0
            htf_pts = 3.0 if htf_bias != "Bullish" else 2.0
            vol_pts = 2.0 if data["vol_ratio"] >= 1.3 else 1.0
            reason_parts.append("Bearish stop-hunt sweep rejected")

    elif regime == "Trending":
        if htf_bias == "Bullish" and data["ema9"] > data["ema21"]:
            direction = "LONG"
            htf_pts = 3.0
            near_level = (price <= data["ema9"] * 1.005 and price >= data["ema21"] * 0.995) or (price >= data["swing_high"] * 0.996)
            liq_pts = 3.0 if near_level else 1.5
            vol_pts = 2.0 if (46 <= data["rsi"] <= 73 and data["vol_ratio"] >= 1.05) else 1.0
            reason_parts.append("HTF Bullish pullback/breakout")
        elif htf_bias == "Bearish" and data["ema9"] < data["ema21"]:
            direction = "SHORT"
            htf_pts = 3.0
            near_level = (price >= data["ema9"] * 0.995 and price <= data["ema21"] * 1.005) or (price <= data["swing_low"] * 1.004)
            liq_pts = 3.0 if near_level else 1.5
            vol_pts = 2.0 if (27 <= data["rsi"] <= 54 and data["vol_ratio"] >= 1.05) else 1.0
            reason_parts.append("HTF Bearish pullback/breakdown")

    elif regime == "Ranging":
        if data["rsi"] <= 42 and price <= data["swing_low"] * 1.006:
            direction = "LONG"
            htf_pts = 3.0 if htf_bias != "Bearish" else 2.0
            liq_pts = 3.0
            vol_pts = 2.0 if data["vol_ratio"] >= 0.95 else 1.0
            reason_parts.append("Range support mean-reversion bounce")
        elif data["rsi"] >= 58 and price >= data["swing_high"] * 0.994:
            direction = "SHORT"
            htf_pts = 3.0 if htf_bias != "Bullish" else 2.0
            liq_pts = 3.0
            vol_pts = 2.0 if data["vol_ratio"] >= 0.95 else 1.0
            reason_parts.append("Range resistance mean-reversion fade")

    elif regime == "High_Volatility":
        if data["bullish_sweep"]:
            direction = "LONG"
            htf_pts, liq_pts, vol_pts = 2.5, 3.0, 2.0
            reason_parts.append("High-Vol post-sweep long (50% size)")
        elif data["bearish_sweep"]:
            direction = "SHORT"
            htf_pts, liq_pts, vol_pts = 2.5, 3.0, 2.0
            reason_parts.append("High-Vol post-sweep short (50% size)")

    if not direction:
        return None

    if direction == "LONG" and data["extreme_long_funding"]:
        return None
    if direction == "SHORT" and data["extreme_short_funding"]:
        return None

    # Dynamic ATR Stop-Loss (Bounded 0.9% - 3.0%)
    atr_mult = 2.0 if regime == "High_Volatility" else 1.5
    sl_dist_pct = max(0.009, min((atr * atr_mult) / price, 0.030))

    if direction == "LONG":
        sl_price = price * (1.0 - sl_dist_pct)
        tp1_price = price * (1.0 + sl_dist_pct * 1.5)
        tp2_price = price * (1.0 + sl_dist_pct * 2.5)
    else:
        sl_price = price * (1.0 + sl_dist_pct)
        tp1_price = price * (1.0 - sl_dist_pct * 1.5)
        tp2_price = price * (1.0 - sl_dist_pct * 2.5)

    # 4x Fee Clearance Filter
    round_trip_cost_pct = ((MAKER_FEE_RATE * 2) * (1.0 + GST_RATE) + SLIPPAGE_BUFFER) * 100.0
    tp1_profit_pct = sl_dist_pct * 1.5 * 100.0
    if tp1_profit_pct < (4.0 * round_trip_cost_pct):
        return None

    avg_gross_r = (0.40 * 1.5) + (0.30 * 2.5) + (0.30 * 3.5)
    net_rr = round(((avg_gross_r * sl_dist_pct * 100.0) - round_trip_cost_pct) / (sl_dist_pct * 100.0 + round_trip_cost_pct), 2)
    rr_pts = 2.0 if net_rr >= 2.0 else 0.0

    total_score = round((htf_pts * evo_weight) + liq_pts + vol_pts + rr_pts, 1)
    if total_score < 7.0:
        return None

    # Capital-Tier Leverage Cap + Liquidation >= 3x SL safety rule
    max_lev_for_sl = int(0.90 / (3.0 * sl_dist_pct))
    leverage = max(1, min(max_lev_for_sl, tier["max_leverage"]))

    tier_risk_pct = round(min(1.50, tier["base_risk_pct"] * setup_evo["risk_mult"]), 2)

    return {
        "direction": direction,
        "regime": regime,
        "htf_bias": htf_bias,
        "score": min(10.0, total_score),
        "entry_price": price,
        "sl_price": sl_price,
        "tp1_price": tp1_price,
        "tp2_price": tp2_price,
        "sl_dist_pct": sl_dist_pct,
        "leverage": leverage,
        "net_rr": net_rr,
        "tier_risk_pct": tier_risk_pct,
        "reason": f"[{tier['name']}] {', '.join(reason_parts)} | Score {total_score}/10 | Net R:R 1:{net_rr}"
    }


# ==============================================================================
# 7. STRICT 1-COIN-1-BOT FLEET HELPERS & TRADE MANAGEMENT
# ==============================================================================
def pick_strictly_unused_pair(all_bots, top_pairs, pool_depth=MAX_FLEET_BOTS):
    """
    Strict 1-Coin = 1-Bot Enforcer:
    Returns an unused liquid pair ONLY if total alive bots < MAX_FLEET_BOTS.
    Returns None once all 15 coins are occupied (triggers Auto-Compounding mode).
    """
    alive = [b for b in all_bots if b.get("status") not in ("DEAD", "PAUSED")]
    if len(alive) >= MAX_FLEET_BOTS:
        return None
    used = {b.get("pair") for b in alive}
    for p in top_pairs[:pool_depth]:
        if p not in used:
            return p
    return None


def is_fleet_full(all_bots, top_pairs):
    return pick_strictly_unused_pair(all_bots, top_pairs, MAX_FLEET_BOTS) is None


def get_bot_daily_pnl():
    today_str = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    res = db_retry(lambda: supabase.table("trades").select("bot_name,pnl").gte("created_at", f"{today_str}T00:00:00Z").execute())
    trades = res.data if res and res.data else []
    bot_daily_pnl = {}
    for t in trades:
        bname = t.get("bot_name", "")
        bot_daily_pnl[bname] = bot_daily_pnl.get(bname, 0.0) + float(t.get("pnl") or 0.0)
    return bot_daily_pnl


def finalize_full_exit(bot, all_bots, top_pairs, tickers, exit_price, pnl_pct, reason_label, bot_daily_pnl, active_trade_pairs, is_zombie=False):
    name = bot["name"]
    pair = bot["pair"]
    direction = bot.get("direction") or "LONG"
    balance = float(bot.get("balance") or 0)
    initial_cap = float(bot.get("initial_capital") or 500)
    old_profit = float(bot.get("profit") or 0)
    withdrawable = float(bot.get("withdrawable_profit") or 0)
    xp = int(bot.get("xp") or 0)
    entry_price = float(bot.get("entry_price") or 0)
    remaining_pct = float(bot.get("remaining_pct") or 100.0)
    full_notional = float(bot.get("trade_size_inr") or (balance * 0.85))
    active_regime = bot.get("active_regime") or "Trending"
    ath_balance = max(float(bot.get("ath_balance") or 0), balance, initial_cap)
    evo_mem = parse_memory(bot.get("evolution_memory"))

    fleet_full = is_fleet_full(all_bots, top_pairs)
    tier = get_capital_tier(balance, fleet_full=fleet_full)

    chunk_notional = full_notional * (remaining_pct / 100.0)
    net_pnl, charges = calculate_net_pnl(chunk_notional, pnl_pct, exit_is_maker=is_zombie)

    close_side = "sell" if direction == "LONG" else "buy"
    order_type = "LIMIT_MAKER" if is_zombie else "MARKET"
    send_delta_order(pair, close_side, chunk_notional, ticker_info=tickers.get(pair), order_type=order_type, price=exit_price)

    if net_pnl > 0:
        vault_cut = round(net_pnl * tier["vault_share"], 2)
        bot_cut = round(net_pnl - vault_cut, 2)
        new_withdrawable = round(withdrawable + vault_cut, 2)
        new_balance = round(balance + bot_cut, 2)
        new_xp = min(xp + 1, 20)
    else:
        new_withdrawable = withdrawable
        new_balance = round(balance + net_pnl, 2)
        new_xp = max(xp - 1, -5)
        evo_mem["_last_sl_time"] = datetime.now(timezone.utc).isoformat()

    total_profit = round(old_profit + net_pnl, 2)
    new_ath = max(ath_balance, new_balance)
    evo_mem = record_evolution_trade(evo_mem, active_regime, net_pnl)

    bot_daily_pnl[name] = bot_daily_pnl.get(name, 0.0) + net_pnl
    daily_loss_pct = (-bot_daily_pnl[name] / max(balance, 1.0)) * 100.0 if bot_daily_pnl[name] < 0 else 0.0

    pause_until = None
    if new_balance < SURVIVAL_MIN_BALANCE:
        new_status = "DEAD"
    elif daily_loss_pct >= BOT_DAILY_CIRCUIT_LOSS_PCT:
        new_status = "SCANNING"
        pause_until = (datetime.now(timezone.utc) + timedelta(hours=CIRCUIT_PAUSE_HOURS)).isoformat()
    else:
        new_status = "SCANNING"

    side_label = f"{direction} -> CLOSE"
    status_text = f"{reason_label} ({pnl_pct:+.2f}% | Fee ₹{charges} | {tier['name']})"
    safe_insert_trade(name, pair, side_label, entry_price, exit_price, net_pnl, charges, status_text)

    # Strict 1-Coin = 1-Bot Spawn Check: Spawns ONLY if an unused liquid coin exists (< 15 bots)
    spawn_target = max(500.0, round(initial_cap * 0.25, 2))
    spawned = False
    unused_pair = pick_strictly_unused_pair(all_bots, top_pairs, MAX_FLEET_BOTS)
    if unused_pair and new_balance >= (initial_cap + spawn_target) and new_status != "DEAD":
        reserve_lock = round(spawn_target * 0.20, 2)
        child_cap = round(spawn_target - reserve_lock, 2) if spawn_target > 500 else 500.0
        total_deduction = round(child_cap + reserve_lock, 2)
        if (new_balance - total_deduction) >= SURVIVAL_MIN_BALANCE:
            child_name = f"{name.split(' (')[0]} Child ({unused_pair})"
            new_balance = round(new_balance - total_deduction, 2)
            new_withdrawable = round(new_withdrawable + reserve_lock, 2)
            new_ath = max(new_balance, round(new_ath - total_deduction, 2))
            safe_insert_bot(all_bots, {
                "name": child_name,
                "pair": unused_pair,
                "initial_capital": child_cap,
                "balance": child_cap,
                "ath_balance": child_cap,
                "profit": 0,
                "withdrawable_profit": 0,
                "peak_pnl_pct": 0,
                "xp": 0,
                "in_trade": False,
                "entry_price": 0,
                "status": "SCANNING",
                "direction": "LONG",
                "remaining_pct": 100,
                "evolution_memory": {}
            })
            spawned = True

    evo_mem = update_survival_state(evo_mem, new_balance, new_ath)
    in_survival = bool((evo_mem.get("_survival") or {}).get("active", False))
    active_trade_pairs.discard(pair)

    safe_update_bot(bot, {
        "in_trade": False,
        "entry_price": 0,
        "peak_pnl_pct": 0,
        "sl_price": 0,
        "tp1_price": 0,
        "tp2_price": 0,
        "tp1_hit": False,
        "tp2_hit": False,
        "remaining_pct": 100,
        "trade_size_inr": 0,
        "entry_time": None,
        "balance": new_balance,
        "ath_balance": new_ath,
        "withdrawable_profit": new_withdrawable,
        "profit": total_profit,
        "xp": new_xp,
        "status": new_status,
        "pause_until": pause_until,
        "evolution_memory": evo_mem
    })

    log_decision({
        "bot_id": f"BOT_{bot['id']}",
        "exchange": "Delta_Exchange",
        "margin_mode": "ISOLATED",
        "capital_tier": tier["name"],
        "risk_mode": "SURVIVAL" if in_survival else "STANDARD",
        "market_regime": active_regime,
        "htf_bias": "Neutral",
        "confluence_score": 0,
        "action": "SPAWN_SUB_BOT" if spawned else ("CLOSE_ZOMBIE" if is_zombie else "HOLD"),
        "order_type": order_type,
        "pair": pair,
        "timeframe": "5m",
        "leverage": 1,
        "entry_price": entry_price,
        "stop_loss": exit_price,
        "take_profit_levels": [],
        "trailing_stop_percent": 30,
        "position_size_percent": remaining_pct,
        "estimated_net_rr": 0,
        "reasoning": f"Closed {name} {direction} | {status_text} | Spawned: {spawned} | FleetFull: {fleet_full}"
    })


def manage_open_position(bot, all_bots, top_pairs, tickers, price, atr, bot_daily_pnl, active_trade_pairs):
    """
    Manages 1:1R Breakeven (+fees), TP1 (40% @ 1:1.5R), TP2 (30% @ 1:2.5R),
    Dynamic ATR Trailing Stop (30% runner), and 36h Zombie Trade Killer.
    """
    entry_price = float(bot.get("entry_price") or 0)
    if entry_price <= 0 or price <= 0:
        return

    direction = bot.get("direction") or "LONG"
    peak_pnl = float(bot.get("peak_pnl_pct") or 0)
    sl_price = float(bot.get("sl_price") or 0)
    tp1_price = float(bot.get("tp1_price") or 0)
    tp2_price = float(bot.get("tp2_price") or 0)
    tp1_hit = bool(bot.get("tp1_hit"))
    tp2_hit = bool(bot.get("tp2_hit"))
    remaining_pct = float(bot.get("remaining_pct") or 100.0)
    balance = float(bot.get("balance") or 0)
    old_profit = float(bot.get("profit") or 0)
    withdrawable = float(bot.get("withdrawable_profit") or 0)
    ath_balance = max(float(bot.get("ath_balance") or 0), balance)
    full_notional = float(bot.get("trade_size_inr") or (balance * 0.85))
    entry_dt = parse_iso_utc(bot.get("entry_time"))

    fleet_full = is_fleet_full(all_bots, top_pairs)
    tier = get_capital_tier(balance, fleet_full=fleet_full)

    if sl_price <= 0:
        sl_price = entry_price * (0.984 if direction == "LONG" else 1.016)
    if tp1_price <= 0:
        r_default = entry_price * 0.016
        tp1_price = entry_price + (1.5 * r_default) if direction == "LONG" else entry_price - (1.5 * r_default)
        tp2_price = entry_price + (2.5 * r_default) if direction == "LONG" else entry_price - (2.5 * r_default)

    r_dist = max(abs(tp1_price - entry_price) / 1.5, entry_price * 0.009)
    pnl_pct = ((price - entry_price) / entry_price * 100.0) if direction == "LONG" else ((entry_price - price) / entry_price * 100.0)
    current_r = (abs(price - entry_price) / r_dist) * (1 if pnl_pct >= 0 else -1)
    new_peak = max(peak_pnl, pnl_pct)

    # 1. Stop-Loss / Trailing Exit Check FIRST
    sl_hit = (price <= sl_price) if direction == "LONG" else (price >= sl_price)
    if sl_hit or remaining_pct <= 0:
        label = "ATR Trailing Profit Lock" if pnl_pct > 0 else "Stop-Loss"
        finalize_full_exit(bot, all_bots, top_pairs, tickers, price, pnl_pct, label, bot_daily_pnl, active_trade_pairs, is_zombie=False)
        return

    # 2. 36-Hour Zombie Trade Killer
    if entry_dt:
        hours_open = (datetime.now(timezone.utc) - entry_dt).total_seconds() / 3600.0
        if hours_open >= ZOMBIE_HOURS and (-0.5 <= pnl_pct <= 0.8):
            finalize_full_exit(bot, all_bots, top_pairs, tickers, price, pnl_pct, "Zombie Exit (>36h)", bot_daily_pnl, active_trade_pairs, is_zombie=True)
            return

    updates = {}
    if new_peak > peak_pnl:
        updates["peak_pnl_pct"] = round(new_peak, 2)

    # 3. Stage 1: Move SL to Breakeven (+fees) at 1:1 R:R
    be_price = entry_price * (1.0018 if direction == "LONG" else 0.9982)
    if current_r >= 1.0:
        if (direction == "LONG" and sl_price < be_price) or (direction == "SHORT" and sl_price > be_price):
            sl_price = be_price
            updates["sl_price"] = round(sl_price, 6)

    # 4. Stage 2: Partial Book 40% at 1:1.5 R:R (TP1)
    tp1_reached = (price >= tp1_price) if direction == "LONG" else (price <= tp1_price)
    if tp1_reached and not tp1_hit and remaining_pct > 60:
        chunk_notional = full_notional * 0.40
        net_pnl, charges = calculate_net_pnl(chunk_notional, pnl_pct, exit_is_maker=True)
        close_side = "sell" if direction == "LONG" else "buy"
        send_delta_order(bot["pair"], close_side, chunk_notional, ticker_info=tickers.get(bot["pair"]), order_type="LIMIT_MAKER", price=price)

        vault_cut = round(max(net_pnl, 0) * tier["vault_share"], 2)
        balance = round(balance + (net_pnl - vault_cut), 2)
        withdrawable = round(withdrawable + vault_cut, 2)
        old_profit = round(old_profit + net_pnl, 2)
        ath_balance = max(ath_balance, balance)
        bot_daily_pnl[bot["name"]] = bot_daily_pnl.get(bot["name"], 0.0) + net_pnl
        remaining_pct = 60.0
        tp1_hit = True

        lock_sl = entry_price + (0.5 * r_dist) if direction == "LONG" else entry_price - (0.5 * r_dist)
        sl_price = max(sl_price, lock_sl) if direction == "LONG" else min(sl_price, lock_sl)

        safe_insert_trade(bot["name"], bot["pair"], f"{direction} -> TP1 (40%)", entry_price, price, net_pnl, charges, f"TP1 Book 40% (1:1.5R | Fee ₹{charges})")
        updates.update({
            "tp1_hit": True, "remaining_pct": remaining_pct, "sl_price": round(sl_price, 6),
            "balance": balance, "ath_balance": ath_balance,
            "withdrawable_profit": withdrawable, "profit": old_profit
        })

    # 5. Stage 3: Partial Book 30% at 1:2.5 R:R (TP2)
    tp2_reached = (price >= tp2_price) if direction == "LONG" else (price <= tp2_price)
    if tp2_reached and not tp2_hit and remaining_pct > 30:
        chunk_notional = full_notional * 0.30
        net_pnl, charges = calculate_net_pnl(chunk_notional, pnl_pct, exit_is_maker=True)
        close_side = "sell" if direction == "LONG" else "buy"
        send_delta_order(bot["pair"], close_side, chunk_notional, ticker_info=tickers.get(bot["pair"]), order_type="LIMIT_MAKER", price=price)

        vault_cut = round(max(net_pnl, 0) * tier["vault_share"], 2)
        balance = round(balance + (net_pnl - vault_cut), 2)
        withdrawable = round(withdrawable + vault_cut, 2)
        old_profit = round(old_profit + net_pnl, 2)
        ath_balance = max(ath_balance, balance)
        bot_daily_pnl[bot["name"]] = bot_daily_pnl.get(bot["name"], 0.0) + net_pnl
        remaining_pct = 30.0
        tp2_hit = True

        lock_sl = entry_price + (1.5 * r_dist) if direction == "LONG" else entry_price - (1.5 * r_dist)
        sl_price = max(sl_price, lock_sl) if direction == "LONG" else min(sl_price, lock_sl)

        safe_insert_trade(bot["name"], bot["pair"], f"{direction} -> TP2 (30%)", entry_price, price, net_pnl, charges, f"TP2 Book 30% (1:2.5R | Fee ₹{charges})")
        updates.update({
            "tp2_hit": True, "remaining_pct": remaining_pct, "sl_price": round(sl_price, 6),
            "balance": balance, "ath_balance": ath_balance,
            "withdrawable_profit": withdrawable, "profit": old_profit
        })

    # 6. Stage 4: Dynamic ATR Trailing Stop for Remaining 30% Runner
    if tp2_hit and atr > 0:
        trail_dist = max(atr * 1.6, price * 0.012)
        new_trail = (price - trail_dist) if direction == "LONG" else (price + trail_dist)
        if (direction == "LONG" and new_trail > sl_price) or (direction == "SHORT" and new_trail < sl_price):
            sl_price = new_trail
            updates["sl_price"] = round(sl_price, 6)

    if updates:
        safe_update_bot(bot, updates)


# ==============================================================================
# 8. MAIN LIFETIME 24/7 ENGINE (1-COIN-1-BOT + 4-TIER SCALING + 10s TICK GUARD)
# ==============================================================================
def run_cycle():
    cycle_start = time.monotonic()

    res = db_retry(lambda: supabase.table("bots").select("*").execute())
    bots = res.data if res and res.data else []
    if not bots:
        print("No bots found in Supabase.")
        return

    tickers, top_pairs = fetch_live_market_snapshot()
    active_bots = [b for b in bots if b.get("status") not in ("PAUSED", "DEAD")]
    num_active = max(len(active_bots), 1)
    dynamic_api_delay = min(0.12 * num_active, 1.0)
    bot_daily_pnl = get_bot_daily_pnl()

    # Same-Coin Active Trade Lock: Never allow 2 bots to trade the same coin simultaneously
    active_trade_pairs = {b["pair"] for b in active_bots if b.get("in_trade") and b.get("pair")}

    total_fleet_capital = sum(float(b.get("balance") or 0) for b in active_bots) or 1000.0
    long_margin = sum(float(b.get("balance") or 0) * 0.85 for b in active_bots if b.get("in_trade") and (b.get("direction") or "LONG") == "LONG")
    short_margin = sum(float(b.get("balance") or 0) * 0.85 for b in active_bots if b.get("in_trade") and b.get("direction") == "SHORT")

    analysis_cache = {}
    now_utc = datetime.now(timezone.utc)

    # PRIORITY 1: Always protect & manage open trades BEFORE scanning new entries
    ordered_bots = sorted(active_bots, key=lambda b: 0 if b.get("in_trade") else 1)

    for bot in ordered_bots:
        if (time.monotonic() - cycle_start) > (MAX_CYCLE_SECONDS - 30):
            break

        try:
            name = bot["name"]
            pair = bot["pair"]
            balance = float(bot.get("balance") or 0)
            initial_cap = float(bot.get("initial_capital") or 500)
            ath_balance = max(float(bot.get("ath_balance") or 0), balance, initial_cap)
            in_trade = bool(bot.get("in_trade"))
            evo_mem = parse_memory(bot.get("evolution_memory"))

            if balance < SURVIVAL_MIN_BALANCE and not in_trade:
                safe_update_bot(bot, {"status": "DEAD"})
                continue

            pause_dt = parse_iso_utc(bot.get("pause_until"))
            if pause_dt and now_utc < pause_dt and not in_trade:
                continue

            fleet_full = is_fleet_full(bots, top_pairs)
            tier = get_capital_tier(balance, fleet_full=fleet_full)
            t_info = tickers.get(pair)

            # Lifetime Self-Healing & Liquidity Upgrade (PRO/WHALE bots auto-upgrade to ultra-liquid coins when idle)
            needs_migration = (not t_info or t_info.get("price", 0) <= 0 or t_info.get("volume", 0) <= 0)
            low_liq_for_tier = (tier["name"] in ("PRO", "WHALE") and pair not in top_pairs[:tier["pool_depth"]])
            if not in_trade and (needs_migration or low_liq_for_tier):
                new_pair = pick_strictly_unused_pair(bots, top_pairs, tier["pool_depth"])
                if new_pair and new_pair != pair:
                    safe_update_bot(bot, {"pair": new_pair})
                    pair = new_pair
                    t_info = tickers.get(pair)

            if pair not in analysis_cache:
                analysis_cache[pair] = analyze_pair(pair, t_info)
                time.sleep(dynamic_api_delay)
            data = analysis_cache[pair]

            if not data or data.get("emergency"):
                log_decision({
                    "bot_id": f"BOT_{bot['id']}", "exchange": "Delta_Exchange", "margin_mode": "ISOLATED",
                    "capital_tier": tier["name"], "risk_mode": "STANDARD", "market_regime": "High_Volatility",
                    "htf_bias": "Neutral", "confluence_score": 0, "action": "EMERGENCY_PAUSE",
                    "order_type": "MARKET", "pair": pair, "timeframe": "5m", "leverage": 1,
                    "entry_price": 0, "stop_loss": 0, "take_profit_levels": [], "trailing_stop_percent": 30,
                    "position_size_percent": 0, "estimated_net_rr": 0,
                    "reasoning": data.get("reason", "Feed error") if data else "No data"
                })
                continue

            if in_trade:
                manage_open_position(bot, bots, top_pairs, tickers, data["price"], data["atr"], bot_daily_pnl, active_trade_pairs)
                continue

            # SAME-COIN ACTIVE TRADE LOCK (Prevents Delta Exchange position merge & duplicate SL wipes)
            if pair in active_trade_pairs:
                continue

            # Anti-Revenge 15-Minute Cooldown ONLY after a Stop-Loss (Winning bots have ZERO cooldown!)
            last_sl_dt = parse_iso_utc(evo_mem.get("_last_sl_time"))
            if last_sl_dt and (now_utc - last_sl_dt).total_seconds() < (SL_COOLDOWN_MINUTES * 60):
                continue

            signal = evaluate_entry_signal(data, evo_mem, tier)
            if not signal:
                continue

            # True Survival Mode Check (10% Drawdown -> 0.5% risk until 50% recovery)
            evo_mem = update_survival_state(evo_mem, balance, ath_balance)
            in_survival = bool((evo_mem.get("_survival") or {}).get("active", False))
            risk_mode = "SURVIVAL" if in_survival else "STANDARD"
            risk_pct = min(0.5, signal["tier_risk_pct"]) if in_survival else signal["tier_risk_pct"]

            # Clean ATR Risk-Based Position Sizing (Never overrides Survival or High-Vol cuts)
            raw_notional = (balance * (risk_pct / 100.0)) / signal["sl_dist_pct"]
            if signal["regime"] == "High_Volatility":
                raw_notional *= 0.5

            max_notional = balance * signal["leverage"] * 0.85
            # Order-Book Liquidity Cap: Single trade never exceeds 0.25% of 24h pair volume
            vol_usd = data.get("volume_usd", 0.0)
            if vol_usd > 0:
                liquidity_cap_inr = vol_usd * USD_INR_RATE * 0.0025
                max_notional = min(max_notional, liquidity_cap_inr)

            min_floor = min(balance * 0.20, 150.0)
            notional_inr = round(max(min_floor, min(raw_notional, max_notional)), 2)
            est_margin = min(balance * 0.85, notional_inr / max(signal["leverage"], 1))

            # Anti-Crash 50% Fleet Correlation Cap (On isolated margin when >= 2 active bots)
            if num_active >= 2:
                if signal["direction"] == "LONG" and ((long_margin + est_margin) / total_fleet_capital) > MAX_SAME_DIR_EXPOSURE:
                    continue
                if signal["direction"] == "SHORT" and ((short_margin + est_margin) / total_fleet_capital) > MAX_SAME_DIR_EXPOSURE:
                    continue

            # Execute Order (ISOLATED + Post-Only LIMIT_MAKER + TWAP Split for PRO/WHALE + Native SL)
            order_side = "buy" if signal["direction"] == "LONG" else "sell"
            order_res = send_delta_order(
                pair, order_side, notional_inr, ticker_info=t_info,
                order_type="LIMIT_MAKER", price=signal["entry_price"],
                sl_price=signal["sl_price"], leverage=signal["leverage"],
                split_chunks=tier["split_chunks"]
            )
            if not order_res or not order_res.get("success", False):
                print(f"[ORDER SKIPPED] {name} ({pair}) exchange response: {order_res}")
                continue

            filled_notional = round(notional_inr * float(order_res.get("filled_ratio", 1.0)), 2)
            active_trade_pairs.add(pair)

            safe_update_bot(bot, {
                "in_trade": True,
                "entry_price": round(signal["entry_price"], 6),
                "peak_pnl_pct": 0,
                "status": "IN_TRADE",
                "direction": signal["direction"],
                "sl_price": round(signal["sl_price"], 6),
                "tp1_price": round(signal["tp1_price"], 6),
                "tp2_price": round(signal["tp2_price"], 6),
                "tp1_hit": False,
                "tp2_hit": False,
                "remaining_pct": 100,
                "trade_size_inr": filled_notional,
                "active_regime": signal["regime"],
                "entry_time": now_utc.isoformat(),
                "ath_balance": ath_balance,
                "evolution_memory": evo_mem
            })

            if signal["direction"] == "LONG":
                long_margin += est_margin
            else:
                short_margin += est_margin

            log_decision({
                "bot_id": f"BOT_{bot['id']}",
                "exchange": "Delta_Exchange",
                "margin_mode": "ISOLATED",
                "capital_tier": tier["name"],
                "risk_mode": risk_mode,
                "market_regime": signal["regime"],
                "htf_bias": signal["htf_bias"],
                "confluence_score": signal["score"],
                "action": "BUY" if signal["direction"] == "LONG" else "SELL",
                "order_type": "LIMIT_MAKER",
                "pair": pair,
                "timeframe": "5m",
                "leverage": signal["leverage"],
                "entry_price": round(signal["entry_price"], 6),
                "stop_loss": round(signal["sl_price"], 6),
                "take_profit_levels": [round(signal["tp1_price"], 6), round(signal["tp2_price"], 6)],
                "trailing_stop_percent": 30,
                "position_size_percent": round((filled_notional / max(balance, 1.0)) * 100.0, 1),
                "estimated_net_rr": signal["net_rr"],
                "reasoning": signal["reason"]
            })

        except Exception as bot_err:
            print(f"[ISOLATED BOT ERROR] {bot.get('name', 'Unknown')}: {bot_err}")
            continue

    # ULTRA-FAST 10-SECOND LIVE TICK GUARD (Time-bounded at 3.5 mins to prevent cron overlap)
    while (time.monotonic() - cycle_start) < MAX_CYCLE_SECONDS:
        time.sleep(10)
        if (time.monotonic() - cycle_start) >= MAX_CYCLE_SECONDS:
            break
        try:
            open_res = db_retry(lambda: supabase.table("bots").select("*").eq("in_trade", True).execute())
            open_bots = open_res.data if open_res and open_res.data else []
            if not open_bots:
                break
            live_tickers, live_top = fetch_live_market_snapshot()
            for bot in open_bots:
                try:
                    t_info = live_tickers.get(bot["pair"])
                    if not t_info or t_info.get("price", 0) <= 0:
                        continue
                    cached_atr = (analysis_cache.get(bot["pair"]) or {}).get("atr", t_info["price"] * 0.008)
                    manage_open_position(bot, bots, live_top, live_tickers, t_info["price"], cached_atr, bot_daily_pnl, active_trade_pairs)
                except Exception as tick_err:
                    print(f"[TICK GUARD ERROR] {bot.get('name', 'Unknown')}: {tick_err}")
        except Exception as loop_err:
            print(f"[TICK LOOP ERROR] {loop_err}")


if __name__ == "__main__":
    run_cycle()
