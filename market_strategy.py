import time
from config_db import (
    MAKER_FEE_RATE, TAKER_FEE_RATE, GST_RATE, SLIPPAGE_BUFFER,
    REGIME_DECAY_HOURS, SURVIVAL_DRAWDOWN_PCT
)
from market_data import (
    fetch_live_market_snapshot, get_candles, compute_ema, compute_atr,
    compute_rsi, compute_adx, compute_vwap, get_market_context,
    is_near_funding_settlement
)


def analyze_pair(pair, ticker_info, entry_dt=None, sl_updated_ts=None):
    if not ticker_info or ticker_info.get("price", 0) <= 0:
        return {"emergency": True, "reason": "Stale or zero ticker price"}

    spread_pct = ticker_info.get("spread_pct", 0.0)
    if spread_pct > 0.15:
        return {"emergency": True, "reason": f"Abnormal spread {spread_pct:.3f}% > 0.15%"}

    c1h = get_candles(pair, "1h", 56)
    c15m = get_candles(pair, "15m", 34)
    c5m = get_candles(pair, "5m", 52)
    if len(c1h) < 32 or len(c15m) < 24 or len(c5m) < 30:
        return {"emergency": True, "reason": "Insufficient candle history"}

    forming_5m = c5m[-1]
    closed_5m = c5m[-2]
    now_ts = int(time.time())
    if closed_5m["volume"] <= 0 or (now_ts - forming_5m["time"]) > 660:
        return {"emergency": True, "reason": "Zero volume or stale candle feed (>11m)"}

    for c_chk in (closed_5m, forming_5m):
        mv = abs(c_chk["close"] - c_chk["open"]) / max(c_chk["open"], 1e-6) * 100.0
        if mv > 8.0:
            return {"emergency": True, "reason": f"Black-Swan 5m move {mv:.2f}% > 8%"}

    price = ticker_info["price"] or forming_5m["close"]
    basis_diff_pct = abs(price - forming_5m["close"]) / max(forming_5m["close"], 1e-6) * 100.0
    if basis_diff_pct > 0.45:
        return {"emergency": True, "reason": f"Ticker/candle price mismatch {basis_diff_pct:.2f}%"}

    # Only check 1m wicks strictly AFTER BOTH entry AND last SL update (15m lookback)
    wick_low = price
    wick_high = price
    if entry_dt:
        entry_ts = int(entry_dt.timestamp())
        cutoff_ts = max(entry_ts, int(sl_updated_ts or 0))
        c1m = get_candles(pair, "1m", 15)
        post_sl_1m = [c for c in c1m if c["time"] >= (cutoff_ts + 60)]
        if post_sl_1m:
            wick_low = min(price, min(c["low"] for c in post_sl_1m))
            wick_high = max(price, max(c["high"] for c in post_sl_1m))

    closed_1h_list = c1h[:-1]
    closes_1h = [c["close"] for c in closed_1h_list]
    ema9_1h = compute_ema(closes_1h, 9)
    ema21_1h = compute_ema(closes_1h, 21)
    adx_1h = compute_adx(closed_1h_list, 14)
    trend_strength_1h = abs((ema9_1h - ema21_1h) / max(ema21_1h, 1e-6)) * 100.0

    # Latest-aligned 4H bias (zero 3-hour lag)
    c4h_closes = closes_1h[-1::-4][::-1]
    ema_fast_4h = compute_ema(c4h_closes, 3) if len(c4h_closes) >= 6 else ema9_1h
    ema_slow_4h = compute_ema(c4h_closes, 6) if len(c4h_closes) >= 6 else ema21_1h

    if ema9_1h > ema21_1h and ema_fast_4h >= ema_slow_4h * 0.998:
        htf_bias = "Bullish"
    elif ema9_1h < ema21_1h and ema_fast_4h <= ema_slow_4h * 1.002:
        htf_bias = "Bearish"
    else:
        htf_bias = "Neutral"

    closed_15m_list = c15m[:-1]
    closes_15m = [c["close"] for c in closed_15m_list]
    ema9_15m = compute_ema(closes_15m, 9)
    ema21_15m = compute_ema(closes_15m, 21)
    atr_15m = compute_atr(closed_15m_list, 14)

    closed_5m_list = c5m[:-1]
    prev_closed_5m = closed_5m_list[-2]
    closes = [c["close"] for c in closed_5m_list]
    highs = [c["high"] for c in closed_5m_list]
    lows = [c["low"] for c in closed_5m_list]
    vols = [c["volume"] for c in closed_5m_list]

    ema9 = compute_ema(closes, 9)
    ema21 = compute_ema(closes, 21)
    rsi = compute_rsi(closes, 14)
    vwap = compute_vwap(closed_5m_list[-48:])
    atr_5m = compute_atr(closed_5m_list, 14)
    atr_prev = compute_atr(closed_5m_list[:-10], 14) or atr_5m
    atr_ratio = (atr_5m / atr_prev) if atr_prev > 0 else 1.0
    atr_pct = (atr_5m / max(price, 1e-6)) * 100.0

    avg_vol = (sum(vols[-21:-1]) / 20) or 1.0
    vol_ratio = vols[-1] / avg_vol
    swing_high = max(highs[-25:-1])
    swing_low = min(lows[-25:-1])

    # Local 40-minute structural high/low for smart SL placement behind liquidity
    recent_swing_low = min(lows[-8:])
    recent_swing_high = max(highs[-8:])

    c_open, c_close, c_high, c_low = closed_5m["open"], closed_5m["close"], closed_5m["high"], closed_5m["low"]
    closed_move_pct = ((c_close - c_open) / max(c_open, 1e-6)) * 100.0
    candle_range = max(c_high - c_low, price * 0.0002)
    body = abs(c_close - c_open) or (price * 0.0001)
    body_ratio = abs(c_close - c_open) / candle_range
    upper_wick = c_high - max(c_open, c_close)
    lower_wick = min(c_open, c_close) - c_low

    closed_bullish = c_close > c_open
    closed_bearish = c_close < c_open
    lower_wick_rejection = lower_wick >= (1.35 * body)
    upper_wick_rejection = upper_wick >= (1.35 * body)

    # Sniper pullback value-zone touch detection
    touched_bull_zone = (
        min(c_low, prev_closed_5m["low"]) <= max(ema9, vwap) * 1.003
        and c_close >= ema21 * 0.996
        and c_close >= prev_closed_5m["close"] * 0.999
    )
    touched_bear_zone = (
        max(c_high, prev_closed_5m["high"]) >= min(ema9, vwap) * 0.997
        and c_close <= ema21 * 1.004
        and c_close <= prev_closed_5m["close"] * 1.001
    )

    # 2H Institutional Liquidity Sweeps
    bearish_sweep = (c_high > swing_high and c_close < swing_high and upper_wick >= 1.5 * body and vol_ratio >= 1.35)
    bullish_sweep = (c_low < swing_low and c_close > swing_low and lower_wick >= 1.5 * body and vol_ratio >= 1.35)

    funding_rate = ticker_info.get("funding_rate", 0.0)
    f_limit = 0.05 if is_near_funding_settlement() else 0.08
    extreme_long_funding = funding_rate > f_limit
    extreme_short_funding = funding_rate < -f_limit

    if atr_ratio >= 2.1 or atr_pct >= 1.8:
        regime = "High_Volatility"
    elif bearish_sweep or bullish_sweep:
        regime = "Manipulation_Trap"
    elif adx_1h >= 19.0 and trend_strength_1h >= 0.30 and htf_bias != "Neutral":
        regime = "Trending"
    elif adx_1h >= 19.0 and trend_strength_1h < 0.30 and vol_ratio >= 1.20:
        # Catches early fresh breakouts / reversals before slow 1H EMAs spread apart!
        regime = "Fresh_Trend_Shift"
    elif adx_1h < 20.0:
        regime = "Ranging"
    else:
        regime = "Transition_Chop"

    return {
        "emergency": False,
        "price": price,
        "wick_low": wick_low,
        "wick_high": wick_high,
        "regime": regime,
        "htf_bias": htf_bias,
        "adx_1h": adx_1h,
        "vwap": vwap,
        "ema9_15m": ema9_15m,
        "ema21_15m": ema21_15m,
        "ema9": ema9,
        "ema21": ema21,
        "rsi": rsi,
        "atr": max(atr_15m, atr_5m * 1.5),
        "atr_5m": atr_5m,
        "closed_move_pct": closed_move_pct,
        "vol_ratio": vol_ratio,
        "swing_high": swing_high,
        "swing_low": swing_low,
        "recent_swing_high": recent_swing_high,
        "recent_swing_low": recent_swing_low,
        "body": body,
        "body_ratio": body_ratio,
        "upper_wick": upper_wick,
        "lower_wick": lower_wick,
        "closed_bullish": closed_bullish,
        "closed_bearish": closed_bearish,
        "touched_bull_zone": touched_bull_zone,
        "touched_bear_zone": touched_bear_zone,
        "lower_wick_rejection": lower_wick_rejection,
        "upper_wick_rejection": upper_wick_rejection,
        "bearish_sweep": bearish_sweep,
        "bullish_sweep": bullish_sweep,
        "funding_rate": funding_rate,
        "extreme_long_funding": extreme_long_funding,
        "extreme_short_funding": extreme_short_funding,
        "spread_pct": spread_pct,
        "volume_usd": ticker_info.get("volume", 0.0)
    }


def get_evolution_setup(evo_mem, regime, now_ts=None):
    """Self-Adapting Regime Bandit with 72h auto-recovery decay so monthly market shifts auto-heal."""
    default = {"pnls": [], "weight": 1.0, "risk_mult": 1.0, "score_delta": 0.0, "pf": 1.5, "win_rate": 50.0, "last_ts": 0}
    raw = evo_mem.get(regime)
    data = dict(raw) if isinstance(raw, dict) else dict(default)
    for k, v in default.items():
        data.setdefault(k, v)

    # Auto-Recovery Decay: if a penalized regime has been idle >=72h, relax back so it adapts to a new month!
    ts_now = int(now_ts or time.time())
    last_ts = int(data.get("last_ts") or 0)
    if last_ts > 0 and (ts_now - last_ts) >= (REGIME_DECAY_HOURS * 3600):
        if data["risk_mult"] < 0.85:
            data["risk_mult"] = 0.85
        if data["weight"] < 0.95:
            data["weight"] = 0.95
        if data["score_delta"] > 0.0:
            data["score_delta"] = 0.0
    return data


def record_evolution_trade(evo_mem, regime, full_trade_net_pnl):
    setup = get_evolution_setup(evo_mem, regime)
    pnls = (setup["pnls"] + [round(float(full_trade_net_pnl), 2)])[-15:]
    setup["pnls"] = pnls
    setup["last_ts"] = int(time.time())

    wins = [x for x in pnls if x > 0]
    losses = [abs(x) for x in pnls if x < 0]
    setup["win_rate"] = round((len(wins) / len(pnls)) * 100.0, 1) if pnls else 50.0

    gross_profit = sum(wins)
    gross_loss = sum(losses)
    pf = round(gross_profit / gross_loss, 2) if gross_loss > 0 else (3.0 if gross_profit > 0 else 1.0)
    setup["pf"] = pf

    # Fast monthly-shift adaptation (starts tuning after 8 completed trades!)
    if len(pnls) >= 8:
        if pf < 1.15:
            setup["weight"] = 0.85
            setup["risk_mult"] = 0.55
            setup["score_delta"] = 0.4
        elif pf >= 1.75 and setup["win_rate"] >= 50.0:
            setup["weight"] = 1.0
            setup["risk_mult"] = 1.15
            setup["score_delta"] = -0.2
        else:
            setup["weight"] = 1.0
            setup["risk_mult"] = 1.00
            setup["score_delta"] = 0.0

    evo_mem[regime] = setup
    # Fast Per-Bot Streak Shield (tracks last 8 completed trades across all regimes)
    recent = list(evo_mem.get("_recent_pnls") or [])
    recent = (recent + [round(float(full_trade_net_pnl), 2)])[-8:]
    evo_mem["_recent_pnls"] = recent
    return evo_mem


def get_bot_streak_risk_mult(evo_mem):
    """Gently trims risk to 0.55x on choppy coins (e.g. LINK/ADA/NEAR losing streaks) without stopping daily trades."""
    recent = list(evo_mem.get("_recent_pnls") or [])
    if len(recent) < 5:
        return 1.0
    wins = [x for x in recent if x > 0]
    losses = [abs(x) for x in recent if x < 0]
    wr = len(wins) / len(recent)
    pf = (sum(wins) / sum(losses)) if sum(losses) > 0 else 2.0
    if wr < 0.35 or pf < 0.85:
        return 0.55
    if wr < 0.45 and pf < 1.10:
        return 0.75
    return 1.0


def update_survival_state(evo_mem, new_balance, new_ath):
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


def evaluate_entry_signal(pair, data, evo_mem, tier, market_ctx):
    if data["spread_pct"] > tier["max_spread_pct"]:
        return None

    regime = data["regime"]
    if regime == "Transition_Chop":
        return None

    # No-Trade Gate: block dead-volume fakeouts
    if data.get("vol_ratio", 0.0) < 0.55:
        return None

    htf_bias = data["htf_bias"]
    price = data["price"]
    vwap = data.get("vwap") or price
    atr = max(data["atr"], price * 0.008)
    atr_5m = max(data.get("atr_5m") or 0.0, price * 0.003)
    closed_move = data.get("closed_move_pct", 0.0)
    setup_evo = get_evolution_setup(evo_mem, regime)
    evo_weight = setup_evo["weight"]

    direction = None
    htf_pts = 0.0
    liq_pts = 0.0
    vol_pts = 0.0
    reason_parts = []
    is_counter_trend = False

    # 1. Manipulation Trap (Liquidity Sweeps) — BOTH directions allowed regardless of HTF bias!
    if regime == "Manipulation_Trap":
        if data["bullish_sweep"]:
            direction = "LONG"
            liq_pts = 3.0
            htf_pts = 3.0 if htf_bias == "Bullish" else (2.4 if htf_bias == "Neutral" else 2.0)
            vol_pts = 2.0 if data["vol_ratio"] >= 1.4 else 1.2
            is_counter_trend = (htf_bias == "Bearish")
            reason_parts.append("2H bullish liquidity sweep LONG" + (" (counter-trend)" if is_counter_trend else ""))
        elif data["bearish_sweep"]:
            direction = "SHORT"
            liq_pts = 3.0
            htf_pts = 3.0 if htf_bias == "Bearish" else (2.4 if htf_bias == "Neutral" else 2.0)
            vol_pts = 2.0 if data["vol_ratio"] >= 1.4 else 1.2
            is_counter_trend = (htf_bias == "Bullish")
            reason_parts.append("2H bearish liquidity sweep SHORT" + (" (counter-trend)" if is_counter_trend else ""))

    # 2. Trending — Allows Trend-Aligned Pullback/Breakout AND Confirmed Counter-Trend Reversals!
    elif regime == "Trending":
        not_overextended = abs(price - data["ema21"]) <= (1.9 * atr_5m)
        bull_15m_5m = (data["ema9_15m"] > data["ema21_15m"] and data["ema9"] > data["ema21"] and data["closed_bullish"])
        bear_15m_5m = (data["ema9_15m"] < data["ema21_15m"] and data["ema9"] < data["ema21"] and data["closed_bearish"])

        # LONG in Bullish trend OR confirmed reversal LONG inside Bearish trend
        if bull_15m_5m and not_overextended and data["upper_wick"] < (1.25 * data["body"]):
            if htf_bias == "Bullish":
                direction = "LONG"
                htf_pts = 3.0
                if data["touched_bull_zone"] and data["body_ratio"] >= 0.38:
                    liq_pts = 3.0
                    reason_parts.append("Sniper EMA/VWAP pullback LONG")
                elif price > data["swing_high"] and data["body_ratio"] >= 0.50 and data["vol_ratio"] >= 1.35:
                    liq_pts = 2.7
                    reason_parts.append("Volume breakout LONG")
                elif price <= data["ema9"] * 1.004 and data["body_ratio"] >= 0.45:
                    liq_pts = 2.1
                    reason_parts.append("Trend continuation LONG")
                else:
                    liq_pts = 0.5
            elif (
                htf_bias == "Bearish"
                and price > vwap * 1.001
                and data["rsi"] >= 46 and data["rsi"] <= 66
                and data["vol_ratio"] >= 1.25
                and data["body_ratio"] >= 0.45
            ):
                # Counter-trend LONG allowed inside downtrend when 15m+5m+VWAP+Volume flip UP!
                direction = "LONG"
                is_counter_trend = True
                htf_pts = 2.0
                liq_pts = 2.7 if data["touched_bull_zone"] else 2.2
                reason_parts.append("Reversal LONG in downtrend (15m+5m+VWAP flip)")

            if direction == "LONG":
                vwap_ok = price >= vwap * 0.998
                if 46 <= data["rsi"] <= 68 and data["vol_ratio"] >= 1.15 and vwap_ok:
                    vol_pts = 2.0
                elif 44 <= data["rsi"] <= 72 and data["vol_ratio"] >= 1.0:
                    vol_pts = 1.2
                else:
                    vol_pts = 0.5

        # SHORT in Bearish trend OR confirmed reversal SHORT inside Bullish trend
        elif bear_15m_5m and not_overextended and data["lower_wick"] < (1.25 * data["body"]):
            if htf_bias == "Bearish":
                direction = "SHORT"
                htf_pts = 3.0
                if data["touched_bear_zone"] and data["body_ratio"] >= 0.38:
                    liq_pts = 3.0
                    reason_parts.append("Sniper EMA/VWAP pullback SHORT")
                elif price < data["swing_low"] and data["body_ratio"] >= 0.50 and data["vol_ratio"] >= 1.35:
                    liq_pts = 2.7
                    reason_parts.append("Volume breakdown SHORT")
                elif price >= data["ema9"] * 0.996 and data["body_ratio"] >= 0.45:
                    liq_pts = 2.1
                    reason_parts.append("Trend continuation SHORT")
                else:
                    liq_pts = 0.5
            elif (
                htf_bias == "Bullish"
                and price < vwap * 0.999
                and data["rsi"] >= 34 and data["rsi"] <= 54
                and data["vol_ratio"] >= 1.25
                and data["body_ratio"] >= 0.45
            ):
                # Counter-trend SHORT allowed inside uptrend when 15m+5m+VWAP+Volume flip DOWN!
                direction = "SHORT"
                is_counter_trend = True
                htf_pts = 2.0
                liq_pts = 2.7 if data["touched_bear_zone"] else 2.2
                reason_parts.append("Reversal SHORT in uptrend (15m+5m+VWAP flip)")

            if direction == "SHORT":
                vwap_ok = price <= vwap * 1.002
                if 32 <= data["rsi"] <= 54 and data["vol_ratio"] >= 1.15 and vwap_ok:
                    vol_pts = 2.0
                elif 28 <= data["rsi"] <= 56 and data["vol_ratio"] >= 1.0:
                    vol_pts = 1.2
                else:
                    vol_pts = 0.5

    # 3. Fresh Trend Shift — catches new UP/DOWN breakouts early before slow 1H EMAs lag!
    elif regime == "Fresh_Trend_Shift":
        if (
            data["ema9_15m"] > data["ema21_15m"]
            and data["ema9"] > data["ema21"]
            and data["closed_bullish"]
            and price >= vwap
            and 48 <= data["rsi"] <= 68
            and data["body_ratio"] >= 0.45
        ):
            direction = "LONG"
            htf_pts, liq_pts, vol_pts = 2.4, 2.5, 1.8
            reason_parts.append("Early fresh shift LONG (15m+5m+VWAP)")
        elif (
            data["ema9_15m"] < data["ema21_15m"]
            and data["ema9"] < data["ema21"]
            and data["closed_bearish"]
            and price <= vwap
            and 32 <= data["rsi"] <= 52
            and data["body_ratio"] >= 0.45
        ):
            direction = "SHORT"
            htf_pts, liq_pts, vol_pts = 2.4, 2.5, 1.8
            reason_parts.append("Early fresh shift SHORT (15m+5m+VWAP)")

    # 4. Ranging — BOTH Support LONG & Resistance SHORT allowed regardless of HTF bias!
    elif regime == "Ranging":
        if data["rsi"] <= 35 and price <= data["swing_low"] * 1.005 and data["closed_bullish"] and data["lower_wick_rejection"]:
            direction = "LONG"
            htf_pts = 2.6 if htf_bias == "Bullish" else (2.2 if htf_bias == "Neutral" else 2.0)
            liq_pts = 3.0
            vol_pts = 2.0 if data["vol_ratio"] >= 1.15 else (1.2 if data["vol_ratio"] >= 0.95 else 0.5)
            is_counter_trend = (htf_bias == "Bearish")
            reason_parts.append("Sideways support wick bounce LONG")
        elif data["rsi"] >= 65 and price >= data["swing_high"] * 0.995 and data["closed_bearish"] and data["upper_wick_rejection"]:
            direction = "SHORT"
            htf_pts = 2.6 if htf_bias == "Bearish" else (2.2 if htf_bias == "Neutral" else 2.0)
            liq_pts = 3.0
            vol_pts = 2.0 if data["vol_ratio"] >= 1.15 else (1.2 if data["vol_ratio"] >= 0.95 else 0.5)
            is_counter_trend = (htf_bias == "Bullish")
            reason_parts.append("Sideways resistance wick rejection SHORT")

    # 5. High Volatility — Post-sweep reversals in BOTH directions (50% size)
    elif regime == "High_Volatility":
        if data["bullish_sweep"]:
            direction = "LONG"
            htf_pts, liq_pts, vol_pts = 2.4, 3.0, 2.0
            is_counter_trend = (htf_bias == "Bearish")
            reason_parts.append("High-Vol post-sweep LONG (50% size)")
        elif data["bearish_sweep"]:
            direction = "SHORT"
            htf_pts, liq_pts, vol_pts = 2.4, 3.0, 2.0
            is_counter_trend = (htf_bias == "Bullish")
            reason_parts.append("High-Vol post-sweep SHORT (50% size)")

    if not direction:
        return None

    # No-Trade Wall Gate: never buy right into a 2H resistance ceiling or short into a floor
    if regime in ("Trending", "Fresh_Trend_Shift"):
        if direction == "LONG" and (data["swing_high"] > price) and ((data["swing_high"] - price) / price <= 0.0025) and data["vol_ratio"] < 1.35:
            return None
        if direction == "SHORT" and (price > data["swing_low"]) and ((price - data["swing_low"]) / price <= 0.0025) and data["vol_ratio"] < 1.35:
            return None

    # Anti-Chase Guard: Never chase an already-exploded 5m candle (> 2.0%)
    if direction == "LONG" and closed_move > 2.0:
        return None
    if direction == "SHORT" and closed_move < -2.0:
        return None

    if direction == "LONG" and data["extreme_long_funding"]:
        return None
    if direction == "SHORT" and data["extreme_short_funding"]:
        return None

    # Soft Market Context Bonus (NO hard blocking of either direction!)
    ctx_bias = market_ctx.get("bias", "NEUTRAL")
    ctx_bonus = 0.0
    if (direction == "LONG" and ctx_bias == "BULLISH") or (direction == "SHORT" and ctx_bias == "BEARISH"):
        ctx_bonus = 0.4

    # Self-Adapting Score Threshold (adapts automatically to what works in the current month, never starves trades)
    base_min_score = 6.8 + float(setup_evo.get("score_delta") or 0.0)
    min_score_req = round(max(6.4, min(7.4, base_min_score)), 1)
    if (direction == "LONG" and market_ctx.get("flash_down")) or (direction == "SHORT" and market_ctx.get("flash_up")):
        min_score_req = max(min_score_req, 7.6)

    # STRUCTURAL STOP-LOSS: Behind real 40m swing liquidity + 0.35x ATR cushion
    is_major = pair in ("BTCUSD", "ETHUSD")
    min_sl_floor = 0.0135 if is_major else 0.0160
    atr_mult = 1.75 if regime == "High_Volatility" else 1.35
    atr_sl_dist = (atr * atr_mult) / price

    if direction == "LONG":
        struct_sl = data["recent_swing_low"] - (0.35 * atr_5m)
        struct_sl_dist = (price - struct_sl) / max(price, 1e-6)
    else:
        struct_sl = data["recent_swing_high"] + (0.35 * atr_5m)
        struct_sl_dist = (struct_sl - price) / max(price, 1e-6)

    sl_dist_pct = max(min_sl_floor, min(max(struct_sl_dist, atr_sl_dist * 0.85), 0.028))

    if direction == "LONG":
        sl_price = price * (1.0 - sl_dist_pct)
        tp1_price = price * (1.0 + sl_dist_pct * 1.35)
        tp2_price = price * (1.0 + sl_dist_pct * 2.25)
    else:
        sl_price = price * (1.0 + sl_dist_pct)
        tp1_price = price * (1.0 - sl_dist_pct * 1.35)
        tp2_price = price * (1.0 - sl_dist_pct * 2.25)

    sl_round_trip_cost_pct = ((MAKER_FEE_RATE + TAKER_FEE_RATE) * (1.0 + GST_RATE) + SLIPPAGE_BUFFER) * 100.0
    tp_round_trip_cost_pct = ((MAKER_FEE_RATE * 2) * (1.0 + GST_RATE)) * 100.0
    tp1_profit_pct = sl_dist_pct * 1.35 * 100.0
    if tp1_profit_pct < (3.8 * sl_round_trip_cost_pct):
        return None

    avg_gross_r = (0.40 * 1.35) + (0.30 * 2.25) + (0.30 * 3.5)
    net_rr = round(
        ((avg_gross_r * sl_dist_pct * 100.0) - tp_round_trip_cost_pct) / (sl_dist_pct * 100.0 + sl_round_trip_cost_pct),
        2
    )

    if net_rr >= 1.85 and data["vol_ratio"] >= 1.15:
        rr_pts = 2.0
    elif net_rr >= 1.70:
        rr_pts = 1.0
    else:
        rr_pts = 0.0

    total_score = round(((htf_pts + liq_pts + vol_pts) * evo_weight) + rr_pts + ctx_bonus, 1)
    if total_score < min_score_req:
        return None

    max_lev_for_sl = int(0.90 / (3.0 * sl_dist_pct))
    leverage = max(1, min(max_lev_for_sl, tier["max_leverage"]))
    tier_risk_pct = round(min(1.50, tier["base_risk_pct"] * setup_evo["risk_mult"]), 2)
    # Slightly lighter risk on counter-trend reversals (keeps losses small while taking the setup!)
    if is_counter_trend:
        tier_risk_pct = round(max(0.50, tier_risk_pct * 0.75), 2)

    return {
        "direction": direction,
        "regime": regime,
        "htf_bias": htf_bias,
        "is_counter_trend": is_counter_trend,
        "score": min(10.0, total_score),
        "entry_price": price,
        "sl_price": sl_price,
        "tp1_price": tp1_price,
        "tp2_price": tp2_price,
        "sl_dist_pct": sl_dist_pct,
        "leverage": leverage,
        "net_rr": net_rr,
        "tier_risk_pct": tier_risk_pct,
        "reason": f"[{tier['name']}|{ctx_bias}] {', '.join(reason_parts)} | ADX {data['adx_1h']:.1f} | Score {total_score}/10 | Net R:R 1:{net_rr}"
    }
