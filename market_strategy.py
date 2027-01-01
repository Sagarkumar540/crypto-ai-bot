import time
from config_db import (
    MAKER_FEE_RATE, TAKER_FEE_RATE, GST_RATE, SLIPPAGE_BUFFER,
    REGIME_DECAY_HOURS, SURVIVAL_DRAWDOWN_PCT,
    MAX_ALLOWED_SL_PCT, TP1_R_MULT, TP2_R_MULT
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

    forming_5m, closed_5m = c5m[-1], c5m[-2]
    if closed_5m["volume"] <= 0 or (int(time.time()) - forming_5m["time"]) > 660:
        return {"emergency": True, "reason": "Zero volume or stale candle feed (>11m)"}
    for c_chk in (closed_5m, forming_5m):
        mv = abs(c_chk["close"] - c_chk["open"]) / max(c_chk["open"], 1e-6) * 100.0
        if mv > 8.0:
            return {"emergency": True, "reason": f"Black-Swan 5m move {mv:.2f}% > 8%"}

    price = ticker_info["price"] or forming_5m["close"]
    basis_diff_pct = abs(price - forming_5m["close"]) / max(forming_5m["close"], 1e-6) * 100.0
    if basis_diff_pct > 0.45:
        return {"emergency": True, "reason": f"Ticker/candle price mismatch {basis_diff_pct:.2f}%"}

    wick_low, wick_high = price, price
    if entry_dt:
        cutoff_ts = max(int(entry_dt.timestamp()), int(sl_updated_ts or 0))
        post_sl_1m = [c for c in get_candles(pair, "1m", 15) if c["time"] >= (cutoff_ts + 60)]
        if post_sl_1m:
            wick_low = min(price, min(c["low"] for c in post_sl_1m))
            wick_high = max(price, max(c["high"] for c in post_sl_1m))

    closed_1h_list = c1h[:-1]
    closes_1h = [c["close"] for c in closed_1h_list]
    ema9_1h = compute_ema(closes_1h, 9)
    ema21_1h = compute_ema(closes_1h, 21)
    adx_1h = compute_adx(closed_1h_list, 14)
    trend_strength_1h = abs((ema9_1h - ema21_1h) / max(ema21_1h, 1e-6)) * 100.0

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
    vol_ratio = vols[-1] / ((sum(vols[-21:-1]) / 20) or 1.0)

    swing_high = max(highs[-25:-1])
    swing_low = min(lows[-25:-1])
    recent_swing_low = min(lows[-8:])
    recent_swing_high = max(highs[-8:])

    c_open, c_close, c_high, c_low = closed_5m["open"], closed_5m["close"], closed_5m["high"], closed_5m["low"]
    closed_move_pct = ((c_close - c_open) / max(c_open, 1e-6)) * 100.0
    candle_range = max(c_high - c_low, price * 0.0002)
    body = abs(c_close - c_open) or (price * 0.0001)
    body_ratio = abs(c_close - c_open) / candle_range
    upper_wick = c_high - max(c_open, c_close)
    lower_wick = min(c_open, c_close) - c_low
    closed_bullish, closed_bearish = c_close > c_open, c_close < c_open
    lower_wick_rejection = lower_wick >= (1.35 * body)
    upper_wick_rejection = upper_wick >= (1.35 * body)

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

    bearish_sweep = (c_high > swing_high and c_close < swing_high and upper_wick >= 1.5 * body and vol_ratio >= 1.45)
    bullish_sweep = (c_low < swing_low and c_close > swing_low and lower_wick >= 1.5 * body and vol_ratio >= 1.45)

    funding_rate = ticker_info.get("funding_rate", 0.0)
    f_limit = 0.05 if is_near_funding_settlement() else 0.08

    if atr_ratio >= 2.0 or atr_pct >= 1.5:
        regime = "High_Volatility"
    elif bearish_sweep or bullish_sweep:
        regime = "Manipulation_Trap"
    elif adx_1h >= 21.0 and trend_strength_1h >= 0.35 and htf_bias != "Neutral":
        regime = "Trending"
    elif adx_1h >= 20.0 and trend_strength_1h < 0.35 and vol_ratio >= 1.30:
        regime = "Fresh_Trend_Shift"
    elif adx_1h < 18.0:
        regime = "Ranging"
    else:
        regime = "Transition_Chop"

    return {
        "emergency": False, "price": price, "wick_low": wick_low, "wick_high": wick_high,
        "regime": regime, "htf_bias": htf_bias, "adx_1h": adx_1h, "vwap": vwap,
        "ema9_15m": ema9_15m, "ema21_15m": ema21_15m, "ema9": ema9, "ema21": ema21,
        "rsi": rsi, "atr": max(atr_15m, atr_5m * 1.5), "atr_5m": atr_5m,
        "closed_move_pct": closed_move_pct, "vol_ratio": vol_ratio,
        "swing_high": swing_high, "swing_low": swing_low,
        "recent_swing_high": recent_swing_high, "recent_swing_low": recent_swing_low,
        "body": body, "body_ratio": body_ratio, "upper_wick": upper_wick, "lower_wick": lower_wick,
        "closed_bullish": closed_bullish, "closed_bearish": closed_bearish,
        "touched_bull_zone": touched_bull_zone, "touched_bear_zone": touched_bear_zone,
        "lower_wick_rejection": lower_wick_rejection, "upper_wick_rejection": upper_wick_rejection,
        "bearish_sweep": bearish_sweep, "bullish_sweep": bullish_sweep,
        "funding_rate": funding_rate,
        "extreme_long_funding": funding_rate > f_limit,
        "extreme_short_funding": funding_rate < -f_limit,
        "spread_pct": spread_pct, "volume_usd": ticker_info.get("volume", 0.0)
    }


def get_evolution_setup(evo_mem, regime, now_ts=None):
    default = {"pnls": [], "weight": 1.0, "risk_mult": 1.0, "score_delta": 0.0, "pf": 1.5, "win_rate": 50.0, "last_ts": 0}
    raw = evo_mem.get(regime)
    data = dict(raw) if isinstance(raw, dict) else dict(default)
    for k, v in default.items():
        data.setdefault(k, v)
    ts_now, last_ts = int(now_ts or time.time()), int(data.get("last_ts") or 0)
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
    setup["pnls"], setup["last_ts"] = pnls, int(time.time())
    wins = [x for x in pnls if x > 0]
    losses = [abs(x) for x in pnls if x < 0]
    setup["win_rate"] = round((len(wins) / len(pnls)) * 100.0, 1) if pnls else 50.0
    gp, gl = sum(wins), sum(losses)
    pf = round(gp / gl, 2) if gl > 0 else (3.0 if gp > 0 else 1.0)
    setup["pf"] = pf
    if len(pnls) >= 6:
        if pf < 1.15:
            setup["weight"], setup["risk_mult"], setup["score_delta"] = 0.85, 0.55, 0.5
        elif pf >= 1.75 and setup["win_rate"] >= 50.0:
            setup["weight"], setup["risk_mult"], setup["score_delta"] = 1.0, 1.15, -0.2
        else:
            setup["weight"], setup["risk_mult"], setup["score_delta"] = 1.0, 1.00, 0.0
    evo_mem[regime] = setup
    evo_mem["_recent_pnls"] = (list(evo_mem.get("_recent_pnls") or []) + [round(float(full_trade_net_pnl), 2)])[-8:]
    return evo_mem


def get_bot_streak_risk_mult(evo_mem):
    recent = list(evo_mem.get("_recent_pnls") or [])
    if len(recent) < 4:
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
    dd_pct = ((new_ath - new_balance) / max(new_ath, 1.0)) * 100.0
    if not state["active"]:
        if dd_pct >= SURVIVAL_DRAWDOWN_PCT:
            state["active"], state["trough"] = True, new_balance
    else:
        state["trough"] = min(float(state.get("trough", new_balance)), new_balance)
        if new_balance >= (state["trough"] + 0.5 * (new_ath - state["trough"])) or dd_pct < 2.0:
            state["active"], state["trough"] = False, new_balance
    evo_mem["_survival"] = state
    return evo_mem


def evaluate_entry_signal(pair, data, evo_mem, tier, market_ctx, sniper_mode=False):
    """
    Quant v9.5 Sniper Entry Engine (Strict "When NOT to Enter" Quality Gate):
    - Preserves all 4 proven setups (Trending Pullback/Breakout, Fresh Shift, Ranging Bounce, Manipulation Sweep)
    - Eliminates dead-volume holiday fakes (vol_ratio >= 0.85) & weak chasing entries
    - Blocks blind counter-trend gambling & buying right under resistance / shorting into support
    - Rejects stretched/volatile setups needing >2.05% SL (permanently kills the -2.8% SL trap!)
    """
    if data["spread_pct"] > tier["max_spread_pct"]:
        return None
    if data["regime"] == "Transition_Chop":
        return None
    if data.get("vol_ratio", 0.0) < (1.05 if sniper_mode else 0.85):
        return None

    regime, htf_bias, price = data["regime"], data["htf_bias"], data["price"]
    vwap = data.get("vwap") or price
    atr = max(data["atr"], price * 0.008)
    atr_5m = max(data.get("atr_5m") or 0.0, price * 0.003)
    closed_move = data.get("closed_move_pct", 0.0)
    setup_evo = get_evolution_setup(evo_mem, regime)
    evo_weight = setup_evo["weight"]

    direction, htf_pts, liq_pts, vol_pts, reason_parts, is_counter_trend = None, 0.0, 0.0, 0.0, [], False

    if regime == "Manipulation_Trap":
        if data["bullish_sweep"] and data["vol_ratio"] >= 1.50:
            if sniper_mode and htf_bias == "Bearish":
                return None
            direction, liq_pts = "LONG", 3.0
            htf_pts = 3.0 if htf_bias == "Bullish" else (2.4 if htf_bias == "Neutral" else 1.8)
            vol_pts = 2.0 if data["vol_ratio"] >= 1.6 else 1.4
            is_counter_trend = (htf_bias == "Bearish")
            reason_parts.append("2H bullish liquidity sweep LONG")
        elif data["bearish_sweep"] and data["vol_ratio"] >= 1.50:
            if sniper_mode and htf_bias == "Bullish":
                return None
            direction, liq_pts = "SHORT", 3.0
            htf_pts = 3.0 if htf_bias == "Bearish" else (2.4 if htf_bias == "Neutral" else 1.8)
            vol_pts = 2.0 if data["vol_ratio"] >= 1.6 else 1.4
            is_counter_trend = (htf_bias == "Bullish")
            reason_parts.append("2H bearish liquidity sweep SHORT")

    elif regime == "Trending":
        not_overextended = abs(price - data["ema21"]) <= (1.6 * atr_5m)
        bull_15m_5m = (data["ema9_15m"] > data["ema21_15m"] and data["ema9"] > data["ema21"] and data["closed_bullish"])
        bear_15m_5m = (data["ema9_15m"] < data["ema21_15m"] and data["ema9"] < data["ema21"] and data["closed_bearish"])

        if bull_15m_5m and not_overextended and data["upper_wick"] < (1.15 * data["body"]):
            if htf_bias == "Bullish":
                direction, htf_pts = "LONG", 3.0
                if data["touched_bull_zone"] and data["body_ratio"] >= 0.42:
                    liq_pts = 3.0
                    reason_parts.append("Sniper EMA/VWAP pullback LONG")
                elif price > data["swing_high"] and data["body_ratio"] >= 0.55 and data["vol_ratio"] >= 1.45:
                    liq_pts = 2.7
                    reason_parts.append("Confirmed volume breakout LONG")
                else:
                    return None
                vol_pts = 2.0 if (48 <= data["rsi"] <= 66 and data["vol_ratio"] >= 1.20 and price >= vwap * 0.999) else (1.2 if (45 <= data["rsi"] <= 70 and data["vol_ratio"] >= 1.0) else 0.5)

        elif bear_15m_5m and not_overextended and data["lower_wick"] < (1.15 * data["body"]):
            if htf_bias == "Bearish":
                direction, htf_pts = "SHORT", 3.0
                if data["touched_bear_zone"] and data["body_ratio"] >= 0.42:
                    liq_pts = 3.0
                    reason_parts.append("Sniper EMA/VWAP pullback SHORT")
                elif price < data["swing_low"] and data["body_ratio"] >= 0.55 and data["vol_ratio"] >= 1.45:
                    liq_pts = 2.7
                    reason_parts.append("Confirmed volume breakdown SHORT")
                else:
                    return None
                vol_pts = 2.0 if (34 <= data["rsi"] <= 52 and data["vol_ratio"] >= 1.20 and price <= vwap * 1.001) else (1.2 if (30 <= data["rsi"] <= 55 and data["vol_ratio"] >= 1.0) else 0.5)

    elif regime == "Fresh_Trend_Shift" and not sniper_mode:
        if data["ema9_15m"] > data["ema21_15m"] and data["ema9"] > data["ema21"] and data["closed_bullish"] and price >= vwap and 50 <= data["rsi"] <= 66 and data["body_ratio"] >= 0.50 and data["vol_ratio"] >= 1.30:
            direction, htf_pts, liq_pts, vol_pts = "LONG", 2.5, 2.6, 1.8
            reason_parts.append("Confirmed fresh shift LONG")
        elif data["ema9_15m"] < data["ema21_15m"] and data["ema9"] < data["ema21"] and data["closed_bearish"] and price <= vwap and 34 <= data["rsi"] <= 50 and data["body_ratio"] >= 0.50 and data["vol_ratio"] >= 1.30:
            direction, htf_pts, liq_pts, vol_pts = "SHORT", 2.5, 2.6, 1.8
            reason_parts.append("Confirmed fresh shift SHORT")

    elif regime == "Ranging":
        if data["rsi"] <= 33 and price <= data["swing_low"] * 1.004 and data["closed_bullish"] and data["lower_wick_rejection"] and data["vol_ratio"] >= 1.15:
            if htf_bias == "Bearish":
                return None
            direction, liq_pts = "LONG", 3.0
            htf_pts = 2.7 if htf_bias == "Bullish" else 2.3
            vol_pts = 2.0 if data["vol_ratio"] >= 1.35 else 1.4
            reason_parts.append("Sideways support wick bounce LONG")
        elif data["rsi"] >= 67 and price >= data["swing_high"] * 0.996 and data["closed_bearish"] and data["upper_wick_rejection"] and data["vol_ratio"] >= 1.15:
            if htf_bias == "Bullish":
                return None
            direction, liq_pts = "SHORT", 3.0
            htf_pts = 2.7 if htf_bias == "Bearish" else 2.3
            vol_pts = 2.0 if data["vol_ratio"] >= 1.35 else 1.4
            reason_parts.append("Sideways resistance wick rejection SHORT")

    elif regime == "High_Volatility":
        if data["bullish_sweep"] and htf_bias != "Bearish" and data["vol_ratio"] >= 1.70:
            direction, htf_pts, liq_pts, vol_pts = "LONG", 2.6, 3.0, 2.0
            reason_parts.append("High-Vol post-sweep LONG")
        elif data["bearish_sweep"] and htf_bias != "Bullish" and data["vol_ratio"] >= 1.70:
            direction, htf_pts, liq_pts, vol_pts = "SHORT", 2.6, 3.0, 2.0
            reason_parts.append("High-Vol post-sweep SHORT")

    if not direction:
        return None

    # Never buy right under resistance or short right into support
    if regime in ("Trending", "Fresh_Trend_Shift"):
        if direction == "LONG" and (data["swing_high"] > price) and ((data["swing_high"] - price) / price <= 0.0035) and data["vol_ratio"] < 1.45:
            return None
        if direction == "SHORT" and (price > data["swing_low"]) and ((price - data["swing_low"]) / price <= 0.0035) and data["vol_ratio"] < 1.45:
            return None

    # Reject stretched exhaustion candles & crowded funding
    if (direction == "LONG" and (closed_move > 1.6 or data["extreme_long_funding"])) or (direction == "SHORT" and (closed_move < -1.6 or data["extreme_short_funding"])):
        return None

    # Macro BTC alignment check (prevents buying into a BTC dump!)
    ctx_bias = market_ctx.get("bias", "NEUTRAL")
    if sniper_mode:
        if (direction == "LONG" and ctx_bias == "BEARISH") or (direction == "SHORT" and ctx_bias == "BULLISH"):
            return None

    ctx_bonus = 0.4 if ((direction == "LONG" and ctx_bias == "BULLISH") or (direction == "SHORT" and ctx_bias == "BEARISH")) else 0.0
    if (direction == "LONG" and ctx_bias == "BEARISH") or (direction == "SHORT" and ctx_bias == "BULLISH"):
        ctx_bonus = -0.6

    base_min_score = 7.9 if sniper_mode else 7.3
    min_score_req = round(max(7.1, min(8.4, base_min_score + float(setup_evo.get("score_delta") or 0.0))), 1)
    if (direction == "LONG" and market_ctx.get("flash_down")) or (direction == "SHORT" and market_ctx.get("flash_up")):
        return None

    # Anti-2.8% SL Trap: if coin needs >2.05% SL, SKIP it instead of gambling!
    min_sl_floor = 0.0135 if pair in ("BTCUSD", "ETHUSD") else 0.0155
    atr_sl_dist = (atr * (1.50 if regime == "High_Volatility" else 1.25)) / price
    struct_sl_dist = (
        ((price - (data["recent_swing_low"] - 0.30 * atr_5m)) / max(price, 1e-6))
        if direction == "LONG"
        else (((data["recent_swing_high"] + 0.30 * atr_5m) - price) / max(price, 1e-6))
    )
    natural_sl_dist = max(struct_sl_dist, atr_sl_dist * 0.85)
    if natural_sl_dist > MAX_ALLOWED_SL_PCT:
        return None
    sl_dist_pct = max(min_sl_floor, min(natural_sl_dist, MAX_ALLOWED_SL_PCT))

    if direction == "LONG":
        sl_price = price * (1.0 - sl_dist_pct)
        tp1_price = price * (1.0 + sl_dist_pct * TP1_R_MULT)
        tp2_price = price * (1.0 + sl_dist_pct * TP2_R_MULT)
    else:
        sl_price = price * (1.0 + sl_dist_pct)
        tp1_price = price * (1.0 - sl_dist_pct * TP1_R_MULT)
        tp2_price = price * (1.0 - sl_dist_pct * TP2_R_MULT)

    sl_rt = ((MAKER_FEE_RATE + TAKER_FEE_RATE) * (1.0 + GST_RATE) + SLIPPAGE_BUFFER) * 100.0
    tp_rt = ((MAKER_FEE_RATE * 2) * (1.0 + GST_RATE)) * 100.0
    if (sl_dist_pct * TP1_R_MULT * 100.0) < (3.8 * sl_rt):
        return None

    net_rr = round((((0.40 * TP1_R_MULT + 0.30 * TP2_R_MULT + 0.30 * 3.2) * sl_dist_pct * 100.0) - tp_rt) / (sl_dist_pct * 100.0 + sl_rt), 2)
    rr_pts = 2.0 if (net_rr >= 1.85 and data["vol_ratio"] >= 1.15) else (1.0 if net_rr >= 1.70 else 0.0)
    total_score = round(((htf_pts + liq_pts + vol_pts) * evo_weight) + rr_pts + ctx_bonus, 1)
    if total_score < min_score_req:
        return None

    leverage = max(1, min(int(0.90 / (3.0 * sl_dist_pct)), tier["max_leverage"]))
    tier_risk_pct = round(min(1.35, tier["base_risk_pct"] * setup_evo["risk_mult"]), 2)
    if is_counter_trend:
        tier_risk_pct = round(max(0.50, tier_risk_pct * 0.70), 2)

    return {
        "direction": direction, "regime": regime, "htf_bias": htf_bias, "is_counter_trend": is_counter_trend,
        "score": min(10.0, total_score), "entry_price": price, "sl_price": sl_price, "tp1_price": tp1_price,
        "tp2_price": tp2_price, "sl_dist_pct": sl_dist_pct, "leverage": leverage, "net_rr": net_rr,
        "tier_risk_pct": tier_risk_pct,
        "reason": f"[{tier['name']}|{ctx_bias}|{'SNIPER' if sniper_mode else 'STD'}] {', '.join(reason_parts)} | Score {total_score}/10 | SL {sl_dist_pct*100:.2f}% | Net R:R 1:{net_rr}"
    }
