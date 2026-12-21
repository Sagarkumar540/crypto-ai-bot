import time
from datetime import datetime, timezone
from config_db import (
    DELTA_BASE_URL, BINANCE_BASE_URL, HTTP,
    MAX_FLEET_BOTS, LIQUIDITY_SCAN_POOL, STABLECOIN_BASES, FALLBACK_COINS
)


def _is_valid_tradable_symbol(sym):
    if not sym.endswith("USD") or len(sym) < 5:
        return False
    base = sym[:-3].upper()
    if base in STABLECOIN_BASES or not base.isalnum():
        return False
    return True


def fetch_live_market_snapshot(products_map=None):
    """Scans live Delta Exchange India perpetuals and ranks Top-25 by Institutional Liquidity Score (Turnover x OI / Spread)."""
    tickers = {}
    top_pairs = []
    pmap = products_map or {}

    try:
        res = HTTP.get(f"{DELTA_BASE_URL}/v2/tickers", timeout=6).json()
        items = res.get("result", [])
        candidates = []
        for item in items:
            sym = str(item.get("symbol") or "").upper()
            ctype = str(item.get("contract_type", "")).lower()
            if not _is_valid_tradable_symbol(sym) or ("perpetual" not in ctype and sym not in FALLBACK_COINS):
                continue

            price = float(item.get("mark_price") or item.get("close") or 0)
            vol_usd = float(item.get("turnover_usd") or item.get("volume") or 0)
            quotes = item.get("quotes") or {}
            bid = float(quotes.get("best_bid") or price)
            ask = float(quotes.get("best_ask") or price)
            spread_pct = ((ask - bid) / ask * 100.0) if (ask > 0 and bid > 0 and ask >= bid) else 0.0
            funding_rate = float(item.get("funding_rate") or 0)
            oi = float(item.get("oi_value_usd") or item.get("oi") or 0)

            oi_boost = 1.0 + min(oi / max(vol_usd, 1.0), 2.0) * 0.50
            liq_score = (vol_usd * oi_boost) / (1.0 + spread_pct * 10.0) if (price > 0 and vol_usd > 0) else 0.0

            pmeta = pmap.get(sym) or {}
            info = {
                "price": price, "bid": bid, "ask": ask, "volume": vol_usd,
                "spread_pct": spread_pct, "funding_rate": funding_rate, "oi": oi,
                "liq_score": round(liq_score, 2), "liq_rank": 999,
                "contract_value": pmeta.get("contract_value") or float(item.get("contract_value") or 0),
                "tick_size": pmeta.get("tick_size") or float(item.get("tick_size") or 0),
                "product_id": pmeta.get("product_id") or item.get("product_id"),
                "source": "DELTA"
            }
            tickers[sym] = info
            if price > 0 and vol_usd > 0 and spread_pct <= 0.15:
                candidates.append((liq_score, sym))

        candidates.sort(reverse=True)
        top_pairs = [sym for _, sym in candidates[:LIQUIDITY_SCAN_POOL]]
        for rank_idx, sym in enumerate(top_pairs, 1):
            if sym in tickers:
                tickers[sym]["liq_rank"] = rank_idx
        if len(top_pairs) >= 5:
            return tickers, top_pairs
    except Exception as e:
        print(f"Delta snapshot fallback triggered: {e}")

    try:
        res = HTTP.get(f"{BINANCE_BASE_URL}/api/v3/ticker/24hr", timeout=6).json()
        candidates = []
        if isinstance(res, list):
            for item in res:
                raw_sym = str(item.get("symbol") or "").upper()
                if not raw_sym.endswith("USDT"):
                    continue
                pair = raw_sym[:-4] + "USD"
                if not _is_valid_tradable_symbol(pair):
                    continue
                price = float(item.get("lastPrice") or 0)
                vol_usd = float(item.get("quoteVolume") or 0)
                bid = float(item.get("bidPrice") or price)
                ask = float(item.get("askPrice") or price)
                spread_pct = ((ask - bid) / ask * 100.0) if (ask > 0 and bid > 0 and ask >= bid) else 0.0
                liq_score = vol_usd / (1.0 + spread_pct * 10.0) if (price > 0 and vol_usd > 0) else 0.0

                pmeta = pmap.get(pair) or {}
                info = {
                    "price": price, "bid": bid, "ask": ask, "volume": vol_usd,
                    "spread_pct": spread_pct, "funding_rate": 0.0, "oi": 0.0,
                    "liq_score": round(liq_score, 2), "liq_rank": 999,
                    "contract_value": pmeta.get("contract_value", 0.0),
                    "tick_size": pmeta.get("tick_size", 0.0),
                    "product_id": pmeta.get("product_id"),
                    "source": "BINANCE_FALLBACK"
                }
                tickers[pair] = info
                if pair in FALLBACK_COINS or (price > 0 and vol_usd > 50_000_000 and spread_pct <= 0.15):
                    candidates.append((liq_score, pair))
        candidates.sort(reverse=True)
        top_pairs = [sym for _, sym in candidates[:LIQUIDITY_SCAN_POOL]] or FALLBACK_COINS[:MAX_FLEET_BOTS]
        for rank_idx, sym in enumerate(top_pairs, 1):
            if sym in tickers:
                tickers[sym]["liq_rank"] = rank_idx
    except Exception as e:
        print(f"Binance snapshot error: {e}")
        top_pairs = FALLBACK_COINS[:MAX_FLEET_BOTS]

    return tickers, top_pairs


def get_candles(pair, resolution, count=56):
    now = int(time.time())
    sec_map = {"1h": 3600, "15m": 900, "5m": 300, "1m": 60}
    sec = sec_map.get(resolution, 300)
    try:
        start = now - (count + 8) * sec
        res = HTTP.get(
            f"{DELTA_BASE_URL}/v2/history/candles",
            params={"resolution": resolution, "symbol": pair, "start": start, "end": now},
            timeout=6
        ).json()
        candles = res.get("result", [])
        if len(candles) >= 5:
            candles.sort(key=lambda x: x["time"])
            return [{
                "time": int(c["time"]), "open": float(c["open"]),
                "high": float(c["high"]), "low": float(c["low"]),
                "close": float(c["close"]), "volume": float(c["volume"])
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
        if isinstance(res, list) and len(res) >= 5:
            return [{
                "time": int(c[0] // 1000), "open": float(c[1]),
                "high": float(c[2]), "low": float(c[3]),
                "close": float(c[4]), "volume": float(c[5])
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
    """True Wilder's smoothed ATR."""
    if len(candles) < period + 2:
        return 0.0
    trs = []
    for i in range(1, len(candles)):
        h, l, pc = candles[i]["high"], candles[i]["low"], candles[i - 1]["close"]
        trs.append(max(h - l, abs(h - pc), abs(l - pc)))
    atr = sum(trs[:period]) / period
    for tr in trs[period:]:
        atr = ((atr * (period - 1)) + tr) / period
    return atr


def compute_rsi(closes, period=14):
    """True Wilder's smoothed RSI."""
    if len(closes) < period + 2:
        return 50.0
    gains, losses = [], []
    for i in range(1, len(closes)):
        diff = closes[i] - closes[i - 1]
        gains.append(max(diff, 0.0))
        losses.append(max(-diff, 0.0))
    avg_gain = sum(gains[:period]) / period
    avg_loss = sum(losses[:period]) / period
    for i in range(period, len(gains)):
        avg_gain = ((avg_gain * (period - 1)) + gains[i]) / period
        avg_loss = ((avg_loss * (period - 1)) + losses[i]) / period
    if avg_loss <= 1e-12:
        return 100.0 if avg_gain > 0 else 50.0
    rs = avg_gain / avg_loss
    return 100.0 - (100.0 / (1.0 + rs))


def compute_adx(candles, period=14):
    """Wilder's ADX to accurately separate Trending vs Sideways markets."""
    if len(candles) < (period * 2) + 2:
        return 20.0
    trs, plus_dms, minus_dms = [], [], []
    for i in range(1, len(candles)):
        h, l, pc = candles[i]["high"], candles[i]["low"], candles[i - 1]["close"]
        ph, pl = candles[i - 1]["high"], candles[i - 1]["low"]
        trs.append(max(h - l, abs(h - pc), abs(l - pc)))
        up_move = h - ph
        down_move = pl - l
        plus_dms.append(up_move if (up_move > down_move and up_move > 0) else 0.0)
        minus_dms.append(down_move if (down_move > up_move and down_move > 0) else 0.0)

    tr_s = sum(trs[:period])
    p_s = sum(plus_dms[:period])
    m_s = sum(minus_dms[:period])
    dxs = []
    for i in range(period, len(trs)):
        tr_s = tr_s - (tr_s / period) + trs[i]
        p_s = p_s - (p_s / period) + plus_dms[i]
        m_s = m_s - (m_s / period) + minus_dms[i]
        if tr_s <= 1e-12:
            continue
        p_di = 100.0 * (p_s / tr_s)
        m_di = 100.0 * (m_s / tr_s)
        denom = p_di + m_di
        dxs.append(100.0 * abs(p_di - m_di) / denom if denom > 1e-12 else 0.0)

    if not dxs:
        return 20.0
    if len(dxs) < period:
        return sum(dxs) / len(dxs)
    adx = sum(dxs[:period]) / period
    for dx in dxs[period:]:
        adx = ((adx * (period - 1)) + dx) / period
    return adx


def compute_vwap(candles):
    """Rolling institutional session VWAP over closed 5m candles."""
    pv_sum = 0.0
    v_sum = 0.0
    for c in candles:
        tp = (c["high"] + c["low"] + c["close"]) / 3.0
        vol = max(c["volume"], 0.0)
        pv_sum += tp * vol
        v_sum += vol
    return (pv_sum / v_sum) if v_sum > 0 else (candles[-1]["close"] if candles else 0.0)


def get_market_context(live_btc_price=0.0):
    """
    Two-Way Soft Market Context (NO rigid Uptrend=LONG-only / Downtrend=SHORT-only block!).
    Provides a gentle score bonus when aligned with BTC+ETH, and flags extreme 30m flash spikes
    so counter-trend trades during a live waterfall/rocket require extra confirmation instead of blocking blindly.
    """
    c1h_btc = get_candles("BTCUSD", "1h", 34)
    c15m_btc = get_candles("BTCUSD", "15m", 18)
    c1h_eth = get_candles("ETHUSD", "1h", 28)

    if len(c1h_btc) < 25:
        return {"bias": "NEUTRAL", "flash_down": False, "flash_up": False}

    closed_1h = c1h_btc[:-1]
    closes_btc = [c["close"] for c in closed_1h]
    ema9_btc = compute_ema(closes_btc, 9)
    ema21_btc = compute_ema(closes_btc, 21)
    btc_spread_pct = ((ema9_btc - ema21_btc) / max(ema21_btc, 1e-6)) * 100.0

    btc_now = live_btc_price if live_btc_price > 0 else c1h_btc[-1]["close"]
    intra_hour_pct = ((btc_now - c1h_btc[-1]["open"]) / max(c1h_btc[-1]["open"], 1e-6)) * 100.0
    fast_30m_pct = 0.0
    if len(c15m_btc) >= 3:
        ref_30m = c15m_btc[-3]["open"]
        fast_30m_pct = ((btc_now - ref_30m) / max(ref_30m, 1e-6)) * 100.0

    eth_spread_pct = 0.0
    if len(c1h_eth) >= 24:
        closes_eth = [c["close"] for c in c1h_eth[:-1]]
        eth_ema9 = compute_ema(closes_eth, 9)
        eth_ema21 = compute_ema(closes_eth, 21)
        eth_spread_pct = ((eth_ema9 - eth_ema21) / max(eth_ema21, 1e-6)) * 100.0

    flash_down = (fast_30m_pct <= -1.10) or (intra_hour_pct <= -1.25)
    flash_up = (fast_30m_pct >= 1.10) or (intra_hour_pct >= 1.25)

    if flash_down:
        bias = "BEARISH"
    elif flash_up:
        bias = "BULLISH"
    elif btc_spread_pct >= 0.25 and eth_spread_pct >= -0.10:
        bias = "BULLISH"
    elif btc_spread_pct <= -0.25 and eth_spread_pct <= 0.10:
        bias = "BEARISH"
    else:
        bias = "NEUTRAL"

    return {
        "bias": bias,
        "flash_down": flash_down,
        "flash_up": flash_up,
        "fast_30m_pct": round(fast_30m_pct, 2)
    }


def is_near_funding_settlement():
    now = datetime.now(timezone.utc)
    return (now.hour in (7, 15, 23)) and (now.minute >= 30)
