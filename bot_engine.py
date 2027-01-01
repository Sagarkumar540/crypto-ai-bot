import time
import json
from datetime import datetime, timezone
from config_db import (
    supabase, LIVE_TRADING, MAX_CYCLE_SECONDS, SCAN_INTERVAL_SECONDS,
    WS_DB_REFRESH_SECONDS, WS_PING_INTERVAL_SECONDS, MAX_TOTAL_MARGIN_USAGE,
    MAX_DAILY_TRADES_FLEET, MAX_DAILY_TRADES_SNIPER, MAX_DAILY_TRADES_PER_BOT,
    MAX_AT_RISK_TOTAL_NORMAL, MAX_AT_RISK_TOTAL_SNIPER, TP1_R_MULT, TP2_R_MULT,
    ROLLING_STREAK_WINDOW, ROLLING_STREAK_MAX_LOSSES,
    CROWD_FULL_RISK_SLOTS, CROWD_REDUCED_RISK_SLOTS, CROWD_REDUCED_RISK_MULT,
    SL_COOLDOWN_MINUTES, FLEET_SOFT_BRAKE_LOSS_PCT, INTRADAY_DD_BRAKE_PCT,
    FLEET_DAILY_CIRCUIT_LOSS_PCT, FLEET_CIRCUIT_PAUSE_HOURS,
    FLEET_HARD_STOP_LOSS_PCT, DAILY_PROFIT_LOCK_TRIGGER_PCT,
    DAILY_PROFIT_LOCK_GIVEBACK, SURVIVAL_MIN_BALANCE, RUNTIME,
    get_usd_inr, get_capital_tier, estimate_open_margin, fetch_live_usd_inr,
    log_decision, db_retry, safe_update_bot, parse_iso_utc, parse_memory
)
from ws_stream import open_realtime_ticker_stream, parse_ws_price_updates
from exchange_bridge import (
    fetch_delta_products, audit_orphan_live_positions, fetch_fresh_bid_ask,
    fetch_delta_available_inr, update_live_exchange_sl, send_delta_order
)
from market_strategy import (
    fetch_live_market_snapshot, get_market_context, analyze_pair,
    get_bot_streak_risk_mult, update_survival_state, evaluate_entry_signal
)
from trade_manager import (
    maybe_auto_rotate_pair, is_fleet_full, get_fleet_daily_stats,
    manage_open_position
)


def fetch_ai_supervisor_directives(now_utc):
    """Reads latest valid (<=6h) Hypothalamus permission directives from Supabase."""
    default = {
        "macro_mode": "NORMAL",
        "direction_bias": "NEUTRAL",
        "focus_pairs": set(),
        "avoid_pairs": set(),
        "risk_scale": 1.0,
        "max_open_at_risk": MAX_AT_RISK_TOTAL_NORMAL,
        "min_entry_score": 7.3,
    }
    try:
        res = db_retry(
            lambda: supabase.table("ai_supervisor_reports")
            .select("macro_mode,metrics_snapshot,valid_until")
            .order("created_at", desc=True)
            .limit(1)
            .execute()
        )
        rows = res.data if res and res.data else []
        if not rows:
            return default
        row = rows[0]
        valid_dt = parse_iso_utc(row.get("valid_until"))
        if valid_dt and now_utc > valid_dt:
            return default

        macro_mode = str(row.get("macro_mode") or "NORMAL").upper().strip()
        if macro_mode not in ("NORMAL", "SNIPER_ONLY", "CAUTION_HALF_RISK", "PAUSE_LONG", "PAUSE_SHORT", "PAUSE_ALL"):
            macro_mode = "NORMAL"

        snap = row.get("metrics_snapshot")
        if isinstance(snap, str):
            try:
                snap = json.loads(snap)
            except Exception:
                snap = {}
        pd = (snap.get("profit_directives") if isinstance(snap, dict) else None) or {}

        bias = str(pd.get("direction_bias") or "NEUTRAL").upper().strip()
        if bias not in ("BULLISH", "BEARISH", "NEUTRAL"):
            bias = "NEUTRAL"

        focus = {str(p).upper().strip() for p in (pd.get("focus_pairs") or []) if p}
        avoid = {str(p).upper().strip() for p in (pd.get("avoid_pairs") or []) if p} - focus
        try:
            risk_scale = max(0.50, min(1.15, float(pd.get("risk_scale") or 1.0)))
        except Exception:
            risk_scale = 1.0
        try:
            max_open = int(pd.get("max_open_at_risk") or (MAX_AT_RISK_TOTAL_SNIPER if macro_mode in ("SNIPER_ONLY", "CAUTION_HALF_RISK") else MAX_AT_RISK_TOTAL_NORMAL))
        except Exception:
            max_open = MAX_AT_RISK_TOTAL_SNIPER
        try:
            min_score = float(pd.get("min_entry_score") or (7.9 if macro_mode in ("SNIPER_ONLY", "CAUTION_HALF_RISK") else 7.3))
        except Exception:
            min_score = 7.4

        return {
            "macro_mode": macro_mode,
            "direction_bias": bias,
            "focus_pairs": focus,
            "avoid_pairs": avoid,
            "risk_scale": risk_scale,
            "max_open_at_risk": max(0, min(MAX_AT_RISK_TOTAL_NORMAL, max_open)),
            "min_entry_score": max(7.1, min(9.9, min_score)),
        }
    except Exception:
        return default


def get_local_hypothalamus_reflex(now_utc):
    """
    Live 5-Minute Hypothalamus Reflex (auto-maintains health between 3h AI runs):
    - Counts today's closed trades fleet-wide & per bot (stops 39-trade spam days!)
    - Checks last 6 closed trades: if >=4 are SLs, auto-engages DEFENSIVE_SNIPER!
    """
    today_str = now_utc.strftime("%Y-%m-%d")
    today_fleet_trades = 0
    bot_today_counts = {}
    recent_losses_6 = 0
    try:
        res = db_retry(
            lambda: supabase.table("trades")
            .select("bot_name,side,pnl,created_at")
            .order("created_at", desc=True)
            .limit(45)
            .execute()
        )
        rows = res.data if res and res.data else []
        closed_rows = [r for r in rows if "CLOSE" in str(r.get("side") or "").upper()]
        for r in closed_rows[:ROLLING_STREAK_WINDOW]:
            if float(r.get("pnl") or 0.0) < 0:
                recent_losses_6 += 1
        for r in closed_rows:
            if str(r.get("created_at") or "").startswith(today_str):
                today_fleet_trades += 1
                bn = str(r.get("bot_name") or "")
                bot_today_counts[bn] = bot_today_counts.get(bn, 0) + 1
    except Exception:
        pass
    return {
        "today_fleet_trades": today_fleet_trades,
        "bot_today_counts": bot_today_counts,
        "defensive_streak": (recent_losses_6 >= ROLLING_STREAK_MAX_LOSSES),
        "recent_losses_6": recent_losses_6,
    }


def run_single_window(products_map, window_deadline):
    RUNTIME["usd_inr"] = fetch_live_usd_inr()

    res = db_retry(lambda: supabase.table("bots").select("*").execute())
    bots = res.data if res and res.data else []
    if not bots:
        print("No bots found in Supabase.")
        return

    tickers, top_pairs = fetch_live_market_snapshot(products_map)
    live_btc_px = (tickers.get("BTCUSD") or {}).get("price", 0.0)
    market_ctx = get_market_context(live_btc_px)
    real_available_inr = fetch_delta_available_inr()

    active_bots = [b for b in bots if b.get("status") not in ("PAUSED", "DEAD")]
    if LIVE_TRADING:
        audit_orphan_live_positions(active_bots)

    num_active = max(len(active_bots), 1)
    dynamic_api_delay = min(0.12 * num_active, 0.8)
    daily_stats = get_fleet_daily_stats()
    bot_daily_pnl = daily_stats["bot_daily_pnl"]

    active_trade_pairs = {b["pair"] for b in active_bots if b.get("in_trade") and b.get("pair")}
    analysis_cache = {}
    pair_atr_cache = {}
    now_utc = datetime.now(timezone.utc)
    ai_dir = fetch_ai_supervisor_directives(now_utc)
    reflex = get_local_hypothalamus_reflex(now_utc)

    # Hypothalamus Master Permission Synthesis (AI Supervisor + Local 5-min Reflex)
    sniper_mode = (
        ai_dir["macro_mode"] in ("SNIPER_ONLY", "CAUTION_HALF_RISK")
        or reflex["defensive_streak"]
    )
    pause_all_entries = (ai_dir["macro_mode"] == "PAUSE_ALL")
    effective_min_score = max(ai_dir["min_entry_score"], 8.0 if reflex["defensive_streak"] else 7.3)
    effective_max_open = min(
        ai_dir["max_open_at_risk"],
        MAX_AT_RISK_TOTAL_SNIPER if sniper_mode else MAX_AT_RISK_TOTAL_NORMAL
    )
    fleet_daily_cap = MAX_DAILY_TRADES_SNIPER if sniper_mode else MAX_DAILY_TRADES_FLEET

    now_ts = int(time.time())
    entry_candidates = []
    p1_exited_any = False

    # PRIORITY 1: Always manage all open trades FIRST (even during PAUSE_ALL!)
    ordered_bots = sorted(active_bots, key=lambda b: 0 if b.get("in_trade") else 1)

    for bot in ordered_bots:
        if time.monotonic() >= (window_deadline - 10):
            break

        try:
            pair = bot["pair"]
            balance = float(bot.get("balance") or 0)
            initial_cap = float(bot.get("initial_capital") or 500)
            ath_balance = max(float(bot.get("ath_balance") or 0), balance, initial_cap)
            in_trade = bool(bot.get("in_trade"))
            evo_mem = parse_memory(bot.get("evolution_memory"))

            if balance < SURVIVAL_MIN_BALANCE and not in_trade:
                safe_update_bot(bot, {"status": "DEAD"})
                continue

            fleet_full = is_fleet_full(bots, top_pairs)
            tier = get_capital_tier(balance, fleet_full=fleet_full)
            t_info = tickers.get(pair)

            if not in_trade:
                pair, rotated, evo_mem = maybe_auto_rotate_pair(bot, bots, top_pairs, tickers, tier, evo_mem, now_ts)
                if rotated:
                    t_info = tickers.get(pair)

            pause_dt = parse_iso_utc(bot.get("pause_until"))
            if pause_dt and now_utc < pause_dt and not in_trade:
                continue

            entry_dt = parse_iso_utc(bot.get("entry_time")) if in_trade else None
            sl_updated_ts = int(evo_mem.get("_sl_updated_ts") or 0)
            if in_trade and (bot.get("tp1_hit") or bot.get("tp2_hit")) and sl_updated_ts == 0:
                sl_updated_ts = now_ts
                evo_mem["_sl_updated_ts"] = now_ts
                safe_update_bot(bot, {"evolution_memory": evo_mem})

            cache_key = (pair, str(entry_dt) if entry_dt else "SCAN", sl_updated_ts if in_trade else 0)
            if cache_key not in analysis_cache:
                analysis_cache[cache_key] = analyze_pair(pair, t_info, entry_dt=entry_dt, sl_updated_ts=sl_updated_ts)
                time.sleep(dynamic_api_delay)
            data = analysis_cache[cache_key]

            if not data or data.get("emergency"):
                log_decision({
                    "bot_id": f"BOT_{bot['id']}", "exchange": "Delta_Exchange",
                    "action": "EMERGENCY_PAUSE", "pair": pair,
                    "reasoning": data.get("reason", "Feed error") if data else "No data"
                })
                if in_trade:
                    fallback_px = float((t_info or {}).get("price") or 0)
                    if fallback_px <= 0:
                        fb_bid, fb_ask = fetch_fresh_bid_ask(pair, t_info)
                        if fb_bid > 0 and fb_ask > 0:
                            fallback_px = (fb_bid + fb_ask) / 2.0
                    if fallback_px <= 0 and (not LIVE_TRADING) and entry_dt and not bot.get("tp1_hit"):
                        if ((now_utc - entry_dt).total_seconds() / 3600.0) >= 48.0:
                            fallback_px = float(bot.get("entry_price") or 0)
                    if fallback_px > 0:
                        manage_open_position(
                            bot, bots, top_pairs, tickers, fallback_px, fallback_px * 0.012,
                            bot_daily_pnl, active_trade_pairs
                        )
                        if not bot.get("in_trade"):
                            p1_exited_any = True
                continue

            pair_atr_cache[pair] = data["atr"]

            if in_trade:
                manage_open_position(
                    bot, bots, top_pairs, tickers, data["price"], data["atr"],
                    bot_daily_pnl, active_trade_pairs,
                    wick_low=data.get("wick_low"), wick_high=data.get("wick_high")
                )
                if not bot.get("in_trade"):
                    p1_exited_any = True
                continue

            if pause_all_entries or pair in active_trade_pairs or pair in ai_dir["avoid_pairs"]:
                continue

            if reflex["bot_today_counts"].get(bot.get("name", ""), 0) >= MAX_DAILY_TRADES_PER_BOT:
                continue

            last_sl_dt = parse_iso_utc(evo_mem.get("_last_sl_time"))
            if last_sl_dt and (now_utc - last_sl_dt).total_seconds() < (SL_COOLDOWN_MINUTES * 60):
                continue

            signal = evaluate_entry_signal(pair, data, evo_mem, tier, market_ctx, sniper_mode=sniper_mode)
            if signal and signal["score"] >= effective_min_score:
                eff_score = signal["score"] + (0.3 if pair in ai_dir["focus_pairs"] else 0.0)
                entry_candidates.append((eff_score, bot, pair, balance, ath_balance, evo_mem, tier, t_info, data, signal))

        except Exception as bot_err:
            print(f"[ISOLATED BOT SCAN ERROR] {bot.get('name', 'Unknown')}: {bot_err}")
            continue

    if p1_exited_any:
        daily_stats = get_fleet_daily_stats()
        bot_daily_pnl = daily_stats["bot_daily_pnl"]
    active_bots = [b for b in bots if b.get("status") not
