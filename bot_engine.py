import time
import json
from datetime import datetime, timezone
from config_db import (
    supabase, LIVE_TRADING, MAX_CYCLE_SECONDS, SCAN_INTERVAL_SECONDS,
    WS_DB_REFRESH_SECONDS, WS_PING_INTERVAL_SECONDS, MAX_TOTAL_MARGIN_USAGE,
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
    default = {
        "macro_mode": "NORMAL",
        "direction_bias": "NEUTRAL",
        "focus_pairs": set(),
        "avoid_pairs": set(),
        "risk_scale": 1.0,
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
        if macro_mode not in ("NORMAL", "CAUTION_HALF_RISK", "PAUSE_LONG", "PAUSE_SHORT"):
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
            risk_scale = max(0.50, min(1.20, float(pd.get("risk_scale") or 1.0)))
        except Exception:
            risk_scale = 1.0

        return {
            "macro_mode": macro_mode,
            "direction_bias": bias,
            "focus_pairs": focus,
            "avoid_pairs": avoid,
            "risk_scale": risk_scale,
        }
    except Exception:
        return default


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
    now_ts = int(time.time())
    entry_candidates = []
    p1_exited_any = False

    # PRIORITY 1: Manage all open trades FIRST & collect high-probability entry candidates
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

            if pair in active_trade_pairs:
                continue

            last_sl_dt = parse_iso_utc(evo_mem.get("_last_sl_time"))
            if last_sl_dt and (now_utc - last_sl_dt).total_seconds() < (SL_COOLDOWN_MINUTES * 60):
                continue

            signal = evaluate_entry_signal(pair, data, evo_mem, tier, market_ctx)
            if signal:
                eff_score = signal["score"] + (0.3 if pair in ai_dir["focus_pairs"] else 0.0)
                entry_candidates.append((eff_score, bot, pair, balance, ath_balance, evo_mem, tier, t_info, data, signal))

        except Exception as bot_err:
            print(f"[ISOLATED BOT SCAN ERROR] {bot.get('name', 'Unknown')}: {bot_err}")
            continue

    if p1_exited_any:
        daily_stats = get_fleet_daily_stats()
        bot_daily_pnl = daily_stats["bot_daily_pnl"]
    active_bots = [b for b in bots if b.get("status") not in ("PAUSED", "DEAD")]
    total_fleet_capital = sum(float(b.get("balance") or 0) for b in active_bots) or 1000.0
    fleet_daily_pnl = sum(bot_daily_pnl.values())
    peak_daily_pnl = max(daily_stats["peak_daily_pnl"], fleet_daily_pnl)
    fleet_daily_loss_pct = (-fleet_daily_pnl / total_fleet_capital * 100.0) if fleet_daily_pnl < 0 else 0.0
    last_loss_dt = daily_stats.get("last_loss_dt")
    in_6h_fleet_pause = (
        fleet_daily_loss_pct >= FLEET_DAILY_CIRCUIT_LOSS_PCT
        and last_loss_dt is not None
        and (now_utc - last_loss_dt).total_seconds() < (FLEET_CIRCUIT_PAUSE_HOURS * 3600)
    )
    fleet_circuit_tripped = (fleet_daily_loss_pct >= FLEET_HARD_STOP_LOSS_PCT) or in_6h_fleet_pause

    daily_risk_mult = 1.0
    intraday_dd_pct = ((peak_daily_pnl - fleet_daily_pnl) / total_fleet_capital * 100.0) if peak_daily_pnl > fleet_daily_pnl else 0.0
    if fleet_daily_loss_pct >= FLEET_DAILY_CIRCUIT_LOSS_PCT:
        daily_risk_mult = 0.55
    elif fleet_daily_loss_pct >= FLEET_SOFT_BRAKE_LOSS_PCT or intraday_dd_pct >= INTRADAY_DD_BRAKE_PCT:
        daily_risk_mult = 0.60
    elif peak_daily_pnl >= (total_fleet_capital * DAILY_PROFIT_LOCK_TRIGGER_PCT / 100.0):
        giveback = peak_daily_pnl - fleet_daily_pnl
        if giveback >= (peak_daily_pnl * DAILY_PROFIT_LOCK_GIVEBACK):
            daily_risk_mult = 0.60

    total_used_margin = sum(estimate_open_margin(b) for b in active_bots if b.get("in_trade"))
    long_at_risk = sum(1 for b in active_bots if b.get("in_trade") and not b.get("tp1_hit") and (b.get("direction") or "LONG") == "LONG")
    short_at_risk = sum(1 for b in active_bots if b.get("in_trade") and not b.get("tp1_hit") and b.get("direction") == "SHORT")

    if not fleet_circuit_tripped:
        entry_candidates.sort(key=lambda x: x[0], reverse=True)
        for score, bot, pair, balance, ath_balance, evo_mem, tier, t_info, data, signal in entry_candidates:
            if time.monotonic() >= (window_deadline - 8):
                break
            if pair in active_trade_pairs:
                continue

            direction = signal["direction"]

            if direction == "LONG" and daily_stats["shock_pause_long"]:
                continue
            if direction == "SHORT" and daily_stats["shock_pause_short"]:
                continue

            if pair in ai_dir["avoid_pairs"]:
                continue
            if direction == "LONG" and ai_dir["macro_mode"] == "PAUSE_LONG":
                continue
            if direction == "SHORT" and ai_dir["macro_mode"] == "PAUSE_SHORT":
                continue

            at_risk_same_dir = long_at_risk if direction == "LONG" else short_at_risk
            if at_risk_same_dir >= CROWD_REDUCED_RISK_SLOTS:
                continue
            crowd_risk_mult = CROWD_REDUCED_RISK_MULT if at_risk_same_dir >= CROWD_FULL_RISK_SLOTS else 1.0

            try:
                name = bot["name"]
                evo_mem = update_survival_state(evo_mem, balance, ath_balance)
                in_survival = bool((evo_mem.get("_survival") or {}).get("active", False))
                streak_mult = get_bot_streak_risk_mult(evo_mem)
                risk_mode = "SURVIVAL" if in_survival else ("SOFT_BRAKE" if (daily_risk_mult < 1.0 or streak_mult < 1.0) else "STANDARD")

                ai_mult = ai_dir["risk_scale"]
                if ai_dir["macro_mode"] == "CAUTION_HALF_RISK":
                    ai_mult = min(ai_mult, 0.50)
                if pair in ai_dir["focus_pairs"]:
                    ai_mult *= 1.20
                if (direction == "LONG" and ai_dir["direction_bias"] == "BULLISH") or (direction == "SHORT" and ai_dir["direction_bias"] == "BEARISH"):
                    ai_mult *= 1.10
                elif (direction == "LONG" and ai_dir["direction_bias"] == "BEARISH") or (direction == "SHORT" and ai_dir["direction_bias"] == "BULLISH"):
                    ai_mult *= 0.80
                ai_mult = max(0.45, min(1.30, ai_mult))

                base_risk = min(0.5, signal["tier_risk_pct"]) if in_survival else signal["tier_risk_pct"]
                risk_pct = round(min(1.50, max(0.35, base_risk * daily_risk_mult * crowd_risk_mult * streak_mult * ai_mult)), 2)

                raw_notional = (balance * (risk_pct / 100.0)) / signal["sl_dist_pct"]
                if signal["regime"] == "High_Volatility":
                    raw_notional *= 0.5

                max_notional = balance * signal["leverage"] * 0.85
                vol_usd = data.get("volume_usd", 0.0)
                if vol_usd > 0:
                    liquidity_cap_inr = vol_usd * get_usd_inr() * 0.0025
                    max_notional = min(max_notional, liquidity_cap_inr)

                if real_available_inr is not None:
                    wallet_notional_cap = real_available_inr * 0.90 * signal["leverage"]
                    if wallet_notional_cap < 100.0:
                        continue
                    max_notional = min(max_notional, wallet_notional_cap)

                min_floor = min(balance * 0.15, 100.0)
                if max_notional < min_floor:
                    continue
                notional_inr = round(max(min_floor, min(raw_notional, max_notional)), 2)
                est_margin = min(balance * 0.85, notional_inr / max(signal["leverage"], 1))

                if ((total_used_margin + est_margin) / total_fleet_capital) > MAX_TOTAL_MARGIN_USAGE:
                    continue

                order_submit_ts = int(time.time())
                order_submit_iso = datetime.now(timezone.utc).isoformat()
                order_side = "buy" if direction == "LONG" else "sell"
                order_res = send_delta_order(
                    pair, order_side, notional_inr, ticker_info=t_info,
                    order_type="LIMIT_MAKER", price=signal["entry_price"],
                    sl_price=signal["sl_price"], leverage=signal["leverage"],
                    split_chunks=tier["split_chunks"], reduce_only=False,
                    max_safe_notional=max_notional, bot_balance=balance,
                    sl_dist_pct=signal["sl_dist_pct"]
                )
                if not order_res or not order_res.get("success", False):
                    print(f"[ORDER SKIPPED] {name} ({pair}): {order_res.get('error') if order_res else 'No response'}")
                    continue

                actual_entry_px = float(order_res.get("filled_price") or signal["entry_price"])
                filled_notional = float(order_res.get("actual_notional_inr") or round(notional_inr * float(order_res.get("filled_ratio", 1.0)), 2))
                filled_contracts = int(order_res.get("filled_contracts") or 0)
                actual_margin = min(balance * 0.85, filled_notional / max(signal["leverage"], 1))
                active_trade_pairs.add(pair)
                total_used_margin += actual_margin
                if direction == "LONG":
                    long_at_risk += 1
                else:
                    short_at_risk += 1

                if real_available_inr is not None:
                    real_available_inr = max(0.0, real_available_inr - actual_margin)

                if direction == "LONG":
                    final_sl = actual_entry_px * (1.0 - signal["sl_dist_pct"])
                    final_tp1 = actual_entry_px * (1.0 + signal["sl_dist_pct"] * 1.35)
                    final_tp2 = actual_entry_px * (1.0 + signal["sl_dist_pct"] * 2.25)
                else:
                    final_sl = actual_entry_px * (1.0 + signal["sl_dist_pct"])
                    final_tp1 = actual_entry_px * (1.0 - signal["sl_dist_pct"] * 1.35)
                    final_tp2 = actual_entry_px * (1.0 - signal["sl_dist_pct"] * 2.25)

                price_shifted = abs(actual_entry_px - signal["entry_price"]) / max(signal["entry_price"], 1e-6) > 0.001
                sl_sync_pending = False
                pending_sl_price = 0.0
                if LIVE_TRADING and (price_shifted or int(order_res.get("chunks_used") or 1) > 1):
                    if not update_live_exchange_sl(pair, direction, final_sl, t_info):
                        sl_sync_pending = True
                        pending_sl_price = round(final_sl, 6)

                evo_mem["_open_pnl"] = 0.0
                evo_mem["_contracts"] = filled_contracts
                evo_mem["_init_contracts"] = filled_contracts
                evo_mem["_sl_updated_ts"] = order_submit_ts
                evo_mem["_last_fill_ts"] = order_submit_iso
                evo_mem["_seen_order_ids"] = []
                evo_mem["_sl_sync_pending"] = sl_sync_pending
                evo_mem["_pending_sl_price"] = pending_sl_price
                evo_mem["_liq_rank"] = (tickers.get(pair) or {}).get("liq_rank", 999)

                safe_update_bot(bot, {
                    "in_trade": True,
                    "entry_price": round(actual_entry_px, 6),
                    "peak_pnl_pct": 0,
                    "status": "IN_TRADE",
                    "direction": direction,
                    "sl_price": round(final_sl, 6),
                    "tp1_price": round(final_tp1, 6),
                    "tp2_price": round(final_tp2, 6),
                    "tp1_hit": False,
                    "tp2_hit": False,
                    "remaining_pct": 100,
                    "trade_size_inr": filled_notional,
                    "active_regime": signal["regime"],
                    "entry_time": order_submit_iso,
                    "ath_balance": ath_balance,
                    "evolution_memory": evo_mem
                })

                log_decision({
                    "bot_id": f"BOT_{bot['id']}", "exchange": "Delta_Exchange", "margin_mode": "ISOLATED",
                    "capital_tier": tier["name"], "risk_mode": risk_mode, "market_regime": signal["regime"],
                    "market_bias": market_ctx["bias"], "ai_macro_mode": ai_dir["macro_mode"], "ai_bias": ai_dir["direction_bias"],
                    "htf_bias": signal["htf_bias"], "confluence_score": signal["score"],
                    "action": "BUY" if direction == "LONG" else "SELL",
                    "risk_pct_used": risk_pct,
                    "order_type": "LIMIT_MAKER", "pair": pair, "leverage": signal["leverage"],
                    "entry_price": round(actual_entry_px, 6), "stop_loss": round(final_sl, 6),
                    "take_profit_levels": [round(final_tp1, 6), round(final_tp2, 6)],
                    "estimated_net_rr": signal["net_rr"], "reasoning": signal["reason"]
                })
            except Exception as exec_err:
                print(f"[ISOLATED ENTRY ERROR] {bot.get('name', 'Unknown')}: {exec_err}")
                continue

    if time.monotonic() >= (window_deadline - 5):
        return

    open_bots = [b for b in bots if b.get("in_trade") and b.get("status") not in ("PAUSED", "DEAD")]
    if not open_bots:
        remaining = window_deadline - time.monotonic()
        if remaining > 0:
            time.sleep(min(remaining, SCAN_INTERVAL_SECONDS))
        return

    wanted_pairs = {b["pair"] for b in open_bots if b.get("pair")}
    ws, stream_type = open_realtime_ticker_stream(wanted_pairs)
    last_db_refresh = time.monotonic()
    last_live_sync = time.monotonic()
    last_ping_ts = time.monotonic()
    last_tick_ts = time.monotonic()

    try:
        while time.monotonic() < window_deadline:
            open_bots = [b for b in open_bots if b.get("in_trade") and b.get("status") not in ("PAUSED", "DEAD")]
            if not open_bots:
                remaining = window_deadline - time.monotonic()
                if remaining > 0:
                    time.sleep(min(remaining, 15.0))
                continue

            if (time.monotonic() - last_db_refresh) >= WS_DB_REFRESH_SECONDS:
                fresh_res = db_retry(lambda: supabase.table("bots").select("*").execute())
                bots = fresh_res.data if fresh_res and fresh_res.data else bots
                open_bots = [b for b in bots if b.get("in_trade") and b.get("status") not in ("PAUSED", "DEAD")]
                active_trade_pairs = {b["pair"] for b in open_bots if b.get("pair")}
                new_wanted = active_trade_pairs - wanted_pairs
                if new_wanted:
                    wanted_pairs.update(new_wanted)
                    if ws and stream_type == "DELTA_WS":
                        try:
                            ws.send_text(json.dumps({
                                "type": "subscribe",
                                "payload": {"channels": [{"name": "v2/ticker", "symbols": list(new_wanted)}]}
                            }))
                        except Exception:
                            pass
                last_db_refresh = time.monotonic()
                if not open_bots:
                    continue

            if LIVE_TRADING and (time.monotonic() - last_live_sync) >= 5.0:
                for bot in list(open_bots):
                    if not bot.get("in_trade"):
                        continue
                    pair = bot["pair"]
                    cur_px = (tickers.get(pair) or {}).get("price", float(bot.get("entry_price") or 0))
                    atr_val = pair_atr_cache.get(pair, cur_px * 0.012)
                    manage_open_position(bot, bots, top_pairs, tickers, cur_px, atr_val, bot_daily_pnl, active_trade_pairs)
                last_live_sync = time.monotonic()

            if ws:
                try:
                    if (time.monotonic() - last_ping_ts) >= WS_PING_INTERVAL_SECONDS:
                        ws.send_ping(stream_type)
                        last_ping_ts = time.monotonic()

                    raw_msg = ws.read_message()
                    if raw_msg:
                        tick_updates = parse_ws_price_updates(raw_msg, stream_type, wanted_pairs)
                        if tick_updates:
                            last_tick_ts = time.monotonic()
                            for pair, upd in tick_updates.items():
                                live_px = upd["price"]
                                if pair in tickers:
                                    tickers[pair]["price"] = live_px
                                    if upd["bid"] > 0:
                                        tickers[pair]["bid"] = upd["bid"]
                                    if upd["ask"] > 0:
                                        tickers[pair]["ask"] = upd["ask"]
                                else:
                                    tickers[pair] = {"price": live_px, "bid": upd["bid"], "ask": upd["ask"]}

                                atr_val = pair_atr_cache.get(pair, live_px * 0.012)
                                for bot in list(open_bots):
                                    if bot["pair"] == pair and bot.get("in_trade"):
                                        manage_open_position(
                                            bot, bots, top_pairs, tickers, live_px, atr_val,
                                            bot_daily_pnl, active_trade_pairs
                                        )
                    else:
                        # 15-Second Silent-Stream Watchdog: never let WS stall silently!
                        if (time.monotonic() - last_tick_ts) >= 15.0:
                            live_tickers, live_top = fetch_live_market_snapshot(products_map)
                            tickers.update(live_tickers)
                            for bot in list(open_bots):
                                if not bot.get("in_trade"):
                                    continue
                                pair = bot["pair"]
                                t_info = tickers.get(pair)
                                if t_info and t_info.get("price", 0) > 0:
                                    px = t_info["price"]
                                    atr_val = pair_atr_cache.get(pair, px * 0.012)
                                    manage_open_position(
                                        bot, bots, live_top, tickers, px, atr_val,
                                        bot_daily_pnl, active_trade_pairs
                                    )
                            ws.close()
                            ws, stream_type = open_realtime_ticker_stream(wanted_pairs)
                            last_tick_ts = time.monotonic()
                            last_ping_ts = time.monotonic()
                        else:
                            time.sleep(0.05)
                except Exception as ws_err:
                    print(f"WebSocket reconnecting: {ws_err}")
                    ws.close()
                    ws, stream_type = open_realtime_ticker_stream(wanted_pairs)
                    last_ping_ts = time.monotonic()
                    last_tick_ts = time.monotonic()
                    time.sleep(0.5)
            else:
                time.sleep(2.0)
                live_tickers, live_top = fetch_live_market_snapshot(products_map)
                tickers.update(live_tickers)
                for bot in list(open_bots):
                    if not bot.get("in_trade"):
                        continue
                    pair = bot["pair"]
                    t_info = tickers.get(pair)
                    if t_info and t_info.get("price", 0) > 0:
                        px = t_info["price"]
                        atr_val = pair_atr_cache.get(pair, px * 0.012)
                        manage_open_position(
                            bot, bots, live_top, tickers, px, atr_val,
                            bot_daily_pnl, active_trade_pairs
                        )
    finally:
        if ws:
            ws.close()


def run_cycle():
    session_start = time.monotonic()
    session_deadline = session_start + MAX_CYCLE_SECONDS
    products_map = fetch_delta_products()

    while time.monotonic() < (session_deadline - 15):
        if not products_map:
            products_map = fetch_delta_products()
        window_start = time.monotonic()
        window_deadline = min(session_deadline, window_start + SCAN_INTERVAL_SECONDS)
        try:
            run_single_window(products_map, window_deadline)
        except Exception as win_err:
            print(f"[WINDOW ERROR] Retrying next window: {win_err}")
            time.sleep(10)


if __name__ == "__main__":
    run_cycle()
