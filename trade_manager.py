import time
from datetime import datetime, timezone, timedelta
from config_db import (
    supabase, LIVE_TRADING, MAX_FLEET_BOTS, LIQUIDITY_SCAN_POOL,
    CORE_ANCHOR_PAIRS, ROTATION_DROP_RANK, ROTATION_MIN_STAY_HOURS,
    QUARANTINE_HOURS, AUTO_SWAP_CONSEC_SLS, SHOCK_SL_COUNT,
    SHOCK_WINDOW_MIN, SHOCK_PAUSE_MIN, CONSECUTIVE_SL_PAUSE_HOURS,
    BOT_DAILY_CIRCUIT_LOSS_PCT, BOT_CIRCUIT_PAUSE_HOURS, ZOMBIE_HOURS,
    SURVIVAL_MIN_BALANCE, PEAK_DB_STEP_PCT, get_usd_inr, get_capital_tier,
    log_decision, db_retry, safe_update_bot, safe_insert_bot,
    safe_insert_trade, parse_iso_utc, parse_memory
)
from exchange_bridge import (
    calculate_net_pnl, cancel_open_stop_orders, sync_live_exchange_fill,
    update_live_exchange_sl, send_delta_order
)
from market_strategy import record_evolution_trade, update_survival_state


def is_pair_affordable_for_bot(pair, tickers, balance=None, tier=None):
    """Ensures a bot never auto-rotates into a coin whose 1-lot minimum exceeds its live balance/risk."""
    t_info = (tickers or {}).get(pair)
    if not t_info or float(t_info.get("price") or 0) <= 0:
        return False
    if float(t_info.get("spread_pct") or 0) > 0.15:
        return False
    if not LIVE_TRADING or balance is None:
        return True
    if not t_info.get("product_id") or float(t_info.get("contract_value") or 0) <= 0:
        return False
    one_lot_inr = float(t_info["price"]) * float(t_info["contract_value"]) * get_usd_inr()
    max_lev = int((tier or get_capital_tier(balance)).get("max_leverage") or 2)
    return (one_lot_inr <= balance * max_lev * 0.85) and ((one_lot_inr * 0.016) <= (balance * 0.030))


def pick_strictly_unused_pair(all_bots, top_pairs, pool_depth=MAX_FLEET_BOTS, tickers=None, balance=None, tier=None, excluded_pairs=None, ignore_fleet_cap=False):
    alive = [b for b in all_bots if b.get("status") not in ("DEAD", "PAUSED")]
    if (not ignore_fleet_cap) and len(alive) >= MAX_FLEET_BOTS:
        return None
    used = {b.get("pair") for b in alive if b.get("pair")}
    blocked = used | set(excluded_pairs or ())
    for p in top_pairs[:pool_depth]:
        if p in blocked:
            continue
        if tickers is not None and not is_pair_affordable_for_bot(p, tickers, balance=balance, tier=tier):
            continue
        return p
    return None


def maybe_auto_rotate_pair(bot, all_bots, top_pairs, tickers, tier, evo_mem, now_ts):
    """
    Autonomous Institutional Liquidity & Performance Coin Rotator (v9.1):
    1. Duplicate Pair Self-Heal -> Instant swap so 1-Coin = 1-Bot never breaks.
    2. Broken/Offline/Wide-Spread Coin -> Instant swap into Top-15 liquid pair.
    3. Chronic Bleeder (3 consec SLs OR >=6 trades with WR<35%, PF<0.85, Net<-12) -> 72h Quarantine + Auto-Swap.
    4. Institutional Liquidity Shift (non-core coin drops below Rank #18 & fresh Top-15 liquid coin available) -> Auto-Swap.
    """
    if bot.get("in_trade"):
        return bot["pair"], False, evo_mem

    pair = bot["pair"]
    balance = float(bot.get("balance") or 500)
    t_info = tickers.get(pair)

    # Prune expired quarantine entries
    raw_q = evo_mem.get("_quarantine")
    quarantine = {}
    if isinstance(raw_q, dict):
        for q_pair, exp_ts in raw_q.items():
            try:
                if int(exp_ts) > now_ts:
                    quarantine[q_pair] = int(exp_ts)
            except Exception:
                pass
    evo_mem["_quarantine"] = quarantine

    last_rot_ts = int(evo_mem.get("_last_rotated_ts") or 0)
    stay_ok = (now_ts - last_rot_ts) >= (ROTATION_MIN_STAY_HOURS * 3600)

    is_offline = (not t_info or float(t_info.get("price") or 0) <= 0 or float(t_info.get("volume") or 0) <= 0 or float(t_info.get("spread_pct") or 0) > 0.20)
    low_liq_pro = (tier["name"] in ("PRO", "WHALE") and pair not in top_pairs[:tier["pool_depth"]])

    # Duplicate Pair Self-Heal: if another alive bot with smaller id (or already in_trade) holds this pair, rotate this one!
    is_duplicate_pair = False
    for other in all_bots:
        if other.get("id") == bot.get("id"):
            continue
        if other.get("status") in ("DEAD", "PAUSED"):
            continue
        if other.get("pair") == pair:
            if other.get("in_trade") or (str(other.get("id", "")) < str(bot.get("id", ""))):
                is_duplicate_pair = True
                break

    # Chronic underperformance check (non-core altcoins only)
    recent = list(evo_mem.get("_recent_pnls") or [])
    consec_losses = int(evo_mem.get("_consec_losses") or 0)
    is_chronic_bleeder = False
    if pair not in CORE_ANCHOR_PAIRS:
        if consec_losses >= AUTO_SWAP_CONSEC_SLS:
            is_chronic_bleeder = True
        elif len(recent) >= 6:
            wins = [x for x in recent if x > 0]
            losses = [abs(x) for x in recent if x < 0]
            wr = len(wins) / len(recent)
            pf = (sum(wins) / sum(losses)) if sum(losses) > 0 else 2.0
            if wr < 0.35 and pf < 0.85 and sum(recent) < -12.0:
                is_chronic_bleeder = True

    # Institutional Liquidity Shift check (non-core altcoin dropped below Top-18 liquidity)
    dropped_liquidity = (
        pair not in CORE_ANCHOR_PAIRS
        and len(top_pairs) >= ROTATION_DROP_RANK
        and pair not in top_pairs[:ROTATION_DROP_RANK]
    )

    rotate_reason = None
    search_depth = tier["pool_depth"]
    if is_duplicate_pair:
        rotate_reason = f"Duplicate pair self-heal ({pair} already managed by another bot)"
        search_depth = LIQUIDITY_SCAN_POOL
    elif is_offline:
        rotate_reason = "Offline/illiquid spread (>0.20%) emergency migration"
        search_depth = LIQUIDITY_SCAN_POOL
    elif is_chronic_bleeder:
        rotate_reason = f"Performance quarantine ({consec_losses} consec SLs / weak rolling PF)"
        quarantine[pair] = now_ts + (QUARANTINE_HOURS * 3600)
        evo_mem["_quarantine"] = quarantine
        search_depth = min(20, LIQUIDITY_SCAN_POOL)
    elif stay_ok and dropped_liquidity:
        rotate_reason = f"Institutional liquidity shift (dropped outside Top-{ROTATION_DROP_RANK})"
        search_depth = MAX_FLEET_BOTS
    elif stay_ok and low_liq_pro:
        rotate_reason = f"{tier['name']} tier liquidity upgrade"
        search_depth = tier["pool_depth"]

    if not rotate_reason:
        return pair, False, evo_mem

    excluded = set(quarantine.keys()) | {pair}
    new_pair = pick_strictly_unused_pair(
        all_bots, top_pairs, pool_depth=search_depth,
        tickers=tickers, balance=balance, tier=tier,
        excluded_pairs=excluded, ignore_fleet_cap=True
    )
    if not new_pair or new_pair == pair:
        return pair, False, evo_mem

    new_rank = (tickers.get(new_pair) or {}).get("liq_rank", 999)
    evo_mem["_recent_pnls"] = []
    evo_mem["_consec_losses"] = 0
    evo_mem["_last_sl_time"] = None
    evo_mem["_last_rotated_ts"] = now_ts
    evo_mem["_last_rotated_from"] = pair
    evo_mem["_last_rotated_reason"] = rotate_reason
    evo_mem["_liq_rank"] = new_rank
    safe_update_bot(bot, {
        "pair": new_pair,
        "pause_until": None,
        "evolution_memory": evo_mem
    })
    log_decision({
        "bot_id": f"BOT_{bot['id']}", "exchange": "Delta_Exchange",
        "action": "AUTO_ROTATE_PAIR", "old_pair": pair, "new_pair": new_pair,
        "new_pair_liq_rank": (tickers.get(new_pair) or {}).get("liq_rank", 999),
        "reasoning": rotate_reason
    })
    return new_pair, True, evo_mem


def is_fleet_full(all_bots, top_pairs):
    return pick_strictly_unused_pair(all_bots, top_pairs, MAX_FLEET_BOTS) is None


def get_fleet_daily_stats():
    """Single Supabase read for daily bot PnL, intraday peak profit, and recent directional SL shocks."""
    now_utc = datetime.now(timezone.utc)
    today_str = now_utc.strftime("%Y-%m-%d")
    res = db_retry(lambda: supabase.table("trades").select("bot_name,side,pnl,status,created_at").gte("created_at", f"{today_str}T00:00:00Z").execute())
    trades = res.data if res and res.data else []

    bot_daily_pnl = {}
    cum_pnl = 0.0
    peak_daily_pnl = 0.0
    shock_cutoff = now_utc - timedelta(minutes=SHOCK_WINDOW_MIN)
    long_shock_sls = []
    short_shock_sls = []

    ordered = sorted(trades, key=lambda t: str(t.get("created_at") or ""))
    for t in ordered:
        bname = t.get("bot_name", "")
        pnl = float(t.get("pnl") or 0.0)
        side = str(t.get("side") or "")
        status = str(t.get("status") or "")
        t_dt = parse_iso_utc(t.get("created_at"))

        bot_daily_pnl[bname] = bot_daily_pnl.get(bname, 0.0) + pnl
        cum_pnl += pnl
        if cum_pnl > peak_daily_pnl:
            peak_daily_pnl = cum_pnl

        is_sl_event = pnl < 0 and ("Stop-Loss" in status or "Bracket SL" in status)
        if is_sl_event and t_dt and t_dt >= shock_cutoff:
            if side.startswith("LONG"):
                long_shock_sls.append(t_dt)
            elif side.startswith("SHORT"):
                short_shock_sls.append(t_dt)

    # Active only while latest shock cluster is still inside SHOCK_PAUSE_MIN window
    long_shock_active = False
    if len(long_shock_sls) >= SHOCK_SL_COUNT:
        if (now_utc - max(long_shock_sls)).total_seconds() < (SHOCK_PAUSE_MIN * 60):
            long_shock_active = True

    short_shock_active = False
    if len(short_shock_sls) >= SHOCK_SL_COUNT:
        if (now_utc - max(short_shock_sls)).total_seconds() < (SHOCK_PAUSE_MIN * 60):
            short_shock_active = True

    last_loss_dt = None
    for t in reversed(ordered):
        if float(t.get("pnl") or 0.0) < 0:
            last_loss_dt = parse_iso_utc(t.get("created_at"))
            if last_loss_dt:
                break

    return {
        "bot_daily_pnl": bot_daily_pnl,
        "fleet_daily_pnl": round(cum_pnl, 2),
        "peak_daily_pnl": round(peak_daily_pnl, 2),
        "shock_pause_long": long_shock_active,
        "shock_pause_short": short_shock_active,
        "last_loss_dt": last_loss_dt
    }


def finalize_full_exit(bot, all_bots, top_pairs, tickers, exact_exit_price, reason_label, bot_daily_pnl, active_trade_pairs, is_zombie=False, already_closed_on_exchange=False, exact_exit_fee_inr=None):
    if not bot.get("in_trade"):
        return
    bot["in_trade"] = False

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

    order_type = "LIMIT_MAKER" if is_zombie else "MARKET"
    open_contracts = int(evo_mem.get("_contracts") or 0)
    t_info = tickers.get(pair) or {}
    exit_is_maker = bool(is_zombie)

    if not already_closed_on_exchange:
        close_side = "sell" if direction == "LONG" else "buy"
        close_res = send_delta_order(
            pair, close_side, full_notional * (remaining_pct / 100.0), ticker_info=t_info,
            order_type=order_type, price=exact_exit_price, reduce_only=True,
            exact_contracts=(open_contracts if open_contracts > 0 else None)
        )
        if LIVE_TRADING and close_res:
            if close_res.get("filled_price"):
                exact_exit_price = float(close_res["filled_price"])
            exit_is_maker = not bool(close_res.get("exit_used_market", not is_zombie))
        if LIVE_TRADING and t_info.get("product_id"):
            cancel_open_stop_orders(t_info["product_id"])

    if entry_price <= 0:
        pnl_pct = 0.0
    elif direction == "LONG":
        pnl_pct = ((exact_exit_price - entry_price) / entry_price) * 100.0
    else:
        pnl_pct = ((entry_price - exact_exit_price) / entry_price) * 100.0

    chunk_notional = full_notional * (remaining_pct / 100.0)
    net_pnl, charges = calculate_net_pnl(chunk_notional, pnl_pct, exit_is_maker=exit_is_maker, exact_exit_fee_inr=exact_exit_fee_inr)

    if not LIVE_TRADING and net_pnl < -(balance * 0.90):
        net_pnl = -round(balance * 0.90, 2)

    prior_partial_pnl = float(evo_mem.get("_open_pnl") or 0.0)
    full_trade_pnl = round(prior_partial_pnl + net_pnl, 2)
    evo_mem["_open_pnl"] = 0.0
    evo_mem["_contracts"] = 0
    evo_mem["_init_contracts"] = 0
    evo_mem["_sl_updated_ts"] = 0
    evo_mem["_last_fill_ts"] = None
    evo_mem["_sl_sync_pending"] = False

    if net_pnl > 0:
        vault_cut = round(net_pnl * tier["vault_share"], 2)
        bot_cut = round(net_pnl - vault_cut, 2)
        new_withdrawable = round(withdrawable + vault_cut, 2)
        new_balance = round(balance + bot_cut, 2)
    else:
        new_withdrawable = withdrawable
        new_balance = max(0.0, round(balance + net_pnl, 2))

    pause_until = None
    consec_losses = int(evo_mem.get("_consec_losses") or 0)
    if full_trade_pnl > 0:
        new_xp = min(xp + 1, 20)
        evo_mem["_consec_losses"] = 0
    elif full_trade_pnl < 0:
        new_xp = max(xp - 1, -5)
        consec_losses += 1
        evo_mem["_consec_losses"] = consec_losses
        evo_mem["_last_sl_time"] = datetime.now(timezone.utc).isoformat()
        if consec_losses >= 2:
            pause_until = (datetime.now(timezone.utc) + timedelta(hours=CONSECUTIVE_SL_PAUSE_HOURS)).isoformat()
    else:
        new_xp = xp

    total_profit = round(old_profit + net_pnl, 2)
    new_ath = max(ath_balance, new_balance)
    evo_mem = record_evolution_trade(evo_mem, active_regime, full_trade_pnl)

    bot_daily_pnl[name] = bot_daily_pnl.get(name, 0.0) + net_pnl
    daily_loss_pct = (-bot_daily_pnl[name] / max(balance, 1.0)) * 100.0 if bot_daily_pnl[name] < 0 else 0.0

    if new_balance < SURVIVAL_MIN_BALANCE:
        new_status = "DEAD"
    elif daily_loss_pct >= BOT_DAILY_CIRCUIT_LOSS_PCT:
        new_status = "SCANNING"
        pause_until = (datetime.now(timezone.utc) + timedelta(hours=BOT_CIRCUIT_PAUSE_HOURS)).isoformat()
    else:
        new_status = "SCANNING"

    side_label = f"{direction} -> CLOSE"
    status_text = f"{reason_label} ({pnl_pct:+.2f}% | Fee INR {charges} | {tier['name']})"
    safe_insert_trade(name, pair, side_label, entry_price, exact_exit_price, net_pnl, charges, status_text)

    spawn_target = max(500.0, round(initial_cap * 0.25, 2))
    reserve_lock = round(spawn_target * 0.20, 2)
    if spawn_target > 500.0:
        child_cap = round(spawn_target - reserve_lock, 2)
        total_deduction = spawn_target
    else:
        child_cap = 500.0
        total_deduction = round(child_cap + reserve_lock, 2)

    spawned = False
    unused_pair = pick_strictly_unused_pair(all_bots, top_pairs, MAX_FLEET_BOTS, tickers=tickers, balance=child_cap, tier=get_capital_tier(child_cap))
    if unused_pair and new_balance >= (initial_cap + total_deduction) and new_status != "DEAD":
        child_name = f"{name.split(' (')[0]} Child ({unused_pair})"
        new_balance = round(new_balance - total_deduction, 2)
        new_withdrawable = round(new_withdrawable + reserve_lock, 2)
        new_ath = max(new_balance, round(new_ath - total_deduction, 2))
        safe_insert_bot(all_bots, {
            "name": child_name, "pair": unused_pair,
            "initial_capital": child_cap, "balance": child_cap, "ath_balance": child_cap,
            "profit": 0, "withdrawable_profit": 0, "peak_pnl_pct": 0, "xp": 0,
            "in_trade": False, "entry_price": 0, "status": "SCANNING",
            "direction": "LONG", "remaining_pct": 100, "evolution_memory": {}
        })
        spawned = True

    evo_mem = update_survival_state(evo_mem, new_balance, new_ath)
    in_survival = bool((evo_mem.get("_survival") or {}).get("active", False))
    active_trade_pairs.discard(pair)

    safe_update_bot(bot, {
        "in_trade": False, "entry_price": 0, "peak_pnl_pct": 0,
        "sl_price": 0, "tp1_price": 0, "tp2_price": 0,
        "tp1_hit": False, "tp2_hit": False, "remaining_pct": 100,
        "trade_size_inr": 0, "entry_time": None,
        "balance": new_balance, "ath_balance": new_ath,
        "withdrawable_profit": new_withdrawable, "profit": total_profit,
        "xp": new_xp, "status": new_status,
        "pause_until": pause_until, "evolution_memory": evo_mem
    })

    log_decision({
        "bot_id": f"BOT_{bot['id']}", "exchange": "Delta_Exchange", "margin_mode": "ISOLATED",
        "capital_tier": tier["name"], "risk_mode": "SURVIVAL" if in_survival else "STANDARD",
        "market_regime": active_regime, "action": "SPAWN_SUB_BOT" if spawned else ("CLOSE_ZOMBIE" if is_zombie else "CLOSE"),
        "pair": pair, "exit_price": exact_exit_price, "pnl_pct": round(pnl_pct, 2),
        "reasoning": f"{reason_label} | Spawned: {spawned}"
    })


def manage_open_position(bot, all_bots, top_pairs, tickers, live_price, atr, bot_daily_pnl, active_trade_pairs, wick_low=None, wick_high=None):
    if not bot.get("in_trade"):
        return
    entry_price = float(bot.get("entry_price") or 0)
    if entry_price <= 0 or live_price <= 0:
        return

    pair = bot["pair"]
    direction = bot.get("direction") or "LONG"
    close_side = "sell" if direction == "LONG" else "buy"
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
    evo_mem = parse_memory(bot.get("evolution_memory"))

    open_contracts = int(evo_mem.get("_contracts") or 0)
    init_contracts = int(evo_mem.get("_init_contracts") or open_contracts)
    can_partial_split = (not LIVE_TRADING) or (open_contracts >= 3)

    fleet_full = is_fleet_full(all_bots, top_pairs)
    tier = get_capital_tier(balance, fleet_full=fleet_full)

    if sl_price <= 0:
        sl_price = entry_price * (0.985 if direction == "LONG" else 1.015)
    if tp1_price <= 0:
        r_default = entry_price * 0.015
        tp1_price = entry_price + (1.35 * r_default) if direction == "LONG" else entry_price - (1.35 * r_default)
        tp2_price = entry_price + (2.25 * r_default) if direction == "LONG" else entry_price - (2.25 * r_default)

    # 0. LIVE TRADING RECONCILIATION & PENDING SL RETRY
    if LIVE_TRADING:
        last_fill_dt = parse_iso_utc(evo_mem.get("_last_fill_ts")) or entry_dt
        seen_ids = list(evo_mem.get("_seen_fill_ids") or [])
        seen_ords = list(evo_mem.get("_seen_order_ids") or [])
        closed_on_ex, ex_fill_price, ex_exit_fee_inr, new_fids = sync_live_exchange_fill(
            pair, tickers.get(pair), last_fill_dt, close_side, seen_fill_ids=seen_ids, seen_order_ids=seen_ords
        )
        if closed_on_ex:
            if new_fids:
                evo_mem["_seen_fill_ids"] = (seen_ids + new_fids)[-15:]
                bot["evolution_memory"] = evo_mem
            final_px = ex_fill_price if (ex_fill_price and ex_fill_price > 0) else sl_price
            ex_pnl_pct = ((final_px - entry_price) / entry_price * 100.0) if direction == "LONG" else ((entry_price - final_px) / entry_price * 100.0)
            label = "Delta Exchange Profit Fill" if ex_pnl_pct > 0 else "Delta Exchange Bracket SL"
            finalize_full_exit(
                bot, all_bots, top_pairs, tickers, final_px, label,
                bot_daily_pnl, active_trade_pairs, is_zombie=False,
                already_closed_on_exchange=True, exact_exit_fee_inr=ex_exit_fee_inr
            )
            return

        # Retry any previously unconfirmed exchange SL update immediately
        if evo_mem.get("_sl_sync_pending") and evo_mem.get("_pending_sl_price"):
            p_sl = float(evo_mem["_pending_sl_price"])
            if update_live_exchange_sl(pair, direction, p_sl, tickers.get(pair)):
                sl_price = p_sl
                evo_mem["_sl_sync_pending"] = False
                evo_mem["_pending_sl_price"] = 0
                evo_mem["_sl_updated_ts"] = int(time.time())
                safe_update_bot(bot, {"sl_price": round(sl_price, 6), "evolution_memory": evo_mem})

    r_dist = max(abs(tp1_price - entry_price) / 1.35, entry_price * 0.012)
    pnl_pct = ((live_price - entry_price) / entry_price * 100.0) if direction == "LONG" else ((entry_price - live_price) / entry_price * 100.0)
    new_peak = max(peak_pnl, pnl_pct)

    # 1. Stop-Loss & Post-SL-Update Flash-Wick Breach Check FIRST
    eff_low = min(live_price, wick_low) if (wick_low and wick_low > 0) else live_price
    eff_high = max(live_price, wick_high) if (wick_high and wick_high > 0) else live_price
    sl_hit = (eff_low <= sl_price) if direction == "LONG" else (eff_high >= sl_price)

    if sl_hit or remaining_pct <= 0:
        exact_sl_exit = sl_price if sl_price > 0 else live_price
        sl_pnl_pct = ((exact_sl_exit - entry_price) / entry_price * 100.0) if direction == "LONG" else ((entry_price - exact_sl_exit) / entry_price * 100.0)
        label = "ATR Trailing Profit Lock" if sl_pnl_pct > 0 else "Stop-Loss"
        finalize_full_exit(bot, all_bots, top_pairs, tickers, exact_sl_exit, label, bot_daily_pnl, active_trade_pairs, is_zombie=False)
        return

    # 2. 36-Hour Zombie Trade Killer
    if entry_dt:
        hours_open = (datetime.now(timezone.utc) - entry_dt).total_seconds() / 3600.0
        if hours_open >= ZOMBIE_HOURS and (-0.5 <= pnl_pct <= 0.8):
            finalize_full_exit(bot, all_bots, top_pairs, tickers, live_price, "Zombie Exit (>36h)", bot_daily_pnl, active_trade_pairs, is_zombie=True)
            return

    updates = {}
    proposed_sl = sl_price
    sl_moved = False

    if (new_peak - peak_pnl) >= PEAK_DB_STEP_PCT:
        updates["peak_pnl_pct"] = round(new_peak, 2)

    be_price = entry_price * (1.0020 if direction == "LONG" else 0.9980)

    # 3. Stage 1: TP1 (1:1.35 R:R) — Partial Book 40% & Move SL to Breakeven (+0.20%)
    tp1_reached = (eff_high >= tp1_price) if direction == "LONG" else (eff_low <= tp1_price)
    if tp1_reached and not tp1_hit:
        if can_partial_split and remaining_pct > 60:
            tp1_lots = max(1, int(init_contracts * 0.40)) if LIVE_TRADING else None
            if LIVE_TRADING and tp1_lots >= open_contracts:
                tp1_lots = max(1, open_contracts - 2)
            chunk_frac = (tp1_lots / max(init_contracts, 1)) if LIVE_TRADING else 0.40
            chunk_notional = full_notional * chunk_frac

            tp1_res = send_delta_order(
                pair, close_side, chunk_notional, ticker_info=tickers.get(pair),
                order_type="LIMIT_MAKER", price=tp1_price, reduce_only=True,
                exact_contracts=tp1_lots
            )
            if tp1_res and tp1_res.get("success"):
                exec_tp1_px = float(tp1_res.get("filled_price") or tp1_price)
                tp1_pnl_pct = ((exec_tp1_px - entry_price) / entry_price * 100.0) if direction == "LONG" else ((entry_price - exec_tp1_px) / entry_price * 100.0)
                exit_is_maker = not bool(tp1_res.get("exit_used_market", False))
                net_pnl, charges = calculate_net_pnl(chunk_notional, tp1_pnl_pct, exit_is_maker=exit_is_maker)

                vault_cut = round(max(net_pnl, 0) * tier["vault_share"], 2)
                balance = round(balance + (net_pnl - vault_cut), 2)
                withdrawable = round(withdrawable + vault_cut, 2)
                old_profit = round(old_profit + net_pnl, 2)
                ath_balance = max(ath_balance, balance)
                bot_daily_pnl[bot["name"]] = bot_daily_pnl.get(bot["name"], 0.0) + net_pnl
                evo_mem["_open_pnl"] = round(float(evo_mem.get("_open_pnl") or 0.0) + net_pnl, 2)
                evo_mem["_last_fill_ts"] = datetime.now(timezone.utc).isoformat()

                if LIVE_TRADING:
                    tp1_oids = [str(x) for x in (tp1_res.get("order_ids") or [])]
                    evo_mem["_seen_order_ids"] = (list(evo_mem.get("_seen_order_ids") or []) + tp1_oids)[-20:]
                    open_contracts = max(1, open_contracts - int(tp1_res.get("filled_contracts") or tp1_lots))
                    evo_mem["_contracts"] = open_contracts
                    remaining_pct = round((open_contracts / max(init_contracts, 1)) * 100.0, 2)
                    sl_moved = True  # Always resize live exchange SL to match smaller open_contracts!
                else:
                    remaining_pct = 60.0

                tp1_hit = True
                cand_sl = max(proposed_sl, be_price) if direction == "LONG" else min(proposed_sl, be_price)
                if cand_sl != proposed_sl:
                    proposed_sl = cand_sl
                    sl_moved = True

                safe_insert_trade(bot["name"], pair, f"{direction} -> TP1 (40%)", entry_price, exec_tp1_px, net_pnl, charges, f"TP1 Book (+{tp1_pnl_pct:.2f}% | Fee INR {charges})")
                updates.update({
                    "tp1_hit": True, "remaining_pct": remaining_pct,
                    "balance": balance, "ath_balance": ath_balance,
                    "withdrawable_profit": withdrawable, "profit": old_profit,
                    "evolution_memory": evo_mem
                })
        else:
            tp1_hit = True
            cand_sl = max(proposed_sl, be_price) if direction == "LONG" else min(proposed_sl, be_price)
            if cand_sl != proposed_sl:
                proposed_sl = cand_sl
                sl_moved = True
            updates.update({"tp1_hit": True, "evolution_memory": evo_mem})

    # 4. Stage 2: TP2 (1:2.25 R:R) — Partial Book 30% & Lock +0.85R Profit on Final 30% Runner
    tp2_reached = (eff_high >= tp2_price) if direction == "LONG" else (eff_low <= tp2_price)
    if tp2_reached and not tp2_hit:
        lock_sl = entry_price + (0.85 * r_dist) if direction == "LONG" else entry_price - (0.85 * r_dist)
        if can_partial_split and ((not LIVE_TRADING and remaining_pct > 30) or (LIVE_TRADING and open_contracts >= 2)):
            tp2_lots = max(1, min(open_contracts - 1, int(init_contracts * 0.30))) if LIVE_TRADING else None
            chunk_frac = (tp2_lots / max(init_contracts, 1)) if LIVE_TRADING else 0.30
            chunk_notional = full_notional * chunk_frac

            tp2_res = send_delta_order(
                pair, close_side, chunk_notional, ticker_info=tickers.get(pair),
                order_type="LIMIT_MAKER", price=tp2_price, reduce_only=True,
                exact_contracts=tp2_lots
            )
            if tp2_res and tp2_res.get("success"):
                exec_tp2_px = float(tp2_res.get("filled_price") or tp2_price)
                tp2_pnl_pct = ((exec_tp2_px - entry_price) / entry_price * 100.0) if direction == "LONG" else ((entry_price - exec_tp2_px) / entry_price * 100.0)
                exit_is_maker = not bool(tp2_res.get("exit_used_market", False))
                net_pnl, charges = calculate_net_pnl(chunk_notional, tp2_pnl_pct, exit_is_maker=exit_is_maker)

                vault_cut = round(max(net_pnl, 0) * tier["vault_share"], 2)
                balance = round(balance + (net_pnl - vault_cut), 2)
                withdrawable = round(withdrawable + vault_cut, 2)
                old_profit = round(old_profit + net_pnl, 2)
                ath_balance = max(ath_balance, balance)
                bot_daily_pnl[bot["name"]] = bot_daily_pnl.get(bot["name"], 0.0) + net_pnl
                evo_mem["_open_pnl"] = round(float(evo_mem.get("_open_pnl") or 0.0) + net_pnl, 2)
                evo_mem["_last_fill_ts"] = datetime.now(timezone.utc).isoformat()

                if LIVE_TRADING:
                    tp2_oids = [str(x) for x in (tp2_res.get("order_ids") or [])]
                    evo_mem["_seen_order_ids"] = (list(evo_mem.get("_seen_order_ids") or []) + tp2_oids)[-20:]
                    open_contracts = max(1, open_contracts - int(tp2_res.get("filled_contracts") or tp2_lots))
                    evo_mem["_contracts"] = open_contracts
                    remaining_pct = round((open_contracts / max(init_contracts, 1)) * 100.0, 2)
                    sl_moved = True  # Always resize live exchange SL to match smaller open_contracts!
                else:
                    remaining_pct = 30.0

                tp2_hit = True
                cand_sl = max(proposed_sl, lock_sl) if direction == "LONG" else min(proposed_sl, lock_sl)
                if cand_sl != proposed_sl:
                    proposed_sl = cand_sl
                    sl_moved = True

                safe_insert_trade(bot["name"], pair, f"{direction} -> TP2 (30%)", entry_price, exec_tp2_px, net_pnl, charges, f"TP2 Book (+{tp2_pnl_pct:.2f}% | Fee INR {charges})")
                updates.update({
                    "tp2_hit": True, "remaining_pct": remaining_pct,
                    "balance": balance, "ath_balance": ath_balance,
                    "withdrawable_profit": withdrawable, "profit": old_profit,
                    "evolution_memory": evo_mem
                })
        else:
            tp2_hit = True
            cand_sl = max(proposed_sl, lock_sl) if direction == "LONG" else min(proposed_sl, lock_sl)
            if cand_sl != proposed_sl:
                proposed_sl = cand_sl
                sl_moved = True
            updates.update({"tp2_hit": True, "evolution_memory": evo_mem})

    # 5. Stage 3: Wide ATR Trailing Stop for Big Home-Run Winners
    if tp2_hit and atr > 0:
        trail_dist = max(atr * 1.6, live_price * 0.015)
        new_trail = (live_price - trail_dist) if direction == "LONG" else (live_price + trail_dist)
        min_move = live_price * 0.003
        if (direction == "LONG" and new_trail > proposed_sl + min_move) or (direction == "SHORT" and new_trail < proposed_sl - min_move):
            proposed_sl = new_trail
            sl_moved = True

    # Confirm exchange SL FIRST; if live update fails, flag _sl_sync_pending for automatic 5s retry!
    if sl_moved:
        sl_confirmed = True
        if LIVE_TRADING:
            sl_confirmed = update_live_exchange_sl(pair, direction, proposed_sl, tickers.get(pair))
        if sl_confirmed:
            evo_mem["_sl_updated_ts"] = int(time.time())
            evo_mem["_sl_sync_pending"] = False
            evo_mem["_pending_sl_price"] = 0
            updates["sl_price"] = round(proposed_sl, 6)
            updates["evolution_memory"] = evo_mem
        else:
            evo_mem["_sl_sync_pending"] = True
            evo_mem["_pending_sl_price"] = round(proposed_sl, 6)
            updates["evolution_memory"] = evo_mem

    if updates:
        safe_update_bot(bot, updates)
