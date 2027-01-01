import os
import re
import ast
import json
import time
import xml.etree.ElementTree as ET
from datetime import datetime, timezone, timedelta
import requests
from supabase import create_client, Client

# ==============================================================================
# DELTA INDIA QUANT v9.5 PRO — "HYPOTHALAMUS" MASTER TRADE GATEKEEPER & BUG HUNTER
# - Preserves 100% of v9.3.3 features (AQ./AIza keys, full-file audit, auto-heal)
# - Acts as the Master Hypothalamus: strictly decides WHEN to trade & WHEN NOT to trade
#   Modes: NORMAL | SNIPER_ONLY | CAUTION_HALF_RISK | PAUSE_LONG | PAUSE_SHORT | PAUSE_ALL
# - Auto-blocks chronic losing coins from 7D stats so bleeding stops automatically
# - Outputs `max_open_at_risk`, `min_entry_score` directly to bot_engine.py
# ==============================================================================

SUPABASE_URL = os.environ.get("SUPABASE_URL", "").strip()
SUPABASE_KEY = os.environ.get("SUPABASE_KEY", "").strip()
if not SUPABASE_URL or not SUPABASE_KEY:
    raise RuntimeError("Missing SUPABASE_URL or SUPABASE_KEY environment variables.")

supabase: Client = create_client(SUPABASE_URL, SUPABASE_KEY)

HTTP = requests.Session()
HTTP.headers.update({"User-Agent": "DeltaAISupervisor/9.5"})

CODE_FILES = [
    "config_db.py",
    "ws_stream.py",
    "exchange_bridge.py",
    "market_data.py",
    "market_strategy.py",
    "trade_manager.py",
    "bot_engine.py",
]

EXCLUDED_BASES = {
    "USDT", "USDC", "DAI", "FDUSD", "TUSD", "USDE", "PYUSD", "BUSD",
    "XAUT", "PAXG", "SILVER", "SLVON", "QQQB", "NVDAB", "SNDKB",
    "GOLD", "SPX", "TSLA", "AAPL", "COINB", "MSTRB", "METAB", "AMZNB", "GOOGLB", "MSFTB",
}

GEMINI_MODELS = [
    "gemini-3.5-flash-lite",
    "gemini-helium",
    "gemini-4-hydrogen",
    "gemini-3.8-flash",
]

NEWS_RSS_FEEDS = [
    ("CoinDesk", "https://www.coindesk.com/arc/outboundfeeds/rss/"),
    ("CoinTelegraph", "https://cointelegraph.com/rss"),
]

VALID_MACRO_MODES = {
    "NORMAL", "SNIPER_ONLY", "CAUTION_HALF_RISK", "PAUSE_LONG", "PAUSE_SHORT", "PAUSE_ALL"
}
VALID_BIASES = {"BULLISH", "BEARISH", "NEUTRAL"}


def load_gemini_keys():
    keys = []
    for env_name in (
        "GEMINI_API_KEY_1", "GEMINI_API_KEY_2", "GEMINI_API_KEY_3",
        "GEMINI_API_KEY", "GEMINI_API_KEYS",
    ):
        raw_val = os.environ.get(env_name, "").strip()
        if not raw_val:
            continue
        for part in re.split(r"[\s,;]+", raw_val):
            k = part.strip().strip('"').strip("'")
            if k and k not in keys:
                keys.append(k)
    return keys


def call_gemini_json(prompt, keys):
    if not keys:
        return None, "No GEMINI_API_KEY configured in GitHub Secrets."

    last_err = "Unknown Gemini API error"
    first_err = None
    fence = "`" * 3
    payload = {
        "contents": [{"role": "user", "parts": [{"text": prompt}]}],
        "generationConfig": {
            "temperature": 0.2,
            "responseMimeType": "application/json",
            "maxOutputTokens": 4096,
        },
    }

    for model in GEMINI_MODELS:
        url = f"https://generativelanguage.googleapis.com/v1beta/models/{model}:generateContent"
        for idx, api_key in enumerate(keys, start=1):
            try:
                resp = HTTP.post(
                    url,
                    headers={"Content-Type": "application/json", "x-goog-api-key": api_key},
                    json=payload,
                    timeout=55,
                )
                if resp.status_code == 200:
                    data = resp.json()
                    cands = data.get("candidates") or []
                    if not cands:
                        last_err = f"{model} Key#{idx}: empty candidates"
                        continue
                    parts = (cands[0].get("content") or {}).get("parts") or []
                    raw_text = "".join(str(p.get("text") or "") for p in parts).strip()
                    if not raw_text:
                        last_err = f"{model} Key#{idx}: empty text"
                        continue
                    if raw_text.startswith(fence):
                        raw_text = raw_text.split("\n", 1)[-1]
                        if raw_text.endswith(fence):
                            raw_text = raw_text[:-3]
                    return json.loads(raw_text.strip()), f"{model} (AIStudio Key #{idx})"
                else:
                    err_msg = ""
                    try:
                        err_msg = str((resp.json().get("error") or {}).get("message") or "")[:120]
                    except Exception:
                        pass
                    last_err = f"{model} Key#{idx}: HTTP {resp.status_code}" + (f" ({err_msg})" if err_msg else "")
                    if not first_err:
                        first_err = last_err
                    if resp.status_code in (429, 503):
                        time.sleep(1.0)
            except Exception as e:
                last_err = f"{model} Key#{idx}: {str(e)[:120]}"
                if not first_err:
                    first_err = last_err
                time.sleep(0.5)

    return None, (first_err or last_err)


def is_clean_crypto_pair(sym):
    sym = str(sym or "").upper().strip()
    if not sym.endswith("USD") or len(sym) < 5:
        return False
    base = sym[:-3]
    return base.isalnum() and base not in EXCLUDED_BASES


def fetch_market_alpha_and_news():
    result = {
        "fear_greed": None, "btc_24h_pct": None, "btc_funding": None,
        "top_movers": [], "funding_extremes": [], "headlines": [],
    }
    try:
        r = HTTP.get("https://api.alternative.me/fng/?limit=1", timeout=8)
        if r.status_code == 200:
            item = (r.json().get("data") or [{}])[0]
            result["fear_greed"] = {
                "value": int(item.get("value", 50)),
                "label": str(item.get("value_classification", "Neutral")),
            }
    except Exception:
        pass

    try:
        r = HTTP.get("https://api.india.delta.exchange/v2/tickers", timeout=10)
        if r.status_code == 200:
            rows = r.json().get("result") or []
            perps = []
            for item in rows:
                sym = str(item.get("symbol") or "").upper()
                ctype = str(item.get("contract_type") or "").lower()
                if "perpetual" not in ctype or not is_clean_crypto_pair(sym):
                    continue
                price = float(item.get("mark_price") or item.get("close") or 0)
                vol = float(item.get("turnover_usd") or item.get("volume") or 0)
                if price <= 0 or vol <= 0:
                    continue
                chg = float(item.get("mark_change_24h") or 0)
                funding = float(item.get("funding_rate") or 0)
                oi = float(item.get("oi_value_usd") or item.get("oi") or 0)
                quotes = item.get("quotes") or {}
                bid = float(quotes.get("best_bid") or price)
                ask = float(quotes.get("best_ask") or price)
                spread = ((ask - bid) / ask * 100.0) if (ask > 0 and ask >= bid) else 0.0
                if spread > 0.15:
                    continue
                perps.append({
                    "pair": sym, "chg_24h_pct": round(chg, 2), "funding_pct": round(funding, 4),
                    "vol_m_usd": round(vol / 1_000_000.0, 2), "oi_m_usd": round(oi / 1_000_000.0, 2),
                })
                if sym == "BTCUSD":
                    result["btc_24h_pct"] = round(chg, 2)
                    result["btc_funding"] = round(funding, 4)

            perps.sort(key=lambda x: x["vol_m_usd"], reverse=True)
            top20 = perps[:20]
            result["top_movers"] = top20
            result["funding_extremes"] = [p for p in top20 if abs(p["funding_pct"]) >= 0.03][:6]
    except Exception:
        pass

    cp_key = os.environ.get("CRYPTOPANIC_API_KEY", "").strip()
    if cp_key:
        try:
            r = HTTP.get(f"https://cryptopanic.com/api/v1/posts/?auth_token={cp_key}&kind=news&filter=important", timeout=8)
            if r.status_code == 200:
                for p in (r.json().get("results") or [])[:10]:
                    title = str(p.get("title") or "").strip()
                    if title:
                        result["headlines"].append(f"[CryptoPanic] {title}")
        except Exception:
            pass

    if len(result["headlines"]) < 8:
        for src, feed_url in NEWS_RSS_FEEDS:
            try:
                r = HTTP.get(feed_url, timeout=8)
                if r.status_code != 200:
                    continue
                root = ET.fromstring(r.content)
                for item in root.findall(".//item")[:5]:
                    title = (item.findtext("title") or "").strip()
                    if title:
                        result["headlines"].append(f"[{src}] {title}")
            except Exception:
                continue

    result["headlines"] = result["headlines"][:12]
    return result


def scan_static_code_bugs():
    findings = []
    code_bundle = {}
    for fname in CODE_FILES:
        if not os.path.exists(fname):
            findings.append({
                "file": fname, "severity": "HIGH", "title": "Missing required bot module",
                "details": f"{fname} was not found in repository root.",
                "suggested_fix": f"Restore {fname} to main branch.",
            })
            continue
        try:
            with open(fname, "r", encoding="utf-8") as f:
                src = f.read()
        except Exception as e:
            findings.append({
                "file": fname, "severity": "CRITICAL", "title": "Unreadable source file",
                "details": str(e), "suggested_fix": "Check file encoding (must be UTF-8).",
            })
            continue
        code_bundle[fname] = src
        try:
            ast.parse(src, filename=fname)
        except SyntaxError as se:
            findings.append({
                "file": fname, "severity": "CRITICAL", "title": f"Python SyntaxError on line {se.lineno}",
                "details": f"{se.msg}: {se.text}",
                "suggested_fix": f"Fix syntax error around line {se.lineno} in {fname}.",
            })
        if "SUPABASE_KEY" in src and "sb_publishable_" in src:
            findings.append({
                "file": fname, "severity": "HIGH", "title": "Hardcoded Supabase key in Python file",
                "details": "API key should only be read via os.environ, never hardcoded.",
                "suggested_fix": "Move key to GitHub Secrets and read via os.environ.get().",
            })
    for leak_file in ("index.html", "core.js", "core-cloud.js", "app.js"):
        if os.path.exists(leak_file):
            findings.append({
                "file": leak_file, "severity": "HIGH", "title": "Dashboard file detected in public repo",
                "details": f"{leak_file} contains frontend Supabase credentials and should only live locally.",
                "suggested_fix": f"Delete {leak_file} from Public GitHub repo; keep it only locally.",
            })
    return findings, code_bundle


def parse_iso_utc(val):
    if not val:
        return None
    try:
        dt = datetime.fromisoformat(str(val).replace("Z", "+00:00"))
        return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)
    except Exception:
        return None


def audit_and_autoheal_trading_db():
    trading_bugs = []
    auto_fixes = []
    now_utc = datetime.now(timezone.utc)

    bots_res = supabase.table("bots").select("*").execute()
    bots = bots_res.data if bots_res and bots_res.data else []

    cutoff_7d = (now_utc - timedelta(days=7)).isoformat()
    trades_res = supabase.table("trades").select("*").gte("created_at", cutoff_7d).order("created_at", desc=False).execute()
    raw_trades = trades_res.data if trades_res and trades_res.data else []

    alive_pair_owners = {}
    active_bot_pairs = []
    for b in bots:
        bid = b.get("id")
        bname = str(b.get("name") or f"Bot#{bid}")
        pair = str(b.get("pair") or "").upper()
        status = str(b.get("status") or "SCANNING").upper()
        in_trade = bool(b.get("in_trade"))
        tp1_hit = bool(b.get("tp1_hit"))
        entry_px = float(b.get("entry_price") or 0)
        sl_px = float(b.get("sl_price") or 0)
        rem_pct = float(b.get("remaining_pct") or 100)
        bal = float(b.get("balance") or 0)

        if status not in ("DEAD", "PAUSED") and pair:
            active_bot_pairs.append(pair)

        if in_trade and (entry_px <= 0 or rem_pct <= 0):
            try:
                supabase.table("bots").update({
                    "in_trade": False, "status": "SCANNING", "entry_price": 0,
                    "sl_price": 0, "tp1_price": 0, "tp2_price": 0,
                    "tp1_hit": False, "tp2_hit": False, "remaining_pct": 100,
                    "entry_time": None,
                }).eq("id", bid).execute()
                auto_fixes.append(f"Auto-healed corrupt IN_TRADE state on {bname} ({pair}) -> reset to SCANNING.")
            except Exception as e:
                trading_bugs.append({
                    "bot_or_pair": f"{bname} ({pair})", "severity": "HIGH",
                    "issue": f"Corrupt IN_TRADE state (auto-heal failed: {e})", "action_taken": "Manual reset needed.",
                })

        pause_dt = parse_iso_utc(b.get("pause_until"))
        if pause_dt and now_utc > pause_dt and not in_trade:
            try:
                supabase.table("bots").update({"pause_until": None}).eq("id", bid).execute()
                auto_fixes.append(f"Cleared expired cooldown timestamp on {bname} ({pair}).")
            except Exception:
                pass

        if in_trade and entry_px > 0 and sl_px <= 0:
            trading_bugs.append({
                "bot_or_pair": f"{bname} ({pair})", "severity": "CRITICAL",
                "issue": "Open position has NO stop-loss price (sl_price=0) in DB!", "action_taken": "Alerted for immediate check.",
            })

        entry_dt = parse_iso_utc(b.get("entry_time"))
        if in_trade and entry_dt and not tp1_hit:
            hrs_open = (now_utc - entry_dt).total_seconds() / 3600.0
            if hrs_open > 48.0:
                trading_bugs.append({
                    "bot_or_pair": f"{bname} ({pair})", "severity": "MEDIUM",
                    "issue": f"Unbooked trade open for {hrs_open:.1f}h (>48h without TP1).",
                    "action_taken": "bot_engine emergency stale exit will close it.",
                })

        if status not in ("DEAD", "PAUSED") and pair:
            if pair in alive_pair_owners:
                trading_bugs.append({
                    "bot_or_pair": pair, "severity": "MEDIUM",
                    "issue": f"Duplicate pair active on {alive_pair_owners[pair]} and {bname}.",
                    "action_taken": "trade_manager auto-rotator will resolve on next idle cycle.",
                })
            else:
                alive_pair_owners[pair] = bname

        if bal < 0:
            trading_bugs.append({
                "bot_or_pair": f"{bname} ({pair})", "severity": "HIGH",
                "issue": f"Negative balance detected: INR {bal:.2f}.", "action_taken": "Check PnL clamp.",
            })

    buckets = {}
    closed_trades = []
    hourly_ist = {}
    for t in raw_trades:
        bname = str(t.get("bot_name") or "Bot")
        pair = str(t.get("pair") or "").upper()
        side = str(t.get("side") or "").upper()
        direction = "SHORT" if side.startswith("SHORT") else "LONG"
        entry = float(t.get("entry_price") or 0)
        pnl = float(t.get("pnl") or 0)
        fees = float(t.get("fees_paid") or 0)
        status_txt = str(t.get("status") or "")
        created_dt = parse_iso_utc(t.get("created_at"))
        if created_dt:
            ist_hr = (created_dt + timedelta(hours=5, minutes=30)).hour
            hourly_ist[ist_hr] = hourly_ist.get(ist_hr, 0) + 1

        leg = "TP1" if "TP1" in side else ("TP2" if "TP2" in side else "CLOSE")
        key = f"{bname}|{pair}|{direction}|{entry:.6f}"
        cur = buckets.get(key) or {
            "bot": bname, "pair": pair, "direction": direction,
            "pnl": 0.0, "fees": 0.0, "tp1": False, "tp2": False, "trigger": status_txt
        }
        cur["pnl"] = round(cur["pnl"] + pnl, 2)
        cur["fees"] = round(cur["fees"] + fees, 2)
        if leg == "TP1":
            cur["tp1"] = True
            buckets[key] = cur
        elif leg == "TP2":
            cur["tp2"] = True
            buckets[key] = cur
        else:
            cur["trigger"] = status_txt
            closed_trades.append(cur)
            buckets.pop(key, None)

    wins = [x for x in closed_trades if x["pnl"] > 0]
    losses = [x for x in closed_trades if x["pnl"] < 0]
    gw = round(sum(x["pnl"] for x in wins), 2)
    gl = round(abs(sum(x["pnl"] for x in losses)), 2)
    pf = round(gw / gl, 2) if gl > 0 else (3.0 if gw > 0 else 0.0)
    wr = round((len(wins) / len(closed_trades)) * 100.0, 1) if closed_trades else 0.0
    zombies = sum(1 for x in closed_trades if "zombie" in x["trigger"].lower())

    last_6 = closed_trades[-6:]
    last_6_losses = sum(1 for x in last_6 if x["pnl"] < 0)

    side_stats = {"LONG": {"w": 0, "l": 0, "pnl": 0.0}, "SHORT": {"w": 0, "l": 0, "pnl": 0.0}}
    by_pair = {}
    for x in closed_trades:
        s = side_stats[x["direction"]]
        s["pnl"] = round(s["pnl"] + x["pnl"], 2)
        if x["pnl"] > 0:
            s["w"] += 1
        elif x["pnl"] < 0:
            s["l"] += 1

        p = by_pair.setdefault(x["pair"], {"trades": 0, "wins": 0, "pnl": 0.0})
        p["trades"] += 1
        if x["pnl"] > 0:
            p["wins"] += 1
        p["pnl"] = round(p["pnl"] + x["pnl"], 2)

    worst_pairs = sorted(by_pair.items(), key=lambda kv: kv[1]["pnl"])[:6]
    best_pairs = sorted(by_pair.items(), key=lambda kv: kv[1]["pnl"], reverse=True)[:5]

    # Auto-identify chronic bleeder coins (>=2 trades, WR <= 34%, net PnL <= -10 INR)
    auto_avoid_bleeders = [
        p for p, st in by_pair.items()
        if st["trades"] >= 2 and (st["wins"] / st["trades"]) <= 0.34 and st["pnl"] <= -10.0 and p not in ("BTCUSD", "ETHUSD")
    ][:4]

    summary = {
        "active_bots": len(active_bot_pairs),
        "active_bot_pairs": active_bot_pairs,
        "in_trade_bots": len([b for b in bots if b.get("in_trade")]),
        "closed_7d": len(closed_trades),
        "partial_open_7d": len(buckets),
        "wins_7d": len(wins),
        "losses_7d": len(losses),
        "win_rate_7d": wr,
        "profit_factor_7d": pf,
        "net_pnl_7d_inr": round(gw - gl, 2),
        "zombies_7d": zombies,
        "last_6_losses": last_6_losses,
        "side_stats_7d": side_stats,
        "best_pairs": best_pairs,
        "worst_pairs": worst_pairs,
        "auto_avoid_bleeders": auto_avoid_bleeders,
        "recent_losses": [x for x in closed_trades if x["pnl"] < 0][-8:],
        "hourly_ist_activity": hourly_ist,
    }
    return trading_bugs, auto_fixes, summary


def sanitize_profit_directives(raw_pd, auto_avoid_bleeders=None, macro_mode="NORMAL"):
    default = {
        "direction_bias": "NEUTRAL",
        "focus_pairs": [],
        "avoid_pairs": [],
        "risk_scale": 1.0,
        "max_open_at_risk": 5,
        "min_entry_score": 7.3,
        "strategy_note": "Standard balanced Quant v9.5 execution.",
    }
    pd = raw_pd if isinstance(raw_pd, dict) else {}

    bias = str(pd.get("direction_bias") or "NEUTRAL").upper().strip()
    if bias not in VALID_BIASES:
        bias = "NEUTRAL"

    focus = []
    for p in (pd.get("focus_pairs") or []):
        ps = str(p).upper().strip()
        if is_clean_crypto_pair(ps) and ps not in focus:
            focus.append(ps)
    focus = focus[:4]

    # Merge AI avoid_pairs with deterministic 7D chronic bleeders so losing coins stay blocked automatically!
    avoid = []
    for p in list(pd.get("avoid_pairs") or []) + list(auto_avoid_bleeders or []):
        ps = str(p).upper().strip()
        if is_clean_crypto_pair(ps) and ps not in avoid and ps not in focus:
            avoid.append(ps)
    avoid = avoid[:6]

    try:
        r_scale = round(max(0.50, min(1.15, float(pd.get("risk_scale") or 1.0))), 2)
    except Exception:
        r_scale = 1.0

    # Hypothalamus enforcement bounds based on macro_mode
    if macro_mode == "PAUSE_ALL":
        max_open = 0
        min_score = 9.9
        r_scale = 0.50
    elif macro_mode in ("SNIPER_ONLY", "CAUTION_HALF_RISK"):
        max_open = min(3, max(1, int(pd.get("max_open_at_risk") or 3)))
        min_score = round(max(7.9, min(8.5, float(pd.get("min_entry_score") or 8.0))), 1)
        r_scale = min(r_scale, 0.70)
    else:
        max_open = min(5, max(2, int(pd.get("max_open_at_risk") or 5)))
        min_score = round(max(7.3, min(8.2, float(pd.get("min_entry_score") or 7.4))), 1)

    note = str(pd.get("strategy_note") or default["strategy_note"]).strip()[:280]
    return {
        "direction_bias": bias,
        "focus_pairs": focus,
        "avoid_pairs": avoid,
        "risk_scale": r_scale,
        "max_open_at_risk": max_open,
        "min_entry_score": min_score,
        "strategy_note": note,
    }


def apply_hypothalamus_safety_override(macro_mode, market_data, trade_summary):
    """
    Deterministic Hypothalamus Safeguard:
    Automatically protects capital during Extreme Fear chop or loss streaks
    WITHOUT permanently shutting down good daily sniper setups.
    """
    fng_val = (market_data.get("fear_greed") or {}).get("value")
    btc_24h = market_data.get("btc_24h_pct")
    last_6_losses = int(trade_summary.get("last_6_losses") or 0)
    pf_7d = float(trade_summary.get("profit_factor_7d") or 1.0)
    closed_7d = int(trade_summary.get("closed_7d") or 0)
    side_stats = trade_summary.get("side_stats_7d") or {}
    long_pnl = float((side_stats.get("LONG") or {}).get("pnl") or 0)
    short_pnl = float((side_stats.get("SHORT") or {}).get("pnl") or 0)

    # 1. Genuine Crash / Flash Dump -> PAUSE_ALL
    if (btc_24h is not None and btc_24h <= -6.0) or (fng_val is not None and fng_val <= 10):
        return "PAUSE_ALL"

    # 2. Extreme Fear (<=22) + Heavy LONG bleeding -> PAUSE_LONG or SNIPER_ONLY
    if fng_val is not None and fng_val <= 22:
        if macro_mode == "NORMAL":
            if long_pnl <= -35.0 and short_pnl > long_pnl + 25.0:
                return "PAUSE_LONG"
            return "SNIPER_ONLY"

    # 3. Active Losing Streak (>=4 losses in last 6 trades) or Weak 7D PF (<0.85) -> SNIPER_ONLY
    if last_6_losses >= 4 or (closed_7d >= 10 and pf_7d < 0.85):
        if macro_mode == "NORMAL":
            return "SNIPER_ONLY"

    return macro_mode


def build_ai_prompt(market_data, static_bugs, trading_bugs, auto_fixes, trade_summary, code_bundle, deep_code_audit):
    if deep_code_audit and code_bundle:
        parts = []
        for fname, src in code_bundle.items():
            snippet = src[:35000]
            trunc_note = " [TRUNCATED]" if len(src) > 35000 else " [COMPLETE FILE]"
            parts.append(f"=== FILE: {fname} ({len(src.splitlines())} lines){trunc_note} ===\n{snippet}")
        code_section = "\n\n".join(parts)
    else:
        code_section = "(3-Hourly Hypothalamus Gatekeeper mode — full code bug audit runs daily at 06:00 AM IST.)"

    return f"""You are the "HYPOTHALAMUS" Master Trade-Permission Brain, Chief Risk Officer & Bug Hunter for the Delta Exchange India Quant v9.5 Pro Bot.
Like the human hypothalamus controlling which signals are allowed to fire and which must be blocked, YOUR #1 JOB is to decide:
(1) SHOULD bots take new trades right now, or ONLY A+ Sniper setups, or PAUSE one/both sides to prevent losses?
(2) WHICH coins should be boosted (`focus_pairs`) and WHICH bleeding/trap coins MUST be blocked (`avoid_pairs`)?
(3) DO NOT over-pause in normal markets — allow clean daily sniper trades when edge is clear, and block bad choppy/bleeding conditions strictly!

LIVE DELTA INDIA TOP-20 PERPETUALS, FUNDING & NEWS:
{json.dumps(market_data, ensure_ascii=False)}

7-DAY TRUE CONSOLIDATED TRADING STATS:
{json.dumps(trade_summary, ensure_ascii=False)}

STATIC CODE SCAN FINDINGS:
{json.dumps(static_bugs, ensure_ascii=False)}

RUNTIME / DB TRADING BUGS DETECTED:
{json.dumps(trading_bugs, ensure_ascii=False)}

SAFE AUTO-FIXES ALREADY APPLIED:
{json.dumps(auto_fixes, ensure_ascii=False)}

BOT PYTHON CODEBASE:
{code_section}

HYPOTHALAMUS PERMISSION MODES (`macro_mode`):
- "NORMAL": Clean trending market, healthy PF >= 1.1 -> normal sniper entries (`min_entry_score`: 7.3-7.5, `max_open_at_risk`: 4-5).
- "SNIPER_ONLY": Choppy / holiday low volume / Fear 15-25 / recent loss streak -> STILL allows daily A+ setups (`min_entry_score`: 8.0, `max_open_at_risk`: 2-3, `risk_scale`: 0.65).
- "PAUSE_LONG": Bearish dump / LONGs bleeding badly -> blocks all new LONGs, allows clean SHORTs only.
- "PAUSE_SHORT": Strong bull squeeze / SHORTs bleeding -> blocks all new SHORTs, allows clean LONGs only.
- "PAUSE_ALL": Genuine black-swan crash, hack panic, or extreme whipsaw where BOTH sides are losing -> blocks ALL new entries for 3-6h until calm!

CODE BUG RULES:
- Every file has already passed Python `ast.parse()` with 0 syntax errors.
- Report REAL logic/runtime bugs only; if clean, return `"code_bugs": []`.

Return ONLY valid JSON matching this EXACT schema:
{{
  "macro_mode": "SNIPER_ONLY",
  "market_sentiment": "FEAR",
  "health_score": 82,
  "headline_summary": "2-3 line Hinglish summary of live market conditions & why this permission mode was chosen.",
  "loss_diagnosis": "Clear Hinglish analysis of why losses happened in the last 7 days and how Hypothalamus is blocking them now.",
  "profit_directives": {{
    "direction_bias": "NEUTRAL",
    "focus_pairs": ["BTCUSD", "SOLUSD"],
    "avoid_pairs": ["ZECUSD", "RIVERUSD"],
    "risk_scale": 0.70,
    "max_open_at_risk": 3,
    "min_entry_score": 8.0,
    "strategy_note": "Hinglish Hypothalamus permission decision (kya allowed hai, kya blocked hai)."
  }},
  "code_bugs": [],
  "profit_tips": ["Actionable Hinglish tip 1", "Actionable Hinglish tip 2"]
}}"""


def run_supervisor():
    now_utc = datetime.now(timezone.utc)
    force_deep = os.environ.get("DEEP_AUDIT", "false").lower() == "true"
    deep_code_audit = force_deep or (now_utc.hour in (0, 1))
    mode_label = "DAILY_DEEP_AUDIT" if deep_code_audit else "3H_HYPOTHALAMUS_GATE"
    print(f"[AI HYPOTHALAMUS v9.5] Starting {mode_label} at {now_utc.isoformat()}")

    keys = load_gemini_keys()
    print(f"[AI HYPOTHALAMUS v9.5] Loaded {len(keys)} Gemini API key(s).")

    market_data = fetch_market_alpha_and_news()
    static_bugs, code_bundle = scan_static_code_bugs()
    trading_bugs, auto_fixes, trade_summary = audit_and_autoheal_trading_db()

    prompt = build_ai_prompt(
        market_data, static_bugs, trading_bugs, auto_fixes,
        trade_summary, code_bundle, deep_code_audit
    )
    ai_json, model_used = call_gemini_json(prompt, keys)

    if ai_json and isinstance(ai_json, dict):
        macro_mode = str(ai_json.get("macro_mode") or "NORMAL").upper().strip()
        if macro_mode not in VALID_MACRO_MODES:
            macro_mode = "SNIPER_ONLY"
        macro_mode = apply_hypothalamus_safety_override(macro_mode, market_data, trade_summary)
        sentiment = str(ai_json.get("market_sentiment") or "NEUTRAL").upper().strip()
        health_score = max(0, min(100, int(ai_json.get("health_score") or 80)))
        headline_summary = str(ai_json.get("headline_summary") or "Market data analyzed.")
        loss_diagnosis = str(ai_json.get("loss_diagnosis") or "No major loss anomaly.")
        profit_directives = sanitize_profit_directives(
            ai_json.get("profit_directives"),
            auto_avoid_bleeders=trade_summary.get("auto_avoid_bleeders"),
            macro_mode=macro_mode,
        )
        ai_code_bugs = ai_json.get("code_bugs") if isinstance(ai_json.get("code_bugs"), list) else []
        profit_tips = ai_json.get("profit_tips") if isinstance(ai_json.get("profit_tips"), list) else []
    else:
        print(f"[AI HYPOTHALAMUS v9.5] Gemini unavailable ({model_used}) — deterministic Hypothalamus active.")
        macro_mode = apply_hypothalamus_safety_override("NORMAL", market_data, trade_summary)
        sentiment = "FEAR" if ((market_data.get("fear_greed") or {}).get("value", 50) < 30) else "NEUTRAL"
        health_score = max(45, 95 - (len(static_bugs) * 15) - (len(trading_bugs) * 10))
        headline_summary = f"Deterministic Hypothalamus ({macro_mode}). F&G: {market_data.get('fear_greed')}. BTC 24h: {market_data.get('btc_24h_pct')}%."
        loss_diagnosis = f"7D Stats: {trade_summary['wins_7d']}W/{trade_summary['losses_7d']}L (WR {trade_summary['win_rate_7d']}%, PF {trade_summary['profit_factor_7d']}, Net INR {trade_summary['net_pnl_7d_inr']})."
        profit_directives = sanitize_profit_directives(
            None, auto_avoid_bleeders=trade_summary.get("auto_avoid_bleeders"), macro_mode=macro_mode
        )
        ai_code_bugs = []
        profit_tips = ["Hypothalamus active: chronic bleeders auto-blocked and sniper filter enforced."]

    all_code_bugs = list(static_bugs)
    seen_titles = {(str(b.get("file")), str(b.get("title"))) for b in all_code_bugs}
    for bug in ai_code_bugs:
        if not isinstance(bug, dict):
            continue
        sig = (str(bug.get("file")), str(bug.get("title")))
        if sig not in seen_titles:
            all_code_bugs.append(bug)
            seen_titles.add(sig)

    trade_summary["profit_directives"] = profit_directives
    valid_until = (now_utc + timedelta(hours=6)).isoformat()

    report_row = {
        "audit_type": mode_label,
        "model_used": model_used,
        "macro_mode": macro_mode,
        "market_sentiment": sentiment,
        "health_score": health_score,
        "fear_greed_value": (market_data.get("fear_greed") or {}).get("value"),
        "fear_greed_label": (market_data.get("fear_greed") or {}).get("label"),
        "headline_summary": headline_summary,
        "loss_diagnosis": loss_diagnosis,
        "code_bugs": all_code_bugs,
        "trading_bugs": trading_bugs,
        "auto_fixes": auto_fixes,
        "profit_tips": profit_tips,
        "metrics_snapshot": trade_summary,
        "valid_until": valid_until,
    }

    try:
        supabase.table("ai_supervisor_reports").insert(report_row).execute()
        print(
            f"[AI HYPOTHALAMUS v9.5] Saved! Mode={macro_mode} | Bias={profit_directives['direction_bias']} | "
            f"MinScore={profit_directives['min_entry_score']} | MaxOpen={profit_directives['max_open_at_risk']} | "
            f"Scale={profit_directives['risk_scale']}x | Focus={profit_directives['focus_pairs']} | "
            f"Avoid={profit_directives['avoid_pairs']} | Bugs={len(all_code_bugs)}+{len(trading_bugs)}"
        )
    except Exception as db_err:
        print(f"[AI HYPOTHALAMUS DB ERROR] Could not save to ai_supervisor_reports: {db_err}")
        raise


if __name__ == "__main__":
    run_supervisor()
