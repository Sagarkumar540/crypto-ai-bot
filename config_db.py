import os
import time
import json
from decimal import Decimal, ROUND_HALF_UP
from datetime import datetime, timezone
import requests
from supabase import create_client, Client

# ==============================================================================
# 1. CLOUD & DELTA EXCHANGE INDIA LIFETIME CONFIGURATION (v9.5 HYPOTHALAMUS PRO)
# - Preserves 100% of v9.4 Real-Parity features (0.05s WS, 18% GST, 0.05% Slip, 8h Funding)
# - ZERO artificial daily trade caps (AI takes every A+ profitable setup!)
# - Strict entry quality & max SL cap (<=2.05%) + Opportunity-Hunting Auto-Rotation
# ==============================================================================
SUPABASE_URL = os.environ.get("SUPABASE_URL")
SUPABASE_KEY = os.environ.get("SUPABASE_KEY")
if not SUPABASE_URL or not SUPABASE_KEY:
    raise RuntimeError("Missing SUPABASE_URL or SUPABASE_KEY environment variables.")
supabase: Client = create_client(SUPABASE_URL, SUPABASE_KEY)

# One-Time Delta Exchange India Real Account Bridge (Activate via GitHub Secrets)
DELTA_API_KEY = os.environ.get("DELTA_API_KEY", "").strip()
DELTA_API_SECRET = os.environ.get("DELTA_API_SECRET", "").strip()
LIVE_TRADING = os.environ.get("LIVE_TRADING", "false").lower() == "true"
if LIVE_TRADING and (not DELTA_API_KEY or not DELTA_API_SECRET):
    raise RuntimeError("LIVE_TRADING=true requires DELTA_API_KEY and DELTA_API_SECRET in GitHub Secrets.")

FALLBACK_USD_INR = float(os.environ.get("USD_INR_RATE", "86.0"))

# 5.5-hour continuous relay window (19800s) with 5-minute scan intervals (300s)
MAX_CYCLE_SECONDS = int(os.environ.get("MAX_CYCLE_SECONDS", "19800"))
SCAN_INTERVAL_SECONDS = int(os.environ.get("SCAN_INTERVAL_SECONDS", "300"))
WS_DB_REFRESH_SECONDS = 30.0
WS_PING_INTERVAL_SECONDS = 20.0
MASK_LOGS = os.environ.get("MASK_LOGS", "true").lower() == "true"

DELTA_BASE_URL = "https://api.india.delta.exchange"
BINANCE_BASE_URL = "https://api.binance.com"

HTTP = requests.Session()
HTTP.headers.update({"User-Agent": "DeltaAutonomousQuantBrain/9.5"})

# Delta Exchange India Real Fee, GST, Slippage & Funding Parity
MAKER_FEE_RATE = 0.0002             # 0.02% Post-Only Limit Entry / TP1 / TP2
TAKER_FEE_RATE = 0.0005             # 0.05% Market Stop-Loss / Emergency Exit
GST_RATE = 0.18                     # 18% GST on Exchange Fees
SLIPPAGE_BUFFER = 0.0005            # 0.05% Realistic Market Stop-Loss Slippage
DEFAULT_FUNDING_RATE_8H = 0.0001    # 0.01% fallback per 8h settlement if ticker funding=0

# Lifetime Protection, Opportunity-Hunting Rotation & Self-Scaling Constants
MAX_FLEET_BOTS = 15
LIQUIDITY_SCAN_POOL = 25
CORE_ANCHOR_PAIRS = {"BTCUSD", "ETHUSD"}
STABLECOIN_BASES = {
    "USDT", "USDC", "DAI", "FDUSD", "TUSD", "USDE", "PYUSD", "BUSD",
    "XAUT", "PAXG", "SILVER", "SLVON", "QQQB", "NVDAB", "SNDKB",
    "GOLD", "SPX", "TSLA", "AAPL", "COINB", "MSTRB", "METAB", "AMZNB", "GOOGLB", "MSFTB"
}
ROTATION_DROP_RANK = 18
ROTATION_MIN_STAY_HOURS = 4         # Fast rotation away from dead/choppy coins (was 12h)
OPPORTUNITY_SCAN_MAX_UNUSED = 6     # Scan up to 6 unused Top-25/Focus coins each window for live A+ setups
QUARANTINE_HOURS = 72
AUTO_SWAP_CONSEC_SLS = 2            # 2 consecutive SLs on non-core altcoin -> quarantine & rotate
REGIME_DECAY_HOURS = 72
MAX_TOTAL_MARGIN_USAGE = 0.72

# Hypothalamus Quality Gate & Anti-2.8% SL Trap (NO daily trade count limits!)
MAX_AT_RISK_TOTAL_NORMAL = 6        # Max simultaneous unbooked (pre-TP1) trades fleet-wide
MAX_AT_RISK_TOTAL_SNIPER = 3        # Max simultaneous unbooked trades during SNIPER_ONLY / chop
MAX_ALLOWED_SL_PCT = 0.0205         # Reject stretched/wild entries needing >2.05% SL (kills -2.8% SL trap!)
TP1_R_MULT = 1.25                   # Faster TP1 -> Breakeven lock (Net R:R still ~1:1.92)
TP2_R_MULT = 2.15                   # TP2 locks SL directly at TP1 price!

# Smart Risk-Scaled Crowd Control
CROWD_FULL_RISK_SLOTS = 2
CROWD_REDUCED_RISK_SLOTS = 4
CROWD_REDUCED_RISK_MULT = 0.55

# Fleet Shock & Rolling Loss-Streak Reflex Protection
SHOCK_SL_COUNT = 3
SHOCK_WINDOW_MIN = 60               # Catch correlated 1-hour SL cascades on one side
SHOCK_PAUSE_MIN = 90                # 90m cooldown on the losing direction ONLY (winning side stays open!)
ROLLING_STREAK_WINDOW = 6           # Check last 6 closed trades
ROLLING_STREAK_MAX_LOSSES = 4       # If >=4 of last 6 are SLs -> auto SNIPER_ONLY quality mode

# Daily Equity Protection
SL_COOLDOWN_MINUTES = 45
CONSECUTIVE_SL_PAUSE_HOURS = 3
BOT_DAILY_CIRCUIT_LOSS_PCT = 4.0
BOT_CIRCUIT_PAUSE_HOURS = 6
FLEET_SOFT_BRAKE_LOSS_PCT = 1.0
INTRADAY_DD_BRAKE_PCT = 1.2
FLEET_DAILY_CIRCUIT_LOSS_PCT = 2.5
FLEET_CIRCUIT_PAUSE_HOURS = 6
FLEET_HARD_STOP_LOSS_PCT = 4.0
DAILY_PROFIT_LOCK_TRIGGER_PCT = 1.8
DAILY_PROFIT_LOCK_GIVEBACK = 0.35

SURVIVAL_DRAWDOWN_PCT = 10.0
ZOMBIE_HOURS = 36
SURVIVAL_MIN_BALANCE = 150.0
PEAK_DB_STEP_PCT = 0.25

FALLBACK_COINS = [
    "BTCUSD", "ETHUSD", "SOLUSD", "BNBUSD", "XRPUSD",
    "DOGEUSD", "ADAUSD", "AVAXUSD", "LINKUSD", "DOTUSD",
    "LTCUSD", "UNIUSD", "BCHUSD", "NEARUSD", "SUIUSD"
]

RUNTIME = {"usd_inr": FALLBACK_USD_INR}


def get_usd_inr():
    return RUNTIME["usd_inr"]


def round_to_tick(price, tick_size):
    try:
        p = Decimal(str(price))
        t = Decimal(str(tick_size))
        if t <= 0:
            return round(float(price), 4)
        return float((p / t).quantize(Decimal("1"), rounding=ROUND_HALF_UP) * t)
    except Exception:
        return round(float(price), 4)


def get_capital_tier(balance, fleet_full=False):
    if balance >= 100000:
        tier = {"name": "WHALE", "base_risk_pct": 0.75, "max_leverage": 2, "max_spread_pct": 0.08, "vault_share": 0.45, "pool_depth": 8, "split_chunks": 3}
    elif balance >= 25000:
        tier = {"name": "PRO", "base_risk_pct": 1.00, "max_leverage": 2, "max_spread_pct": 0.10, "vault_share": 0.35, "pool_depth": 10, "split_chunks": 2}
    elif balance >= 2500:
        tier = {"name": "GROWTH", "base_risk_pct": 1.20, "max_leverage": 3, "max_spread_pct": 0.12, "vault_share": 0.30, "pool_depth": 15, "split_chunks": 1}
    else:
        tier = {"name": "MICRO", "base_risk_pct": 1.30, "max_leverage": 3, "max_spread_pct": 0.15, "vault_share": 0.25, "pool_depth": 15, "split_chunks": 1}
    if fleet_full:
        tier["vault_share"] = min(0.50, round(tier["vault_share"] + 0.10, 2))
    return tier


def estimate_open_margin(bot):
    bal = float(bot.get("balance") or 0)
    notional = float(bot.get("trade_size_inr") or 0)
    remaining = float(bot.get("remaining_pct") or 100.0) / 100.0
    if notional <= 0:
        return bal * 0.50
    tier = get_capital_tier(bal)
    est = (notional * remaining) / max(tier["max_leverage"], 1)
    return min(bal * 0.85, max(est, 0.0))


def fetch_live_usd_inr():
    try:
        res = HTTP.get("https://open.er-api.com/v6/latest/USD", timeout=4).json()
        rate = float((res.get("rates") or {}).get("INR") or 0)
        if 70.0 <= rate <= 150.0:
            return rate
    except Exception:
        pass
    return FALLBACK_USD_INR


def log_decision(payload):
    out = dict(payload)
    if MASK_LOGS:
        out.pop("position_size_inr", None)
    print(json.dumps(out, default=str))


def db_retry(fn, retries=3):
    for attempt in range(retries):
        try:
            return fn()
        except Exception as e:
            if attempt == retries - 1:
                raise e
            time.sleep(0.5 * (attempt + 1))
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
        dt = datetime.fromisoformat(str(ts_str).strip().replace("Z", "+00:00"))
        if dt.tzinfo is None:
            return dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc)
    except Exception:
        return None


def parse_memory(raw_mem):
    if isinstance(raw_mem, dict):
        return dict(raw_mem)
    if isinstance(raw_mem, str):
        try:
            data = json.loads(raw_mem)
            return data if isinstance(data, dict) else {}
        except Exception:
            return {}
    return {}
