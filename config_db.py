import os
import time
import json
from decimal import Decimal, ROUND_HALF_UP
from datetime import datetime, timezone
import requests
from supabase import create_client, Client

# ==============================================================================
# 1. CLOUD & DELTA EXCHANGE INDIA LIFETIME CONFIGURATION (v9.1 AUTONOMOUS MASTER)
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

# 55-minute continuous relay window (3300s) with 5-minute scan intervals (300s)
MAX_CYCLE_SECONDS = int(os.environ.get("MAX_CYCLE_SECONDS", "3300"))
SCAN_INTERVAL_SECONDS = int(os.environ.get("SCAN_INTERVAL_SECONDS", "300"))
WS_DB_REFRESH_SECONDS = 30.0
WS_PING_INTERVAL_SECONDS = 20.0
MASK_LOGS = os.environ.get("MASK_LOGS", "true").lower() == "true"

DELTA_BASE_URL = "https://api.india.delta.exchange"
BINANCE_BASE_URL = "https://api.binance.com"

HTTP = requests.Session()
HTTP.headers.update({"User-Agent": "DeltaAutonomousQuantBrain/9.1"})

# Delta Exchange India Fee Structure (verify current tiers in your Delta account)
MAKER_FEE_RATE = 0.0002             # 0.02% LIMIT_MAKER (Post-Only Entry / TP)
TAKER_FEE_RATE = 0.0005             # 0.05% MARKET (Stop-Loss / Emergency Exit)
GST_RATE = 0.18                     # 18% GST on Exchange Fees
SLIPPAGE_BUFFER = 0.0003            # 0.03% Slippage Buffer on Market Exits

# Lifetime Protection, Autonomous Liquidity Rotation & Self-Scaling Constants
MAX_FLEET_BOTS = 15                 # Strict 1-Coin = 1-Bot across Top 15 Liquid Pairs
LIQUIDITY_SCAN_POOL = 25            # Scans Top 25 Delta India perpetuals by institutional liquidity
CORE_ANCHOR_PAIRS = {"BTCUSD", "ETHUSD"}  # Core market leaders (never auto-swapped unless offline)
STABLECOIN_BASES = {
    "USDT", "USDC", "DAI", "FDUSD", "TUSD", "USDE", "PYUSD", "BUSD",
    "XAUT", "PAXG", "SILVER", "SLVON", "QQQB", "NVDAB", "GOLD", "SPX", "TSLA", "AAPL"
}
ROTATION_DROP_RANK = 18             # Non-core coin drops below Rank #18 liquidity -> auto-swap into Top-15
ROTATION_MIN_STAY_HOURS = 12        # Min 12h stay after rotating (prevents constant coin hopping)
QUARANTINE_HOURS = 72               # Chronic losing coin quarantined 72h and replaced automatically
AUTO_SWAP_CONSEC_SLS = 3            # 3 consecutive SLs on non-core coin -> quarantine & rotate
REGIME_DECAY_HOURS = 72             # Penalized regime auto-recovers after 72h idle (adapts to new month)
MAX_TOTAL_MARGIN_USAGE = 0.75       # Keeps 25% free margin cushion

# Smart Risk-Scaled Crowd Control (NO rigid 4-bot cap on winning trends!)
# Only AT-RISK trades (TP1 NOT yet hit) count. Once TP1 moves SL to breakeven, slot frees up!
CROWD_FULL_RISK_SLOTS = 3           # 1st-3rd at-risk same-direction trades = 1.00x risk
CROWD_REDUCED_RISK_SLOTS = 5        # 4th-5th at-risk same-direction trades = 0.55x risk
CROWD_REDUCED_RISK_MULT = 0.55      # Lighter loss on correlated pullbacks while still trading!

# Fleet Shock Protection (persisted via Supabase trades table across restarts)
SHOCK_SL_COUNT = 3                  # If >=3 SLs hit in same direction within SHOCK_WINDOW_MIN...
SHOCK_WINDOW_MIN = 25               # ...pause NEW entries on THAT direction only for 45 min
SHOCK_PAUSE_MIN = 45                # Opposite direction stays completely open!

# Daily Equity Protection (Small losses, protect green days, fast recovery)
SL_COOLDOWN_MINUTES = 45            # 45m cooldown after 1st SL
CONSECUTIVE_SL_PAUSE_HOURS = 3      # 3h coin pause after 2 consecutive SLs
BOT_DAILY_CIRCUIT_LOSS_PCT = 4.5    # 3 full SLs (~4.5% on INR 500) -> 8h single-bot pause
BOT_CIRCUIT_PAUSE_HOURS = 8
FLEET_SOFT_BRAKE_LOSS_PCT = 1.0     # Down >=1.0% today -> cut new trade risk to 0.60x (still trades!)
INTRADAY_DD_BRAKE_PCT = 1.2         # Drop >=1.2% from today peak -> cut new risk to 0.60x
FLEET_DAILY_CIRCUIT_LOSS_PCT = 2.5  # Down >=2.5% today -> rolling 6h pause, then 0.55x recovery risk
FLEET_CIRCUIT_PAUSE_HOURS = 6
FLEET_HARD_STOP_LOSS_PCT = 4.0      # Down >=4.0% today -> hard pause rest of UTC day (capital shield)
DAILY_PROFIT_LOCK_TRIGGER_PCT = 1.8 # If day peaked >= +1.8% and drops back 40%...
DAILY_PROFIT_LOCK_GIVEBACK = 0.40   # ...cut risk to 0.60x to lock green day!

SURVIVAL_DRAWDOWN_PCT = 10.0        # Cut risk to 0.5% until 50% of drawdown recovers
ZOMBIE_HOURS = 36                   # Close stagnant trade after 36h
SURVIVAL_MIN_BALANCE = 150.0        # Below INR 150 -> Bot marked DEAD
PEAK_DB_STEP_PCT = 0.25             # Prevents Supabase write spam during 0.1s WebSocket ticks

FALLBACK_COINS = [
    "BTCUSD", "ETHUSD", "SOLUSD", "BNBUSD", "XRPUSD",
    "DOGEUSD", "ADAUSD", "AVAXUSD", "LINKUSD", "DOTUSD",
    "LTCUSD", "UNIUSD", "BCHUSD", "NEARUSD", "SUIUSD"
]

RUNTIME = {"usd_inr": FALLBACK_USD_INR}


def get_usd_inr():
    return RUNTIME["usd_inr"]


def round_to_tick(price, tick_size):
    """Exact Decimal tick-size rounding so Delta Exchange never rejects orders."""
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
        tier = {"name": "GROWTH", "base_risk_pct": 1.25, "max_leverage": 3, "max_spread_pct": 0.12, "vault_share": 0.30, "pool_depth": 15, "split_chunks": 1}
    else:
        tier = {"name": "MICRO", "base_risk_pct": 1.50, "max_leverage": 3, "max_spread_pct": 0.15, "vault_share": 0.25, "pool_depth": 15, "split_chunks": 1}

    if fleet_full:
        tier["vault_share"] = min(0.50, round(tier["vault_share"] + 0.10, 2))
    return tier


def estimate_open_margin(bot):
    """Calculates true isolated margin used by an open bot across mixed Micro/Whale fleets."""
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
        return datetime.fromisoformat(str(ts_str).replace("Z", "+00:00"))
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
