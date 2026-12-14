import os
import time
import ssl
import socket
import base64
import struct
import hmac
import hashlib
import json
from decimal import Decimal, ROUND_HALF_UP
from datetime import datetime, timezone, timedelta
import requests
from supabase import create_client, Client

# ==============================================================================
# 1. CLOUD & DELTA EXCHANGE INDIA LIFETIME CONFIGURATION (v8.4 LIVE-AUDITED)
# ==============================================================================
SUPABASE_URL = os.environ.get("SUPABASE_URL")
SUPABASE_KEY = os.environ.get("SUPABASE_KEY")
if not SUPABASE_URL or not SUPABASE_KEY:
    raise RuntimeError("Missing SUPABASE_URL or SUPABASE_KEY environment variables.")
supabase: Client = create_client(SUPABASE_URL, SUPABASE_KEY)

# One-Time Delta Exchange India Real Account Bridge (Activate via GitHub Secrets)
DELTA_API_KEY = os.environ.get("DELTA_API_KEY", "")
DELTA_API_SECRET = os.environ.get("DELTA_API_SECRET", "")
LIVE_TRADING = os.environ.get("LIVE_TRADING", "false").lower() == "true"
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
HTTP.headers.update({"User-Agent": "DeltaAutonomousQuantBrain/8.4"})

# Delta Exchange India Fee Structure (verify current tiers in your Delta account)
MAKER_FEE_RATE = 0.0002             # 0.02% LIMIT_MAKER (Post-Only Entry / TP)
TAKER_FEE_RATE = 0.0005             # 0.05% MARKET (Stop-Loss / Emergency Exit)
GST_RATE = 0.18                     # 18% GST on Exchange Fees
SLIPPAGE_BUFFER = 0.0003            # 0.03% Slippage Buffer on Market Exits

# Lifetime Protection & Self-Scaling Constants (No 4-Bot Cap; Trend-Aligned Profit Engine)
MAX_FLEET_BOTS = 15                 # Strict 1-Coin = 1-Bot across Top 15 Liquid Pairs
MAX_TOTAL_MARGIN_USAGE = 0.75       # Keeps 25% free margin cushion without blocking profitable trend bots
SL_COOLDOWN_MINUTES = 45            # 45m cooldown after 1st SL; 4h pause after 2 consecutive SLs
CONSECUTIVE_SL_PAUSE_HOURS = 4
BOT_DAILY_CIRCUIT_LOSS_PCT = 3.0    # Single bot 12h pause if daily loss >= 3%
FLEET_DAILY_CIRCUIT_LOSS_PCT = 4.0  # Entire fleet stops NEW entries if account daily loss >= 4%
CIRCUIT_PAUSE_HOURS = 12
SURVIVAL_DRAWDOWN_PCT = 10.0        # Cut risk to 0.5% until 50% of drawdown recovers
ZOMBIE_HOURS = 36                   # Close stagnant trade after 36h
SURVIVAL_MIN_BALANCE = 150.0        # Below INR 150 -> Bot marked DEAD
PEAK_DB_STEP_PCT = 0.25             # Prevents Supabase write spam during 0.1s WebSocket ticks

FALLBACK_COINS = [
    "BTCUSD", "ETHUSD", "SOLUSD", "BNBUSD", "XRPUSD",
    "DOGEUSD", "ADAUSD", "AVAXUSD", "LINKUSD", "DOTUSD",
    "LTCUSD", "UNIUSD", "BCHUSD", "NEARUSD", "SUIUSD"
]

LIVE_USD_INR = FALLBACK_USD_INR


# ==============================================================================
# 2. RFC-6455 COMPLIANT 0.1s REAL-TIME WEBSOCKET CLIENT (HEARTBEAT + DEADLINE)
# ==============================================================================
class FastWebSocketStream:
    """Zero-dependency SSL WebSocket client with active Ping-Pong & hard fragment deadlines."""
    def __init__(self, host, port, path):
        self.host = host
        self.port = port
        self.path = path
        self.sock = None

    def connect(self, timeout=5):
        raw_sock = socket.create_connection((self.host, self.port), timeout=timeout)
        ctx = ssl.create_default_context()
        self.sock = ctx.wrap_socket(raw_sock, server_hostname=self.host)
        self.sock.settimeout(0.15)

        key = base64.b64encode(os.urandom(16)).decode("ascii")
        handshake = (
            f"GET {self.path} HTTP/1.1\r\n"
            f"Host: {self.host}\r\n"
            f"Upgrade: websocket\r\n"
            f"Connection: Upgrade\r\n"
            f"Sec-WebSocket-Key: {key}\r\n"
            f"Sec-WebSocket-Version: 13\r\n\r\n"
        )
        self.sock.sendall(handshake.encode("utf-8"))

        resp = b""
        deadline = time.monotonic() + timeout
        while b"\r\n\r\n" not in resp:
            if time.monotonic() > deadline:
                raise ConnectionError("WebSocket handshake timeout")
            try:
                chunk = self.sock.recv(1024)
            except socket.timeout:
                continue
            if not chunk:
                raise ConnectionError("WebSocket handshake closed")
            resp += chunk
        if b"101" not in resp.split(b"\r\n")[0]:
            raise ConnectionError(f"WebSocket handshake failed: {resp[:120]}")

    def _send_frame(self, opcode, data_bytes):
        if not self.sock:
            return
        mask = os.urandom(4)
        length = len(data_bytes)
        header = bytearray([0x80 | opcode])
        if length < 126:
            header.append(0x80 | length)
        elif length < 65536:
            header.append(0x80 | 126)
            header.extend(struct.pack(">H", length))
        else:
            header.append(0x80 | 127)
            header.extend(struct.pack(">Q", length))
        masked = bytes(data_bytes[i] ^ mask[i % 4] for i in range(length))
        self.sock.sendall(bytes(header) + mask + masked)

    def send_text(self, text):
        self._send_frame(0x1, text.encode("utf-8"))

    def send_ping(self, stream_type="DELTA_WS"):
        """Prevents silent idle disconnects on Delta Exchange India WebSocket."""
        self._send_frame(0x9, b"hb")
        if stream_type == "DELTA_WS":
            self.send_text(json.dumps({"type": "ping"}))

    def _recv_exact(self, n, deadline, allow_initial_idle=False):
        buf = bytearray()
        while len(buf) < n:
            if time.monotonic() > deadline:
                raise ConnectionError("WebSocket frame read timeout")
            try:
                chunk = self.sock.recv(n - len(buf))
            except socket.timeout:
                if allow_initial_idle and len(buf) == 0:
                    return None
                continue
            if not chunk:
                raise ConnectionError("WebSocket stream closed")
            buf.extend(chunk)
        return bytes(buf)

    def read_message(self):
        """Reads complete text frame within 2s hard deadline. Returns None if idle."""
        assembled = bytearray()
        msg_deadline = time.monotonic() + 2.0

        while True:
            if time.monotonic() > msg_deadline:
                raise ConnectionError("WebSocket fragmented message timeout")

            hdr = self._recv_exact(2, msg_deadline, allow_initial_idle=(len(assembled) == 0))
            if hdr is None:
                return None

            fin = bool(hdr[0] & 0x80)
            opcode = hdr[0] & 0x0F
            masked = bool(hdr[1] & 0x80)
            length = hdr[1] & 0x7F

            if length == 126:
                length = struct.unpack(">H", self._recv_exact(2, msg_deadline))[0]
            elif length == 127:
                length = struct.unpack(">Q", self._recv_exact(8, msg_deadline))[0]

            if length > 2_000_000:
                raise ConnectionError("Oversized WebSocket frame")

            mask_key = self._recv_exact(4, msg_deadline) if masked else b""
            payload = self._recv_exact(length, msg_deadline) if length > 0 else b""
            if masked:
                payload = bytes(payload[i] ^ mask_key[i % 4] for i in range(length))

            if opcode == 0x8:
                raise ConnectionError("WebSocket closed by server")
            if opcode == 0x9:
                self._send_frame(0xA, payload[:125])
                if not assembled:
                    return None
                continue
            if opcode == 0xA:
                if not assembled:
                    return None
                continue
            if opcode in (0x1, 0x0):
                assembled.extend(payload)
                if fin:
                    return assembled.decode("utf-8", errors="ignore")
            else:
                return None

    def close(self):
        try:
            if self.sock:
                self.sock.close()
        except Exception:
            pass
        self.sock = None


def open_realtime_ticker_stream(pairs):
    try:
        ws = FastWebSocketStream("socket.india.delta.exchange", 443, "/")
        ws.connect(timeout=4)
        sub = {
            "type": "subscribe",
            "payload": {"channels": [{"name": "v2/ticker", "symbols": list(set(pairs))}]}
        }
        ws.send_text(json.dumps(sub))
        return ws, "DELTA_WS"
    except Exception as e:
        print(f"Delta WS connect error: {e}")

    if not LIVE_TRADING:
        try:
            ws = FastWebSocketStream("stream.binance.com", 9443, "/ws/!miniTicker@arr")
            ws.connect(timeout=4)
            return ws, "BINANCE_WS"
        except Exception as e:
            print(f"Binance WS fallback error: {e}")

    return None, "REST_FALLBACK"


def parse_ws_price_updates(raw_msg, stream_type, wanted_pairs):
    updates = {}
    if not raw_msg:
        return updates
    try:
        data = json.loads(raw_msg)
        if stream_type == "DELTA_WS" and isinstance(data, dict):
            sym = data.get("symbol")
            if sym in wanted_pairs and data.get("type") in ("v2/ticker", None):
                px = float(data.get("mark_price") or data.get("close") or 0)
                quotes = data.get("quotes") or {}
                bid = float(quotes.get("best_bid") or 0)
                ask = float(quotes.get("best_ask") or 0)
                if px > 0:
                    updates[sym] = {"price": px, "bid": bid, "ask": ask}
        elif stream_type == "BINANCE_WS" and isinstance(data, list):
            for item in data:
                bsym = item.get("s", "")
                if bsym.endswith("USDT"):
                    pair = bsym[:-4] + "USD"
                    if pair in wanted_pairs:
                        px = float(item.get("c") or 0)
                        if px > 0:
                            updates[pair] = {"price": px, "bid": 0.0, "ask": 0.0}
    except Exception:
        pass
    return updates


# ==============================================================================
# 3. CAPITAL-ADAPTIVE 4-TIER ENGINE & EXACT TICK-SIZE ROUNDING
# ==============================================================================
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


# ==============================================================================
# 4. PRIVACY-SAFE LOGGER & RETRY-SAFE DATABASE HELPERS
# ==============================================================================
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


# ==============================================================================
# 5. DELTA EXCHANGE INDIA REAL EXECUTION, RETRY LAYER, ORPHAN AUDIT & SL SYNC
# ==============================================================================
def calculate_net_pnl(notional_inr, pnl_pct, exit_is_maker=False, exact_exit_fee_inr=None):
    """Exact Net P&L including BOTH Entry + Exit fees, 18% GST & Slippage."""
    gross_pnl = notional_inr * (pnl_pct / 100.0)
    entry_fee_with_gst = notional_inr * MAKER_FEE_RATE * (1.0 + GST_RATE)

    if exact_exit_fee_inr is not None and exact_exit_fee_inr > 0:
        total_charges = round(entry_fee_with_gst + float(exact_exit_fee_inr), 2)
    else:
        exit_fee_with_gst = notional_inr * (MAKER_FEE_RATE if exit_is_maker else TAKER_FEE_RATE) * (1.0 + GST_RATE)
        slippage = 0.0 if exit_is_maker else (notional_inr * SLIPPAGE_BUFFER)
        total_charges = round(entry_fee_with_gst + exit_fee_with_gst + slippage, 2)

    return round(gross_pnl - total_charges, 2), total_charges


def delta_signed_request(method, path, payload=None, retries=3):
    """Rate-limit & 5xx resilient HMAC SHA256 client for Delta Exchange India."""
    if not LIVE_TRADING or not DELTA_API_KEY or not DELTA_API_SECRET:
        return {"success": True, "mode": "PAPER"}

    m = method.upper()
    url = DELTA_BASE_URL + path
    body = json.dumps(payload, separators=(",", ":")) if payload else ""

    for attempt in range(retries):
        try:
            timestamp = str(int(time.time()))
            sig_data = m + timestamp + path + body
            signature = hmac.new(DELTA_API_SECRET.encode(), sig_data.encode(), hashlib.sha256).hexdigest()
            headers = {
                "api-key": DELTA_API_KEY,
                "timestamp": timestamp,
                "signature": signature,
                "Content-Type": "application/json"
            }
            if m == "POST":
                resp = HTTP.post(url, headers=headers, data=body, timeout=8)
            elif m == "DELETE":
                resp = HTTP.delete(url, headers=headers, data=body, timeout=8)
            else:
                resp = HTTP.get(url, headers=headers, timeout=8)

            if resp.status_code in (429, 500, 502, 503, 504) and attempt < retries - 1:
                time.sleep(0.6 * (attempt + 1))
                continue

            try:
                return resp.json()
            except Exception:
                return {"success": False, "error": f"Non-JSON HTTP {resp.status_code}: {resp.text[:120]}"}
        except Exception as e:
            if attempt == retries - 1:
                print(f"Delta API Error ({m} {path}): {e}")
                return {"success": False, "error": str(e)}
            time.sleep(0.6 * (attempt + 1))
    return {"success": False, "error": "Max retries exceeded"}


def fetch_delta_products():
    """Fetches exact product_id, contract_value, and tick_size for all Delta Perpetuals."""
    products = {}
    try:
        res = HTTP.get(f"{DELTA_BASE_URL}/v2/products", timeout=7).json()
        for p in res.get("result") or []:
            sym = str(p.get("symbol") or "")
            ctype = str(p.get("contract_type") or "").lower()
            if sym.endswith("USD") and ("perpetual" in ctype or sym in FALLBACK_COINS):
                products[sym] = {
                    "product_id": p.get("id"),
                    "contract_value": float(p.get("contract_value") or 0),
                    "tick_size": float(p.get("tick_size") or 0)
                }
    except Exception as e:
        print(f"Delta products metadata fetch skipped: {e}")
    return products


def audit_orphan_live_positions(active_bots):
    """Live safety check: warns immediately if Delta Exchange has an open position unknown to Supabase."""
    if not LIVE_TRADING or not DELTA_API_KEY or not DELTA_API_SECRET:
        return
    try:
        res = delta_signed_request("GET", "/v2/positions/margined", retries=2)
        if not res or not res.get("success"):
            return
        tracked_pairs = {b.get("pair") for b in active_bots if b.get("in_trade")}
        for pos in (res.get("result") or []):
            sz = float(pos.get("size") or 0)
            sym = str(pos.get("product_symbol") or "")
            if sz != 0 and sym and sym not in tracked_pairs:
                print(f"[LIVE ORPHAN POSITION ALERT] {sym} has open size={sz} on Delta Exchange not tracked in Supabase!")
    except Exception as e:
        print(f"Orphan position audit skipped: {e}")


def fetch_fresh_bid_ask(symbol, fallback_info=None):
    """Fetches real-time top-of-book bid/ask so LIMIT_MAKER orders don't fail on stale quotes."""
    fb = fallback_info or {}
    fb_px = float(fb.get("price") or 0)
    fb_bid = float(fb.get("bid") or (fb_px * 0.9998))
    fb_ask = float(fb.get("ask") or (fb_px * 1.0002))
    try:
        res = HTTP.get(f"{DELTA_BASE_URL}/v2/tickers/{symbol}", timeout=4).json()
        item = res.get("result") or {}
        quotes = item.get("quotes") or {}
        bid = float(quotes.get("best_bid") or 0)
        ask = float(quotes.get("best_ask") or 0)
        if bid > 0 and ask > 0:
            return bid, ask
    except Exception:
        pass
    return fb_bid, fb_ask


def fetch_delta_available_inr():
    if not LIVE_TRADING or not DELTA_API_KEY or not DELTA_API_SECRET:
        return None
    res = delta_signed_request("GET", "/v2/wallet/balances")
    if not res or not res.get("success"):
        return None
    total_inr = 0.0
    for item in res.get("result") or []:
        sym = str(item.get("asset_symbol") or "").upper()
        avail = float(item.get("available_balance") or 0)
        if avail <= 0:
            continue
        if sym == "INR":
            total_inr += avail
        elif sym in ("USD", "USDT", "USDC"):
            total_inr += avail * LIVE_USD_INR
    return round(total_inr, 2) if total_inr > 0 else 0.0


def cancel_open_stop_orders(product_id):
    """Cleans up any lingering reduce-only / bracket stop orders after a position exits."""
    if not LIVE_TRADING or not DELTA_API_KEY or not DELTA_API_SECRET or not product_id:
        return
    open_orders = delta_signed_request("GET", f"/v2/orders?product_id={product_id}&state=open")
    for o in ((open_orders or {}).get("result") or []):
        is_stop = bool(o.get("stop_order_type") or o.get("bracket_order") or str(o.get("order_type", "")).startswith("stop"))
        if is_stop:
            delta_signed_request("DELETE", "/v2/orders", {"id": o["id"], "product_id": product_id})


def sync_live_exchange_fill(symbol, ticker_info, since_dt, close_side):
    """Aggregates ONLY closing fills strictly AFTER since_dt (prevents TP1/TP2 double-counting)."""
    if not LIVE_TRADING or not DELTA_API_KEY or not DELTA_API_SECRET:
        return False, None, None

    t_info = ticker_info or {}
    product_id = t_info.get("product_id")
    if not product_id:
        return False, None, None

    pos_res = delta_signed_request("GET", f"/v2/positions?product_id={product_id}")
    if not pos_res or not pos_res.get("success"):
        return False, None, None

    pos_data = pos_res.get("result") or {}
    pos_size = float(pos_data.get("size") or 0) if isinstance(pos_data, dict) else 0.0
    if pos_size != 0:
        return False, None, None

    fills_res = delta_signed_request("GET", f"/v2/fills?product_ids={product_id}&page_size=20")
    fills = (fills_res or {}).get("result") or []
    total_sz = 0.0
    weighted_px_sum = 0.0
    total_fee_inr = 0.0
    if isinstance(fills, list):
        for fill in fills:
            f_side = str(fill.get("side") or "").lower()
            f_dt = parse_iso_utc(fill.get("created_at"))
            if f_side == close_side.lower() and (not since_dt or not f_dt or f_dt > since_dt):
                fill_price = float(fill.get("price") or 0)
                fill_size = abs(float(fill.get("size") or 0))
                commission_usd = abs(float(fill.get("commission") or 0))
                if fill_price > 0 and fill_size > 0:
                    total_sz += fill_size
                    weighted_px_sum += (fill_price * fill_size)
                    total_fee_inr += commission_usd * LIVE_USD_INR * (1.0 + GST_RATE)

    if total_sz > 0:
        return True, (weighted_px_sum / total_sz), round(total_fee_inr, 2)
    return True, None, None


def update_live_exchange_sl(symbol, direction, new_sl_price, ticker_info):
    """Zero-Gap Exchange SL Update: Places ONE unified reduce_only SL FIRST, then cancels all old stops."""
    if not LIVE_TRADING or not DELTA_API_KEY or not DELTA_API_SECRET:
        return True
    t_info = ticker_info or {}
    product_id = t_info.get("product_id")
    tick_size = t_info.get("tick_size") or 0
    if not product_id or new_sl_price <= 0:
        return False

    pos_res = delta_signed_request("GET", f"/v2/positions?product_id={product_id}")
    pos_data = (pos_res or {}).get("result") or {}
    pos_size = abs(int(float(pos_data.get("size") or 0))) if isinstance(pos_data, dict) else 0
    if pos_size <= 0:
        return False

    open_orders = delta_signed_request("GET", f"/v2/orders?product_id={product_id}&state=open")
    old_stop_ids = [
        o["id"] for o in ((open_orders or {}).get("result") or [])
        if o.get("stop_order_type") or o.get("bracket_order") or str(o.get("order_type", "")).startswith("stop")
    ]

    close_side = "sell" if direction == "LONG" else "buy"
    rounded_sl = round_to_tick(new_sl_price, tick_size)

    for attempt in range(2):
        new_sl_res = delta_signed_request("POST", "/v2/orders", {
            "product_id": product_id,
            "product_symbol": symbol,
            "size": pos_size,
            "side": close_side,
            "order_type": "market_order",
            "stop_order_type": "stop_loss_order",
            "stop_price": str(rounded_sl),
            "reduce_only": True
        })
        if new_sl_res and new_sl_res.get("success"):
            for oid in old_stop_ids:
                delta_signed_request("DELETE", "/v2/orders", {"id": oid, "product_id": product_id})
            return True
        time.sleep(0.5)

    print(f"[SL SYNC WARNING] {symbol} failed to update live SL to {rounded_sl}")
    return False


def send_delta_order(
    symbol, side, notional_inr, ticker_info=None, order_type="LIMIT_MAKER",
    price=None, sl_price=None, leverage=2, split_chunks=1, reduce_only=False,
    max_safe_notional=None, bot_balance=None, sl_dist_pct=None, exact_contracts=None
):
    """Production Delta Exchange India Order Bridge (v8.4: Fresh Quotes, Fill-Accurate Notional, Ghost Guard)."""
    if not LIVE_TRADING or not DELTA_API_KEY or not DELTA_API_SECRET:
        return {
            "success": True, "mode": "PAPER", "filled_ratio": 1.0,
            "filled_contracts": int(exact_contracts or 0),
            "filled_price": price, "actual_notional_inr": round(float(notional_inr), 2)
        }

    t_info = ticker_info or {}
    product_id = t_info.get("product_id")
    tick_size = t_info.get("tick_size") or 0
    ref_price = float(price or t_info.get("price") or 0)
    contract_val = float(t_info.get("contract_value") or 0)

    if ref_price > 0 and contract_val > 0:
        one_lot_inr = ref_price * contract_val * LIVE_USD_INR
    else:
        if not reduce_only:
            return {"success": False, "error": "Missing Delta product contract_value metadata"}
        one_lot_inr = 100.0

    if exact_contracts is not None and int(exact_contracts) > 0:
        total_contracts = int(exact_contracts)
    else:
        raw_contracts = int(notional_inr / max(one_lot_inr, 1e-6))
        if raw_contracts < 1:
            if not reduce_only:
                within_lev = (max_safe_notional is None) or (one_lot_inr <= max_safe_notional)
                within_risk = (bot_balance is None or sl_dist_pct is None) or ((one_lot_inr * sl_dist_pct) <= (bot_balance * 0.025))
                if not (within_lev and within_risk):
                    return {"success": False, "error": f"1 lot ({one_lot_inr:.0f} INR) exceeds safe risk for balance"}
            total_contracts = 1
        else:
            total_contracts = raw_contracts

    if product_id and sl_price and not reduce_only:
        delta_signed_request("POST", f"/v2/products/{product_id}/orders/leverage", {"leverage": str(leverage)})

    chunks = split_chunks if (order_type == "LIMIT_MAKER" and split_chunks > 1 and total_contracts >= split_chunks * 2 and not reduce_only) else 1
    chunk_size = max(1, total_contracts // chunks)
    remainder = total_contracts - (chunk_size * chunks)

    filled_contracts = 0
    weighted_px_total = 0.0
    last_res = None

    for i in range(chunks):
        sz = chunk_size + (remainder if i == chunks - 1 else 0)
        payload = {
            "product_symbol": symbol,
            "size": sz,
            "side": side.lower(),
            "order_type": "limit_order" if order_type == "LIMIT_MAKER" else "market_order"
        }
        if reduce_only:
            payload["reduce_only"] = True

        maker_px = ref_price
        if order_type == "LIMIT_MAKER" and ref_price > 0:
            fresh_bid, fresh_ask = fetch_fresh_bid_ask(symbol, t_info)
            maker_px = fresh_bid if side.lower() == "buy" else fresh_ask
            payload["limit_price"] = str(round_to_tick(maker_px, tick_size))
            payload["post_only"] = True

        if sl_price and not reduce_only:
            r_sl = round_to_tick(sl_price, tick_size)
            offset = 0.985 if side.lower() == "buy" else 1.015
            r_sl_lim = round_to_tick(sl_price * offset, tick_size)
            payload["bracket_stop_loss_price"] = str(r_sl)
            payload["bracket_stop_loss_limit_price"] = str(r_sl_lim)

        last_res = delta_signed_request("POST", "/v2/orders", payload)
        if not last_res or not last_res.get("success", False):
            if reduce_only and order_type == "LIMIT_MAKER":
                mkt = delta_signed_request("POST", "/v2/orders", {
                    "product_symbol": symbol, "size": sz, "side": side.lower(),
                    "order_type": "market_order", "reduce_only": True
                })
                if mkt and mkt.get("success"):
                    apx = float((mkt.get("result") or {}).get("average_fill_price") or ref_price)
                    filled_contracts += sz
                    weighted_px_total += (apx * sz)
            continue

        order_obj = last_res.get("result") or {}
        order_id = order_obj.get("id")

        if order_type == "LIMIT_MAKER" and order_id:
            time.sleep(2.0)
            chk = delta_signed_request("GET", f"/v2/orders/{order_id}")
            ord_res = (chk or {}).get("result") or {}
            state = str(ord_res.get("state") or "").lower()
            unfilled = int(float(ord_res.get("unfilled_size") or 0))

            if state != "closed" and unfilled > 0 and product_id:
                delta_signed_request("DELETE", "/v2/orders", {"id": order_id, "product_id": product_id})
                post_chk = delta_signed_request("GET", f"/v2/orders/{order_id}")
                if post_chk and post_chk.get("success") and post_chk.get("result"):
                    ord_res = post_chk["result"]
                    unfilled = int(float(ord_res.get("unfilled_size") or unfilled))

            exec_sz = max(0, sz - unfilled)
            if exec_sz > 0:
                apx = float(ord_res.get("average_fill_price") or maker_px or ref_price)
                filled_contracts += exec_sz
                weighted_px_total += (apx * exec_sz)

            if reduce_only and unfilled > 0:
                mkt = delta_signed_request("POST", "/v2/orders", {
                    "product_symbol": symbol, "size": unfilled, "side": side.lower(),
                    "order_type": "market_order", "reduce_only": True
                })
                if mkt and mkt.get("success"):
                    apx = float((mkt.get("result") or {}).get("average_fill_price") or ref_price)
                    filled_contracts += unfilled
                    weighted_px_total += (apx * unfilled)
        else:
            apx = float(order_obj.get("average_fill_price") or ref_price)
            filled_contracts += sz
            weighted_px_total += (apx * sz)

    if filled_contracts > 0:
        avg_fill_px = weighted_px_total / filled_contracts
        if contract_val > 0 and avg_fill_px > 0:
            actual_notional = round(filled_contracts * avg_fill_px * contract_val * LIVE_USD_INR, 2)
        else:
            actual_notional = round(filled_contracts * one_lot_inr, 2)
        return {
            "success": True,
            "filled_contracts": filled_contracts,
            "filled_ratio": filled_contracts / max(total_contracts, 1),
            "filled_price": avg_fill_px,
            "actual_notional_inr": actual_notional,
            "chunks_used": chunks,
            "raw": last_res
        }
    return {"success": False, "error": "Unfilled limit order cancelled cleanly"}


# ==============================================================================
# 6. DYNAMIC TOP-15 LIQUID POOL, GLOBAL MARKET BIAS & TRUE WILDER INDICATORS
# ==============================================================================
def fetch_live_market_snapshot(products_map=None):
    tickers = {}
    top_pairs = []
    pmap = products_map or {}

    try:
        res = HTTP.get(f"{DELTA_BASE_URL}/v2/tickers", timeout=6).json()
        items = res.get("result", [])
        candidates = []
        for item in items:
            sym = item.get("symbol", "")
            ctype = str(item.get("contract_type", "")).lower()
            if not sym.endswith("USD") or ("perpetual" not in ctype and sym not in FALLBACK_COINS):
                continue

            price = float(item.get("mark_price") or item.get("close") or 0)
            vol_usd = float(item.get("turnover_usd") or item.get("volume") or 0)
            quotes = item.get("quotes") or {}
            bid = float(quotes.get("best_bid") or price)
            ask = float(quotes.get("best_ask") or price)
            spread_pct = ((ask - bid) / ask * 100.0) if (ask > 0 and bid > 0 and ask >= bid) else 0.0
            funding_rate = float(item.get("funding_rate") or 0)
            oi = float(item.get("oi_value_usd") or item.get("oi") or 0)

            pmeta = pmap.get(sym) or {}
            info = {
                "price": price, "bid": bid, "ask": ask, "volume": vol_usd,
                "spread_pct": spread_pct, "funding_rate": funding_rate, "oi": oi,
                "contract_value": pmeta.get("contract_value") or float(item.get("contract_value") or 0),
                "tick_size": pmeta.get("tick_size") or float(item.get("tick_size") or 0),
                "product_id": pmeta.get("product_id") or item.get("product_id"),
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
        res = HTTP.get(f"{BINANCE_BASE_URL}/api/v3/ticker/24hr", timeout=6).json()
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

                pmeta = pmap.get(pair) or {}
                info = {
                    "price": price, "bid": bid, "ask": ask, "volume": vol_usd,
                    "spread_pct": spread_pct, "funding_rate": 0.0, "oi": 0.0,
                    "contract_value": pmeta.get("contract_value", 0.0),
                    "tick_size": pmeta.get("tick_size", 0.0),
                    "product_id": pmeta.get("product_id"),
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


def get_market_direction_bias(live_btc_price=0.0):
    """
    Global Market Direction Engine (BTC + ETH):
    - BULLISH market -> ONLY LONGs allowed (stops counter-trend SHORT losses)
    - BEARISH market -> ONLY SHORTs allowed (stops catching falling knives)
    - NEUTRAL market -> Both LONG (support) and SHORT (resistance) allowed
    """
    c1h_btc = get_candles("BTCUSD", "1h", 34)
    c15m_btc = get_candles("BTCUSD", "15m", 18)
    c1h_eth = get_candles("ETHUSD", "1h", 28)

    if len(c1h_btc) < 25:
        return {"bias": "NEUTRAL", "allow_longs": True, "allow_shorts": True}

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

    # Immediate spike override (catches sudden reversals without 1H lag)
    if fast_30m_pct <= -0.75 or intra_hour_pct <= -0.80:
        return {"bias": "BEARISH", "allow_longs": False, "allow_shorts": True}
    if fast_30m_pct >= 0.75 or intra_hour_pct >= 0.80:
        return {"bias": "BULLISH", "allow_longs": True, "allow_shorts": False}

    # Primary macro market alignment
    if btc_spread_pct >= 0.25 and eth_spread_pct >= -0.10:
        return {"bias": "BULLISH", "allow_longs": True, "allow_shorts": False}
    if btc_spread_pct <= -0.25 and eth_spread_pct <= 0.10:
        return {"bias": "BEARISH", "allow_longs": False, "allow_shorts": True}

    return {"bias": "NEUTRAL", "allow_longs": True, "allow_shorts": True}


def is_near_funding_settlement():
    now = datetime.now(timezone.utc)
    return (now.hour in (7, 15, 23)) and (now.minute >= 30)


# ==============================================================================
# 7. SNIPER ENTRY ENGINE (PULLBACK + LIQUIDITY SWEEP + STRUCTURAL SL)
# ==============================================================================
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

    # Only check 1m wicks strictly AFTER BOTH entry AND last SL update
    wick_low = price
    wick_high = price
    if entry_dt:
        entry_ts = int(entry_dt.timestamp())
        cutoff_ts = max(entry_ts, int(sl_updated_ts or 0))
        c1m = get_candles(pair, "1m", 10)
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

    # Sniper pullback value-zone touch detection (last 2 closed 5m candles tapped EMA9/VWAP and held EMA21)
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


def get_evolution_setup(evo_mem, regime):
    default = {"pnls": [], "weight": 1.0, "risk_mult": 1.0, "pf": 1.5, "win_rate": 50.0}
    raw = evo_mem.get(regime)
    data = dict(raw) if isinstance(raw, dict) else dict(default)
    for k, v in default.items():
        data.setdefault(k, v)
    return data


def record_evolution_trade(evo_mem, regime, full_trade_net_pnl):
    setup = get_evolution_setup(evo_mem, regime)
    pnls = (setup["pnls"] + [round(float(full_trade_net_pnl), 2)])[-20:]
    setup["pnls"] = pnls

    wins = [x for x in pnls if x > 0]
    losses = [abs(x) for x in pnls if x < 0]
    setup["win_rate"] = round((len(wins) / len(pnls)) * 100.0, 1) if pnls else 50.0

    gross_profit = sum(wins)
    gross_loss = sum(losses)
    pf = round(gross_profit / gross_loss, 2) if gross_loss > 0 else (3.0 if gross_profit > 0 else 1.0)
    setup["pf"] = pf

    if len(pnls) >= 15:
        if pf < 1.25:
            setup["weight"] = 0.80
            setup["risk_mult"] = 0.50
        elif pf > 1.8:
            setup["weight"] = 1.0
            setup["risk_mult"] = 1.20
        elif pf >= 1.5:
            setup["weight"] = 1.0
            setup["risk_mult"] = 1.00

    evo_mem[regime] = setup
    return evo_mem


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


def evaluate_entry_signal(pair, data, evo_mem, tier, market_bias):
    if data["spread_pct"] > tier["max_spread_pct"]:
        return None

    regime = data["regime"]
    if regime == "Transition_Chop":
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

    if regime == "Manipulation_Trap":
        if data["bullish_sweep"] and htf_bias != "Bearish":
            direction = "LONG"
            liq_pts = 3.0
            htf_pts = 3.0 if htf_bias == "Bullish" else 2.2
            vol_pts = 2.0 if data["vol_ratio"] >= 1.4 else 1.2
            reason_parts.append("Sniper 2H bullish liquidity sweep")
        elif data["bearish_sweep"] and htf_bias != "Bullish":
            direction = "SHORT"
            liq_pts = 3.0
            htf_pts = 3.0 if htf_bias == "Bearish" else 2.2
            vol_pts = 2.0 if data["vol_ratio"] >= 1.4 else 1.2
            reason_parts.append("Sniper 2H bearish liquidity sweep")

    elif regime == "Trending":
        not_overextended = abs(price - data["ema21"]) <= (1.9 * atr_5m)
        if (
            htf_bias == "Bullish"
            and data["ema9_15m"] > data["ema21_15m"]
            and data["ema9"] > data["ema21"]
            and data["closed_bullish"]
            and not_overextended
            and data["upper_wick"] < (1.25 * data["body"])
        ):
            direction = "LONG"
            htf_pts = 3.0
            if data["touched_bull_zone"] and data["body_ratio"] >= 0.38:
                liq_pts = 3.0
                reason_parts.append("Sniper EMA/VWAP pullback LONG")
            elif price > data["swing_high"] and data["body_ratio"] >= 0.50 and data["vol_ratio"] >= 1.35:
                liq_pts = 2.7
                reason_parts.append("Volume-confirmed breakout LONG")
            elif price <= data["ema9"] * 1.004 and data["body_ratio"] >= 0.45:
                liq_pts = 2.1
                reason_parts.append("Trend momentum continuation LONG")
            else:
                liq_pts = 0.5  # Mid-air / resistance trap rejected

            vwap_ok = price >= vwap * 0.998
            if 46 <= data["rsi"] <= 68 and data["vol_ratio"] >= 1.15 and vwap_ok:
                vol_pts = 2.0
            elif 44 <= data["rsi"] <= 72 and data["vol_ratio"] >= 1.0:
                vol_pts = 1.2
            else:
                vol_pts = 0.5

        elif (
            htf_bias == "Bearish"
            and data["ema9_15m"] < data["ema21_15m"]
            and data["ema9"] < data["ema21"]
            and data["closed_bearish"]
            and not_overextended
            and data["lower_wick"] < (1.25 * data["body"])
        ):
            direction = "SHORT"
            htf_pts = 3.0
            if data["touched_bear_zone"] and data["body_ratio"] >= 0.38:
                liq_pts = 3.0
                reason_parts.append("Sniper EMA/VWAP pullback SHORT")
            elif price < data["swing_low"] and data["body_ratio"] >= 0.50 and data["vol_ratio"] >= 1.35:
                liq_pts = 2.7
                reason_parts.append("Volume-confirmed breakdown SHORT")
            elif price >= data["ema9"] * 0.996 and data["body_ratio"] >= 0.45:
                liq_pts = 2.1
                reason_parts.append("Trend momentum continuation SHORT")
            else:
                liq_pts = 0.5

            vwap_ok = price <= vwap * 1.002
            if 32 <= data["rsi"] <= 54 and data["vol_ratio"] >= 1.15 and vwap_ok:
                vol_pts = 2.0
            elif 28 <= data["rsi"] <= 56 and data["vol_ratio"] >= 1.0:
                vol_pts = 1.2
            else:
                vol_pts = 0.5

    elif regime == "Ranging":
        if htf_bias != "Bearish" and data["rsi"] <= 35 and price <= data["swing_low"] * 1.005 and data["closed_bullish"] and data["lower_wick_rejection"]:
            direction = "LONG"
            htf_pts = 2.5 if htf_bias == "Bullish" else 2.0
            liq_pts = 3.0
            vol_pts = 2.0 if data["vol_ratio"] >= 1.15 else (1.2 if data["vol_ratio"] >= 0.95 else 0.5)
            reason_parts.append("Sideways support wick bounce LONG")
        elif htf_bias != "Bullish" and data["rsi"] >= 65 and price >= data["swing_high"] * 0.995 and data["closed_bearish"] and data["upper_wick_rejection"]:
            direction = "SHORT"
            htf_pts = 2.5 if htf_bias == "Bearish" else 2.0
            liq_pts = 3.0
            vol_pts = 2.0 if data["vol_ratio"] >= 1.15 else (1.2 if data["vol_ratio"] >= 0.95 else 0.5)
            reason_parts.append("Sideways resistance wick rejection SHORT")

    elif regime == "High_Volatility":
        if data["bullish_sweep"] and htf_bias != "Bearish":
            direction = "LONG"
            htf_pts, liq_pts, vol_pts = 2.5, 3.0, 2.0
            reason_parts.append("High-Vol post-sweep LONG (50% size)")
        elif data["bearish_sweep"] and htf_bias != "Bullish":
            direction = "SHORT"
            htf_pts, liq_pts, vol_pts = 2.5, 3.0, 2.0
            reason_parts.append("High-Vol post-sweep SHORT (50% size)")

    if not direction:
        return None

    # STRICT GLOBAL MARKET ALIGNMENT: Never fight the live macro direction!
    if direction == "LONG" and not market_bias.get("allow_longs", True):
        return None
    if direction == "SHORT" and not market_bias.get("allow_shorts", True):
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

    # STRUCTURAL STOP-LOSS: Placed behind real 40m swing liquidity + 0.35x ATR cushion
    is_major = pair in ("BTCUSD", "ETHUSD")
    min_sl_floor = 0.0120 if is_major else 0.0145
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

    # Balanced 6.8/10 threshold: blocks weak mid-air noise while keeping consistent daily setups
    total_score = round(((htf_pts + liq_pts + vol_pts) * evo_weight) + rr_pts, 1)
    if total_score < 6.8:
        return None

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
        "reason": f"[{tier['name']}|{market_bias['bias']}] {', '.join(reason_parts)} | ADX {data['adx_1h']:.1f} | Score {total_score}/10 | Net R:R 1:{net_rr}"
    }


# ==============================================================================
# 8. STRICT 1-COIN-1-BOT FLEET HELPERS & RUNNER-SAFE TRADE MANAGEMENT
# ==============================================================================
def pick_strictly_unused_pair(all_bots, top_pairs, pool_depth=MAX_FLEET_BOTS):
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

    if not already_closed_on_exchange:
        close_side = "sell" if direction == "LONG" else "buy"
        close_res = send_delta_order(
            pair, close_side, full_notional * (remaining_pct / 100.0), ticker_info=t_info,
            order_type=order_type, price=exact_exit_price, reduce_only=True,
            exact_contracts=(open_contracts if open_contracts > 0 else None)
        )
        if LIVE_TRADING and close_res and close_res.get("filled_price"):
            exact_exit_price = float(close_res["filled_price"])
        if LIVE_TRADING and t_info.get("product_id"):
            cancel_open_stop_orders(t_info["product_id"])

    if entry_price <= 0:
        pnl_pct = 0.0
    elif direction == "LONG":
        pnl_pct = ((exact_exit_price - entry_price) / entry_price) * 100.0
    else:
        pnl_pct = ((entry_price - exact_exit_price) / entry_price) * 100.0

    chunk_notional = full_notional * (remaining_pct / 100.0)
    net_pnl, charges = calculate_net_pnl(chunk_notional, pnl_pct, exit_is_maker=is_zombie, exact_exit_fee_inr=exact_exit_fee_inr)

    if not LIVE_TRADING and net_pnl < -(balance * 0.90):
        net_pnl = -round(balance * 0.90, 2)

    prior_partial_pnl = float(evo_mem.get("_open_pnl") or 0.0)
    full_trade_pnl = round(prior_partial_pnl + net_pnl, 2)
    evo_mem["_open_pnl"] = 0.0
    evo_mem["_contracts"] = 0
    evo_mem["_init_contracts"] = 0
    evo_mem["_sl_updated_ts"] = 0
    evo_mem["_last_fill_ts"] = None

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
        pause_until = (datetime.now(timezone.utc) + timedelta(hours=CIRCUIT_PAUSE_HOURS)).isoformat()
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
    unused_pair = pick_strictly_unused_pair(all_bots, top_pairs, MAX_FLEET_BOTS)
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

    # 0. LIVE TRADING RECONCILIATION (uses _last_fill_ts to prevent TP1/TP2 fee double-counting)
    if LIVE_TRADING:
        last_fill_dt = parse_iso_utc(evo_mem.get("_last_fill_ts")) or entry_dt
        closed_on_ex, ex_fill_price, ex_exit_fee_inr = sync_live_exchange_fill(pair, tickers.get(pair), last_fill_dt, close_side)
        if closed_on_ex:
            final_px = ex_fill_price if (ex_fill_price and ex_fill_price > 0) else sl_price
            ex_pnl_pct = ((final_px - entry_price) / entry_price * 100.0) if direction == "LONG" else ((entry_price - final_px) / entry_price * 100.0)
            label = "Delta Exchange Profit Fill" if ex_pnl_pct > 0 else "Delta Exchange Bracket SL"
            finalize_full_exit(
                bot, all_bots, top_pairs, tickers, final_px, label,
                bot_daily_pnl, active_trade_pairs, is_zombie=False,
                already_closed_on_exchange=True, exact_exit_fee_inr=ex_exit_fee_inr
            )
            return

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
                net_pnl, charges = calculate_net_pnl(chunk_notional, tp1_pnl_pct, exit_is_maker=True)

                vault_cut = round(max(net_pnl, 0) * tier["vault_share"], 2)
                balance = round(balance + (net_pnl - vault_cut), 2)
                withdrawable = round(withdrawable + vault_cut, 2)
                old_profit = round(old_profit + net_pnl, 2)
                ath_balance = max(ath_balance, balance)
                bot_daily_pnl[bot["name"]] = bot_daily_pnl.get(bot["name"], 0.0) + net_pnl
                evo_mem["_open_pnl"] = round(float(evo_mem.get("_open_pnl") or 0.0) + net_pnl, 2)
                evo_mem["_last_fill_ts"] = datetime.now(timezone.utc).isoformat()

                if LIVE_TRADING:
                    open_contracts = max(1, open_contracts - int(tp1_res.get("filled_contracts") or tp1_lots))
                    evo_mem["_contracts"] = open_contracts
                    remaining_pct = round((open_contracts / max(init_contracts, 1)) * 100.0, 2)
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
                net_pnl, charges = calculate_net_pnl(chunk_notional, tp2_pnl_pct, exit_is_maker=True)

                vault_cut = round(max(net_pnl, 0) * tier["vault_share"], 2)
                balance = round(balance + (net_pnl - vault_cut), 2)
                withdrawable = round(withdrawable + vault_cut, 2)
                old_profit = round(old_profit + net_pnl, 2)
                ath_balance = max(ath_balance, balance)
                bot_daily_pnl[bot["name"]] = bot_daily_pnl.get(bot["name"], 0.0) + net_pnl
                evo_mem["_open_pnl"] = round(float(evo_mem.get("_open_pnl") or 0.0) + net_pnl, 2)
                evo_mem["_last_fill_ts"] = datetime.now(timezone.utc).isoformat()

                if LIVE_TRADING:
                    open_contracts = max(1, open_contracts - int(tp2_res.get("filled_contracts") or tp2_lots))
                    evo_mem["_contracts"] = open_contracts
                    remaining_pct = round((open_contracts / max(init_contracts, 1)) * 100.0, 2)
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

    # Confirm exchange SL FIRST in live mode so Supabase never drifts from exchange stop
    if sl_moved:
        sl_confirmed = True
        if LIVE_TRADING:
            sl_confirmed = update_live_exchange_sl(pair, direction, proposed_sl, tickers.get(pair))
        if sl_confirmed:
            evo_mem["_sl_updated_ts"] = int(time.time())
            updates["sl_price"] = round(proposed_sl, 6)
            updates["evolution_memory"] = evo_mem

    if updates:
        safe_update_bot(bot, updates)


# ==============================================================================
# 9. MAIN LIFETIME 24/7 ENGINE (v8.4 UNLIMITED TREND FLEET + LIVE-SAFE RELAY)
# ==============================================================================
def run_single_window(products_map, window_deadline):
    global LIVE_USD_INR
    LIVE_USD_INR = fetch_live_usd_inr()

    res = db_retry(lambda: supabase.table("bots").select("*").execute())
    bots = res.data if res and res.data else []
    if not bots:
        print("No bots found in Supabase.")
        return

    tickers, top_pairs = fetch_live_market_snapshot(products_map)
    live_btc_px = (tickers.get("BTCUSD") or {}).get("price", 0.0)
    market_bias = get_market_direction_bias(live_btc_px)
    real_available_inr = fetch_delta_available_inr()

    active_bots = [b for b in bots if b.get("status") not in ("PAUSED", "DEAD")]
    if LIVE_TRADING:
        audit_orphan_live_positions(active_bots)

    num_active = max(len(active_bots), 1)
    dynamic_api_delay = min(0.12 * num_active, 0.8)
    bot_daily_pnl = get_bot_daily_pnl()

    active_trade_pairs = {b["pair"] for b in active_bots if b.get("in_trade") and b.get("pair")}
    analysis_cache = {}
    pair_atr_cache = {}
    now_utc = datetime.now(timezone.utc)
    now_ts = int(time.time())
    entry_candidates = []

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

            pause_dt = parse_iso_utc(bot.get("pause_until"))
            if pause_dt and now_utc < pause_dt and not in_trade:
                continue

            fleet_full = is_fleet_full(bots, top_pairs)
            tier = get_capital_tier(balance, fleet_full=fleet_full)
            t_info = tickers.get(pair)

            needs_migration = (not t_info or t_info.get("price", 0) <= 0 or t_info.get("volume", 0) <= 0)
            low_liq_for_tier = (tier["name"] in ("PRO", "WHALE") and pair not in top_pairs[:tier["pool_depth"]])
            if not in_trade and (needs_migration or low_liq_for_tier):
                new_pair = pick_strictly_unused_pair(bots, top_pairs, tier["pool_depth"])
                if new_pair and new_pair != pair:
                    safe_update_bot(bot, {"pair": new_pair})
                    pair = new_pair
                    t_info = tickers.get(pair)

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
                continue

            pair_atr_cache[pair] = data["atr"]

            if in_trade:
                manage_open_position(
                    bot, bots, top_pairs, tickers, data["price"], data["atr"],
                    bot_daily_pnl, active_trade_pairs,
                    wick_low=data.get("wick_low"), wick_high=data.get("wick_high")
                )
                continue

            if pair in active_trade_pairs:
                continue

            last_sl_dt = parse_iso_utc(evo_mem.get("_last_sl_time"))
            if last_sl_dt and (now_utc - last_sl_dt).total_seconds() < (SL_COOLDOWN_MINUTES * 60):
                continue

            signal = evaluate_entry_signal(pair, data, evo_mem, tier, market_bias)
            if signal:
                entry_candidates.append((signal["score"], bot, pair, balance, ath_balance, evo_mem, tier, t_info, data, signal))

        except Exception as bot_err:
            print(f"[ISOLATED BOT SCAN ERROR] {bot.get('name', 'Unknown')}: {bot_err}")
            continue

    # RECOMPUTE fresh fleet margin & circuit status AFTER Priority 1 closures
    active_bots = [b for b in bots if b.get("status") not in ("PAUSED", "DEAD")]
    total_fleet_capital = sum(float(b.get("balance") or 0) for b in active_bots) or 1000.0
    fleet_daily_pnl = sum(bot_daily_pnl.values())
    fleet_daily_loss_pct = (-fleet_daily_pnl / total_fleet_capital * 100.0) if fleet_daily_pnl < 0 else 0.0
    fleet_circuit_tripped = fleet_daily_loss_pct >= FLEET_DAILY_CIRCUIT_LOSS_PCT
    total_used_margin = sum(estimate_open_margin(b) for b in active_bots if b.get("in_trade"))

    # PRIORITY 2: Execute ALL high-scoring trend-aligned signals (No 4-bot artificial cap!)
    if not fleet_circuit_tripped:
        entry_candidates.sort(key=lambda x: x[0], reverse=True)
        for score, bot, pair, balance, ath_balance, evo_mem, tier, t_info, data, signal in entry_candidates:
            if time.monotonic() >= (window_deadline - 8):
                break
            if pair in active_trade_pairs:
                continue

            try:
                name = bot["name"]
                evo_mem = update_survival_state(evo_mem, balance, ath_balance)
                in_survival = bool((evo_mem.get("_survival") or {}).get("active", False))
                risk_mode = "SURVIVAL" if in_survival else "STANDARD"
                risk_pct = min(0.5, signal["tier_risk_pct"]) if in_survival else signal["tier_risk_pct"]

                raw_notional = (balance * (risk_pct / 100.0)) / signal["sl_dist_pct"]
                if signal["regime"] == "High_Volatility":
                    raw_notional *= 0.5

                max_notional = balance * signal["leverage"] * 0.85
                vol_usd = data.get("volume_usd", 0.0)
                if vol_usd > 0:
                    liquidity_cap_inr = vol_usd * LIVE_USD_INR * 0.0025
                    max_notional = min(max_notional, liquidity_cap_inr)

                if real_available_inr is not None:
                    wallet_notional_cap = real_available_inr * 0.90 * signal["leverage"]
                    if wallet_notional_cap < 100.0:
                        continue
                    max_notional = min(max_notional, wallet_notional_cap)

                min_floor = min(balance * 0.20, 150.0)
                if max_notional < min_floor:
                    continue
                notional_inr = round(max(min_floor, min(raw_notional, max_notional)), 2)
                est_margin = min(balance * 0.85, notional_inr / max(signal["leverage"], 1))

                # Keep 25% account cushion instead of an arbitrary 4-bot limit
                if ((total_used_margin + est_margin) / total_fleet_capital) > MAX_TOTAL_MARGIN_USAGE:
                    continue

                order_side = "buy" if signal["direction"] == "LONG" else "sell"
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

                if real_available_inr is not None:
                    real_available_inr = max(0.0, real_available_inr - actual_margin)

                if signal["direction"] == "LONG":
                    final_sl = actual_entry_px * (1.0 - signal["sl_dist_pct"])
                    final_tp1 = actual_entry_px * (1.0 + signal["sl_dist_pct"] * 1.35)
                    final_tp2 = actual_entry_px * (1.0 + signal["sl_dist_pct"] * 2.25)
                else:
                    final_sl = actual_entry_px * (1.0 + signal["sl_dist_pct"])
                    final_tp1 = actual_entry_px * (1.0 - signal["sl_dist_pct"] * 1.35)
                    final_tp2 = actual_entry_px * (1.0 - signal["sl_dist_pct"] * 2.25)

                # Unify exchange SL if entry fill price shifted or multi-chunk split occurred
                price_shifted = abs(actual_entry_px - signal["entry_price"]) / max(signal["entry_price"], 1e-6) > 0.001
                if LIVE_TRADING and (price_shifted or int(order_res.get("chunks_used") or 1) > 1):
                    update_live_exchange_sl(pair, signal["direction"], final_sl, t_info)

                entry_ts_now = int(time.time())
                entry_iso_now = datetime.now(timezone.utc).isoformat()
                evo_mem["_open_pnl"] = 0.0
                evo_mem["_contracts"] = filled_contracts
                evo_mem["_init_contracts"] = filled_contracts
                evo_mem["_sl_updated_ts"] = entry_ts_now
                evo_mem["_last_fill_ts"] = entry_iso_now

                safe_update_bot(bot, {
                    "in_trade": True,
                    "entry_price": round(actual_entry_px, 6),
                    "peak_pnl_pct": 0,
                    "status": "IN_TRADE",
                    "direction": signal["direction"],
                    "sl_price": round(final_sl, 6),
                    "tp1_price": round(final_tp1, 6),
                    "tp2_price": round(final_tp2, 6),
                    "tp1_hit": False,
                    "tp2_hit": False,
                    "remaining_pct": 100,
                    "trade_size_inr": filled_notional,
                    "active_regime": signal["regime"],
                    "entry_time": entry_iso_now,
                    "ath_balance": ath_balance,
                    "evolution_memory": evo_mem
                })

                log_decision({
                    "bot_id": f"BOT_{bot['id']}", "exchange": "Delta_Exchange", "margin_mode": "ISOLATED",
                    "capital_tier": tier["name"], "risk_mode": risk_mode, "market_regime": signal["regime"],
                    "market_bias": market_bias["bias"], "htf_bias": signal["htf_bias"], "confluence_score": signal["score"],
                    "action": "BUY" if signal["direction"] == "LONG" else "SELL",
                    "order_type": "LIMIT_MAKER", "pair": pair, "leverage": signal["leverage"],
                    "entry_price": round(actual_entry_px, 6), "stop_loss": round(final_sl, 6),
                    "take_profit_levels": [round(final_tp1, 6), round(final_tp2, 6)],
                    "estimated_net_rr": signal["net_rr"], "reasoning": signal["reason"]
                })
            except Exception as exec_err:
                print(f"[ISOLATED ENTRY ERROR] {bot.get('name', 'Unknown')}: {exec_err}")
                continue

    # ==========================================================================
    # 0.1s REAL-TIME WEBSOCKET TICK WATCHER (NO RETROACTIVE WICK BUG + HEARTBEAT)
    # ==========================================================================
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
                    if not raw_msg:
                        time.sleep(0.05)
                        continue
                    tick_updates = parse_ws_price_updates(raw_msg, stream_type, wanted_pairs)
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
                except Exception as ws_err:
                    print(f"WebSocket reconnecting: {ws_err}")
                    ws.close()
                    ws, stream_type = open_realtime_ticker_stream(wanted_pairs)
                    last_ping_ts = time.monotonic()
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
        window_start = time.monotonic()
        window_deadline = min(session_deadline, window_start + SCAN_INTERVAL_SECONDS)
        try:
            run_single_window(products_map, window_deadline)
        except Exception as win_err:
            print(f"[WINDOW ERROR] Retrying next window: {win_err}")
            time.sleep(10)


if __name__ == "__main__":
    run_cycle()
