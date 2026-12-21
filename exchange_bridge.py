import time
import hmac
import hashlib
import json
from datetime import timedelta
from config_db import (
    DELTA_API_KEY, DELTA_API_SECRET, LIVE_TRADING, DELTA_BASE_URL, HTTP,
    MAKER_FEE_RATE, TAKER_FEE_RATE, GST_RATE, SLIPPAGE_BUFFER, FALLBACK_COINS,
    get_usd_inr, round_to_tick, parse_iso_utc
)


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


def _extract_position_size(pos_res):
    """Defensively reads position size whether Delta returns a dict, list, or None."""
    if not pos_res or not pos_res.get("success"):
        return None
    pos_data = pos_res.get("result")
    if pos_data is None:
        return 0.0
    if isinstance(pos_data, dict):
        return float(pos_data.get("size") or 0)
    if isinstance(pos_data, list):
        if not pos_data:
            return 0.0
        return sum(float(p.get("size") or 0) for p in pos_data if isinstance(p, dict))
    return 0.0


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
            total_inr += avail * get_usd_inr()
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


def sync_live_exchange_fill(symbol, ticker_info, since_dt, close_side, seen_fill_ids=None, seen_order_ids=None):
    """Aggregates ONLY unseen closing fills after since_dt (clock-skew & TP1/TP2 order-id double-count safe)."""
    if not LIVE_TRADING or not DELTA_API_KEY or not DELTA_API_SECRET:
        return False, None, None, []

    t_info = ticker_info or {}
    product_id = t_info.get("product_id")
    if not product_id:
        return False, None, None, []

    pos_res = delta_signed_request("GET", f"/v2/positions?product_id={product_id}")
    pos_size = _extract_position_size(pos_res)
    if pos_size is None or pos_size != 0:
        return False, None, None, []

    seen = set(str(x) for x in (seen_fill_ids or []))
    seen_ords = set(str(x) for x in (seen_order_ids or []))
    cutoff_dt = (since_dt - timedelta(seconds=2)) if since_dt else None
    fills_res = delta_signed_request("GET", f"/v2/fills?product_ids={product_id}&page_size=20")
    fills = (fills_res or {}).get("result") or []
    total_sz = 0.0
    weighted_px_sum = 0.0
    total_fee_inr = 0.0
    new_ids = []
    if isinstance(fills, list):
        for fill in fills:
            fid = str(fill.get("id") or "")
            oid = str(fill.get("order_id") or "")
            if (fid and fid in seen) or (oid and oid in seen_ords):
                continue
            f_side = str(fill.get("side") or "").lower()
            f_dt = parse_iso_utc(fill.get("created_at"))
            if f_side == close_side.lower() and (not cutoff_dt or not f_dt or f_dt >= cutoff_dt):
                fill_price = float(fill.get("price") or 0)
                fill_size = abs(float(fill.get("size") or 0))
                commission_usd = abs(float(fill.get("commission") or 0))
                if fill_price > 0 and fill_size > 0:
                    total_sz += fill_size
                    weighted_px_sum += (fill_price * fill_size)
                    total_fee_inr += commission_usd * get_usd_inr() * (1.0 + GST_RATE)
                    if fid:
                        new_ids.append(fid)

    if total_sz > 0:
        return True, (weighted_px_sum / total_sz), round(total_fee_inr, 2), new_ids
    return True, None, None, []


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
    pos_size_f = _extract_position_size(pos_res)
    pos_size = abs(int(pos_size_f or 0))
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
    """Production Delta Exchange India Order Bridge (v9.1: Fresh Quotes, Passive Retry, Exact Fee Flag, Order-ID Dedup, Ghost Guard)."""
    if not LIVE_TRADING or not DELTA_API_KEY or not DELTA_API_SECRET:
        return {
            "success": True, "mode": "PAPER", "filled_ratio": 1.0,
            "filled_contracts": int(exact_contracts or 0),
            "filled_price": price, "actual_notional_inr": round(float(notional_inr), 2),
            "exit_used_market": (order_type != "LIMIT_MAKER"),
            "order_ids": []
        }

    t_info = ticker_info or {}
    product_id = t_info.get("product_id")
    tick_size = t_info.get("tick_size") or 0
    ref_price = float(price or t_info.get("price") or 0)
    contract_val = float(t_info.get("contract_value") or 0)

    if ref_price > 0 and contract_val > 0:
        one_lot_inr = ref_price * contract_val * get_usd_inr()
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
    used_market_fallback = (order_type != "LIMIT_MAKER")
    placed_order_ids = []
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

        # Retry once 1 tick passive if post_only crossed the moving spread
        if order_type == "LIMIT_MAKER" and (not last_res or not last_res.get("success", False)) and tick_size > 0 and not reduce_only:
            passive_px = (maker_px - tick_size) if side.lower() == "buy" else (maker_px + tick_size)
            if passive_px > 0:
                payload["limit_price"] = str(round_to_tick(passive_px, tick_size))
                last_res = delta_signed_request("POST", "/v2/orders", payload)

        if not last_res or not last_res.get("success", False):
            if reduce_only and order_type == "LIMIT_MAKER":
                mkt = delta_signed_request("POST", "/v2/orders", {
                    "product_symbol": symbol, "size": sz, "side": side.lower(),
                    "order_type": "market_order", "reduce_only": True
                })
                if mkt and mkt.get("success"):
                    used_market_fallback = True
                    m_oid = (mkt.get("result") or {}).get("id")
                    if m_oid:
                        placed_order_ids.append(str(m_oid))
                    apx = float((mkt.get("result") or {}).get("average_fill_price") or ref_price)
                    filled_contracts += sz
                    weighted_px_total += (apx * sz)
            continue

        order_obj = last_res.get("result") or {}
        order_id = order_obj.get("id")
        if order_id:
            placed_order_ids.append(str(order_id))

        if order_type == "LIMIT_MAKER" and order_id:
            # Wait up to 4s for entry maker fill (2s for exits before falling back to market)
            max_waits = 1 if reduce_only else 2
            ord_res = {}
            state = ""
            unfilled = sz
            for _ in range(max_waits):
                time.sleep(2.0)
                chk = delta_signed_request("GET", f"/v2/orders/{order_id}")
                ord_res = (chk or {}).get("result") or {}
                state = str(ord_res.get("state") or "").lower()
                unfilled = int(float(ord_res.get("unfilled_size") or 0))
                if state == "closed" or unfilled == 0:
                    break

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
                    used_market_fallback = True
                    m_oid = (mkt.get("result") or {}).get("id")
                    if m_oid:
                        placed_order_ids.append(str(m_oid))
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
            actual_notional = round(filled_contracts * avg_fill_px * contract_val * get_usd_inr(), 2)
        else:
            actual_notional = round(filled_contracts * one_lot_inr, 2)
        return {
            "success": True,
            "filled_contracts": filled_contracts,
            "filled_ratio": filled_contracts / max(total_contracts, 1),
            "filled_price": avg_fill_px,
            "actual_notional_inr": actual_notional,
            "chunks_used": chunks,
            "exit_used_market": used_market_fallback,
            "order_ids": placed_order_ids,
            "raw": last_res
        }
    return {"success": False, "error": "Unfilled limit order cancelled cleanly"}
