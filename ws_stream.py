import os
import time
import ssl
import socket
import base64
import struct
import json
from config_db import LIVE_TRADING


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
