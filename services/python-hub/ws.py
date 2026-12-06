"""WebSocket tối giản (RFC 6455) chỉ dùng thư viện chuẩn: dùng cho Gateway (server) và CLI (client)."""
import base64
import hashlib
import os
import struct

GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"
OP_CONT, OP_TEXT, OP_BIN, OP_CLOSE, OP_PING, OP_PONG = 0x0, 0x1, 0x2, 0x8, 0x9, 0xA
MAX_PAYLOAD = 1 << 20


def accept_key(client_key: str) -> str:
    return base64.b64encode(hashlib.sha1((client_key + GUID).encode()).digest()).decode()


def new_client_key() -> str:
    return base64.b64encode(os.urandom(16)).decode()


def encode_frame(opcode: int, payload: bytes = b"", mask: bool = False) -> bytes:
    head = bytes([0x80 | opcode])
    n = len(payload)
    mbit = 0x80 if mask else 0
    if n < 126:
        head += bytes([mbit | n])
    elif n < 65536:
        head += bytes([mbit | 126]) + struct.pack(">H", n)
    else:
        head += bytes([mbit | 127]) + struct.pack(">Q", n)
    if mask:
        key = os.urandom(4)
        payload = bytes(b ^ key[i % 4] for i, b in enumerate(payload))
        return head + key + payload
    return head + payload


def _unmask(payload: bytes, key: bytes) -> bytes:
    return bytes(b ^ key[i % 4] for i, b in enumerate(payload))


async def read_frame_async(reader):
    """Trả về (opcode, payload) của 1 message (ghép các fragment)."""
    msg, msg_op = b"", None
    while True:
        b1, b2 = await reader.readexactly(2)
        fin, op = b1 & 0x80, b1 & 0x0F
        masked, n = b2 & 0x80, b2 & 0x7F
        if n == 126:
            n = struct.unpack(">H", await reader.readexactly(2))[0]
        elif n == 127:
            n = struct.unpack(">Q", await reader.readexactly(8))[0]
        if n > MAX_PAYLOAD:
            raise ValueError("ws frame too large")
        key = await reader.readexactly(4) if masked else None
        data = await reader.readexactly(n) if n else b""
        if key:
            data = _unmask(data, key)
        if op >= 0x8:                      # control frame: trả ngay
            return op, data
        if op != OP_CONT:
            msg_op = op
        msg += data
        if fin:
            return msg_op, msg


def read_frame_sync(sock):
    def rx(n):
        buf = b""
        while len(buf) < n:
            chunk = sock.recv(n - len(buf))
            if not chunk:
                raise ConnectionError("closed")
            buf += chunk
        return buf

    msg, msg_op = b"", None
    while True:
        b1, b2 = rx(2)
        fin, op = b1 & 0x80, b1 & 0x0F
        masked, n = b2 & 0x80, b2 & 0x7F
        if n == 126:
            n = struct.unpack(">H", rx(2))[0]
        elif n == 127:
            n = struct.unpack(">Q", rx(8))[0]
        if n > MAX_PAYLOAD:
            raise ValueError("ws frame too large")
        key = rx(4) if masked else None
        data = rx(n) if n else b""
        if key:
            data = _unmask(data, key)
        if op >= 0x8:
            return op, data
        if op != OP_CONT:
            msg_op = op
        msg += data
        if fin:
            return msg_op, msg
