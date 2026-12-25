"""Prepare public, synthetic parser inputs without overwriting found cases."""
from pathlib import Path


def seed(target, name, data):
    directory = Path(__file__).parent / "corpus" / target
    directory.mkdir(parents=True, exist_ok=True)
    path = directory / name
    if not path.exists():
        path.write_bytes(data)


seed("websocket_frame", "masked", bytes.fromhex("8282010203046060"))
seed("websocket_frame", "fragmented", bytes.fromhex("0101c389008001a9"))
seed("websocket_frame", "close", bytes.fromhex("880203e8"))
seed("websocket_frame", "extended", bytes.fromhex("827f0000000000010000"))
seed("smux", "v1", bytes.fromhex("010000000100000001020300010000006162630101000001000000"))
seed("smux", "v2", bytes.fromhex("020408000300000001000000001000000203000000000000"))
seed("smux", "short", bytes.fromhex("0202ffff03000000"))
seed("smux", "target", b"\x00\x04" + b"9000")

request = (
    b"GET /tunnel/x HTTP/1.1\r\nHost: test.local\r\nAuthorization: Bearer token\r\n"
    b"Connection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Version: 13\r\n"
    b"Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Protocol: binary\r\n"
    b"X-Backpack-Mux-Versions: 2,1\r\nX-Backpack-Mux-Reset: 1\r\n"
    b"X-Backpack-Mux-Stripe: 1\r\n\r\n"
)
seed("http_upgrade", "request", request)
seed("http_upgrade", "duplicate", request.replace(b"Host:", b"Host: test.local\r\nHost:"))
seed("http_upgrade", "control", request.replace(b"/tunnel/x", b"/channel"))
seed("http_upgrade", "response", (
    b"HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n"
    b"Sec-WebSocket-Accept: s3pPLMBiTxaQ9kYGzzhZRbK+xOo=\r\n"
    b"Sec-WebSocket-Protocol: binary\r\n\r\n"
))
