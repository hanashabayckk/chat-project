"""Settings shared by all server modules: ports, limits, timeouts, file locations."""
import os

HOST, HTTP_PORT, WS_PORT, TCP_PORT = "0.0.0.0", 8000, 8765, 9000
MAX_NAME = 20
MAX_TEXT = 500
MIN_PASSWORD = 4

# Status photos travel inside one WebSocket frame as a data: URL. The page shrinks a photo to at most
# 1080 px (usually 100-400 KB), so 2 MB is plenty; the frame limit is a little higher for the JSON around it.
MAX_STATUS_IMAGE = 2_000_000
WS_MAX_FRAME = 3_000_000

# A TCP client that sends no line for this many seconds is treated as gone.
# tcp_client.py sends PING every 3 s, so a live client is never cut off.
TCP_IDLE_TIMEOUT = 10

# WebSocket keep-alive: the server pings every WS_PING_INTERVAL s and drops a browser that
# hasn't answered within WS_PING_TIMEOUT s, then waits at most WS_CLOSE_TIMEOUT s for the closing
# handshake. A phone in airplane mode never closes its socket, so the active-connection count
# drops only after all three: at most 3 + 4 + 1 = 8 s (measured 8.0 s with a silent client).
WS_PING_INTERVAL = 3
WS_PING_TIMEOUT = 4
WS_CLOSE_TIMEOUT = 1

# Paths are relative to the repository root, so the server works from any folder.
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
CLIENT_DIR = os.path.join(ROOT, "client")      # served on HTTP_PORT
DB_PATH = os.path.join(ROOT, "chat.db")        # SQLite file (delete it before a demo for a clean start)
