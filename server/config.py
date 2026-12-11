"""Settings shared by all server modules: ports, limits, timeouts, file locations."""
import os

HOST, HTTP_PORT, WS_PORT, TCP_PORT = "0.0.0.0", 8000, 8765, 9000
MAX_NAME = 20
MAX_TEXT = 500
MIN_PASSWORD = 4

# A TCP client that sends no line for this many seconds is treated as gone.
# tcp_client.py sends PING every 3 s, so a live client is never cut off.
TCP_IDLE_TIMEOUT = 10

# WebSocket keep-alive: the server pings every WS_PING_INTERVAL s and drops a browser that
# hasn't answered within WS_PING_TIMEOUT s. A phone in airplane mode never closes its socket,
# so this is what makes the active-connection count drop (after about 14 to 19 s) in that case.
WS_PING_INTERVAL = 4
WS_PING_TIMEOUT = 5

# Paths are relative to the repository root, so the server works from any folder.
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
CLIENT_DIR = os.path.join(ROOT, "client")      # served on HTTP_PORT
DB_PATH = os.path.join(ROOT, "chat.db")        # SQLite file (delete it before a demo for a clean start)
