"""Settings shared by all modules: ports, limits, timeouts."""

HOST, HTTP_PORT, WS_PORT, TCP_PORT = "0.0.0.0", 8000, 8765, 9000
MAX_NAME = 20      
MAX_TEXT = 500
# A TCP client that sends no line for this many seconds is treated as gone.
# tcp_client.py sends PING every 3 s, so a live client is never cut off.
TCP_IDLE_TIMEOUT = 10
