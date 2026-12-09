"""Terminal client for protocol 2, the custom TCP text protocol (member 3).

Usage:  python tcp_client.py <server-ip> <your-name>
        Type a line and press Enter to send it to the chat. Ctrl+C quits.

What this client does, and where to find it below:
  1. Escaping:       every line goes through tcp_codec, so | and newlines inside a message are safe.
  2. Catch-up:       it remembers the highest message id it has seen (last_id) and sends it in HELLO,
                     so after a reconnect the server replays only the messages it missed.
  3. No duplicates:  it remembers every id it already printed and skips repeats.
  4. Keep-alive:     it sends PING every 3 s. If nothing arrives for 10 s, it treats the link as dead.
  5. Auto-reconnect: when the connection drops, it waits 2 s and connects again, forever.
  6. Offline outbox: lines typed while disconnected are kept and sent right after the reconnect.
"""
import asyncio, sys
from tcp_codec import encode_line, decode_line   # shared escaping, same code as the server uses

PORT = 9000            # the server's TCP port (see TCP_PORT in server.py)
PING_EVERY = 3         # seconds between two PINGs
IDLE_TIMEOUT = 10      # seconds without any line from the server before we give up on the connection
RETRY_AFTER = 2        # seconds to wait before reconnecting

# ---------- state that survives reconnects (that is why these are globals) ----------
last_id = 0            # (2) highest message id seen so far, sent in HELLO
seen = set()           # (3) every message id already printed
outbox = []            # (6) texts typed while offline, oldest first
writer = None          # the current connection's writer, or None while disconnected


async def pinger(w):
    """(4) Send PING every few seconds on connection w, until this task is cancelled."""
    while True:
        await asyncio.sleep(PING_EVERY)
        w.write(encode_line(["PING"]))


async def session(host, name):
    """One connection, from connect to disconnect. main() calls it again after every drop."""
    global writer, last_id

    # Open the TCP connection (this is where the three-way handshake happens).
    # It raises OSError if the server is unreachable; main() catches that and retries.
    reader, w = await asyncio.open_connection(host, PORT)
    writer = w
    print(f"Connected to {host}:{PORT}")

    # (2) Join, telling the server the last id we saw. 0 on the first connect = "send me everything".
    w.write(encode_line(["HELLO", name, last_id]))

    # (6) Send whatever was typed while we were offline, in the order it was typed.
    while outbox:
        w.write(encode_line(["MSG", outbox.pop(0)]))

    # (4) Start pinging in the background while we read below.
    ping_task = asyncio.create_task(pinger(w))
    try:
        while True:
            # (4) Wait for the next line, but no longer than IDLE_TIMEOUT.
            # The server answers every PING with PONG, so silence means the link is dead.
            # wait_for then raises TimeoutError, which ends this session.
            raw = await asyncio.wait_for(reader.readline(), timeout=IDLE_TIMEOUT)
            if not raw:
                print("Server closed the connection")
                break

            parts = decode_line(raw)   # (1) bytes -> fields, escapes undone

            if parts[0] == "MSG" and len(parts) == 4:
                # MSG|id|sender|text
                mid = int(parts[1])
                if mid in seen:        # (3) already printed (e.g. replayed after a reconnect)
                    continue
                seen.add(mid)
                last_id = max(last_id, mid)
                print(f"[{mid}] {parts[2]}: {parts[3]}")

            elif parts[0] == "ERR":
                print("Server error:", parts[1] if len(parts) > 1 else "")

            # PONG needs no code: receiving any line already restarted the timeout above.

    finally:
        # Runs on every way out (normal close, timeout, error): stop pinging and mark us offline.
        ping_task.cancel()
        writer = None
        w.close()


async def keyboard():
    """Read what the user types and send it, or keep it in the outbox while offline."""
    loop = asyncio.get_running_loop()
    while True:
        # input() would block the whole program, so the reading runs in a separate thread
        # and the receive loop keeps printing incoming messages meanwhile.
        line = await loop.run_in_executor(None, sys.stdin.readline)
        if line == "":                 # keyboard input closed (Ctrl+Z on Windows): stop reading
            return
        text = line.rstrip("\r\n")     # drop the Enter key, keep everything else exactly as typed
        if not text.strip():           # ignore empty lines
            continue
        if writer:
            writer.write(encode_line(["MSG", text]))
        else:
            outbox.append(text)        # (6) sent by session() after the next connect
            print("(offline, will send after reconnecting)")


async def main(host, name):
    asyncio.create_task(keyboard())    # typing works the whole time, connected or not
    while True:                        # (5) reconnect forever
        try:
            await session(host, name)
        except (OSError, asyncio.TimeoutError):
            # OSError: server not reachable or connection reset. TimeoutError: link went silent.
            pass
        print(f"Disconnected, retrying in {RETRY_AFTER} s...")
        await asyncio.sleep(RETRY_AFTER)


if __name__ == "__main__":
    if len(sys.argv) != 3:
        print("Usage: python tcp_client.py <server-ip> <your-name>")
        sys.exit(1)
    try:
        asyncio.run(main(sys.argv[1], sys.argv[2]))
    except KeyboardInterrupt:          # Ctrl+C: quit without a long error message
        print("Bye")