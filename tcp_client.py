"""Terminal client for protocol 2, the custom TCP text protocol (member 3).

Usage:  python tcp_client.py <server-ip> <your-name>              log in (asks for your password)
        python tcp_client.py <server-ip> <your-name> --register   create the account first
Commands you can type:
    /all                      write to the public room (the default)
    /to Sara                  write privately to Sara
    /group 3                  write to group 3 (ids are shown in the "Groups:" line)
    /newgroup Team Ali,Sara   create a group called Team with Ali and Sara (you are added too)
    anything else             is sent to the chat you picked last
Ctrl+C quits.

What this client does, and where to find it below:
  1. Escaping:       every line goes through tcp_codec, so | and newlines inside a message are safe.
  2. Catch-up:       it remembers the highest message id it has seen (last_id) and sends it in HELLO,
                     so after a reconnect the server replays only the messages it missed.
  3. No duplicates:  it remembers every id it already printed and skips repeats.
  4. Keep-alive:     it sends PING every 3 s. If nothing arrives for 10 s, it treats the link as dead.
  5. Auto-reconnect: when the connection drops, it waits 2 s and connects again, forever.
  6. No loss:        every message gets a client_id and stays in "pending" until the server sends
                     it back. After a reconnect everything still pending is sent again; the server
                     ignores a client_id it already saved, so nothing is stored twice.
"""
import asyncio, getpass, os, random, string, sys
from server.tcp_codec import encode_line, decode_line   # shared escaping, same code the server uses

PORT = 9000            # the server's TCP port (see TCP_PORT in server.py)
PING_EVERY = 3         # seconds between two PINGs
IDLE_TIMEOUT = 10      # seconds without any line from the server before we give up on the connection
RETRY_AFTER = 2        # seconds to wait before reconnecting

# ---------- state that survives reconnects (that is why these are globals) ----------
last_id = 0            # (2) highest message id seen so far, sent in HELLO
seen = set()           # (3) every message id already printed
pending = {}           # (6) client_id -> encoded line, until the server echoes that client_id
target = ("MSG", "")   # where typed text goes: ("MSG", "") public, ("MSG", name) private, ("GMSG", id) group
group_names = {}       # group id -> group name, filled from the server's GROUPS line
via_map = {}           # user name -> "ws", "tcp" or "tcp+ws", filled from the server's VIA line
online_now = []        # names from the last ONLINE line
VIA_LABEL = {"ws": "WS", "tcp": "TCP", "tcp+ws": "TCP+WS"}
writer = None          # the current connection's writer, or None while disconnected
password = ""          # asked once at start, sent in every HELLO (also after reconnects)
first_cmd = "HELLO"    # "REGISTER" for the very first connect with --register, then "HELLO"


def new_client_id():
    """10 random letters/digits. Two messages practically never get the same one."""
    return "".join(random.choices(string.ascii_lowercase + string.digits, k=10))


def via_tag(name):
    """Return " [WS]" or " [TCP]" for someone who is online right now, and "" for anyone else."""
    proto = via_map.get(name)
    return f" [{VIA_LABEL.get(proto, proto)}]" if proto else ""


def show(parts):
    """Print one MSG|id|sender|to|group|client_id|text line in a readable way."""
    _, mid, sender, to, group, _cid, text = parts
    if group:
        where = " -> #" + group_names.get(group, group)    # group message
    elif to:
        where = " -> " + to                                 # private message
    else:
        where = ""                                          # public room
    print(f"[{mid}] {sender}{via_tag(sender)}{where}: {text}")


async def pinger(w):
    """(4) Send PING every few seconds on connection w, until this task is cancelled."""
    while True:
        await asyncio.sleep(PING_EVERY)
        w.write(encode_line(["PING"]))


async def session(host, name):
    """One connection, from connect to disconnect. main() calls it again after every drop."""
    global writer, last_id, first_cmd

    # Open the TCP connection (this is where the three-way handshake happens).
    # It raises OSError if the server is unreachable; main() catches that and retries.
    reader, w = await asyncio.open_connection(host, PORT)
    writer = w
    print(f"Connected to {host}:{PORT}")

    # (2) Join (log in, or register the first time), telling the server the last id we saw.
    #     0 on the first connect = "send me everything".
    w.write(encode_line([first_cmd, name, last_id, password]))
    joined = False

    # (6) Send again everything the server has not confirmed yet.
    for line in pending.values():
        w.write(line)

    # (4) Start pinging in the background while we read below.
    ping_task = asyncio.create_task(pinger(w))
    try:
        while True:
            # (4) Wait for the next line, but no longer than IDLE_TIMEOUT.
            # The server answers every PING with PONG, so silence means the link is dead.
            raw = await asyncio.wait_for(reader.readline(), timeout=IDLE_TIMEOUT)
            if not raw:
                print("Server closed the connection")
                break

            parts = decode_line(raw)   # (1) bytes -> fields, escapes undone

            if parts[0] == "MSG" and len(parts) == 7:
                pending.pop(parts[5], None)   # (6) our own message came back: the server has it
                mid = int(parts[1])
                if mid in seen:               # (3) already printed (e.g. replayed after a reconnect)
                    continue
                seen.add(mid)
                last_id = max(last_id, mid)
                show(parts)

            elif parts[0] == "USERS":
                joined, first_cmd = True, "HELLO"       # login accepted: reconnects just log in
                print("Users:", ", ".join(parts[1:]))

            elif parts[0] == "GROUPS":
                # GROUPS|id|name|id|name|...  -> pair them up
                group_names.clear()
                for gid, gname in zip(parts[1::2], parts[2::2]):
                    group_names[gid] = gname
                listing = ", ".join(f"{gid} ({gname})" for gid, gname in group_names.items())
                print("Groups:", listing or "none")

            elif parts[0] == "ONLINE":
                online_now[:] = parts[1:]            # printed when the VIA line that follows arrives

            elif parts[0] == "VIA":
                # VIA|name|proto|name|proto|...  -> who is on which protocol
                via_map.clear()
                for n, proto in zip(parts[1::2], parts[2::2]):
                    via_map[n] = proto
                print("Online now:", ", ".join(n + via_tag(n) for n in online_now) or "nobody")

            elif parts[0] == "ERR" and not joined:
                # refused before joining: wrong password, name taken, ... retrying won't help
                print("Login failed:", parts[1] if len(parts) > 1 else "")
                os._exit(1)      # exit now (a plain exit would wait for the keyboard thread)

            elif parts[0] == "ERR":
                print("Server error:", parts[1] if len(parts) > 1 else "")
                if len(parts) > 2 and parts[2]:
                    # (6) rejected for good (e.g. "not a member"): stop resending it
                    pending.pop(parts[2], None)

            # PONG needs no code: receiving any line already restarted the timeout above.

    finally:
        # Runs on every way out (normal close, timeout, error): stop pinging and mark us offline.
        ping_task.cancel()
        writer = None
        w.close()


def handle_command(text):
    """Commands start with /. Returns True if text was a command."""
    global target
    if text == "/all":
        target = ("MSG", "")
        print("Now writing to the public room")
    elif text.startswith("/to "):
        target = ("MSG", text[4:].strip())
        print("Now writing privately to", target[1])
    elif text.startswith("/group "):
        if not text[7:].strip().isdigit():
            print("Group ids are numbers, see the Groups: line")
            return True
        target = ("GMSG", text[7:].strip())
        print("Now writing to group", target[1])
    elif text.startswith("/newgroup "):
        # "/newgroup Team Ali,Sara" -> GROUP|Team|Ali|Sara
        rest = text[10:].strip().split(" ", 1)
        members = [m.strip() for m in rest[1].split(",")] if len(rest) > 1 else []
        if writer:
            writer.write(encode_line(["GROUP", rest[0], *[m for m in members if m]]))
        else:
            print("(offline, try again after reconnecting)")
    else:
        return False
    return True


async def keyboard():
    """Read what the user types and send it (or keep it pending while offline)."""
    loop = asyncio.get_running_loop()
    while True:
        # input() would block the whole program, so the reading runs in a separate thread
        # and the receive loop keeps printing incoming messages meanwhile.
        line = await loop.run_in_executor(None, sys.stdin.readline)
        if line == "":                 # keyboard input closed (Ctrl+Z on Windows): stop reading
            return
        text = line.rstrip("\r\n")     # drop the Enter key, keep everything else exactly as typed
        if not text.strip() or handle_command(text):
            continue
        # MSG|client_id|to|text (to empty = public room) or GMSG|client_id|group_id|text
        cid = new_client_id()
        encoded = encode_line([target[0], cid, target[1], text])
        pending[cid] = encoded         # (6) kept until the server echoes this client_id
        if writer:
            writer.write(encoded)
        else:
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
    args = [a for a in sys.argv[1:] if a != "--register"]
    if len(args) != 2:
        print("Usage: python tcp_client.py <server-ip> <your-name> [--register]")
        sys.exit(1)
    if "--register" in sys.argv:
        first_cmd = "REGISTER"
    password = getpass.getpass("Password: ")
    try:
        asyncio.run(main(args[0], args[1]))
    except KeyboardInterrupt:          # Ctrl+C: quit without a long error message
        print("Bye")
