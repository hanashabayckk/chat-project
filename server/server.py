"""Real-time chat server (CSEN 503).
Three listeners; public room, private chats and groups; SQLite history:
  - WebSocket + JSON   (port 8765)  -> protocol 1, used by the phone web page (ws_protocol.py)
  - Raw TCP + text     (port 9000)  -> protocol 2, custom "MSG|..." lines (below)
  - HTTP               (port 8000)  -> serves the web page, /stats (JSON) and /stats.html (live page)
"""
import asyncio, json, threading, functools
from http.server import ThreadingHTTPServer, SimpleHTTPRequestHandler
from websockets.asyncio.server import serve
import metrics
from tcp_codec import encode_line, decode_line   # escaping for protocol 2, see tcp_codec.py
from storage import history_for, login, create_group, can_manage, add_members, remove_member, user_exists, members_of
from hub import clients, handle_message, push_users, push_groups, push_presence, push_pins, leave
from config import (HOST, HTTP_PORT, WS_PORT, TCP_PORT, MAX_NAME, MAX_TEXT, MIN_PASSWORD, TCP_IDLE_TIMEOUT,
                    WS_PING_INTERVAL, WS_PING_TIMEOUT, WS_CLOSE_TIMEOUT, WS_MAX_FRAME, CLIENT_DIR)
from ws_protocol import ws_handler


class TCPClient:
    """One connected TCP client. hub.py calls the same four methods on every client
    (send_msg, send_users, send_groups, send_presence), so a TCP client and a
    WebSocket client look the same to the rest of the server."""
 
    proto = "tcp"                 # other users see this as "via"

    def __init__(self, writer):
        self.w = writer
        self.name = None          # set in HELLO; broadcast() uses it to decide who gets a private message
 
    async def write_line(self, fields):
        # encode_line escapes | and newlines inside every field, so each message is ONE line.
        data = encode_line(fields)
        metrics.stats["bytes_out"] += len(data)
        self.w.write(data)
        await self.w.drain()
 
    async def send_msg(self, msg):
        # MSG|id|sender|to|group|client_id|text
        # to is empty for group and public messages, group is empty for private and public ones.
        group = "" if msg.get("group") is None else msg["group"]
        await self.write_line(["MSG", msg["id"], msg["sender"], msg.get("to") or "",
                               group, msg.get("client_id") or "", msg["text"]])
 
    async def send_users(self, names, avatars=None):
        # USERS|Ali|Sara|Khaled  (everyone who ever joined; avatars are only drawn by the web page)
        await self.write_line(["USERS", *names])
 
    async def send_groups(self, groups):
        # GROUPS|3|Team|5|Friends  (id, name pairs, only the groups this user is in)
        flat = []
        for g in groups:
            flat += [g["id"], g["name"]]
        await self.write_line(["GROUPS", *flat])

    async def send_presence(self, names, via):
        # ONLINE|Ali|Sara  (who is connected right now, sent on every join and leave)
        await self.write_line(["ONLINE", *names])
        # VIA|Ali|ws|Sara|tcp  (the same people with their protocol: ws, tcp, or tcp+ws for both)
        pairs = []
        for n in names:
            pairs += [n, via.get(n, "")]
        await self.write_line(["VIA", *pairs])
 
    # Statuses, avatars and pinned chats are web-page features: the terminal client has nothing
    # to show them in, so these send nothing (protocol 2 is unchanged).
    async def send_status(self, status): pass
    async def send_status_deleted(self, status_id): pass
    async def send_pins(self, keys): pass

# ---------- protocol 2: custom TCP text lines ----------
# Format (every field escaped with tcp_codec, every message one line ending in \n):
#   client -> server:  HELLO|name|last_id|password         log in, get every allowed message after last_id
#                      REGISTER|name|last_id|password      create an account, then the same as HELLO
#                      (HELLO|name|last_id without a password works only for accounts that have none,
#                       e.g. the test scripts' users)
#                      MSG|text                            message to the public room
#                      MSG|client_id|to|text               private message to one user
#                      GMSG|client_id|group_id|text        message to a group
#                      GROUP|name|member|member|...        create a group (you are added automatically)
#                      GADD|group_id|member|member|...     add people to a group (admin only)
#                      GKICK|group_id|member               remove someone from a group (admin only; your own name = leave)
#                      PING                                "I'm still here", sent every 3 s
#   server -> client:  MSG|id|sender|to|group|client_id|text   a chat message
#                      USERS|name|name|...                 everyone who ever joined
#                      GROUPS|id|name|id|name|...          the groups you are in
#                      ONLINE|name|name|...                who is connected right now
#                      VIA|name|proto|name|proto|...       the same people and their protocol (ws, tcp or tcp+ws)
#                      ERR|reason|client_id                your line was rejected (client_id: which message)
#                      PONG                                answer to PING
# This function runs once for each TCP client that connects.
# reader is how the server receives bytes from that client, writer is how it sends bytes back.
async def tcp_handler(reader, writer):
 
    # Wrap the connection in a TCPClient object so broadcast() can send to it. name stays None until HELLO.
    client, name = TCPClient(writer), None
 
    # active = clients connected right now, total_connections = clients that ever connected
    metrics.stats["active"] += 1; metrics.stats["total_connections"] += 1
    metrics.stats["tcp_clients"] += 1
 
    try:
        while True:
            # Wait for the next line, but at most TCP_IDLE_TIMEOUT seconds.
            # A phone in airplane mode never closes its socket, it just goes silent.
            # Without this timeout the server would wait forever and keep counting it as active.
            line = await asyncio.wait_for(reader.readline(), TCP_IDLE_TIMEOUT)
 
            # An empty result means the client closed the connection normally.
            if not line:
                break
 
            # Add the size of the received line to the bytes-received counter
            metrics.stats["bytes_in"] += len(line)
 
            # Bytes -> list of fields, with \p and \n turned back into | and newline.
            parts = decode_line(line)
            cmd = parts[0]
 
            if cmd == "PING":
                # Answer so the client knows the link still works.
                await client.write_line(["PONG"])
 
            elif cmd in ("HELLO", "REGISTER") and len(parts) in (3, 4) and not name:
                wanted = parts[1].strip()
                password = parts[3] if len(parts) == 4 else None
                if not wanted or len(wanted) > MAX_NAME or "|" in wanted:   # same rule as WebSocket
                    reason = "invalid name"
                elif cmd == "REGISTER" and (password is None or len(password) < MIN_PASSWORD):
                    reason = f"password needs at least {MIN_PASSWORD} characters"
                else:
                    # login() checks the PBKDF2 hash (or creates the account for REGISTER)
                    reason = login(wanted, password, create=(cmd == "REGISTER"))
                if reason:
                    # error for this client only, then close this client only
                    await client.write_line(["ERR", reason])
                    break
                name = client.name = wanted   # broadcast() checks this for private and group messages
 
                # Add the client to the broadcast list BEFORE replaying history, so a message
                # sent by someone else during the replay is not missed. tcp_client.py skips repeated ids.
                clients.add(client)
 
                # Catch-up: only the messages this user may see (public, their private ones,
                # their groups). The old history_after() sent everyone's private messages too.
                # int() raises ValueError on a bad number; the except below then closes only this client.
                for row in history_for(name, int(parts[2])):
                    await client.send_msg(row)
 
                # Send the user and group lists to everyone, this client included.
                await push_users()
                await push_groups()
                await push_presence()
 
            elif cmd in ("MSG", "GMSG") and name:
                if cmd == "MSG" and len(parts) == 2:
                    # MSG|text: public room, exactly as before
                    cid, to, group, text = None, None, None, parts[1]
                elif cmd == "MSG" and len(parts) == 4:
                    # MSG|client_id|to|text: private message
                    cid, to, group, text = parts[1], parts[2], None, parts[3]
                elif cmd == "GMSG" and len(parts) == 4 and parts[2].isdigit():
                    # GMSG|client_id|group_id|text: group message (group ids are numbers)
                    cid, to, group, text = parts[1], None, int(parts[2]), parts[3]
                else:
                    await client.write_line(["ERR", "bad command"])
                    continue
 
                if len(text) > MAX_TEXT:
                    reason = "message too long"
                else:
                    # handle_message saves it, skips duplicates (same client_id) and sends it
                    # only to the people who should get it. It returns a reason if it refused,
                    # e.g. "not a member" for a group the sender isn't in.
                    reason = await handle_message(name, text, cid, to, group)
                if reason:
                    # client_id tells tcp_client.py which pending message to stop resending.
                    await client.write_line(["ERR", reason, cid or ""])
 
            elif cmd == "GROUP" and name and len(parts) >= 2 and parts[1].strip():
                # GROUP|name|member|member|...: same rules as create_group from the web page
                if len(parts[1].strip()) > MAX_NAME:
                    await client.write_line(["ERR", "invalid group name"])
                else:
                    create_group(name, parts[1].strip(), [m for m in parts[2:] if m.strip()])
                    await push_groups()
 
            elif cmd in ("GADD", "GKICK") and name and len(parts) >= 3 and parts[1].isdigit():
                gid, who = int(parts[1]), [m.strip() for m in parts[2:] if m.strip()]
                if cmd == "GKICK" and who == [name] and name in members_of(gid):
                    remove_member(gid, name)                   # anyone may leave a group
                elif not can_manage(name, gid):
                    await client.write_line(["ERR", "only the group admin can do that"]); continue
                elif cmd == "GADD":
                    add_members(gid, [m for m in who if user_exists(m)])
                else:
                    for m in who:
                        remove_member(gid, m)
                await push_groups()
                if cmd == "GKICK":
                    for m in who:
                        await push_pins(m)

            else:
                # Unknown command, wrong number of fields, or a command before HELLO.
                await client.write_line(["ERR", "bad command"])
 
    except asyncio.TimeoutError:
        print(f"tcp client {name} silent for {TCP_IDLE_TIMEOUT} s, closing it")
    except Exception as e:
        print("tcp client error:", e)
    finally:
 
        # lower the counters, close the socket, then remove the client from the
        # broadcast list and tell everyone else it went offline
        metrics.stats["active"] -= 1
        metrics.stats["tcp_clients"] -= 1
        writer.close()
        await leave(client)
 
 
# ---------- HTTP: static page + /stats ----------
class Handler(SimpleHTTPRequestHandler):
    def do_GET(self):
        if self.path == "/stats":
            body = json.dumps(metrics.snapshot(), indent=2).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.end_headers(); self.wfile.write(body)
        else:
            super().do_GET()
    def log_message(self, *a): pass

async def main():
    http = ThreadingHTTPServer((HOST, HTTP_PORT), functools.partial(Handler, directory=CLIENT_DIR))
    threading.Thread(target=http.serve_forever, daemon=True).start()
    tcp = await asyncio.start_server(tcp_handler, HOST, TCP_PORT)
    async with serve(ws_handler, HOST, WS_PORT, max_size=WS_MAX_FRAME,
                     ping_interval=WS_PING_INTERVAL, ping_timeout=WS_PING_TIMEOUT,
                     close_timeout=WS_CLOSE_TIMEOUT):
        print(f"Web page: http://<laptop-ip>:{HTTP_PORT}   live stats: /stats.html")
        print(f"WebSocket: {WS_PORT}   raw TCP: {TCP_PORT}")
        async with tcp:
            await asyncio.Future()

if __name__ == "__main__":
    asyncio.run(main())
