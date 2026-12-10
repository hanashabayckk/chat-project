"""Real-time chat server (CSEN 503).
Three listeners sharing one set of users, chats and SQLite history:
  - WebSocket + JSON   (port 8765)  -> protocol 1, used by the phone web page
  - Raw TCP + text     (port 9000)  -> protocol 2, custom "MSG|..." lines
  - HTTP               (port 8000)  -> serves the web page and /stats metrics
"""
import asyncio, json, threading, functools
from http.server import ThreadingHTTPServer, SimpleHTTPRequestHandler
from websockets.asyncio.server import serve
import metrics
from tcp_codec import encode_line, decode_line   # escaping for protocol 2, see tcp_codec.py
from storage import history_for, members_of, register_user, create_group
from hub import clients, handle_message, push_users, push_groups
from config import HOST, HTTP_PORT, WS_PORT, TCP_PORT, MAX_NAME, MAX_TEXT, TCP_IDLE_TIMEOUT
from ws_protocol import ws_handler


class TCPClient:
    """One connected TCP client. broadcast(), push_users() and push_groups() call the
    same three methods on every client (send_msg, send_users, send_groups), so a TCP
    client and a WebSocket client look the same to the rest of the server."""
 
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
 
    async def send(self, mid, sender, text, ts):
        # Old signature (public message), kept so any older caller still works.
        await self.send_msg(dict(id=mid, sender=sender, to="", group=None,
                                 client_id=None, text=text, ts=ts))
 
    async def send_users(self, names):
        # USERS|Ali|Sara|Khaled  (everyone who ever joined)
        await self.write_line(["USERS", *names])
 
    async def send_groups(self, groups):
        # GROUPS|3|Team|5|Friends  (id, name pairs, only the groups this user is in)
        flat = []
        for g in groups:
            flat += [g["id"], g["name"]]
        await self.write_line(["GROUPS", *flat])
 
# ---------- protocol 2: custom TCP text lines ----------
# Format (every field escaped with tcp_codec, every message one line ending in \n):
#   client -> server:  HELLO|name|last_id                  join, get every allowed message after last_id
#                      MSG|text                            message to the public room
#                      MSG|client_id|to|text               private message to one user
#                      GMSG|client_id|group_id|text        message to a group
#                      GROUP|name|member|member|...        create a group (you are added automatically)
#                      PING                                "I'm still here", sent every 3 s
#   server -> client:  MSG|id|sender|to|group|client_id|text   a chat message
#                      USERS|name|name|...                 everyone who ever joined
#                      GROUPS|id|name|id|name|...          the groups you are in
#                      ERR|reason                          your line was rejected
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
 
            elif cmd == "HELLO" and len(parts) == 3:
                name = parts[1].strip()
                if not name or len(name) > MAX_NAME:
                    # error for this client only, then close this client only
                    await client.write_line(["ERR", "invalid name"])
                    break
                client.name = name        # broadcast() checks this for private and group messages
 
                # Add the client to the broadcast list BEFORE replaying history, so a message
                # sent by someone else during the replay is not missed. tcp_client.py skips repeated ids.
                clients.add(client)
 
                # Remember this user, so web users can pick them in their chat list.
                register_user(name)
 
                # Catch-up: only the messages this user may see (public, their private ones,
                # their groups). The old history_after() sent everyone's private messages too.
                # int() raises ValueError on a bad number; the except below then closes only this client.
                for row in history_for(name, int(parts[2])):
                    await client.send_msg(row)
 
                # Send the user and group lists to everyone, this client included.
                await push_users()
                await push_groups()
 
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
                    await client.write_line(["ERR", "message too long", cid or ""])
                elif group is not None and name not in members_of(group):
                    await client.write_line(["ERR", "not a member", cid or ""])
                else:
                    # handle_message saves it, skips duplicates (same client_id) and
                    # sends it only to the people who should get it.
                    await handle_message(name, text, cid, to, group)
 
            elif cmd == "GROUP" and name and len(parts) >= 2 and parts[1].strip():
                # GROUP|name|member|member|...: same rules as create_group from the web page
                create_group(name, parts[1].strip()[:MAX_NAME], parts[2:])
                await push_groups()
 
            else:
                # Unknown command, wrong number of fields, or a command before HELLO.
                await client.write_line(["ERR", "bad command"])
 
    except asyncio.TimeoutError:
        print(f"tcp client {name} silent for {TCP_IDLE_TIMEOUT} s, closing it")
    except Exception as e:
        print("tcp client error:", e)
    finally:
 
        # remove from broadcast list, lower the active count
        clients.discard(client); metrics.stats["active"] -= 1
 
        metrics.stats["tcp_clients"] -= 1
 
        # close the socket
        writer.close()
 
 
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
    http = ThreadingHTTPServer((HOST, HTTP_PORT), functools.partial(Handler, directory="client"))
    threading.Thread(target=http.serve_forever, daemon=True).start()
    tcp = await asyncio.start_server(tcp_handler, HOST, TCP_PORT)
    async with serve(ws_handler, HOST, WS_PORT):
        print(f"Web page: http://<laptop-ip>:{HTTP_PORT}   stats: /stats")
        print(f"WebSocket: {WS_PORT}   raw TCP: {TCP_PORT}")
        async with tcp:
            await asyncio.Future()

if __name__ == "__main__":
    asyncio.run(main())
