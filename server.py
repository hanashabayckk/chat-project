"""Real-time chat server (CSEN 503).
Three listeners, one shared chat room (group chat) + SQLite history:
  - WebSocket + JSON   (port 8765)  -> protocol 1, used by the phone web page
  - Raw TCP + text     (port 9000)  -> protocol 2, custom "MSG|..." lines
  - HTTP               (port 8000)  -> serves the web page and /stats metrics
"""
import asyncio, json, sqlite3, threading, time, functools
from http.server import ThreadingHTTPServer, SimpleHTTPRequestHandler
from websockets.asyncio.server import serve
import metrics
from tcp_codec import encode_line, decode_line   # escaping for protocol 2, see tcp_codec.py

HOST, HTTP_PORT, WS_PORT, TCP_PORT = "0.0.0.0", 8000, 8765, 9000
MAX_NAME = 20      
MAX_TEXT = 500
# A TCP client that sends no line for this many seconds is treated as gone.
# tcp_client.py sends PING every 3 s, so a live client is never cut off.
TCP_IDLE_TIMEOUT = 10
# ---------- storage: every message gets a unique increasing id ----------
db = sqlite3.connect("chat.db", check_same_thread=False)
db.execute("CREATE TABLE IF NOT EXISTS messages("
           "id INTEGER PRIMARY KEY AUTOINCREMENT, sender TEXT, text TEXT, ts REAL)")

def save(sender, text):
    cur = db.execute("INSERT INTO messages(sender,text,ts) VALUES(?,?,?)",
                     (sender, text, time.time()))
    db.commit()
    return cur.lastrowid, time.time()

def history_after(last_id):
    return db.execute("SELECT id,sender,text,ts FROM messages WHERE id>? ORDER BY id",
                      (last_id,)).fetchall()

# ---------- connected clients: each has an async send(id,sender,text,ts) ----------
clients = set()
seen_ids = set()   # (name, client_id) pairs already processed, used to ignore duplicates
async def broadcast(mid, sender, text, ts):
    for c in list(clients):
        try:
            await c.send(mid, sender, text, ts)
        except Exception:      # one broken client must not affect the others
            clients.discard(c)

async def handle_message(name, text, client_id=None):
    text = text.strip()
    if not text:
        return
    if client_id:
        key = (name, client_id)
        if key in seen_ids:
            return
        seen_ids.add(key)
    mid, ts = save(name, text)
    metrics.record_message()
    await broadcast(mid, name, text, ts)

class WSClient:
    def __init__(self, ws): self.ws = ws
    async def send(self, mid, sender, text, ts):
        data = json.dumps({"type": "msg", "id": mid, "sender": sender, "text": text, "ts": ts})
        metrics.stats["bytes_out"] += len(data)
        await self.ws.send(data)

class TCPClient:
    def __init__(self, writer): self.w = writer
    async def send(self, mid, sender, text, ts):
        # encode_line escapes | and newlines inside the sender name and the text,
        # so a multi-line message from the web page still travels as ONE line.
        data = encode_line(["MSG", mid, sender, text])
        metrics.stats["bytes_out"] += len(data)
        self.w.write(data)
        await self.w.drain()

# ---------- protocol 1: WebSocket + JSON ----------
# client -> {"type":"hello","name":"Ali","last_id":0} then {"type":"msg","text":"hi"}
async def ws_handler(ws):
    client, name = WSClient(ws), None
    metrics.stats["active"] += 1; metrics.stats["total_connections"] += 1
    metrics.stats["ws_clients"] += 1
    try:
        async for raw in ws:
            metrics.stats["bytes_in"] += len(raw)
            m = json.loads(raw)
            if m["type"] == "hello":
                name = m["name"]
                for row in history_after(int(m.get("last_id", 0))):   # catch-up on reconnect
                    await client.send(*row)
                clients.add(client)
            elif m["type"] == "msg" and name:
                await handle_message(name, m["text"], m.get("client_id"))
    except Exception as e:
        print("ws client error:", e)
    finally:
        clients.discard(client); metrics.stats["active"] -= 1
        metrics.stats["ws_clients"] -= 1

# ---------- protocol 2: custom TCP text lines ----------
# Format (every field escaped with tcp_codec, every message one line ending in \n):
#   client -> server:  HELLO|name|last_id    join and ask for every message after last_id
#                      MSG|text              send a chat message
#                      PING                  "I'm still here", sent every 3 s
#   server -> client:  MSG|id|sender|text    a chat message
#                      ERR|reason            something was wrong with the client's line
#                      PONG                  answer to PING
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

            if parts[0] == "PING":
                # Answer so the client knows the link still works. Receiving the PING
                # already restarted our own timeout above.
                writer.write(encode_line(["PONG"]))
                await writer.drain()

            elif parts[0] == "HELLO" and len(parts) == 3:
                name = parts[1].strip()
                if not name or len(name) > MAX_NAME:
                    # queue the error line for this client only, wait until it is sent, then close this client only
                    writer.write(encode_line(["ERR", "invalid name"]))
                    await writer.drain()
                    break

                # Add the client to the broadcast list BEFORE replaying history.
                # If we replayed first, a message sent by someone else during the replay
                # would reach everyone except this client and would not be in the replay either.
                # Messages may now arrive slightly out of order, but tcp_client.py skips ids it already showed.
                clients.add(client)

                # Catch-up: send every saved message with an id higher than the client's last_id.
                # int() raises ValueError on a bad number; the except below then closes only this client.
                for row in history_after(int(parts[2])):
                    await client.send(*row)

            elif parts[0] == "MSG" and name and len(parts) == 2:
                # Exactly 2 fields: "MSG" and the text. A | inside the text arrives as \p, so it
                # cannot create extra fields any more, and the old "|".join(...) rebuild is not needed.
                text = parts[1]

                if len(text) > MAX_TEXT:
                    # error line queued for this client only, then wait until it is sent
                    writer.write(encode_line(["ERR", "message too long"]))
                    await writer.drain()
                else:
                    # save the message and broadcast it to everyone
                    await handle_message(name, text)

            else:
                # Unknown command, wrong number of fields, or MSG before HELLO.
                writer.write(encode_line(["ERR", "bad command"]))
                await writer.drain()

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
