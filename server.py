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
db.executescript("""
CREATE TABLE IF NOT EXISTS messages(
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    client_id TEXT, sender TEXT, recipient TEXT, grp INTEGER, text TEXT, ts REAL,
    UNIQUE(sender, client_id));
CREATE TABLE IF NOT EXISTS users(name TEXT PRIMARY KEY);
CREATE TABLE IF NOT EXISTS groups(id INTEGER PRIMARY KEY AUTOINCREMENT, name TEXT);
CREATE TABLE IF NOT EXISTS group_members(group_id INTEGER, name TEXT, PRIMARY KEY(group_id, name));
""")
db.execute("INSERT OR IGNORE INTO users(name) SELECT DISTINCT sender FROM messages")
db.commit()
def save(sender, text, client_id=None, to=None, group=None):
    """Store a message. Returns (id, ts), or None if this (sender, client_id) was already stored."""
    ts = time.time()
    try:
        cur = db.execute(
            "INSERT INTO messages(client_id,sender,recipient,grp,text,ts) VALUES(?,?,?,?,?,?)",
            (client_id or None, sender, to or "", group, text, ts))
        db.commit()
    except sqlite3.IntegrityError:      # same sender + client_id: a duplicate
        return None
    return cur.lastrowid, ts

def history_after(last_id):
    return db.execute("SELECT id,sender,text,ts FROM messages WHERE id>? ORDER BY id",
                      (last_id,)).fetchall()
def history_for(name, last_id):
    """Messages after last_id that this user is allowed to see."""
    rows = db.execute(
        "SELECT id,sender,recipient,grp,client_id,text,ts FROM messages "
        "WHERE id>? AND ((recipient='' AND grp IS NULL) OR sender=? OR recipient=? "
        "OR grp IN (SELECT group_id FROM group_members WHERE name=?)) ORDER BY id",
        (last_id, name, name, name)).fetchall()
    return [dict(id=r[0], sender=r[1], to=r[2], group=r[3], client_id=r[4], text=r[5], ts=r[6])
            for r in rows]

# ---------- connected clients: each has an async send(id,sender,text,ts) ----------
clients = set()
def members_of(group_id):
    """Names of everyone in a group."""
    return {r[0] for r in db.execute(
        "SELECT name FROM group_members WHERE group_id=?", (group_id,))}

async def broadcast(msg):
    """Send msg (a dict) only to the clients who should get it."""
    group_names = members_of(msg["group"]) if msg["group"] is not None else None
    for c in list(clients):
        name = getattr(c, "name", None)            # TCP clients have no name yet
        if group_names is not None:
            allowed = name in group_names           # group message: members only
        elif msg["to"]:
            allowed = name in (msg["sender"], msg["to"])   # private: sender + recipient
        else:
            allowed = True                          # public room: everyone
        if not allowed:
            continue
        try:
            if hasattr(c, "send_msg"):
                await c.send_msg(msg)               # new style: one dict
            else:
                await c.send(msg["id"], msg["sender"], msg["text"], msg["ts"])   # old TCP style
        except Exception:      # one broken client must not affect the others
            clients.discard(c)

async def handle_message(name, text, client_id=None, to=None, group=None):
    if not text.strip():       # reject empty or whitespace-only messages
        return
    if group is not None and name not in members_of(group):
        return              # not a member of this group, so ignore the message
    saved = save(name, text, client_id, to, group)
    if saved is None:          # duplicate, already stored, so ignore
        return
    mid, ts = saved
    metrics.record_message()
    await broadcast(dict(id=mid, sender=name, to=to or "", group=group,
                         client_id=client_id, text=text, ts=ts))
def register_user(name):
    """Remember everyone who ever joined, not only who is online."""
    db.execute("INSERT OR IGNORE INTO users(name) VALUES(?)", (name,))
    db.commit()

def all_users():
    return [r[0] for r in db.execute("SELECT name FROM users ORDER BY name")]

def groups_for(name):
    """Groups this user belongs to, as a list of dicts."""
    rows = db.execute(
        "SELECT g.id, g.name FROM groups g JOIN group_members m ON m.group_id=g.id "
        "WHERE m.name=? ORDER BY g.id", (name,)).fetchall()
    return [dict(id=r[0], name=r[1], members=sorted(members_of(r[0]))) for r in rows]

def create_group(creator, group_name, members):
    """Make a group; the creator is always a member. Returns the new group id."""
    cur = db.execute("INSERT INTO groups(name) VALUES(?)", (group_name,))
    gid = cur.lastrowid
    for m in set(members) | {creator}:
        db.execute("INSERT OR IGNORE INTO group_members(group_id,name) VALUES(?,?)", (gid, m))
    db.commit()
    return gid

async def push_users():
    """Tell every client who has ever joined."""
    names = all_users()
    for c in list(clients):
        try:
            if hasattr(c, "send_users"):
                await c.send_users(names)
        except Exception:
            clients.discard(c)

async def push_groups():
    """Tell every client which groups they are in."""
    for c in list(clients):
        try:
            if hasattr(c, "send_groups"):
                await c.send_groups(groups_for(getattr(c, "name", None)))
        except Exception:
            clients.discard(c)
class WSClient:
    def __init__(self, ws):
        self.ws = ws
        self.name = None          # set when the client says hello
    async def send(self, mid, sender, text, ts):
        # old signature, still used by anything that sends plain public messages
        await self.send_msg(dict(id=mid, sender=sender, to="", group=None,
                                 client_id=None, text=text, ts=ts))
    async def send_msg(self, msg):
        data = json.dumps({"type": "msg", **msg})
        metrics.stats["bytes_out"] += len(data)
        await self.ws.send(data)
    async def send_users(self, names):
        await self.ws.send(json.dumps({"type": "users", "names": names}))
    async def send_groups(self, groups):
        await self.ws.send(json.dumps({"type": "groups", "groups": groups}))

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
                name = str(m.get("name", "")).strip()
                if not name or len(name) > MAX_NAME:
                    await ws.send(json.dumps({"type": "error", "reason": "invalid name"}))
                    name = None
                    break              # closes only this client
                client.name = name
                clients.add(client)        # join first, so nothing sent during the replay is lost
                for row in history_for(name, int(m.get("last_id") or 0)):
                    await client.send_msg(row)
                register_user(name)
                await push_users()
                await push_groups()
            elif m["type"] == "msg" and name:
                await handle_message(name, m["text"], m.get("client_id"), m.get("to"), m.get("group"))
            elif m["type"] == "create_group" and name:
                gname = str(m.get("name", "")).strip()[:MAX_NAME]
                if gname:
                    create_group(name, gname, m.get("members", []))
                    await push_groups()
    except Exception as e:
        print("ws client error:", e)
    finally:
        clients.discard(client); metrics.stats["active"] -= 1
        metrics.stats["ws_clients"] -= 1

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
                    await client.write_line(["ERR", "message too long"])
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
