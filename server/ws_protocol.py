"""Protocol 1: WebSocket + JSON. WSClient wraps one browser connection, ws_handler runs once per connection.

client -> server
    {"type":"register", "name":"Ali", "password":"...", "last_id":0}     create an account and join
    {"type":"hello", "name":"Ali", "password":"...", "last_id":0}        log in and join
    {"type":"hello", "name":"Ali", "token":"...", "last_id":0}           log in with the token from "welcome"
    {"type":"ping"}                                                      heartbeat, answered with pong
    {"type":"msg", "client_id":"...", "text":"hi", "to":"Sara"}      to = private chat
    {"type":"msg", "client_id":"...", "text":"hi", "group":3}        group = group id
    {"type":"msg", "client_id":"...", "text":"hi"}                   neither = public room
    {"type":"create_group", "name":"Team", "members":["Sara"]}
server -> client
    {"type":"welcome", "name", "token"}      login accepted; the page keeps the token for reloads
    {"type":"pong"}
    {"type":"msg", "id", "sender", "to", "group", "client_id", "text", "ts"}
    {"type":"users", "names":[...]}          everyone who ever joined
    {"type":"groups", "groups":[...]}        the groups this user is in
    {"type":"presence", "users":[...], "via":{"Ali":"ws", "Sara":"tcp"}}   who is online right now, and over
                                             which protocol ("ws", "tcp", or "tcp+ws" for both)
    {"type":"error", "reason", "client_id"}  a line was rejected; client_id says which message
"""
import json
import metrics
from config import MAX_NAME, MAX_TEXT, MIN_PASSWORD
from storage import history_for, login, make_token, create_group
from hub import clients, handle_message, push_users, push_groups, push_presence, leave


class WSClient:
    proto = "ws"                  # other users see this as "via"

    def __init__(self, ws):
        self.ws = ws
        self.name = None          # set when the client says hello

    async def send_json(self, obj):
        # Every send goes through here, so bytes_out counts ALL traffic, like the TCP side does.
        data = json.dumps(obj)
        metrics.stats["bytes_out"] += len(data.encode())     # bytes, not characters (Arabic = 2 bytes each)
        await self.ws.send(data)

    async def send_msg(self, msg):
        await self.send_json({"type": "msg", **msg})

    async def send_users(self, names):
        await self.send_json({"type": "users", "names": names})

    async def send_groups(self, groups):
        await self.send_json({"type": "groups", "groups": groups})

    async def send_presence(self, names, via):
        await self.send_json({"type": "presence", "users": names, "via": via})

    async def send_error(self, reason, client_id=None):
        await self.send_json({"type": "error", "reason": reason, "client_id": client_id})


async def ws_handler(ws):
    client, name = WSClient(ws), None
    metrics.stats["active"] += 1; metrics.stats["total_connections"] += 1
    metrics.stats["ws_clients"] += 1
    try:
        async for raw in ws:
            metrics.stats["bytes_in"] += len(raw.encode() if isinstance(raw, str) else raw)
            try:
                m = json.loads(raw)
                kind = m.get("type")
            except (ValueError, AttributeError):
                await client.send_error("bad json")            # one bad frame no longer kills the connection
                continue

            if kind == "ping":
                await client.send_json({"type": "pong"})     # the page checks its link is alive

            elif kind in ("hello", "register") and name is None:
                wanted = str(m.get("name", "")).strip()
                password = None if m.get("password") is None else str(m["password"])
                token = None if m.get("token") is None else str(m["token"])
                if not wanted or len(wanted) > MAX_NAME or "|" in wanted:
                    reason = "invalid name"
                elif kind == "register" and (password is None or len(password) < MIN_PASSWORD):
                    reason = f"password needs at least {MIN_PASSWORD} characters"
                else:
                    reason = login(wanted, password, token, create=(kind == "register"))
                if reason:
                    await client.send_error(reason)
                    break              # closes only this client; the page shows the reason
                name = client.name = wanted
                await client.send_json({"type": "welcome", "name": name, "token": make_token(name)})
                clients.add(client)        # join first, so nothing sent during the replay is lost
                for row in history_for(name, int(m.get("last_id") or 0)):
                    await client.send_msg(row)
                await push_users()
                await push_groups()
                await push_presence()

            elif kind == "msg" and name:
                text, cid = m.get("text"), m.get("client_id")
                to, group = m.get("to") or None, m.get("group")
                if not isinstance(text, str) or (group is not None and not isinstance(group, int)):
                    reason = "bad message"
                elif len(text) > MAX_TEXT:
                    reason = "message too long"                # same 500-character limit as TCP
                else:
                    reason = await handle_message(name, text, cid, to, group)
                if reason:
                    await client.send_error(reason, cid)

            elif kind == "create_group" and name:
                gname = str(m.get("name", "")).strip()
                members = [str(x) for x in m.get("members", []) if str(x).strip()]
                if not gname or len(gname) > MAX_NAME:
                    await client.send_error("invalid group name")
                else:
                    create_group(name, gname, members)
                    await push_groups()

            else:
                await client.send_error("bad command")
    except Exception as e:
        print("ws client error:", e)
    finally:
        metrics.stats["active"] -= 1
        metrics.stats["ws_clients"] -= 1
        await leave(client)        # removes it and tells everyone it went offline
