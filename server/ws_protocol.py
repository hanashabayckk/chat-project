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
    {"type":"add_members", "group":3, "members":["Hana"]}            admin only
    {"type":"remove_member", "group":3, "member":"Hana"}             admin only; your own name = leave the group
    {"type":"set_avatar", "avatar":"cat"}                             one of storage.AVATARS
    {"type":"post_status", "text":"...", "image":"data:image/jpeg;base64,...", "bg":"#..."}   text, photo or both
    {"type":"delete_status", "id":12}                                 only your own
    {"type":"pin", "chat":"g:3", "pinned":true}                       at most 2 pinned chats per user
server -> client
    {"type":"welcome", "name", "token"}      login accepted; the page keeps the token for reloads
    {"type":"pong"}
    {"type":"msg", "id", "sender", "to", "group", "client_id", "text", "ts"}
    {"type":"users", "names":[...], "avatars":{"Ali":"cat"}}   everyone who ever joined, and their faces
    {"type":"groups", "groups":[{id, name, admin, members}]}  the groups this user is in
    {"type":"statuses", "statuses":[...]}    all statuses from the last 24 h (sent after login)
    {"type":"status", "id", "owner", "text", "image", "bg", "ts"}   someone posted a status
    {"type":"status_deleted", "id"}
    {"type":"pins", "chats":["g:3", "u:Sara"]}   this user's pinned chats
    {"type":"presence", "users":[...], "via":{"Ali":"ws", "Sara":"tcp"}}   who is online right now, and over
                                             which protocol ("ws", "tcp", or "tcp+ws" for both)
    {"type":"error", "reason", "client_id"}  a line was rejected; client_id says which message
"""
import json
import metrics
import re
from config import MAX_NAME, MAX_TEXT, MIN_PASSWORD, MAX_STATUS_IMAGE
from storage import (history_for, login, make_token, create_group, can_manage, add_members, remove_member,
                     user_exists, members_of, AVATARS, set_avatar, add_status, active_statuses, delete_status,
                     pins_for, set_pin)
from hub import (clients, handle_message, push_users, push_groups, push_presence, push_status,
                 push_status_deleted, push_pins, leave)

IMAGE_URL = re.compile(r"^data:image/(jpeg|png|webp|gif);base64,[A-Za-z0-9+/=]+$")
COLOUR = re.compile(r"^#[0-9a-fA-F]{6}$")
CHAT_KEY = re.compile(r"^(all|u:[^|]{1,20}|g:\d+)$")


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

    async def send_users(self, names, avatars=None):
        await self.send_json({"type": "users", "names": names, "avatars": avatars or {}})

    async def send_groups(self, groups):
        await self.send_json({"type": "groups", "groups": groups})

    async def send_presence(self, names, via):
        await self.send_json({"type": "presence", "users": names, "via": via})

    async def send_status(self, status):
        await self.send_json({"type": "status", **status})

    async def send_status_deleted(self, status_id):
        await self.send_json({"type": "status_deleted", "id": status_id})

    async def send_pins(self, keys):
        await self.send_json({"type": "pins", "chats": keys})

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
                await client.send_json({"type": "statuses", "statuses": active_statuses()})
                await client.send_pins(pins_for(name))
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

            elif kind in ("add_members", "remove_member") and name:
                gid = m.get("group")
                if not isinstance(gid, int) or name not in members_of(gid):
                    await client.send_error("not a member"); continue
                if kind == "remove_member" and m.get("member") == name:
                    remove_member(gid, name)                       # anyone may leave a group
                elif not can_manage(name, gid):
                    await client.send_error("only the group admin can do that"); continue
                elif kind == "add_members":
                    add_members(gid, [str(x) for x in m.get("members", []) if user_exists(str(x))])
                else:
                    remove_member(gid, str(m.get("member", "")))
                await push_groups()                                # removed people get a list without it
                if kind == "remove_member":
                    await push_pins(str(m.get("member", "")))      # their pin on this group is gone too

            elif kind == "set_avatar" and name:
                if m.get("avatar") not in AVATARS:
                    await client.send_error("unknown avatar"); continue
                set_avatar(name, m["avatar"])
                await push_users()

            elif kind == "post_status" and name:
                text = m.get("text") if isinstance(m.get("text"), str) else ""
                image = m.get("image") if isinstance(m.get("image"), str) else ""
                bg = m.get("bg") if isinstance(m.get("bg"), str) and COLOUR.match(m["bg"]) else ""
                if not text.strip() and not image:
                    reason = "empty status"
                elif len(text) > MAX_TEXT:
                    reason = "status too long"
                elif image and (len(image) > MAX_STATUS_IMAGE or not IMAGE_URL.match(image)):
                    reason = "photo too big or not a picture"
                else:
                    reason = None
                    await push_status(add_status(name, text, image, bg))
                if reason:
                    await client.send_error(reason)

            elif kind == "delete_status" and name:
                if isinstance(m.get("id"), int) and delete_status(name, m["id"]):
                    await push_status_deleted(m["id"])

            elif kind == "pin" and name:
                chat = m.get("chat")
                if not isinstance(chat, str) or not CHAT_KEY.match(chat):
                    await client.send_error("bad chat"); continue
                reason = set_pin(name, chat, bool(m.get("pinned")))
                if reason:
                    await client.send_error(reason)
                await push_pins(name)                              # also undoes the page's guess if refused

            else:
                await client.send_error("bad command")
    except Exception as e:
        print("ws client error:", e)
    finally:
        metrics.stats["active"] -= 1
        metrics.stats["ws_clients"] -= 1
        await leave(client)        # removes it and tells everyone it went offline
