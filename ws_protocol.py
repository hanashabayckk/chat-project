"""Protocol 1: WebSocket + JSON. WSClient wraps one browser connection, ws_handler runs once per connection."""
import json
import metrics
from config import MAX_NAME
from storage import history_for, register_user, create_group
from hub import clients, handle_message, push_users, push_groups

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

