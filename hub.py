"""Shared hub: connected clients, message routing and delivery. Used by both protocols."""
import metrics
from storage import save, members_of, all_users, groups_for

# ---------- connected clients: each has an async send(id,sender,text,ts) ----------
clients = set()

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
