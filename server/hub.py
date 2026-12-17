"""Shared hub: connected clients, message routing and delivery. Used by both protocols.

Every client object (TCPClient in server.py, WSClient in ws_protocol.py) has the same
methods: send_msg, send_users, send_groups, send_presence, send_status, send_status_deleted
and send_pins. So the code below never needs to know which protocol a client speaks.
(The TCP client has no screen for statuses, avatars or pins, so its versions of those send nothing.)
"""
import metrics
from storage import save, members_of, all_users, groups_for, avatars, pins_for

clients = set()        # everyone connected right now (after HELLO / hello)


async def _safe(client, coro):
    """Run one send; a broken client is dropped instead of stopping the loop for the others."""
    try:
        await coro
    except Exception:
        clients.discard(client)


async def broadcast(msg):
    """Send msg (a dict) only to the clients who should get it."""
    group_names = members_of(msg["group"]) if msg["group"] is not None else None
    for c in list(clients):
        if group_names is not None:
            allowed = c.name in group_names                    # group message: members only
        elif msg["to"]:
            allowed = c.name in (msg["sender"], msg["to"])     # private: sender + recipient
        else:
            allowed = True                                      # public room: everyone
        if allowed:
            await _safe(c, c.send_msg(msg))


async def handle_message(name, text, client_id=None, to=None, group=None):
    """Save and deliver one message.

    Returns None when the message was accepted (or was a harmless duplicate),
    or a short reason string when it was rejected, so the caller can tell the sender.
    """
    if not text.strip():                                   # empty or only spaces
        return "empty message"
    if group is not None and name not in members_of(group):
        return "not a member"                              # used to be ignored silently
    saved = save(name, text, client_id, to, group)
    if saved is None:                                      # same (sender, client_id) already stored
        return None
    mid, ts = saved
    metrics.record_message()
    await broadcast(dict(id=mid, sender=name, to=to or "", group=group,
                         client_id=client_id, text=text, ts=ts))
    return None


def online_names():
    """Names of everyone connected right now (a user with two devices counts once)."""
    return sorted({c.name for c in clients if c.name})


def online_via():
    """Which protocol each online user is connected with, e.g. {"Ali": "ws", "Sara": "tcp"}.
    A user with two devices on different protocols gets both: "tcp+ws"."""
    seen = {}
    for c in clients:
        if c.name:
            seen.setdefault(c.name, set()).add(c.proto)     # proto is "ws" or "tcp" (set on each client class)
    return {name: "+".join(sorted(p)) for name, p in seen.items()}


async def push_users():
    """Tell every client who has ever joined."""
    names, faces = all_users(), avatars()
    for c in list(clients):
        await _safe(c, c.send_users(names, faces))


async def push_groups():
    """Tell every client which groups they are in."""
    for c in list(clients):
        await _safe(c, c.send_groups(groups_for(c.name)))


async def push_presence():
    """Tell every client who is online now. Called on every join and every leave."""
    names, via = online_names(), online_via()
    for c in list(clients):
        await _safe(c, c.send_presence(names, via))


async def push_status(status):
    """A new status: everyone who is online sees it at once (statuses are public, like the room)."""
    for c in list(clients):
        await _safe(c, c.send_status(status))


async def push_status_deleted(status_id):
    for c in list(clients):
        await _safe(c, c.send_status_deleted(status_id))


async def push_pins(name):
    """Pins belong to one user: update every device that user is logged in on."""
    keys = pins_for(name)
    for c in list(clients):
        if c.name == name:
            await _safe(c, c.send_pins(keys))


async def leave(client):
    """A client disconnected: forget it and tell the others it went offline."""
    if client in clients:
        clients.discard(client)
        await push_presence()
