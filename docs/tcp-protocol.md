## Raw TCP protocol and server metrics (Student 3)

### Application layer: custom TCP text protocol (port 9000)
- Every message is one text line ending in `\n`, with fields separated by `|`.
- Client to server:
  - `REGISTER|name|last_id|password`: create an account (password of 4+ characters), then join like `HELLO`.
  - `HELLO|name|last_id|password`: log in and ask for every message after `last_id` that this user may see. A wrong password gets `ERR|wrong password` and the connection is closed. (`HELLO|name|last_id` without a password is accepted only for accounts that have none, such as the test scripts' users.)
  - `MSG|text`: message to the public room.
  - `MSG|client_id|to|text`: private message to one user (`to` empty = public room).
  - `GMSG|client_id|group_id|text`: message to a group the sender belongs to.
  - `GROUP|name|member|member|...`: create a group; the sender is added automatically.
  - `PING`: keep-alive, sent by `tcp_client.py` every 3 seconds.
- Server to client:
  - `MSG|id|sender|to|group|client_id|text`: a chat message. `to` is empty for public and group messages, `group` is empty for public and private ones, `client_id` is empty for messages sent without one.
  - `USERS|name|name|...`: everyone who has ever joined, sent after every join.
  - `GROUPS|id|name|id|name|...`: the groups this user is in, sent after every join and every new group.
  - `ONLINE|name|name|...`: who is connected right now (both protocols), sent to everyone on every join and leave.
  - `VIA|name|proto|name|proto|...`: sent right after every `ONLINE`. It gives the same people with the protocol each one is connected with: `ws` (web page), `tcp`, or `tcp+ws` for a user on both.
  - `ERR|reason|client_id`: the line was rejected (`invalid name`, `message too long`, `not a member`, `invalid group name`, `bad command`). `client_id` is filled in when the rejected line was a message, so the client knows which one to stop resending.
  - `PONG`: answer to `PING`.

### Who receives what
- The server decides, not the client: a public message goes to everyone, a private one to the sender and the recipient, a group message to the group's members only.
- On `HELLO` the server replays only what this user may see (`history_for`), so nobody receives other people's private messages on reconnect.

### No loss, no duplicates
- `last_id` is the last message ID the client has seen. The server replays every allowed message with a higher ID, so a reconnecting client catches up.
- Every message the client sends carries a random `client_id`. The client keeps it as pending until the server sends the message back with the same `client_id`, and resends everything pending after a reconnect.
- The database refuses a second message with the same sender and `client_id`, so a resent message is never stored twice. The client also skips IDs it already printed.

### Escaping (`server/tcp_codec.py`, shared by server and client)
- A `|` or a newline inside a field would break the line format, so each field is escaped before sending and unescaped on receive.
- `\` becomes `\\`, newline becomes `\n`, carriage return becomes `\r`, `|` becomes `\p`. All other characters (Arabic, quotes, braces, tabs) are sent unchanged as UTF-8.
- After escaping, a real `|` or newline never appears inside a field, so the receiver splits on `|` and reads up to `\n`.
- The decoder reads left to right, so a typed backslash followed by `n` comes back as those two characters, not as a newline.

### Transport layer: framing, validation and dead clients
- TCP is a byte stream with no message boundaries, so `\n` marks where a message ends and both sides read with `readline()`.
- Names must be 1 to 20 characters. Messages over 500 characters get `ERR|message too long|client_id` (the WebSocket side has the same limit). A message to a group the sender is not in gets `ERR|not a member|client_id`.
- An invalid name gets `ERR|invalid name` and only that client is disconnected.
- A client that sends nothing for 10 seconds is treated as gone (the client pings every 3 s). This catches a device that loses its network without closing the socket, and the active-connection count drops.
- A `finally` block removes a closed, timed-out or crashed client from the broadcast list, so other clients are unaffected.
- A client is added to the broadcast list before its history is replayed, so a message sent during the replay is not missed.

### Client (`tcp_client.py`)
- Start: `python tcp_client.py <ip> <name> --register` the first time, then without `--register`. It asks for the password once and sends it in every `HELLO`, so reconnects log in by themselves; a refused login ends the program.
- Commands: `/all` (public room), `/to <name>`, `/group <id>`, `/newgroup <name> <member,member>`. Any other line goes to the chat picked last.
- Reconnects every 2 seconds after a drop and sends its `last_id` in `HELLO`.
- Treats 10 seconds without any line from the server as a dead link.
- Drops a pending message when the server rejects it with `ERR|reason|client_id`, so it is not resent forever.
- Refuses `/group abc`: group ids are numbers.
- Prints `Online now:` whenever the server sends `VIA` (right after `ONLINE`), with `[WS]` or `[TCP]` after each name, and the same tag after the sender of every message.

### Server metrics (`metrics.py`, JSON at `/stats`, live page at `/stats.html`)
- Active and total connections, plus separate WebSocket and TCP client counts.
- Messages handled, bytes in and out, messages per second over the last 10 seconds, and uptime.
- Bytes are counted as UTF-8 bytes on both protocols, and every line or frame sent counts toward bytes out (including user, group and online lists).
- `/stats.html` fetches `/stats` every second and redraws, so values update without a reload. It also draws the last 60 seconds of messages per second.

### Performance: message overhead (measured with `tests/overhead.py`)
- WebSocket + JSON: 38.0 bytes in and 136.6 bytes out per message.
- Raw TCP: 16.0 bytes in and 28.0 bytes out per message.
- Measured after private messages and groups were added, with the fixed `overhead.py` (it now reads the replies to HELLO before measuring). Each message now carries `to`, `group` and `client_id`. In JSON each field repeats its name, so the three fields add about 44 bytes per message even when empty (92.5 before). In the TCP format an empty field costs one `|` separator, so they add 3 bytes (25.0 before).
- Raw TCP sends about 4.9 times fewer bytes per message than WebSocket + JSON.  

### Known limits
- Phones cannot run this protocol from the browser (browsers cannot open raw TCP sockets). It is used from `tcp_client.py` on a laptop, or on Android through Termux.
- Group ids are numbers chosen by the server; a client must know the id (from the `GROUPS` line) to write to a group.