# ChitChat: Real-Time Client-Server Messaging System

CSEN 503 course project (Winter 2026). One laptop runs the server; each team member's phone connects as a client over the same Wi-Fi network and chats in real time.

## Features

- **Two application-layer protocols** on one server: WebSocket + JSON (used by the mobile web page) and a custom raw TCP text protocol (used by `tcp_client.py`).
- **Additional feature 1, registration and persistent storage:** create an account with a password, log in from any phone and get the full history. Passwords are stored only as salted PBKDF2-SHA256 hashes; a wrong password is rejected. Accounts, messages and groups are kept in SQLite (`chat.db`), so a server restart loses nothing.
- **Additional feature 2, group chat:** named groups (plus one-to-one chats and a public room); web and TCP users can talk to each other. Each group message is stored once and delivered only to the group's members.
- **Catch-up:** every message is stored with a unique increasing ID. A reconnecting client sends its `last_id` and receives only the messages it missed.
- **No loss, no duplicates:** unsent messages are resent after reconnecting; stored IDs and a per-message `client_id` filter duplicates.
- **Online status:** the server tells every client who is online on each join and leave (web: green dots and an "Online now" row; TCP: `ONLINE|...`). Each online user also carries the protocol he or she is connected with (`ws`, `tcp`, or `tcp+ws` for both): the web page shows it as a small WebSocket/TCP tag next to the name (chat list, chat header, message bubbles), and `tcp_client.py` prints `[WS]` or `[TCP]` after the name (TCP: `VIA|name|proto|...`).
- **Rejected messages are reported:** a message that is too long, or sent to a group the sender isn't in, gets an error naming its `client_id`. The client stops resending it and shows "Not sent" with Retry / Delete.
- **Robust to closed sockets:** one client disconnecting never affects the others. A phone that vanishes (airplane mode) is dropped within 8 s for browsers (a ping every 3 s, 4 s to answer, 1 s to close; about 6 s measured with an iPhone) and within 10 s for TCP clients (idle timeout). The web page also sends its own heartbeat and reconnects by itself when its link goes silent.
- **Edit groups after creating them:** tap a group's members icon (or its name) to see who is in it. The group's creator is its admin and can add or remove people; anyone can leave. Removed people lose the chat at once. Groups made before this feature have no admin, so any member can manage them. TCP: `GADD|group_id|name|...` and `GKICK|group_id|name`.
- **Status (like WhatsApp):** the Status row at the top of the chat list. Post a text on a coloured background, or a photo with an optional caption (the page shrinks photos to 1080 px). Everyone with an account sees it for 24 hours, then it disappears. Unwatched statuses have a coloured ring; tap the right side for the next one, the left for the previous one; you can delete your own.
- **Pinned chats (at most 2):** the pin button in a chat's header (or right-click / long-press a chat on Android) pins it to the top of the list. A third pin is refused with a message. Pins are stored on the server, so they follow you to any phone.
- **Themes:** Menu → Theme: Light, Dark, Forest (faint pine trees behind the chat) and Sea (faint waves and bubbles). The choice is remembered on each phone.
- **Avatars:** every account picks a face (Girl, Boy, Fish, Cat, Robot, Alien, or the default, Chatty the speech bubble). A new account, or an old one that never picked, is asked right after logging in. Change it any time from Menu → My avatar.
- **Live metrics** at `/stats.html` (connections per protocol, messages, messages per second with a 60-second chart, bytes, uptime). Raw JSON at `/stats`.

## Ports

| Port | Protocol | Purpose |
|------|----------|---------|
| 8000 | HTTP | Mobile web page, `/stats.html` (live page) and `/stats` (JSON) |
| 8765 | WebSocket (JSON) | Protocol 1, used by the web page |
| 9000 | Raw TCP (text lines) | Protocol 2, used by `tcp_client.py` |

## Quick start

1. Install Python 3 and the dependency:
   ```
   pip install -r requirements.txt
   ```
2. Start the server on the laptop from the repository folder (keep this window open):
   ```
   python server/server.py
   ```
3. Find the laptop's IP address (`ipconfig` on Windows, the **IPv4 Address** of the Wi-Fi adapter).
4. On each phone, connect to the **same Wi-Fi**, open `http://<laptop-ip>:8000`, tap **Create account** the first time (then **Log in**), and chat. The phone remembers the login, so reloading the page doesn't ask again.
5. Optional, chat from a terminal over raw TCP (it asks for the password):
   ```
   python tcp_client.py <laptop-ip> <your-name> --register     (first time)
   python tcp_client.py <laptop-ip> <your-name>                (after that)
   ```
6. Monitoring: open `http://<laptop-ip>:8000/stats.html` (it updates every second).

If a phone cannot connect, see [docs/network-setup.md](docs/network-setup.md) (firewall rule, hotspot fallback, troubleshooting).

## Protocols

**Protocol 1: WebSocket + JSON (port 8765)**

- Client to server: `{"type":"register","name":"Ali","password":"...","last_id":0}` or `{"type":"hello","name":"Ali","password":"...","last_id":0}` (or `"token"` instead of the password) to join, `{"type":"ping"}` as a heartbeat, then `{"type":"msg","text":"hi","client_id":"..."}`, with optional `to` (private) or `group` (group ID). Groups are made with `{"type":"create_group","name":"Team","members":["Sara"]}`.
- Group members: `{"type":"add_members","group":3,"members":["Hana"]}` and `{"type":"remove_member","group":3,"member":"Hana"}` (admin only; your own name = leave).
- Avatars, statuses, pins: `{"type":"set_avatar","avatar":"cat"}`, `{"type":"post_status","text":"...","image":"data:image/jpeg;base64,...","bg":"#6c5ce7"}`, `{"type":"delete_status","id":4}`, `{"type":"pin","chat":"g:3","pinned":true}`.
- Server to client: `welcome` (`name`, `token`), `pong`, `msg` (`id`, `sender`, `to`, `group`, `client_id`, `text`, `ts`), `users` (everyone who ever joined, plus `avatars`), `groups` (with `admin` and `members`), `presence` (who is online now), `statuses` / `status` / `status_deleted`, `pins` and `error` (`reason`, `client_id`).
- Messages over 500 characters are rejected on both protocols.

**Protocol 2: custom TCP text lines (port 9000)**

- Every message is one line ending in `\n`, fields separated by `|` (special characters are escaped by `server/tcp_codec.py`).
- Client to server: `REGISTER|name|last_id|password`, `HELLO|name|last_id|password`, `MSG|text`, `MSG|client_id|to|text`, `GMSG|client_id|group_id|text`, `GROUP|name|member|...`, `GADD|group_id|member|...`, `GKICK|group_id|member`, `PING`.
- Server to client: `MSG|id|sender|to|group|client_id|text`, `USERS|...`, `GROUPS|id|name|...`, `ONLINE|...`, `VIA|name|proto|...`, `ERR|reason|client_id`, `PONG`.
- Details: [docs/tcp-protocol.md](docs/tcp-protocol.md).

## Running the performance tests

Start the server first. All tests are in `tests/` and save CSV files to `tests/results/`.

```
python tests/benchmark.py latency --proto ws --n 100
python tests/benchmark.py compare --n 100
python tests/benchmark.py scale --proto ws --clients 1 5 10 25 50 --msgs 30
python tests/benchmark.py --host 127.0.0.1 catchup --proto ws --history 500
```

`--host` must come before the test name (`latency`, `compare`, ...).

```
python tests/overhead.py
```

- `latency`: one-way message latency (mean, median, p95).
- `compare`: WebSocket vs raw TCP latency.
- `scale`: latency and throughput as the number of clients grows.
- `catchup`: reconnect time versus number of messages replayed (additional feature).
- `overhead.py`: bytes per message for each protocol (run on a fresh server).
- On Windows use `--host 127.0.0.1` for `catchup`; the name `localhost` adds about 2 seconds to connection time.
- The tests store messages in `chat.db`. **Stop the server and delete `chat.db` before a demo** so test messages do not appear in the chat.

## Repository structure

```
server/              the server (run: python server/server.py)
  server.py          starts the three listeners; protocol 2 (raw TCP) handler; /stats
  ws_protocol.py     protocol 1 (WebSocket + JSON) handler
  tcp_codec.py       escaping for protocol 2 (shared with tcp_client.py)
  hub.py             connected clients, message routing (public, private, group), online list
  storage.py         SQLite: accounts (hashed passwords), messages, groups
  metrics.py         counters and the data behind /stats
  config.py          ports, limits, timeouts, file paths
tcp_client.py        terminal client for protocol 2 (raw TCP)
client/index.html    mobile web client (served on port 8000)
client/stats.html    live metrics page (cards + 60 s chart), reads /stats every second
client/rtt.html      round-trip latency test for phones
requirements.txt     Python dependency (websockets)
tests/               benchmark.py, overhead.py and results/ (CSV output)
docs/                design-report.pdf, network-setup.md, tcp-protocol.md, captures/
```

## Documentation

- [Design report (PDF)](docs/design-report.pdf): design decisions, protocols, additional features, performance results.
- [Network setup and Wireshark analysis](docs/network-setup.md)
- [TCP protocol and metrics notes](docs/tcp-protocol.md)

## Team

| Name | GUC ID | Main contribution |
|------|--------|-------------------|
| Alia Ahmed Hassan | 64-7151 | Server core: SQLite storage, history replay, broadcast, duplicate protection |
| Zeina Saadallah | 64-3390 | Mobile web client |
| Hana Shabayek | 64-13684 | Raw TCP protocol, metrics and `/stats`, overhead test |
| Jana Nassar | 64-5984 | Network setup, Wireshark analysis, benchmark tests, documentation |
