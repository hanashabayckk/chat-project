Raw TCP protocol and server metrics (Student 3)

Application layer: custom TCP text protocol (port 9000)

    Every message is one text line ending in \n, with fields separated by |.
    Client to server:
        HELLO|name|last_id: join, and ask for every saved message with an ID above last_id.
        MSG|text: send a chat message.
        PING: keep-alive, sent by tcp_client.py every 3 seconds.
Server to client:
        MSG|id|sender|text: a chat message.
        ERR|reason: the client's line was rejected (invalid name, message too long, 
        bad command).
        PONG: answer to PING.
    last_id is the last message ID the client has seen. The server replays every 
    saved  message with a higher ID, so reconnecting clients catch up without loss. 
    The client skips IDs it already printed, so there are no duplicates.

Escaping (tcp_codec.py, shared by server and client)
    A | or a newline inside a field would break the line format, so each field is 
    escaped before sending and unescaped on receive.
    \ becomes \\, newline becomes \n, carriage return becomes \r, | becomes \p. All 
    other characters (Arabic, quotes, braces, tabs) are sent unchanged as UTF-8.
    After escaping, a real | or newline never appears inside a field, so the 
    receiver splits on | and reads up to \n.
    The decoder reads left to right, so a typed backslash followed by n comes back as 
    those two characters, not as a newline.

Transport layer: framing, validation and dead clients
    TCP is a byte stream with no message boundaries, so \n marks where a message ends 
    and both sides read with readline().
    Names must be 1 to 20 characters. Messages over 500 characters get ERR|message 
    too long.
    An invalid name gets ERR|invalid name and only that client is disconnected.
    A client that sends nothing for 10 seconds is treated as gone (the client pings every 
    3 s). This catches a phone that loses its network without closing the socket, and the 
    active-connection count drops.
    A finally block removes a closed, timed-out or crashed client from the broadcast 
    list, so other clients are unaffected.
    A client is added to the broadcast list before its history is replayed, so a
    message sent during the replay is not missed.

Client behaviour (tcp_client.py)
    Reconnects every 2 seconds after a drop and sends its last_id in HELLO.
    Treats 10 seconds without any line from the server as a dead link.
    Lines typed while offline are kept and sent after the reconnect.

Server metrics (metrics.py, JSON at /stats, live page at /stats.html)
    Active and total connections, plus separate WebSocket and TCP client counts.
    Messages handled, bytes in and out, messages per second over the last 10 seconds, 
    and uptime.
    /stats.html fetches /stats every second and redraws, so values update without a reload.

Performance: message overhead (measured with tests/overhead.py)
    WebSocket + JSON: 38.0 bytes in and 92.6 bytes out per message.
    Raw TCP: 16.0 bytes in and 25.1 bytes out per message.
    Raw TCP is smaller because JSON repeats field names (type, sender, text, ts) in 
    every message. Counts are payload bytes only, without TCP/IP or WebSocket headers.
 - Re-measured after escaping and PING were added: practically unchanged. Escaping only 
   adds bytes when a message contains `\`, `|` or a newline, and the small change in 
   bytes out comes from shorter message IDs on a fresh server.

Known limits
    A line written just before a silent network drop can be lost from the sender's 
    side, because the client only learns the link is dead after the 10-second timeout. 
    Messages missed by a receiver are always recovered through last_id.
    Phones cannot run this protocol from the browser (browsers cannot open raw 
    TCP sockets). It is used from tcp_client.py on a laptop, or on Android through Termux.