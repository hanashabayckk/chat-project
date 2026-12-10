r"""Escaping for protocol 2, the custom TCP text protocol (member 3).

Used by BOTH server.py and tcp_client.py, so both sides encode and decode the same way.

The problem it solves:
  A TCP message is one line: fields joined by "|" and ended by "\n".
  If a user types a "|" or presses Enter inside a message, the raw text would
  add an extra field or end the line early, and the message would arrive broken
  (cut in two, or with the wrong sender).

The fix (escaping):
  Before sending, each dangerous character inside a field is replaced by a
  backslash code. The receiver turns the codes back into the real characters.
      \               ->  \\      (the backslash itself, so it can't be confused with a code)
      newline         ->  \n
      carriage return ->  \r
      |               ->  \p      ("p" for pipe)
  Everything else (Arabic, quotes, braces, tabs) is sent unchanged as UTF-8 bytes.
  After escaping, a real "|" or newline never appears inside a field, so the
  receiver can safely split on "|" and read until "\n".
"""

# Character -> the code it is replaced with when sending.
ESC = {"\\": "\\\\", "\n": "\\n", "\r": "\\r", "|": "\\p"}

# Letter after a backslash -> the real character it stands for when receiving.
UNESC = {"\\": "\\", "n": "\n", "r": "\r", "p": "|"}


def esc(s):
    """Escape one field before sending: 'a|b' -> 'a\\pb'."""
    # Look at every character; replace it if it is in ESC, otherwise keep it as it is.
    return "".join(ESC.get(ch, ch) for ch in s)


def unesc(s):
    """Undo esc() on a received field: 'a\\pb' -> 'a|b'."""
    out = []    # the decoded characters, joined into a string at the end
    i = 0       # position in the received text
    # Walk left to right, two characters at a time when we meet a backslash.
    # This order matters: the text "\\n" (escaped backslash, then the letter n)
    # must come back as a backslash and an "n", not as a newline.
    while i < len(s):
        if s[i] == "\\" and i + 1 < len(s):
            # A code: the next character says which real character it stands for.
            out.append(UNESC.get(s[i + 1], s[i + 1]))
            i += 2      # skip both the backslash and the letter
        else:
            out.append(s[i])    # a normal character, copy it
            i += 1
    return "".join(out)


def encode_line(fields):
    r"""Build one protocol line, ready to send: ["MSG", 7, "a|b"] -> b"MSG|7|a\pb\n"."""
    # str(f) lets callers pass numbers (like a message id) without converting them first.
    # .encode() turns the text into UTF-8 bytes, which is what a socket sends.
    return ("|".join(esc(str(f)) for f in fields) + "\n").encode()


def decode_line(raw):
    """Turn one received line (bytes) back into its list of fields."""
    # decode() = bytes -> text, rstrip removes the line ending, split("|") is safe
    # because every real "|" inside a field was escaped as \p by the sender.
    return [unesc(f) for f in raw.decode().rstrip("\r\n").split("|")]
