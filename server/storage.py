"""Database layer: messages, accounts and groups (SQLite). Only imports config from this project."""
import sqlite3, time, os, hashlib, hmac
from config import DB_PATH

db = sqlite3.connect(DB_PATH, check_same_thread=False)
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
# Accounts: added later, so older chat.db files get the two columns here.
cols = {r[1] for r in db.execute("PRAGMA table_info(users)")}
if "pw_hash" not in cols:
    db.execute("ALTER TABLE users ADD COLUMN pw_hash TEXT")    # NULL = no password set yet
    db.execute("ALTER TABLE users ADD COLUMN salt TEXT")
db.execute("CREATE TABLE IF NOT EXISTS settings(key TEXT PRIMARY KEY, value TEXT)")
# Avatars: one face per account (NULL = not chosen yet, shown as the default, Chatty).
if "avatar" not in {r[1] for r in db.execute("PRAGMA table_info(users)")}:
    db.execute("ALTER TABLE users ADD COLUMN avatar TEXT")
# Group admin: the creator. Groups made before this column existed have NULL, and then any member may manage them.
if "admin" not in {r[1] for r in db.execute("PRAGMA table_info(groups)")}:
    db.execute("ALTER TABLE groups ADD COLUMN admin TEXT")
db.executescript("""
CREATE TABLE IF NOT EXISTS statuses(
    id INTEGER PRIMARY KEY AUTOINCREMENT, owner TEXT, text TEXT, image TEXT, bg TEXT, ts REAL);
CREATE TABLE IF NOT EXISTS pins(name TEXT, chat TEXT, ts REAL, PRIMARY KEY(name, chat));
""")
db.commit()


# ---------- accounts (additional feature: registration + persistent storage) ----------
# Passwords are never stored. We store a random 16-byte salt and PBKDF2-SHA256(password, salt)
# with 100,000 rounds, so a stolen chat.db does not reveal passwords and equal passwords look different.
ROUNDS = 100_000

def _hash(password, salt_hex):
    return hashlib.pbkdf2_hmac("sha256", password.encode(), bytes.fromhex(salt_hex), ROUNDS).hex()

def _secret():
    """Random key kept in the database; signs login tokens so they survive a server restart."""
    row = db.execute("SELECT value FROM settings WHERE key='token_secret'").fetchone()
    if row:
        return row[0]
    value = os.urandom(32).hex()
    db.execute("INSERT INTO settings(key, value) VALUES('token_secret', ?)", (value,))
    db.commit()
    return value

def make_token(name):
    """A login token for the web page to remember, so a reload doesn't ask for the password again."""
    return hmac.new(_secret().encode(), name.encode(), "sha256").hexdigest()

def login(name, password=None, token=None, create=False):
    """Check (or create) an account. Returns None when allowed, otherwise the reason as a string.

    create=True  (register): a new name gets an account; a name that already has a password is refused.
    create=False (log in):   the password (or a token from an earlier login) must match.
    Accounts without a password are the ones made before passwords existed, or by the test scripts
    (tests/), which join without one. The first password given for such an account claims it.
    """
    row = db.execute("SELECT pw_hash, salt FROM users WHERE name=?", (name,)).fetchone()
    if token is not None:
        ok = row is not None and hmac.compare_digest(token, make_token(name))
        return None if ok else "please log in again"
    if create:
        if row and row[0]:
            return "name already taken"
    elif row and row[0]:                                   # normal log in
        if password is None or not hmac.compare_digest(_hash(password, row[1]), row[0]):
            return "wrong password"
        return None
    elif row is None and password is not None:
        return "no account with that name"                  # typo protection for real users
    # create the account, or set the first password of an account that has none
    if password is not None:
        salt = os.urandom(16).hex()
        db.execute("INSERT INTO users(name, pw_hash, salt) VALUES(?,?,?) "
                   "ON CONFLICT(name) DO UPDATE SET pw_hash=excluded.pw_hash, salt=excluded.salt",
                   (name, _hash(password, salt), salt))
    else:
        db.execute("INSERT OR IGNORE INTO users(name) VALUES(?)", (name,))
    db.commit()
    return None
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

def history_for(name, last_id):
    """Messages after last_id that this user is allowed to see."""
    rows = db.execute(
        "SELECT id,sender,recipient,grp,client_id,text,ts FROM messages "
        "WHERE id>? AND ((recipient='' AND grp IS NULL) OR sender=? OR recipient=? "
        "OR grp IN (SELECT group_id FROM group_members WHERE name=?)) ORDER BY id",
        (last_id, name, name, name)).fetchall()
    return [dict(id=r[0], sender=r[1], to=r[2], group=r[3], client_id=r[4], text=r[5], ts=r[6])
            for r in rows]

def members_of(group_id):
    """Names of everyone in a group."""
    return {r[0] for r in db.execute(
        "SELECT name FROM group_members WHERE group_id=?", (group_id,))}

def all_users():
    return [r[0] for r in db.execute("SELECT name FROM users ORDER BY name")]

def groups_for(name):
    """Groups this user belongs to, as a list of dicts."""
    rows = db.execute(
        "SELECT g.id, g.name, g.admin FROM groups g JOIN group_members m ON m.group_id=g.id "
        "WHERE m.name=? ORDER BY g.id", (name,)).fetchall()
    return [dict(id=r[0], name=r[1], admin=r[2], members=sorted(members_of(r[0]))) for r in rows]

def create_group(creator, group_name, members):
    """Make a group; the creator is always a member and its admin. Returns the new group id."""
    cur = db.execute("INSERT INTO groups(name, admin) VALUES(?, ?)", (group_name, creator))
    gid = cur.lastrowid
    for m in set(members) | {creator}:
        db.execute("INSERT OR IGNORE INTO group_members(group_id,name) VALUES(?,?)", (gid, m))
    db.commit()
    return gid


# ---------- managing group members after the group exists ----------
def user_exists(name):
    return db.execute("SELECT 1 FROM users WHERE name=?", (name,)).fetchone() is not None

def can_manage(name, group_id):
    """Only the admin may add or remove others. Old groups without an admin: any member may."""
    row = db.execute("SELECT admin FROM groups WHERE id=?", (group_id,)).fetchone()
    if row is None or name not in members_of(group_id):
        return False
    return row[0] is None or row[0] == name

def add_members(group_id, names):
    for n in names:
        db.execute("INSERT OR IGNORE INTO group_members(group_id,name) VALUES(?,?)", (group_id, n))
    db.commit()

def remove_member(group_id, name):
    """Take one person out. If the admin leaves, the next member (by name) becomes admin;
    if nobody is left, the group's messages stay stored but no one can see them."""
    db.execute("DELETE FROM group_members WHERE group_id=? AND name=?", (group_id, name))
    db.execute("DELETE FROM pins WHERE name=? AND chat=?", (name, f"g:{group_id}"))   # can't keep a group pinned you're not in
    left = sorted(members_of(group_id))
    row = db.execute("SELECT admin FROM groups WHERE id=?", (group_id,)).fetchone()
    if row and row[0] == name:
        db.execute("UPDATE groups SET admin=? WHERE id=?", (left[0] if left else None, group_id))
    db.commit()


# ---------- avatars ----------
AVATARS = ("bubble", "girl", "boy", "fish", "cat", "robot", "alien")      # bubble = "Chatty", the default
# The first default was a stick man; anyone who picked it gets Chatty instead.
db.execute("UPDATE users SET avatar='bubble' WHERE avatar='stickman'")
db.commit()

def set_avatar(name, avatar):
    db.execute("UPDATE users SET avatar=? WHERE name=?", (avatar, name))
    db.commit()

def avatars():
    """{name: avatar} for everyone who has chosen one."""
    return {r[0]: r[1] for r in db.execute("SELECT name, avatar FROM users WHERE avatar IS NOT NULL")}


# ---------- status (like WhatsApp): a text and/or a photo, visible to everyone for 24 hours ----------
STATUS_LIFETIME = 24 * 3600

def _status_row(r):
    return dict(id=r[0], owner=r[1], text=r[2] or "", image=r[3] or "", bg=r[4] or "", ts=r[5])

def add_status(owner, text, image, bg):
    ts = time.time()
    cur = db.execute("INSERT INTO statuses(owner,text,image,bg,ts) VALUES(?,?,?,?,?)", (owner, text, image, bg, ts))
    db.commit()
    return _status_row((cur.lastrowid, owner, text, image, bg, ts))

def active_statuses():
    """Statuses from the last 24 hours, oldest first. Older ones are deleted here."""
    cutoff = time.time() - STATUS_LIFETIME
    db.execute("DELETE FROM statuses WHERE ts<?", (cutoff,))
    db.commit()
    return [_status_row(r) for r in db.execute(
        "SELECT id,owner,text,image,bg,ts FROM statuses ORDER BY id")]

def delete_status(owner, status_id):
    """Delete one of your own statuses. Returns True if something was deleted."""
    cur = db.execute("DELETE FROM statuses WHERE id=? AND owner=?", (status_id, owner))
    db.commit()
    return cur.rowcount > 0


# ---------- pinned chats: at most MAX_PINS per user, kept on the server so every phone shows the same ----------
MAX_PINS = 2

def pins_for(name):
    return [r[0] for r in db.execute("SELECT chat FROM pins WHERE name=? ORDER BY ts", (name,))]

def set_pin(name, chat, pinned):
    """Pin or unpin one chat key ("all", "u:Sara", "g:3"). Returns None, or the reason it was refused."""
    if not pinned:
        db.execute("DELETE FROM pins WHERE name=? AND chat=?", (name, chat))
    elif chat not in pins_for(name):
        if len(pins_for(name)) >= MAX_PINS:
            return f"you can pin only {MAX_PINS} chats"
        db.execute("INSERT INTO pins(name, chat, ts) VALUES(?,?,?)", (name, chat, time.time()))
    db.commit()
    return None
