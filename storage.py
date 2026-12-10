"""Database layer: messages, users and groups (SQLite). Imports nothing from this project."""
import sqlite3, time

db = sqlite3.connect("chat.db", check_same_thread=False)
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
db.commit()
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

def history_after(last_id):
    return db.execute("SELECT id,sender,text,ts FROM messages WHERE id>? ORDER BY id",
                      (last_id,)).fetchall()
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

def register_user(name):
    """Remember everyone who ever joined, not only who is online."""
    db.execute("INSERT OR IGNORE INTO users(name) VALUES(?)", (name,))
    db.commit()

def all_users():
    return [r[0] for r in db.execute("SELECT name FROM users ORDER BY name")]

def groups_for(name):
    """Groups this user belongs to, as a list of dicts."""
    rows = db.execute(
        "SELECT g.id, g.name FROM groups g JOIN group_members m ON m.group_id=g.id "
        "WHERE m.name=? ORDER BY g.id", (name,)).fetchall()
    return [dict(id=r[0], name=r[1], members=sorted(members_of(r[0]))) for r in rows]

def create_group(creator, group_name, members):
    """Make a group; the creator is always a member. Returns the new group id."""
    cur = db.execute("INSERT INTO groups(name) VALUES(?)", (group_name,))
    gid = cur.lastrowid
    for m in set(members) | {creator}:
        db.execute("INSERT OR IGNORE INTO group_members(group_id,name) VALUES(?,?)", (gid, m))
    db.commit()
    return gid
