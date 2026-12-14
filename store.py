"""SQLite queue, scope data and conservative request accounting."""
import calendar
import sqlite3
import time
from contextlib import contextmanager

from cryptography.fernet import Fernet

from adapters import SAFE_ERROR

DAY = 86400
MAX_AGE = 300
HELP = (
    "برای جواب متنی، پیام خطاب‌شده‌ات به سرویس متن تنظیم‌شده فرستاده می‌شه. "
    "ورودی و جواب تا پایان کار در صف رمزگذاری می‌شن. /agree برای رضایت، "
    "/memory برای روشن یا خاموش کردن حافظهٔ ۲۴ ساعته، /forget برای پاک‌کردن همین محدوده، "
    "/revoke برای لغو رضایت و /cancel برای لغو کار در حال پردازش."
)
COMMANDS = {
    "start": HELP, "privacy": HELP, "help": HELP,
    "agree": "رضایت برای پردازش متنی در همین گفت‌وگو ثبت شد.",
    "revoke": "رضایت این محدوده لغو و حافظه‌اش پاک شد.",
    "forget": "حافظهٔ این محدوده پاک شد.",
    "cancel": "کارهای متنی در انتظار این محدوده لغو شدند.",
}
RATE_ERROR = "یه کم مکث کنیم 😄 فعلاً به سقف درخواست رسیدی."
BUDGET_ERROR = "سهمیهٔ پردازش متن فعلاً پر شده."
SCHEMA = """
CREATE TABLE IF NOT EXISTS state (key TEXT PRIMARY KEY, value INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS scopes (
  scope TEXT PRIMARY KEY, consent INTEGER NOT NULL DEFAULT 0,
  memory INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS turns (
  id INTEGER PRIMARY KEY, scope TEXT NOT NULL, at INTEGER NOT NULL,
  prompt BLOB NOT NULL, reply BLOB NOT NULL
);
CREATE INDEX IF NOT EXISTS turns_scope ON turns(scope, at, id);
CREATE TABLE IF NOT EXISTS inbox (update_id INTEGER PRIMARY KEY, at INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS jobs (
  id INTEGER PRIMARY KEY, chat INTEGER NOT NULL, topic INTEGER NOT NULL,
  user INTEGER NOT NULL, message INTEGER NOT NULL, scope TEXT NOT NULL,
  at INTEGER NOT NULL, kind TEXT NOT NULL, state TEXT NOT NULL,
  prompt BLOB, reply BLOB
);
CREATE UNIQUE INDEX IF NOT EXISTS reply_target ON jobs(chat, message) WHERE state != 'cancelled';
CREATE INDEX IF NOT EXISTS jobs_queue ON jobs(state, id);
CREATE TABLE IF NOT EXISTS rate (user INTEGER NOT NULL, chat INTEGER NOT NULL, at INTEGER NOT NULL);
CREATE INDEX IF NOT EXISTS rate_user ON rate(user, at);
CREATE INDEX IF NOT EXISTS rate_chat ON rate(chat, at);
CREATE TABLE IF NOT EXISTS usage (at INTEGER NOT NULL, units INTEGER NOT NULL);
CREATE INDEX IF NOT EXISTS usage_at ON usage(at);
CREATE TABLE IF NOT EXISTS notices (scope TEXT PRIMARY KEY, at INTEGER NOT NULL);
"""


class Store:
    def __init__(self, path, key, config, bot_id):
        self.path = path
        self.cipher = Fernet(key)
        self.config = config
        with self.transaction() as db:
            db.executescript(SCHEMA)
        self.bind_bot(bot_id)
        with self.transaction() as db:
            db.execute("""UPDATE jobs SET state='unknown', prompt=NULL, reply=NULL
                          WHERE state='sending'""")
            db.execute("""UPDATE jobs SET state='ready', prompt=NULL, reply=?
                          WHERE state='running'""", (self.encrypt(SAFE_ERROR),))

    @contextmanager
    def transaction(self):
        db = sqlite3.connect(self.path, isolation_level=None, timeout=5)
        try:
            db.row_factory = sqlite3.Row
            db.execute("PRAGMA journal_mode=WAL")
            db.execute("PRAGMA synchronous=FULL")
            db.execute("PRAGMA secure_delete=ON")
            db.execute("BEGIN IMMEDIATE")
            yield db
            db.commit()
        finally:
            db.close()

    def encrypt(self, value):
        return self.cipher.encrypt(value.encode())

    def decrypt(self, value):
        return self.cipher.decrypt(value).decode()

    def bind_bot(self, bot_id):
        with self.transaction() as db:
            db.execute("INSERT OR IGNORE INTO state VALUES ('bot', ?)", (bot_id,))
            if db.execute("SELECT value FROM state WHERE key='bot'").fetchone()[0] != bot_id:
                raise ValueError()

    def prune_destinations(self, owner, groups):
        with self.transaction() as db:
            pending = db.execute("""SELECT DISTINCT chat FROM jobs
                WHERE state IN ('queued','ready','running')""").fetchall()
            for (chat,) in pending:
                if chat != owner and chat not in groups:
                    db.execute("""UPDATE jobs SET state='cancelled', prompt=NULL, reply=NULL
                        WHERE chat=? AND state IN ('queued','ready','running')""", (chat,))

    def offset(self):
        with self.transaction() as db:
            row = db.execute("SELECT value FROM state WHERE key='offset'").fetchone()
            return row[0] if row else 0

    def cleanup(self, db, now):
        for table, ttl in (("turns", DAY), ("inbox", 3*DAY), ("rate", DAY), ("notices", 60)):
            db.execute(f"DELETE FROM {table} WHERE at <= ?", (now - ttl,))
        db.execute("DELETE FROM usage WHERE at <= ?", (now - 32*DAY,))
        db.execute("""UPDATE jobs SET state='expired', prompt=NULL, reply=NULL
                      WHERE at <= ? AND state IN ('queued','ready','running')""", (now - MAX_AGE,))
        db.execute("DELETE FROM jobs WHERE at <= ?", (now - 3*DAY,))

    def disable_group(self, chat):
        with self.transaction() as db:
            db.execute("""UPDATE jobs SET state='cancelled', prompt=NULL, reply=NULL
                          WHERE chat=? AND state IN ('queued','ready','running')""", (chat,))

    def ingest(self, update_ids, events):
        now = int(time.time())
        with self.transaction() as db:
            self.cleanup(db, now)
            for update_id in sorted(set(update_ids)):
                event = events.get(update_id)
                if event and db.execute("INSERT OR IGNORE INTO inbox VALUES(?,?)",
                                        (update_id, now)).rowcount:
                    self.accept(db, update_id, event, now)
            db.execute("INSERT OR REPLACE INTO state VALUES ('offset', ?)",
                       (max(update_ids) + 1 if update_ids else 0,))

    def accept(self, db, update_id, event, now):
        chat, topic, user, message, command, prompt = event
        scope = f"{chat}/{topic}/{user}"
        if db.execute("SELECT 1 FROM jobs WHERE chat=? AND message=?",
                      (chat, message)).fetchone():
            return
        consent, memory = db.execute(
            "SELECT consent, memory FROM scopes WHERE scope=?", (scope,)
        ).fetchone() or (0, 0)
        reply = COMMANDS.get(command)
        if command == "agree":
            db.execute("INSERT OR IGNORE INTO scopes (scope) VALUES (?)", (scope,))
            db.execute("UPDATE scopes SET consent=1 WHERE scope=?", (scope,))
        elif command == "memory" and consent:
            new = 1 - memory
            db.execute("UPDATE scopes SET memory=? WHERE scope=?", (new, scope))
            if not new:
                self.clear(db, scope, True)
            reply = "حافظه روشن شد." if new else "حافظه خاموش و پاک شد."
        elif command in {"forget", "revoke", "cancel"}:
            self.clear(db, scope, command != "cancel")
            if command == "revoke":
                db.execute("DELETE FROM scopes WHERE scope=?", (scope,))
        elif not consent:
            reply = "برای پردازش متنی اول /privacy رو بخون و بعد /agree رو بفرست."
        if db.execute(
            "SELECT count(*) FROM jobs WHERE state IN ('queued','ready','running','sending')"
        ).fetchone()[0] >= self.config.queue_limit:
            return
        if not reply and self.rate_limited(db, user, chat, now):
            reply = RATE_ERROR
        # Throttle local notices and informational commands, without throttling their effects.
        if reply and command not in {"forget", "revoke", "cancel", "agree", "memory"}:
            fresh = db.execute("INSERT OR IGNORE INTO notices VALUES (?,?)", (scope, now))
            if not fresh.rowcount:
                return
        if not reply:
            db.execute("INSERT INTO rate VALUES (?,?,?)", (user, chat, now))
        db.execute("INSERT INTO jobs VALUES (?,?,?,?,?,?,?,?,?,?,?)", (
            update_id, chat, topic, user, message, scope, now,
            "local" if reply else "model", "ready" if reply else "queued",
            None if reply else self.encrypt(prompt), self.encrypt(reply) if reply else None
        ))

    def rate_limited(self, db, user, chat, now):
        for column, value, window, limit in (
            ("user", user, 60, self.config.user_minute),
            ("user", user, DAY, self.config.user_day),
            ("chat", chat, 60, self.config.chat_minute),
        ):
            count = db.execute(f"SELECT count(*) FROM rate WHERE {column}=? AND at>?",
                               (value, now - window)).fetchone()[0]
            if count >= limit:
                return True
        return False

    def clear(self, db, scope, forget):
        if forget:
            db.execute("DELETE FROM turns WHERE scope=?", (scope,))
        db.execute("""UPDATE jobs SET state='cancelled', prompt=NULL, reply=NULL
                      WHERE scope=? AND kind='model'
                        AND state IN ('queued','running','ready')""", (scope,))
        db.execute("UPDATE jobs SET prompt=NULL WHERE scope=? AND state='sending'", (scope,))

    def claim(self):
        now = int(time.time())
        day = now - now % DAY
        utc = time.gmtime(now)
        month = int(calendar.timegm((utc.tm_year, utc.tm_mon, 1, 0, 0, 0)))
        with self.transaction() as db:
            self.cleanup(db, now)
            job = db.execute("""SELECT * FROM jobs WHERE state IN ('queued','ready')
                                ORDER BY id LIMIT 1""").fetchone()
            if not job:
                return None
            if job["state"] == "ready":
                db.execute("UPDATE jobs SET state='sending' WHERE id=?", (job["id"],))
                return "send", job, []
            for start, cap in ((day, self.config.day_budget), (month, self.config.month_budget)):
                used = db.execute("SELECT coalesce(sum(units),0) FROM usage WHERE at>=?",
                                  (start,)).fetchone()[0]
                if used + self.config.call_units > cap:
                    db.execute("UPDATE jobs SET state='ready', prompt=NULL, reply=? WHERE id=?",
                               (self.encrypt(BUDGET_ERROR), job["id"]))
                    return "budget", job, []
            db.execute("INSERT INTO usage VALUES (?,?)", (now, self.config.call_units))
            db.execute("UPDATE jobs SET state='running' WHERE id=?", (job["id"],))
            history = db.execute("""
                SELECT prompt, reply FROM turns WHERE scope=? ORDER BY id DESC LIMIT 6
            """, (job["scope"],)).fetchall()
            return "generate", job, list(reversed(history))

    def generated(self, job_id, reply, success):
        with self.transaction() as db:
            db.execute("""UPDATE jobs SET state='ready', reply=?,
                          prompt=CASE WHEN ? THEN prompt ELSE NULL END
                          WHERE id=? AND state='running'""",
                       (self.encrypt(reply), success, job_id))

    def delivered(self, job_id, success):
        now = int(time.time())
        with self.transaction() as db:
            job = db.execute("SELECT * FROM jobs WHERE id=? AND state='sending'",
                             (job_id,)).fetchone()
            if not job:
                return
            if success and job["prompt"] is not None and db.execute(
                "SELECT 1 FROM scopes WHERE scope=? AND consent=1 AND memory=1",
                (job["scope"],)
            ).fetchone():
                db.execute("INSERT INTO turns(scope,at,prompt,reply) VALUES (?,?,?,?)",
                           (job["scope"], now, job["prompt"], job["reply"]))
                db.execute("""DELETE FROM turns WHERE scope=? AND id NOT IN
                    (SELECT id FROM turns WHERE scope=? ORDER BY id DESC LIMIT 6)""",
                           (job["scope"], job["scope"]))
            db.execute("UPDATE jobs SET state=?, prompt=NULL, reply=NULL WHERE id=?",
                       ("sent" if success else "unknown", job_id))

