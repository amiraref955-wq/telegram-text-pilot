"""Run the Telegram text pilot or replay synthetic Telegram updates."""
import argparse
from dataclasses import dataclass
import fcntl
import json
import logging
import os
from pathlib import Path
import re
import signal
import sqlite3
import sys
import threading
import time
import unicodedata

from cryptography.fernet import Fernet
from adapters import (
    CompatibleTextModel, FixtureTelegram, MAX_OUTPUT, MockModel, ModelError,
    SAFE_ERROR, Telegram, TransportError,
)
from store import COMMANDS, Store

LOG = logging.getLogger("pilot")
COMMAND_PATTERN = re.compile(r"^/([a-zA-Z]+)(?:@([A-Za-z0-9_]+))?(?:\s+|$)")
LOCAL_COMMANDS = {*COMMANDS, "memory"}
BAD_OUTPUT = re.compile(r"\b(?:کیر|کسکش|جنده|کص|گوه|کثافت|هرزه|کون|حرومزاده)\b")


class ConfigError(ValueError):
    pass


def number(name, default, minimum=1):
    try:
        value = int(os.getenv(name, default))
    except ValueError:
        raise ConfigError(name) from None
    if value < minimum:
        raise ConfigError(name)
    return value


@dataclass(frozen=True)
class Config:
    owner: int
    groups: set[int]
    alias: str
    db: Path
    user_minute: int
    user_day: int
    chat_minute: int
    day_budget: int
    month_budget: int
    call_units: int
    queue_limit: int

    @classmethod
    def load(cls, fixture):
        try:
            groups = {int(value) for value in os.getenv(
                "TEST_GROUP_IDS", "-100100" if fixture else ""
            ).split(",") if value.strip()}
        except ValueError:
            raise ConfigError("TEST_GROUP_IDS") from None
        alias = os.getenv("BOT_ALIAS", "پسته").strip()
        if any(chat >= 0 for chat in groups):
            raise ConfigError("TEST_GROUP_IDS")
        if len(alias) > 40:
            raise ConfigError("BOT_ALIAS")
        return cls(number("OWNER_ID", 101 if fixture else ""), groups, alias,
                   Path(os.getenv("DB_PATH", "data/pilot.sqlite3")),
                   number("USER_PER_MINUTE", 5), number("USER_PER_DAY", 30),
                   number("CHAT_PER_MINUTE", 15), number("DAY_BUDGET_UNITS", 60, 0),
                   number("MONTH_BUDGET_UNITS", 1000, 0),
                   number("CALL_BUDGET_UNITS", 1), number("QUEUE_LIMIT", 50))


def normalize(value):
    return unicodedata.normalize("NFKC", value).translate(
        str.maketrans({"ي": "ی", "ك": "ک", "\u200c": " ", "\u200d": None})
    )


def mention_span(text, entity, username):
    if not isinstance(entity, dict) or entity.get("type") != "mention":
        return None
    offset, length = entity.get("offset"), entity.get("length")
    if type(offset) is not int or type(length) is not int or offset < 0 or length <= 0:
        return None
    raw = text.encode("utf-16-le")
    if 2 * (offset + length) > len(raw):
        return None
    try:
        start = len(raw[:2*offset].decode("utf-16-le"))
        value = raw[2*offset:2*(offset+length)].decode("utf-16-le")
    except UnicodeDecodeError:
        return None
    if value.casefold() == "@" + username.casefold():
        return start, start + len(value)
    return None


def classify(update, bot_id, username, config, allowed):
    msg = update.get("message")
    if not isinstance(msg, dict) or msg.get("sender_chat"):
        return None
    chat, author = msg.get("chat") or {}, msg.get("from") or {}
    text = msg.get("text")
    if (not isinstance(text, str) or not text.strip() or len(text) > 1200
            or author.get("is_bot") is not False or msg.get("via_bot") or msg.get("forward_origin")):
        return None
    chat_id, user_id, message_id = chat.get("id"), author.get("id"), msg.get("message_id")
    if any(type(value) is not int for value in (chat_id, user_id, message_id)):
        return None
    if user_id <= 0 or message_id <= 0:
        return None
    topic = msg.get("message_thread_id", 0)
    if type(topic) is not int or topic < 0:
        return None
    private = chat.get("type") == "private"
    if private:
        if chat_id != config.owner or user_id != config.owner:
            return None
    elif chat.get("type") not in {"group", "supergroup"} or chat_id not in allowed:
        return None
    cmd = COMMAND_PATTERN.match(text)
    if cmd:
        command, target = cmd.group(1).lower(), cmd.group(2)
        if (target and target.casefold() != username.casefold()) or (not private and not target):
            return None
        if command in LOCAL_COMMANDS:
            return chat_id, topic, user_id, message_id, command, ""
        if command == "ask" and text[cmd.end():].strip():
            return chat_id, topic, user_id, message_id, "", text[cmd.end():].strip()
        return None
    if text.lstrip().startswith("/"):
        return None
    reply_author = ((msg.get("reply_to_message") or {}).get("from") or {}).get("id")
    spans = {span for entity in msg.get("entities", [])
             if (span := mention_span(text, entity, username))}
    for start, end in sorted(spans, reverse=True):
        text = text[:start] + " " + text[end:]
    text = text.strip()
    alias = re.match(r"^" + re.escape(normalize(config.alias)) +
                     r"(?=$|[\s،,:؛!؟?])[\s،,:؛!؟?]*", normalize(text),
                     re.IGNORECASE) if config.alias else None
    if not (private or reply_author == bot_id or spans or alias):
        return None
    if alias:
        text = normalize(text)[alias.end():].strip()
    return (chat_id, topic, user_id, message_id, "", text) if text else None


class Pilot:
    def __init__(self, config, store, telegram, model, bot_id, username, groups):
        self.config, self.store, self.telegram, self.model = config, store, telegram, model
        self.bot_id, self.username, self.groups = bot_id, username, groups
        self.stop = threading.Event()
        self.worker_failed = False
        self.owner_filter_reported = False

    def ingest(self, batch):
        ids, events = [], {}
        for update in sorted((u for u in batch if isinstance(u, dict)
                              and type(u.get("update_id")) is int), key=lambda u: u["update_id"]):
            uid = update["update_id"]
            ids.append(uid)
            member = update.get("my_chat_member")
            if isinstance(member, dict):
                chat = member.get("chat", {}).get("id")
                if chat in self.config.groups:
                    status = member.get("new_chat_member", {}).get("status")
                    if status == "member":
                        self.groups.add(chat)
                    else:
                        self.groups.discard(chat)
                        self.store.disable_group(chat)
                        events = {key: evt for key, evt in events.items() if evt[0] != chat}
                continue
            event = classify(update, self.bot_id, self.username, self.config, self.groups)
            if event:
                events[uid] = event
            elif not self.owner_filter_reported:
                msg = update.get("message")
                if isinstance(msg, dict):
                    chat = msg.get("chat") or {}
                    author = msg.get("from") or {}
                    if (chat.get("type") == "private" and author.get("is_bot") is False
                            and isinstance(msg.get("text"), str)
                            and (chat.get("id") != self.config.owner
                                 or author.get("id") != self.config.owner)):
                        LOG.info("telegram_input_ignored reason=owner_only")
                        self.owner_filter_reported = True
        self.store.ingest(ids, events)

    def work_once(self):
        action = self.store.claim()
        if action is None:
            return False
        kind, job, history = action
        if kind == "budget":
            return True
        if kind == "generate":
            try:
                context = [(role, self.store.decrypt(row[column])) for row in history
                           for role, column in (("user", "prompt"), ("assistant", "reply"))]
                reply = self.model.answer(self.store.decrypt(job["prompt"]), context).strip()
                if not reply or BAD_OUTPUT.search(normalize(reply)) or any(
                        unicodedata.category(c) == "Cc" and c not in "\n\t" for c in reply):
                    raise ModelError()
                if len(reply) > MAX_OUTPUT:
                    reply = reply[:MAX_OUTPUT-1].rstrip() + "…"
                self.store.generated(job["id"], reply, True)
            except ModelError:
                LOG.warning("model_response_unavailable")
                self.store.generated(job["id"], SAFE_ERROR, False)
            return True
        payload = {
            "chat_id": job["chat"], "text": self.store.decrypt(job["reply"]),
            "reply_parameters": {"message_id": job["message"]},
            "link_preview_options": {"is_disabled": True},
        }
        if job["topic"]:
            payload["message_thread_id"] = job["topic"]
        try:
            self.telegram.send(payload)
            self.store.delivered(job["id"], True)
        except TransportError as error:
            LOG.warning("telegram_delivery_unconfirmed category=%s", error.category)
            self.store.delivered(job["id"], False)
        return True

    def worker(self):
        try:
            while not self.stop.is_set():
                if not self.work_once():
                    self.stop.wait(0.5)
        except Exception as error:
            LOG.error("worker_stopped category=%s", failure_category(error))
            self.worker_failed = True
            self.stop.set()

    def run(self, fixture):
        if fixture:
            while (batch := self.telegram.updates(self.store.offset())) is not None:
                self.ingest(batch)
                while self.work_once():
                    pass
            while self.work_once():
                pass
            print(json.dumps({"sent": self.telegram.sent, "offsets": self.telegram.offsets},
                             ensure_ascii=False))
            return
        worker = threading.Thread(target=self.worker)
        worker.start()
        ready = False
        last_error = None
        last_report = 0.0
        LOG.info("pilot_not_ready stage=polling reason=awaiting_first_poll")
        try:
            while not self.stop.is_set():
                try:
                    batch = self.telegram.updates(self.store.offset())
                    if not self.stop.is_set():
                        self.ingest(batch)
                        if not ready:
                            LOG.info("pilot_ready stage=polling")
                            ready = True
                            last_error = None
                except TransportError as error:
                    now = time.monotonic()
                    if ready or error.category != last_error or now - last_report >= 60:
                        LOG.warning("telegram_poll_unavailable status=not_ready category=%s",
                                    error.category)
                        last_error, last_report = error.category, now
                    ready = False
                    self.stop.wait(3)
        finally:
            self.stop.set()
            worker.join()
        if self.worker_failed:
            raise RuntimeError()


def failure_category(error):
    if isinstance(error, TransportError):
        return error.category
    if isinstance(error, BlockingIOError):
        return "instance_locked"
    if isinstance(error, sqlite3.Error):
        return "database_error"
    if isinstance(error, OSError):
        return "filesystem_error"
    if isinstance(error, ValueError):
        return "invalid_value"
    return "internal_error"


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--fixture", type=Path, help="Replay synthetic Bot API batches offline")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    os.umask(0o077)
    stage = "configuration"
    LOG.info("pilot_starting stage=%s", stage)
    try:
        config = Config.load(args.fixture)
        mode = os.getenv("MODEL_MODE", "mock")
        if mode not in {"mock", "compatible"} or (args.fixture and mode != "mock"):
            raise ConfigError("MODEL_MODE")
        key = os.getenv("DATA_KEY", "").encode()
        try:
            Fernet(key)
        except ValueError:
            raise ConfigError("DATA_KEY") from None
        model = MockModel()
        if mode == "compatible":
            if "CALL_BUDGET_UNITS" not in os.environ:
                raise ConfigError("CALL_BUDGET_UNITS")
            try:
                model = CompatibleTextModel(
                    os.getenv("MODEL_ENDPOINT", ""), os.getenv("MODEL_KEY", ""),
                    os.getenv("MODEL_NAME", ""), number("MODEL_MAX_TOKENS", 180))
            except ConfigError:
                raise
            except ValueError:
                raise ConfigError("MODEL_ENDPOINT/MODEL_KEY/MODEL_NAME") from None
        if not args.fixture:
            try:
                telegram = Telegram(os.getenv("TELEGRAM_BOT_TOKEN", ""))
            except ValueError:
                raise ConfigError("TELEGRAM_BOT_TOKEN") from None
        stage = "instance_lock"
        config.db.parent.mkdir(parents=True, exist_ok=True)
        with config.db.with_suffix(config.db.suffix + ".lock").open("a") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            if args.fixture:
                stage = "fixture"
                telegram = FixtureTelegram(args.fixture)
                bot_id, username, groups = 99, "PilotBot", config.groups.copy()
            else:
                stage = "telegram_identity"
                bot_id, username = telegram.identity()
                stage = "webhook_check"
                telegram.check_polling()
                stage = "group_membership"
                groups = telegram.allowed_groups(config.groups, bot_id)
                if groups != config.groups:
                    LOG.warning("configured_groups_unavailable")
            stage = "database"
            store = Store(config.db, key, config, bot_id)
            store.prune_destinations(config.owner, groups)
            pilot = Pilot(config, store, telegram, model, bot_id, username, groups)
            for sig in (signal.SIGTERM, signal.SIGINT):
                signal.signal(sig, lambda *_: pilot.stop.set())
            stage = "runtime"
            pilot.run(bool(args.fixture))
        return 0
    except ConfigError as error:
        LOG.error("pilot_failed status=not_ready stage=configuration category=invalid_config field=%s",
                  error.args[0])
        return 1
    except Exception as error:
        LOG.error("pilot_failed status=not_ready stage=%s category=%s", stage,
                  failure_category(error))
        return 1


if __name__ == "__main__":
    sys.exit(main())

