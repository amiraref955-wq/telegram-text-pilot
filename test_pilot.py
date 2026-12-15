import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
import threading
import unittest
from unittest.mock import patch

from cryptography.fernet import Fernet

from adapters import SAFE_ERROR
from store import BUDGET_ERROR, RATE_ERROR
import bot
from adapters import TransportError

ROOT = Path(__file__).resolve().parent
GROUP = -100100


def message(uid, text, chat=GROUP, user=101, topic=0, **extra):
    body = {"message_id": uid, "date": 1780000000, "text": text,
            "chat": {"id": chat, "type": "private" if chat > 0 else "supergroup"},
            "from": {"id": user, "is_bot": False}, **extra}
    if topic:
        body["message_thread_id"] = topic
    return {"update_id": uid, "message": body}


class PilotTest(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.directory = Path(temp.name)
        self.db = self.directory / "test.sqlite"
        self.env = {**os.environ, "DB_PATH": str(self.db), "MODEL_MODE": "mock",
                    "DATA_KEY": Fernet.generate_key().decode(), "OWNER_ID": "101",
                    "TEST_GROUP_IDS": str(GROUP), "USER_PER_MINUTE": "50",
                    "USER_PER_DAY": "50", "CHAT_PER_MINUTE": "50", "DAY_BUDGET_UNITS": "50",
                    "MONTH_BUDGET_UNITS": "50", "CALL_BUDGET_UNITS": "1",
                    "BOT_ALIAS": "پسته", "QUEUE_LIMIT": "50"}

    def run_fixture(self, batches, fail_sends=(), **changes):
        fixture = self.directory / "updates.json"
        fixture.write_text(json.dumps({"batches": batches, "fail_sends": fail_sends}))
        proc = subprocess.run([sys.executable, str(ROOT / "bot.py"), "--fixture", str(fixture)],
                              env={**self.env, **changes}, capture_output=True,
                              text=True, check=True, timeout=15)
        return json.loads(proc.stdout), proc.stderr

    def query(self, sql, args=()):
        with sqlite3.connect(self.db) as db:
            return db.execute(sql, args).fetchall()

    def update(self, sql, args=()):
        with sqlite3.connect(self.db) as db:
            db.execute(sql, args)

    def test_triggers_consent_and_duplicate_through_entrypoint(self):
        secret = "private-unaddressed-text"
        mention = message(7, "😀 @PILOTBOT سلام",
                          entities=[{"type": "mention", "offset": 3, "length": 9}])
        result, log = self.run_fixture([
            [message(1, secret), message(2, "/ask@PilotBot سرّ", chat=-101),
             message(3, "/start", chat=102, user=102), message(4, "/ask@OtherBot hi"),
             message(5, "/ask@PilotBot pre-consent-marker"), message(6, "/agree@PilotBot")],
            [mention, mention, message(8, "پسته، سلام"), message(9, "سلام", topic=3,
                     reply_to_message={"from": {"id": 99}}), message(10, "/ask@PilotBot سلام")],
            [mention],
        ])
        self.assertEqual([s["reply_parameters"]["message_id"] for s in result["sent"]],
                         [5, 6, 7, 8, 9, 10])
        self.assertEqual(result["sent"][4]["message_thread_id"], 3)
        self.assertEqual(result["offsets"][:3], [0, 7, 11])
        self.assertEqual(self.query("SELECT count(*) FROM usage"), [(3,)])
        self.assertEqual(self.query("SELECT count(*) FROM turns"), [(0,)])
        self.assertNotIn(secret, log)
        self.assertNotIn(secret.encode(), self.db.read_bytes())
        self.assertNotIn(b"pre-consent-marker", self.db.read_bytes())

    def test_scoped_memory_forget_and_revoke(self):
        marker = "encryption-marker"
        batches = [[message(1, "/agree@PilotBot"), message(2, "/memory@PilotBot"),
                    message(3, "/ask@PilotBot " + marker)],
                   [message(4, "/ask@PilotBot same")],
                   [message(5, "/agree@PilotBot", topic=7),
                    message(6, "/ask@PilotBot other", topic=7),
                    message(7, "/agree@PilotBot", user=102),
                    message(8, "/ask@PilotBot other", user=102),
                    message(9, "/agree", chat=101), message(10, "other", chat=101)]]
        result, _ = self.run_fixture(batches)
        texts = {s["reply_parameters"]["message_id"]: s["text"] for s in result["sent"]}
        self.assertIn("ادامه", texts[4])
        for uid in (3, 6, 8, 10):
            self.assertIn("گرفتم چی گفتی", texts[uid])
        self.assertEqual(self.query("SELECT count(*) FROM turns"), [(2,)])
        self.assertNotIn(marker.encode(), self.db.read_bytes())
        result, _ = self.run_fixture([
            [message(11, "/ask@PilotBot cancelled"), message(12, "/forget@PilotBot")],
            [message(13, "/ask@PilotBot new"), message(14, "/revoke@PilotBot")],
        ])
        self.assertEqual([s["reply_parameters"]["message_id"] for s in result["sent"]], [12, 14])
        self.assertEqual(self.query("SELECT count(*) FROM turns"), [(0,)])
        self.assertEqual(self.query("SELECT count(*) FROM scopes WHERE scope='-100100/0/101'"), [(0,)])

    def test_rate_and_budget(self):
        result, _ = self.run_fixture([
            [message(1, "/agree@PilotBot"), message(2, "/ask@PilotBot a"),
             message(3, "/ask@PilotBot b"), message(4, "/ask@PilotBot c")],
        ], DAY_BUDGET_UNITS="1", USER_PER_MINUTE="2")
        self.assertEqual([s["text"] for s in result["sent"]][2:], [BUDGET_ERROR, RATE_ERROR])
        self.assertEqual(self.query("SELECT sum(units) FROM usage"), [(1,)])

    def test_failures_and_restart(self):
        result, stderr = self.run_fixture([
            [message(1, "/agree@PilotBot"), message(2, "/ask@PilotBot fixture-model-error"),
             message(3, "/ask@PilotBot uncertain")],
        ], fail_sends=[3])
        self.assertEqual(result["sent"][1]["text"], SAFE_ERROR)
        self.assertNotIn("fixture-model-error", stderr)
        self.assertIn("telegram_delivery_unconfirmed", stderr)
        self.update("UPDATE jobs SET state='sending' WHERE id=3")
        result, _ = self.run_fixture([[message(3, "/ask@PilotBot uncertain")]])
        self.assertEqual(result["sent"], [])
        self.assertEqual(self.query("SELECT state FROM jobs WHERE id=3"), [("unknown",)])
        self.assertEqual(self.query("SELECT count(*) FROM usage"), [(2,)])

    def test_recovered_queued_job_and_model_in_flight(self):
        self.run_fixture([[message(1, "/agree@PilotBot")]])
        cipher = Fernet(self.env["DATA_KEY"].encode())
        import time
        for uid, state in [(2, "queued"), (3, "running")]:
            self.update("INSERT INTO jobs VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                        (uid, GROUP, 0, 101, uid, f"{GROUP}/0/101", int(time.time()),
                         "model", state, cipher.encrypt(b"recovery"), None))
        result, _ = self.run_fixture([])
        self.assertIn("گرفتم چی گفتی", result["sent"][0]["text"])
        self.assertEqual(result["sent"][1]["text"], SAFE_ERROR)
        self.assertEqual(self.query("SELECT count(*) FROM usage"), [(1,)])

    def run_worker(self, reply, **changes):
        handlers = {}
        with patch.dict(os.environ, {**self.env, "TELEGRAM_BOT_TOKEN": "999:synthetic", **changes},
                        clear=True), patch.object(sys, "argv", ["bot.py"]), patch(
            "bot.signal.signal", side_effect=lambda sig, handler: handlers.update({sig: handler})
        ), patch("adapters.post_json", side_effect=lambda url, body, *_:
                   reply(url.rsplit("/", 1)[-1], body, handlers)):
            with self.assertLogs("pilot", level="INFO") as logs:
                result = bot.main()
        return result, "\n".join(logs.output)

    def test_bad_configuration_and_webhook_block_startup(self):
        def unexpected(*_):
            self.fail("invalid configuration reached transport")

        status, logs = self.run_worker(unexpected, OWNER_ID="secret-owner-marker")
        self.assertEqual(status, 1)
        self.assertIn("category=invalid_config field=OWNER_ID", logs)
        self.assertNotIn("secret-owner-marker", logs)

        def webhook(method, _, __):
            result = {"id": 99, "username": "PilotBot"} if method == "getMe" else {
                "url": "https://example.invalid/secret-webhook-marker",
            }
            self.assertIn(method, {"getMe", "getWebhookInfo"})
            return {"ok": True, "result": result}

        status, logs = self.run_worker(webhook)
        self.assertEqual(status, 1)
        self.assertIn("stage=webhook_check category=webhook_active", logs)
        self.assertNotIn("secret-webhook-marker", logs)
        self.assertNotIn("pilot_ready", logs)

    def test_worker_poll_conflict_recovers_filters_owner_and_reports_delivery(self):
        attempted_delivery = threading.Event()
        attempts = []
        polls = 0

        def telegram(method, body, handlers):
            nonlocal polls
            if method == "getMe":
                result = {"id": 99, "username": "PilotBot"}
            elif method == "getWebhookInfo":
                result = {"url": ""}
            elif method == "getUpdates":
                polls += 1
                if polls == 1:
                    return {"ok": False, "error_code": 409, "description": "secret-description"}
                if polls == 2:
                    result = [message(1, "private-marker", chat=847239, user=847239),
                              message(2, "/privacy", chat=101)]
                else:
                    self.assertTrue(attempted_delivery.wait(5))
                    handlers[bot.signal.SIGTERM]()
                    result = []
            elif method == "sendMessage":
                attempts.append(body)
                attempted_delivery.set()
                raise TransportError("timeout")
            else:
                self.fail("unexpected Telegram method")
            return {"ok": True, "result": result}

        status, logs = self.run_worker(telegram, TEST_GROUP_IDS="")
        self.assertEqual(status, 0)
        self.assertEqual([item["chat_id"] for item in attempts], [101])
        self.assertIn("category=polling_conflict", logs)
        self.assertIn("pilot_ready stage=polling", logs)
        self.assertIn("reason=owner_only", logs)
        self.assertIn("telegram_delivery_unconfirmed category=timeout", logs)
        for secret in ("847239", "synthetic", "private-marker", "secret-description"):
            self.assertNotIn(secret, logs)


if __name__ == "__main__":
    unittest.main()

