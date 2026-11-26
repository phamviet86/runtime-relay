from contextlib import contextmanager
from pathlib import Path
import sqlite3
import struct
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch
from uuid import uuid4

from codex_app_server import steer
from gateway import Mailbox, handle
from team import pump


class SteerPolicyTest(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.db = self.root / "mailbox.sqlite"
        self.socket = self.root / "private.sock"
        self.sender = Mailbox(self.db, "claude")
        self.recipient = Mailbox(self.db, "codex")
        self.sid = str(uuid4())
        self.sender.register(self.root, str(uuid4()))
        self.recipient.register(self.root, self.sid)
        check = patch.object(Mailbox, "verify_socket")
        check.start()
        self.addCleanup(check.stop)
        self.recipient.configure_route("queue", self.socket)

    def fields(self, delivery="queue"):
        return {"message_id": str(uuid4()), "destination": "codex", "body": "test only",
                "delivery": delivery}

    def test_schema_and_permission_and_idempotence(self):
        tools = handle(self.sender, {"method": "tools/list"})["tools"]
        schema = next(tool["inputSchema"] for tool in tools if tool["name"] == "send")
        self.assertNotIn("delivery", schema["required"])
        self.assertEqual(schema["properties"]["delivery"]["enum"], ["queue", "steer"])
        request = self.fields("steer")
        with self.assertRaisesRegex(ValueError, "not authorized"):
            self.sender.call("send", request)
        self.recipient.configure_steer("claude", True)
        stranger = Mailbox(self.db, "claude-other")
        stranger.register(self.root, str(uuid4()), "claude")
        with self.assertRaisesRegex(ValueError, "not authorized"):
            stranger.call("send", request)
        self.assertTrue(self.sender.call("send", request).get("created", False))
        self.assertFalse(self.sender.call("send", request).get("created", False))
        with self.assertRaisesRegex(ValueError, "delivery"):
            self.sender.call("send", {**request, "delivery": "queue"})
        with self.assertRaisesRegex(ValueError, "queue or steer"):
            self.sender.call("send", self.fields("invalid"))
        self.recipient.configure_route("queue", self.root / "other.sock")
        with self.assertRaisesRegex(ValueError, "not authorized"):
            self.sender.call("send", self.fields("steer"))

    @patch("native_adapter._codex_queue", return_value=("accepted", "queued"))
    @patch("native_adapter.steer", return_value=("accepted", "steered"))
    def test_prioritize_explicit_message_without_reordering_ordinary_or_notices(self, live, queue):
        self.recipient.configure_steer("claude", True)
        ordinary = [self.fields() for _ in range(2)]
        priority = self.fields("steer")
        for request in (*ordinary, priority):
            self.sender.call("send", request)
        sent = str(uuid4())
        self.recipient.call("send", {"message_id": sent, "destination": "claude", "body": "ordinary"})
        claim = self.sender.call("claim", {"message_id": sent})
        self.sender.call("reply", {"message_id": sent, "claim_token": claim["claim_token"], "result": "done"})
        notice = next(e["detail"] for e in self.recipient.call("status", {"message_id": sent})["events"]
                      if e["event"] == "reply_notice_stored")
        results = pump(self.db, 1, False, 5, auto=True) + pump(self.db, 5, False, 5, auto=True)
        self.assertEqual([r["message_id"] for r in results],
                         [priority["message_id"], *(r["message_id"] for r in ordinary), notice])
        self.assertEqual([call.args[2] for call in queue.call_args_list],
                         [*(r["message_id"] for r in ordinary), notice])
        self.assertIn(priority["message_id"], live.call_args.args[3])
        self.assertNotIn(priority["body"], live.call_args.args[3])
        self.assertEqual(pump(self.db, 5, False, 5, auto=True), [])
        live.assert_called_once()

    @patch("native_adapter._codex_queue", return_value=("accepted", "queued"))
    @patch("native_adapter.steer", side_effect=[("uncertain", "timeout"), ("fallback", "stale turn")])
    def test_uncertain_is_not_queued_or_retried_and_definite_rejection_falls_back(self, live, queue):
        self.recipient.configure_steer("claude", True)
        first, later = self.fields("steer"), self.fields("steer")
        self.sender.call("send", first)
        self.sender.call("send", later)
        result = pump(self.db, 5, False, 5, auto=True)
        self.assertEqual([(r["message_id"], r["transport"]) for r in result],
                         [(first["message_id"], "uncertain")])
        queue.assert_not_called()
        result = pump(self.db, 5, False, 5, auto=True)
        self.assertEqual([(r["message_id"], r["transport"]) for r in result],
                         [(later["message_id"], "accepted")])
        self.assertEqual(queue.call_args.args[2], later["message_id"])
        self.assertEqual(pump(self.db, 5, False, 5, auto=True), [])
        self.assertEqual(live.call_count, 2)
        queue.assert_called_once()

    @patch("native_adapter.steer")
    @patch("native_adapter._codex_queue")
    def test_revoked_grant_never_dispatches_steer(self, queue, live):
        self.recipient.configure_steer("claude", True)
        message = self.fields("steer")
        self.sender.call("send", message)
        self.recipient.configure_steer("claude", False)
        self.assertEqual(pump(self.db, 5, False, 5, auto=True)[0]["transport"], "unavailable")
        queue.assert_not_called()
        live.assert_not_called()
        self.assertFalse(self.sender.call("send", message).get("created", False))

    def test_upgrade_v022_message_table_preserves_claim_and_defaults_to_queue(self):
        old_db = self.root / "legacy.sqlite"
        mid, token = str(uuid4()), str(uuid4())
        with sqlite3.connect(old_db) as connection:
            connection.execute("""CREATE TABLE messages (
                sender TEXT NOT NULL, message_id TEXT NOT NULL, destination TEXT NOT NULL,
                body TEXT NOT NULL, claim_token TEXT, result TEXT, reply_to TEXT,
                withdrawn INTEGER NOT NULL DEFAULT 0, PRIMARY KEY (sender, message_id))""")
            connection.execute("INSERT INTO messages VALUES ('claude', ?, 'codex', 'legacy', ?, NULL, NULL, 0)",
                               (mid, token))
        migrated_sender = Mailbox(old_db, "claude")
        receiver = Mailbox(old_db, "codex")
        migrated_sender.register(self.root, str(uuid4()))
        receiver.register(self.root, str(uuid4()))
        status = migrated_sender.call("status", {"message_id": mid})
        self.assertEqual((status["state"], status["requested_delivery"]), ("claimed", "queue"))
        self.assertFalse(migrated_sender.call("send", {"message_id": mid, "body": "legacy",
                                                       "destination": "codex"}).get("created", False))
        self.assertEqual(receiver.call("reply", {"message_id": mid, "claim_token": token,
                                                "result": "legacy complete"})["state"], "completed")


class SteerProtocolTest(unittest.TestCase):
    def simulate(self, thread_status, steer_response, *, destination=None):
        requests = []
        sid, turn = "thread-123", "turn-123"

        @contextmanager
        def client(_socket, timeout):
            def wait(_predicate):
                req = requests[-1]
                method = req["method"]
                if method == "turn/steer":
                    if isinstance(steer_response, Exception):
                        raise steer_response
                    return steer_response
                return {"result": {
                    "initialize": {},
                    "thread/read": {"thread": {"id": destination or sid, "cwd": "/tmp", "status": thread_status}},
                    "thread/turns/list": {"data": [{"id": turn, "status": "inProgress"}]},
                }[method]}
            yield requests.append, wait

        with patch("codex_app_server.client", client):
            result = steer("/tmp/test.sock", sid, "/tmp", "fake ID only", 1)
        return result, requests

    def test_active_expected_id_and_known_race(self):
        status = {"type": "active", "activeFlags": []}
        accepted, requests = self.simulate(status, {"result": {"turnId": "turn-123"}})
        self.assertEqual(accepted[0], "accepted")
        self.assertEqual(requests[-1]["params"], {"threadId": "thread-123", "expectedTurnId": "turn-123",
                                                "input": [{"type": "text", "text": "fake ID only"}]})
        mismatch = {"error": {"code": -32600, "message": "expected active turn id `turn-123` but found `next`"}}
        self.assertEqual(self.simulate(status, mismatch)[0][0], "fallback")
        ended = {"error": {"code": -32600, "message": "no active turn to steer"}}
        self.assertEqual(self.simulate(status, ended)[0][0], "fallback")

    def test_idle_waiting_wrong_thread_or_ambiguous_response(self):
        for status in ({"type": "idle"}, {"type": "active", "activeFlags": ["waitingOnApproval"]}):
            result, requests = self.simulate(status, AssertionError("must not steer"))
            self.assertEqual(result[0], "fallback")
            self.assertNotIn("turn/steer", [req["method"] for req in requests])
        active = {"type": "active"}
        result, requests = self.simulate(active, AssertionError("must not steer"), destination="wrong")
        self.assertEqual(result[0], "unavailable")
        self.assertNotIn("turn/steer", [req["method"] for req in requests])
        for response in (TimeoutError(), struct.error("truncated frame"), {"result": {"turnId": "other"}},
                         {"error": {"code": -32600, "message": "unknown"}}, {"result": None}):
            self.assertEqual(self.simulate(active, response)[0][0], "uncertain")
