from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from threading import Barrier
from pathlib import Path
import json
import os
import sys
import time
import subprocess
import tempfile
import unittest
from unittest.mock import patch
import uuid

from dispatch import dispatch, recover, session_lock
from gateway import Mailbox, handle
from native_adapter import ADAPTERS, _run, notify
from runtimes import RUNTIMES, Runtime
from team import delivery_state, doctor, messages, pump


class GatewayTest(unittest.TestCase):
    def setUp(self):
        scratch = tempfile.TemporaryDirectory()
        self.addCleanup(scratch.cleanup)
        self.path = Path(scratch.name)
        self.db = self.path / "mailbox.sqlite"
        self.codex = Mailbox(self.db, "codex")
        self.claude = Mailbox(self.db, "claude")
        self.sid, self.mid = (str(uuid.uuid4()) for _ in range(2))
        self.claude.register(self.path, self.sid)
        self.codex.register(self.path, str(uuid.uuid4()))
        self.fields = {"message_id": self.mid, "destination": "claude", "body": "smoke"}

    def test_restart_and_retry(self):
        self.assertTrue(self.codex.call("send", self.fields)["created"])
        self.assertEqual(self.codex.call("send", self.fields)["state"], "pending")
        with self.assertRaises(ValueError):
            self.codex.call("send", {**self.fields, "body": "changed"})
        with self.assertRaises(ValueError):
            self.claude.call("status", {"message_id": self.mid})
        reopened = Mailbox(self.db, "claude")
        self.assertEqual(reopened.call("inbox", {})["messages"][0]["message_id"], self.mid)
        claim = reopened.call("claim", {"message_id": self.mid})
        reply = {"message_id": self.mid, "result": "ok"}
        with self.assertRaises(ValueError):
            reopened.call("reply", {**reply, "claim_token": "wrong"})
        reopened.call("reply", {**reply, "claim_token": claim["claim_token"]})
        self.assertEqual(Mailbox(self.db, "codex").call(
            "status", {"message_id": self.mid})["result"], "ok")

    def test_reply_notifies_sender_once_without_acknowledgement_loop(self):
        self.codex.configure_route("idle")
        self.claude.configure_route("channel")
        self.codex.call("send", self.fields)
        first = self.claude.call("claim", {"message_id": self.mid})
        reply = {"message_id": self.mid, "claim_token": first["claim_token"], "result": "ok"}
        self.claude.call("reply", reply)
        self.claude.call("reply", reply)
        notices = self.codex.call("inbox", {})["messages"]
        self.assertEqual(len(notices), 1)
        self.assertIn(self.mid, notices[0]["body"])
        self.assertEqual(self.codex.call("status", {"message_id": self.mid})["result"], "ok")
        notice_id = notices[0]["message_id"]
        notice = self.codex.call("claim", {"message_id": notice_id})
        self.codex.call("reply", {"message_id": notice_id, "claim_token": notice["claim_token"],
                                  "result": "seen"})
        self.assertEqual(self.claude.call("inbox", {})["messages"], [])

    def test_manual_sender_does_not_get_a_reply_notice(self):
        self.codex.call("send", self.fields)
        claim = self.claude.call("claim", {"message_id": self.mid})
        self.claude.call("reply", {"message_id": self.mid, "claim_token": claim["claim_token"],
                                   "result": "ok"})
        self.assertEqual(self.codex.call("inbox", {})["messages"], [])

    def test_concurrent_claim(self):
        self.codex.call("send", self.fields)

        def claim(_):
            try:
                self.claude.call("claim", {"message_id": self.mid})
                return True
            except ValueError:
                return False

        with ThreadPoolExecutor(max_workers=2) as executor:
            self.assertEqual(sum(executor.map(claim, range(2))), 1)

    @patch("native_adapter._run")
    def test_queue_warning_is_accepted(self, run):
        run.return_value = subprocess.CompletedProcess([], 0, "", "resume failed"), None
        self.assertEqual(notify("codex", self.sid, self.path, self.mid, "queue")[0], "accepted")
        self.assertEqual(run.call_count, 1)

    @patch("native_adapter._run")
    def test_uncertain_timeout_retains_inbox(self, run):
        self.codex.call("send", self.fields)
        run.return_value = None, ("uncertain", "timeout")
        state, _ = notify("codex", self.sid, self.path, self.mid, "queue", idle_verified=True)
        self.assertEqual(state, "uncertain")
        self.assertEqual(run.call_count, 1)
        self.assertEqual(len(self.claude.call("inbox", {})["messages"]), 1)

    @patch("native_adapter._run")
    def test_cli_fallback_when_queue_is_unsupported(self, run):
        events = "\n".join(map(json.dumps, [
            {"type": "thread.started", "thread_id": self.sid}, {"type": "turn.completed"},
        ]))
        run.side_effect = [
            (subprocess.CompletedProcess([], 2, "", "unrecognized subcommand 'queue'"), None),
            (subprocess.CompletedProcess([], 0, events, ""), None),
        ]
        state, _ = notify("codex", self.sid, self.path, self.mid, "queue", idle_verified=True)
        self.assertEqual(state, "accepted")
        self.assertEqual(run.call_count, 2)

    @patch("native_adapter._run")
    def test_busy_destination_never_resumes(self, run):
        state, _ = notify("claude", self.sid, self.path, self.mid, "idle")
        self.assertEqual(state, "rejected")
        run.assert_not_called()


    @patch("dispatch.notify", return_value=("uncertain", "timeout"))
    def test_uncertain_attempt_survives_restart_without_resend(self, notify_mock):
        self.codex.call("send", self.fields)
        self.assertEqual(dispatch(self.codex, "claude", self.sid, self.path,
                                  self.mid, "idle", True)[0], "uncertain")
        reopened = Mailbox(self.db, "codex")
        self.assertEqual(dispatch(reopened, "claude", self.sid, self.path,
                                  self.mid, "idle", True)[0], "uncertain")
        notify_mock.assert_called_once()


    def test_recover_abandoned_claim_invalidates_old_token(self):
        self.codex.call("send", self.fields)
        claim = self.claude.call("claim", {"message_id": self.mid})
        self.assertEqual(recover(self.codex, "claude", self.sid, self.path, self.mid)[0],
                         "pending")
        reopened = Mailbox(self.db, "claude")
        new_claim = reopened.call("claim", {"message_id": self.mid})
        reply = {"message_id": self.mid, "result": "recovered"}
        with self.assertRaises(ValueError):
            reopened.call("reply", {**reply, "claim_token": claim["claim_token"]})
        reopened.call("reply", {**reply, "claim_token": new_claim["claim_token"]})
        self.assertEqual(self.codex.call("status", {"message_id": self.mid})["state"],
                         "completed")

    @patch("dispatch.notify")
    def test_two_messages_cannot_wake_one_session_concurrently(self, notify_mock):
        self.codex.call("send", self.fields)
        other = str(uuid.uuid4())
        self.codex.call("send", {**self.fields, "message_id": other})
        with session_lock(self.db, self.sid) as acquired:
            self.assertTrue(acquired)
            for message_id in (self.mid, other):
                self.assertEqual(dispatch(self.codex, "claude", self.sid, self.path,
                                          message_id, "idle", True)[0], "busy")
        notify_mock.assert_not_called()

    @patch("dispatch.notify")
    def test_wrong_endpoint_cannot_dispatch(self, notify_mock):
        self.codex.call("send", self.fields)
        for workspace, session_id in [(self.path.parent, self.sid),
                                      (self.path, str(uuid.uuid4()))]:
            with self.assertRaises(ValueError):
                dispatch(self.codex, "claude", session_id, workspace, self.mid, "idle", True)
            with self.assertRaises(ValueError):
                self.claude.verify_peer(workspace, session_id)
        notify_mock.assert_not_called()

    @patch("dispatch.notify", return_value=("accepted", "turn completed"))
    def test_completed_turn_without_claim_is_uncertain(self, notify_mock):
        self.codex.call("send", self.fields)
        for _ in range(2):
            self.assertEqual(dispatch(self.codex, "claude", self.sid, self.path,
                                      self.mid, "idle", True)[0], "uncertain")
        notify_mock.assert_called_once()
        self.assertEqual(self.codex.call("status", {"message_id": self.mid})["state"],
                         "pending")


    def test_named_endpoints_cannot_read_or_reply_for_each_other(self):
        other = Mailbox(self.db, "claude-art")
        other.register(self.path, str(uuid.uuid4()), "claude")
        qa = Mailbox(self.db, "codex-qa")
        qa.register(self.path, str(uuid.uuid4()), "codex")
        self.codex.call("send", {**self.fields, "destination": "claude-art"})
        self.assertEqual(self.claude.call("inbox", {})["messages"], [])
        with self.assertRaises(ValueError):
            self.claude.call("claim", {"message_id": self.mid})
        with self.assertRaises(ValueError):
            self.codex.call("send", {**self.fields, "destination": "codex-qa"})
        with self.assertRaises(ValueError):
            self.codex.call("send", self.fields)
        with self.assertRaises(ValueError):
            qa.call("send", {**self.fields, "destination": "claude-art"})
        claim = other.call("claim", {"message_id": self.mid})
        with self.assertRaises(ValueError):
            self.claude.call("reply", {"message_id": self.mid,
                                       "claim_token": claim["claim_token"], "result": "wrong"})
        with self.assertRaises(ValueError):
            dispatch(self.codex, "claude", self.sid, self.path, self.mid, "idle", True)

    @patch("dispatch.notify", return_value=("accepted", "queued"))
    def test_queue_receipt_without_claim_never_becomes_complete(self, mock):
        mid = str(uuid.uuid4())
        self.claude.call("send", {"message_id": mid, "destination": "codex", "body": "review"})
        self.assertEqual(pump(self.db, 5, False, 1)[0]["transport"], "accepted")
        self.assertEqual(pump(self.db, 5, False, 1), [])
        state = self.claude.call("status", {"message_id": mid})
        self.assertEqual(state["state"], "pending")
        self.assertEqual(state["events"][0]["event"], "dispatch_accepted")
        mock.assert_called_once()

    @patch.dict(os.environ, {}, clear=False)
    def test_active_session_blocks_headless_dispatch_and_recovery(self):
        self.codex.call("send", self.fields)
        os.environ["CLAUDE_CODE_SESSION_ID"] = self.sid
        self.assertEqual(dispatch(self.codex, "claude", self.sid, self.path,
                                  self.mid, "idle", True)[0], "busy")
        with self.assertRaises(ValueError):
            recover(self.codex, "claude", self.sid, self.path, self.mid)

    def test_timeout_stops_native_child_process_group(self):
        marker = self.path / "child-pid"
        script = (
            "import pathlib,subprocess,sys,time;"
            "child=subprocess.Popen([sys.executable,'-c','import time;time.sleep(30)']);"
            "pathlib.Path(sys.argv[1]).write_text(str(child.pid));time.sleep(30)"
        )
        _, outcome = _run([sys.executable, "-c", script, str(marker)], self.path, 0.6)
        self.assertEqual(outcome[0], "uncertain")
        stat = Path("/proc") / marker.read_text() / "stat"
        deadline = time.monotonic() + 2
        while stat.exists() and time.monotonic() < deadline:
            try:
                if stat.read_text().rsplit(")", 1)[1].split()[0] == "Z":
                    break
            except FileNotFoundError:
                break
            time.sleep(0.02)
        else:
            self.assertFalse(stat.exists(), "Native grandchild still running")


    def test_operator_can_distinguish_stale_queue_and_claim(self):
        now = datetime(2026, 1, 1, 12, 5, tzinfo=timezone.utc)
        event = {"event": "dispatch_accepted", "created_at": "2026-01-01 12:00:00"}
        self.assertEqual(delivery_state({"state": "pending", "events": [event]}, now),
                         "stale_queued")
        event["event"] = "claimed"
        self.assertEqual(delivery_state({"state": "claimed", "events": [event]}, now),
                         "stale_claimed")
        self.assertEqual({peer["name"] for peer in doctor(self.db)["peers"]},
                         {"codex", "claude"})

    def test_cooperative_workspace_path_reservations(self):
        self.codex.call("reserve_path", {"path": "campaign"})
        for denied in ("campaign/copy.md", "../outside", "/etc"):
            with self.assertRaises(ValueError):
                self.claude.call("reserve_path", {"path": denied})
        self.claude.call("reserve_path", {"path": "campaign-alt/copy.md"})
        with self.assertRaises(ValueError):
            self.claude.call("release_path", {"path": "campaign"})
        self.codex.call("release_path", {"path": "campaign"})
        self.claude.call("reserve_path", {"path": "campaign/copy.md"})

    @patch("team.dispatch")
    def test_parallel_pump_groups_all_messages_by_peer_in_order(self, mocked):
        peer = Mailbox(self.db, "claude-art")
        peer.register(self.path, str(uuid.uuid4()), "claude")
        mid2, mid3, held_id = (str(uuid.uuid4()) for _ in range(3))
        self.codex.call("send", {**self.fields, "message_id": held_id})
        self.claude.call("claim", {"message_id": held_id})
        self.codex.call("send", self.fields)
        self.codex.call("send", {**self.fields, "message_id": mid2})
        self.codex.call("send", {**self.fields, "message_id": mid3, "destination": "claude-art"})
        barrier = Barrier(2)
        order = []

        def simulated(_mailbox, target, _sid, _workspace, mid, *_args):
            if mid in {self.mid, mid3}:
                barrier.wait(timeout=3)
            order.append((target, mid))
            return "accepted", "controlled transport"

        mocked.side_effect = simulated
        self.assertEqual(len(pump(self.db, 3, True, 5, workers=2)), 3)
        self.assertEqual([mid for target, mid in order if target == "claude"], [self.mid, mid2])

    @patch.object(Mailbox, "verify_socket")
    @patch("dispatch.notify", side_effect=[("uncertain", "timeout"), ("accepted", "queued")])
    def test_uncertain_dispatch_does_not_block_next_pass_or_retry_old_message(self, native, _socket):
        self.codex.configure_route("queue", self.path / "native.sock")
        fields = {**self.fields, "destination": "codex"}
        newer = str(uuid.uuid4())
        self.claude.call("send", fields)
        self.claude.call("send", {**fields, "message_id": newer})

        first = pump(self.db, 3, False, 5, auto=True)
        self.assertEqual([(item["message_id"], item["transport"]) for item in first],
                         [(self.mid, "uncertain")])
        second = pump(self.db, 3, False, 5, auto=True)
        self.assertEqual([(item["message_id"], item["transport"]) for item in second],
                         [(newer, "accepted")])
        self.assertEqual(pump(self.db, 3, False, 5, auto=True), [])
        self.assertEqual([call.args[3] for call in native.call_args_list], [self.mid, newer])
        status = self.claude.call("status", {"message_id": self.mid})
        self.assertEqual(status["state"], "pending")
        self.assertEqual(status["delivery"]["state"], "uncertain")

    def test_stale_claim_keeps_its_token_while_new_messages_dispatch_in_order(self):
        self.claude.configure_route("channel")
        self.codex.call("send", self.fields)
        claim = self.claude.call("claim", {"message_id": self.mid})
        with self.codex.transaction() as connection:
            connection.execute("UPDATE events SET created_at = ? WHERE sender = ? "
                               "AND message_id = ? AND event = 'claimed'",
                               ("2000-01-01 00:00:00", "codex", self.mid))
        snapshot = messages(self.db)
        self.assertEqual(delivery_state(snapshot[0], datetime.now(timezone.utc)), "stale_claimed")

        newer = [str(uuid.uuid4()) for _ in range(2)]
        for mid in newer:
            self.codex.call("send", {**self.fields, "message_id": mid})
        results = pump(self.db, 3, False, 5, auto=True)
        self.assertEqual([item["message_id"] for item in results], newer)
        self.assertEqual([self.claude.next_channel_notice() for _ in newer], newer)
        self.assertIsNone(self.claude.next_channel_notice())
        with self.assertRaisesRegex(ValueError, "already claimed"):
            self.claude.call("claim", {"message_id": self.mid})
        self.claude.call("reply", {"message_id": self.mid, "claim_token": claim["claim_token"],
                                  "result": "original owner finished"})
        self.assertEqual(pump(self.db, 3, False, 5, auto=True), [])

    @patch.object(Mailbox, "verify_socket")
    @patch("dispatch.notify", return_value=("accepted", "queued"))
    def test_claimed_reply_notice_does_not_block_new_work_or_lose_ack(self, native, _socket):
        self.codex.configure_route("queue", self.path / "native.sock")
        self.codex.call("send", self.fields)
        claim = self.claude.call("claim", {"message_id": self.mid})
        self.claude.call("reply", {"message_id": self.mid, "claim_token": claim["claim_token"],
                                  "result": "original work finished"})
        notice_id = self.codex.call("inbox", {})["messages"][0]["message_id"]
        self.assertEqual(pump(self.db, 3, False, 5, auto=True)[0]["message_id"], notice_id)
        notice = self.codex.call("claim", {"message_id": notice_id})
        notice_status = self.claude.call("status", {"message_id": notice_id})
        self.assertEqual(delivery_state(notice_status, datetime.now(timezone.utc)), "claimed")

        newer = str(uuid.uuid4())
        self.claude.call("send", {**self.fields, "destination": "codex", "message_id": newer})
        self.assertEqual([item["message_id"] for item in pump(self.db, 3, False, 5, auto=True)], [newer])
        self.codex.call("reply", {"message_id": notice_id, "claim_token": notice["claim_token"],
                                 "result": "seen"})
        self.assertEqual(self.claude.call("status", {"message_id": notice_id})["state"], "completed")
        self.assertEqual(self.claude.call("inbox", {})["messages"], [])
        self.assertEqual(pump(self.db, 3, False, 5, auto=True), [])
        self.assertEqual([call.args[3] for call in native.call_args_list], [notice_id, newer])

    @patch("dispatch.notify")
    def test_auto_channel_is_durable_and_not_headless(self, native):
        self.claude.configure_route("channel")
        self.codex.call("send", self.fields)
        receipt = pump(self.db, 1, False, 1, auto=True)
        self.assertEqual(receipt[0]["transport"], "accepted")
        self.assertEqual(pump(self.db, 1, False, 1, auto=True), [])
        self.assertEqual(Mailbox(self.db, "claude").next_channel_notice(), self.mid)
        self.assertIsNone(self.claude.next_channel_notice())
        self.assertEqual(self.codex.call("status", {"message_id": self.mid})["state"], "pending")
        native.assert_not_called()

    @patch("dispatch.notify")
    def test_auto_unconfigured_peer_stays_in_mailbox(self, native):
        self.codex.call("send", self.fields)
        self.assertEqual(pump(self.db, 1, False, 1, auto=True), [])
        self.assertEqual(self.claude.call("inbox", {})["messages"][0]["message_id"], self.mid)
        native.assert_not_called()

    @patch("dispatch.notify")
    def test_idle_guards_python_and_docker_gateway_owners(self, native):
        self.claude.configure_route("idle")
        self.codex.call("send", self.fields)
        process = self.path / "12345"
        process.mkdir()
        for launcher in (
            (b"python3", b"-B", b"/app/gateway.py"),
            (b"docker", b"run", b"--rm", b"runtime-relay:0.2.1", b"/app/gateway.py"),
        ):
            with self.subTest(launcher=launcher):
                args = (*launcher, b"--session", self.sid.encode())
                (process / "cmdline").write_bytes(b"\0".join(args) + b"\0")
                with patch("dispatch.Path.iterdir", return_value=iter((process,))):
                    outputs = pump(self.db, 1, False, 5, auto=True)
                self.assertEqual([item["transport"] for item in outputs], ["busy"])
        native.assert_not_called()

    @patch("dispatch.notify")
    def test_auto_idle_waits_for_visible_or_locked_owner_then_delivers(self, native):
        self.claude.configure_route("idle")
        self.codex.call("send", self.fields)
        newer = str(uuid.uuid4())
        self.codex.call("send", {**self.fields, "message_id": newer})

        with patch.dict(os.environ, {"CLAUDE_CODE_SESSION_ID": self.sid}):
            visible = pump(self.db, 3, False, 5, auto=True)
        with session_lock(self.db, self.sid) as acquired:
            self.assertTrue(acquired)
            locked = pump(self.db, 3, False, 5, auto=True)
        for outputs in (visible, locked):
            self.assertEqual([(item["message_id"], item["transport"]) for item in outputs],
                             [(self.mid, "busy")])
        native.assert_not_called()

        def notify_and_complete(_engine, _sid, _workspace, message_id, _mode, *_args, **_options):
            claim = self.claude.call("claim", {"message_id": message_id})
            self.claude.call("reply", {"message_id": message_id, "claim_token": claim["claim_token"],
                                      "result": "finished"})
            return "accepted", "turn completed"

        native.side_effect = notify_and_complete
        delivered = pump(self.db, 3, False, 5, auto=True)
        self.assertEqual([(item["message_id"], item["transport"]) for item in delivered],
                         [(self.mid, "accepted"), (newer, "accepted")])
        self.assertEqual([call.args[3] for call in native.call_args_list], [self.mid, newer])
        self.assertEqual(pump(self.db, 3, False, 5, auto=True), [])

    @patch("dispatch.notify")
    def test_auto_explicit_headless_never_retries_uncertain(self, native):
        self.claude.configure_route("idle")
        self.codex.call("send", self.fields)
        native.return_value = "uncertain", "timeout"
        self.assertEqual(pump(self.db, 1, False, 1, auto=True)[0]["transport"], "uncertain")
        self.assertEqual(pump(self.db, 1, False, 1, auto=True), [])
        native.assert_called_once()
        self.assertTrue(native.call_args.kwargs["idle_verified"])
        self.assertEqual(native.call_args.args[4], "idle")

    @patch("dispatch.notify")
    def test_missing_registered_socket_does_not_fallback(self, native):
        path = self.path / "native.sock"
        with patch.object(Mailbox, "verify_socket"):
            self.codex.configure_route("queue", path)
        self.claude.call("send", {**self.fields, "destination": "codex"})
        self.assertEqual(pump(self.db, 1, False, 1, auto=True)[0]["transport"], "unavailable")
        self.assertEqual(self.claude.call("status", {"message_id":self.mid})["state"], "pending")
        native.assert_not_called()


    @patch("dispatch.notify", return_value=("unavailable", "runtime_spawn_failed"))
    def test_sender_can_read_feedback_and_withdraw_before_fallback(self, native):
        self.codex.call("send", self.fields)
        dispatch(self.codex, "claude", self.sid, self.path, self.mid, "idle", True)
        request = {"method": "tools/call", "params": {
            "name": "status", "arguments": {"message_id": self.mid},
        }}
        report = json.loads(handle(self.codex, request)["content"][0]["text"])
        self.assertEqual(report["delivery"]["receipt"], "not_delivered")
        self.assertEqual(report["delivery"]["reason"], "runtime_spawn_failed")
        self.assertTrue(report["delivery"]["withdrawable"])
        self.assertTrue(handle(self.claude, request)["isError"])
        self.assertEqual(self.codex.call("withdraw", {"message_id": self.mid})["state"], "withdrawn")
        self.assertEqual(self.claude.call("inbox", {})["messages"], [])
        with self.assertRaises(ValueError):
            self.claude.call("claim", {"message_id": self.mid})
        dispatch(self.codex, "claude", self.sid, self.path, self.mid, "idle", True)
        native.assert_called_once()

    @patch("dispatch.notify", return_value=("uncertain", "quota_exhausted"))
    def test_quota_feedback_does_not_assert_non_delivery(self, _native):
        self.codex.call("send", self.fields)
        dispatch(self.codex, "claude", self.sid, self.path, self.mid, "idle", True)
        delivery = self.codex.call("status", {"message_id": self.mid})["delivery"]
        self.assertEqual(delivery["reason"], "quota_exhausted")
        self.assertEqual(delivery["receipt"], "unconfirmed")
        self.assertFalse(delivery["withdrawable"])
        with self.assertRaises(ValueError):
            self.codex.call("withdraw", {"message_id": self.mid})

    def test_withdraw_and_claim_are_mutually_exclusive(self):
        self.codex.call("send", self.fields)
        barrier = Barrier(2)

        def compete(box, tool):
            barrier.wait(timeout=3)
            try:
                return box.call(tool, {"message_id": self.mid})["state"]
            except ValueError:
                return "denied"

        with ThreadPoolExecutor(2) as executor:
            withdraw = executor.submit(compete, self.codex, "withdraw")
            claim = executor.submit(compete, self.claude, "claim")
            self.assertIn((withdraw.result(), claim.result()),
                          {("withdrawn", "denied"), ("denied", "claimed")})

    @patch("native_adapter._run")
    def test_native_structured_quota_and_throttle_errors(self, run):
        run.return_value = subprocess.CompletedProcess([], 1, json.dumps({
            "type": "turn.failed", "error": {"codexErrorInfo": "usageLimitExceeded"},
        }), ""), None
        self.assertEqual(notify("codex", self.sid, self.path, self.mid, "idle",
                                idle_verified=True), ("uncertain", "quota_exhausted"))
        run.return_value = subprocess.CompletedProcess([], 1, json.dumps({
            "type": "result", "is_error": True, "api_error_status": 429,
        }), ""), None
        self.assertEqual(notify("claude", self.sid, self.path, self.mid, "idle",
                                mcp_config="{}", idle_verified=True), ("uncertain", "rate_limited"))

    def test_trusted_adapter_extends_named_runtime_without_mailbox_changes(self):
        calls = []

        def fake_adapter(sid, workspace, mid, mode, timeout, **_options):
            calls.append((sid, mid, mode))
            return "unavailable", "runtime_spawn_failed"

        sid = str(uuid.uuid4())
        with patch.dict(RUNTIMES, {"test-runtime": Runtime("dummy", frozenset({"idle"}))}), \
             patch.dict(ADAPTERS, {"test-runtime": fake_adapter}):
            peer = Mailbox(self.db, "test-agent")
            peer.register(self.path, sid, "test-runtime")
            peer.configure_route("idle")
            self.codex.call("send", {**self.fields, "destination": "test-agent"})
            pump(self.db, 1, False, 1, auto=True)
            self.assertEqual(calls, [(sid, self.mid, "idle")])
            self.assertEqual(peer.call("inbox", {})["messages"][0]["message_id"], self.mid)


if __name__ == "__main__":
    unittest.main()
