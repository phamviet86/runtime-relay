import json
from pathlib import Path
import re
import tempfile
import unittest
from uuid import uuid4

from discover import claude_sessions, label
from gateway import Mailbox, handle


class SessionDiscoveryTest(unittest.TestCase):
    def test_delivery_by_uuid_promotes_only_after_reply(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            sender = Mailbox(root / "relay.sqlite", "codex")
            target = Mailbox(root / "relay.sqlite", "claude")
            sender.register(root, str(uuid4()))
            registered, found = str(uuid4()), str(uuid4())
            target.register(root, registered)
            sender.snapshot_sessions("claude", [(registered, "Registered"), (found, "Found")])
            result = sender.call("sessions", {})
            self.assertTrue(result["send_by_uuid"])
            self.assertEqual({r["session_id"]: r["alias"] for r in result["sessions"]},
                             {registered: "claude", found: None})
            self.assertEqual(sender.call("peers", {}), {"peers": [{"name": "claude", "runtime": "claude"}]})
            with self.assertRaisesRegex(ValueError, "recent workspace session"):
                sender.call("send", {"message_id": str(uuid4()), "destination": str(uuid4()), "body": "Probe"})
            mid = str(uuid4())
            fields = {"message_id": mid, "destination": found, "body": "Probe"}
            sent = sender.call("send", fields)
            provisional = Mailbox(root / "relay.sqlite", sent["destination"])
            self.assertNotIn(sent["destination"], {p["name"] for p in sender.call("peers", {})["peers"]})
            self.assertEqual(sender.call("send", fields)["state"], "pending")
            with self.assertRaisesRegex(ValueError, "different destination or body"):
                sender.call("send", {**fields, "body": "Changed"})
            with self.assertRaises(ValueError):
                target.call("claim", {"message_id": mid})
            claim = provisional.call("claim", {"message_id": mid})
            self.assertNotIn(sent["destination"], {p["name"] for p in sender.call("peers", {})["peers"]})
            with self.assertRaisesRegex(ValueError, "Invalid claim"):
                provisional.call("reply", {"message_id": mid, "claim_token": "wrong", "result": "ACK"})
            provisional.call("reply", {"message_id": mid, "claim_token": claim["claim_token"], "result": "ACK"})
            self.assertIn(sent["destination"], {p["name"] for p in sender.call("peers", {})["peers"]})
            self.assertEqual(sender.call("send", fields)["state"], "completed")
            with self.assertRaisesRegex(ValueError, "Unknown peer"):
                Mailbox(root / "relay.sqlite", "other").call("sessions", {})
            response = handle(sender, {"method": "tools/list"})
            self.assertIn("sessions", [tool["name"] for tool in response["tools"]])
            with sender.transaction() as db:
                db.execute("UPDATE discovery_status SET refreshed_at = '2000-01-01 00:00:00'")
            result = sender.call("sessions", {})
            self.assertTrue(result["snapshots"][0]["stale"])
            self.assertCountEqual([r["session_id"] for r in result["sessions"]], [registered, found])

    def test_withdrawal_and_staleness_do_not_register(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            sender = Mailbox(root / "relay.sqlite", "codex")
            sender.register(root, str(uuid4()))
            sid, mid = str(uuid4()), str(uuid4())
            sender.snapshot_sessions("claude", [(sid, None)])
            fields = {"message_id": mid, "destination": sid, "body": "Probe"}
            initial = sender.call("send", fields)
            recipient = Mailbox(root / "relay.sqlite", initial["destination"])
            sender.call("withdraw", {"message_id": mid})
            with self.assertRaisesRegex(ValueError, "withdrawn"):
                recipient.call("claim", {"message_id": mid})
            with sender.transaction() as db:
                db.execute("UPDATE discovery_status SET refreshed_at = '2000-01-01 00:00:00'")
            self.assertEqual(sender.call("send", fields)["state"], "withdrawn")
            with self.assertRaisesRegex(ValueError, "recent workspace session"):
                sender.call("send", {**fields, "message_id": str(uuid4())})
            self.assertEqual(sender.call("peers", {})["peers"], [])

    def test_claude_metadata_stays_in_exact_workspace(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            workspace = root / "project"
            folder = root / "projects" / re.sub(r"[^a-zA-Z0-9]", "-", str(workspace))
            folder.mkdir(parents=True)
            wanted, outside = str(uuid4()), str(uuid4())
            for sid, cwd in [(wanted, workspace), (outside, root / "other")]:
                rows = [{"sessionId": sid, "type": "custom-title", "customTitle": "My\x1b Session"},
                        {"sessionId": sid, "type": "user", "cwd": str(cwd), "message": "private content"}]
                (folder / f"{sid}.jsonl").write_text("".join(json.dumps(row) + "\n" for row in rows))
            self.assertEqual(claude_sessions(workspace, root), ([(wanted, "My Session")], False))
            self.assertEqual(len(label("x" * 200)), 160)


if __name__ == "__main__":
    unittest.main()
