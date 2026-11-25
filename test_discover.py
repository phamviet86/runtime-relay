import json
from pathlib import Path
import re
import tempfile
import unittest
from uuid import uuid4

from discover import claude_sessions, label
from gateway import Mailbox, handle


class SessionDiscoveryTest(unittest.TestCase):
    def test_discovery_does_not_register_or_deliver(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            sender = Mailbox(root / "relay.sqlite", "codex")
            target = Mailbox(root / "relay.sqlite", "claude")
            sender.register(root, str(uuid4()))
            registered, found = str(uuid4()), str(uuid4())
            target.register(root, registered)
            sender.snapshot_sessions("claude", [(registered, "Registered"), (found, "Found")])
            result = sender.call("sessions", {})
            self.assertEqual({r["session_id"]: r["alias"] for r in result["sessions"]},
                             {registered: "claude", found: None})
            self.assertEqual(sender.call("peers", {}), {"peers": [{"name": "claude", "runtime": "claude"}]})
            with self.assertRaisesRegex(ValueError, "registered endpoint"):
                sender.call("send", {"message_id": str(uuid4()), "destination": found, "body": "Probe"})
            with self.assertRaisesRegex(ValueError, "Unknown peer"):
                Mailbox(root / "relay.sqlite", "other").call("sessions", {})
            response = handle(sender, {"method": "tools/list"})
            self.assertIn("sessions", [tool["name"] for tool in response["tools"]])
            with sender.transaction() as db:
                db.execute("UPDATE discovery_status SET refreshed_at = '2000-01-01 00:00:00'")
            result = sender.call("sessions", {})
            self.assertTrue(result["snapshots"][0]["stale"])
            self.assertEqual([r["session_id"] for r in result["sessions"]], [registered])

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
