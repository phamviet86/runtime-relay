"""Prepare and verify a Claude development Channel on a private test workspace."""
import argparse
import json
import os
from pathlib import Path
import shlex
import uuid

from dispatch import claude_config
from gateway import Mailbox
from team import watch


def prepare(root):
    root.mkdir(mode=0o700)
    session, message = str(uuid.uuid4()), str(uuid.uuid4())
    (root / "ids.json").write_text(json.dumps({"session": session, "message": message}))
    receiver = Mailbox(root / "mailbox.sqlite", "claude")
    receiver.register(root, session)
    receiver.configure_route("channel")
    sender = Mailbox(root / "mailbox.sqlite", "codex")
    sender.register(root, str(uuid.uuid4()))
    sender.call("send", {"message_id": message, "destination": "claude",
                         "body": "Read-only test. Reply exactly CHANNEL-OK."})
    config = root / "mcp.json"
    config.write_text(claude_config(root / "mailbox.sqlite", root, session, channel=True))
    argv = ["claude", "--session-id", session, "--strict-mcp-config", "--mcp-config", str(config),
            "--permission-mode", "dontAsk", "--allowedTools", "mcp__gateway",
            "--dangerously-load-development-channels", "server:gateway", "--tools", ""]
    print(f"cd {shlex.quote(str(root))} && {shlex.join(argv)}")


def main():
    os.umask(0o077)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("prepare", "trigger", "check"))
    parser.add_argument("workspace", type=Path)
    args = parser.parse_args()
    root = args.workspace.resolve()
    if args.action == "prepare":
        prepare(root)
        return
    setup = json.loads((root / "ids.json").read_text())
    if args.action == "trigger":
        watch(root / "mailbox.sqlite", 4, 2, 1, 3)
    else:
        status = Mailbox(root / "mailbox.sqlite", "codex").call(
            "status", {"message_id": setup["message"]})
        if status["result"] != "CHANNEL-OK" or sum(
            event["event"] == "claimed" for event in status["events"]
        ) != 1:
            raise RuntimeError(f"Expected one reply and one claim: {status}")
        print(json.dumps(status))


if __name__ == "__main__":
    main()
