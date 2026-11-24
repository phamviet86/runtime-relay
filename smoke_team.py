"""Create four saved sessions and verify direct cross-runtime work in one mailbox."""
import argparse
from concurrent.futures import ThreadPoolExecutor
import json
import os
from pathlib import Path
import uuid

from dispatch import claude_config, codex_config
from gateway import Mailbox
from smoke_native import codex_command, run
from team import messages, pump


WORK = {
    "codex-lead": ("claude-copy", "Propose one headline for a fictional campaign about this gateway.", "HEADLINE"),
    "codex-qa": ("claude-art", "Suggest one art direction that communicates a traceable handoff.", "VISUAL"),
    "claude-copy": ("codex-qa", "Identify one misleading claim to avoid when marketing the pilot.", "GUARDRAIL"),
    "claude-art": ("codex-lead", "Specify the campaign audience and a short call to action.", "AUDIENCE"),
}


def main():
    os.umask(0o077)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--workspace", type=Path, required=True)
    parser.add_argument("--db", type=Path, required=True)
    args = parser.parse_args()
    workspace = str(args.workspace.resolve(strict=True))
    database = args.db.resolve()
    fd = os.open(database, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
    os.close(fd)
    brief = ("Fictional internal marketing pilot for Runtime Gateway. Same VPS, native headless, "
             "read-only work, no publishing, no real accounts. Use only the gateway MCP when requested. ")

    def initialize(peer):
        runtime = peer.split("-")[0]
        if runtime == "codex":
            events = run(codex_command(workspace) + ["--json", brief + "Reply READY."], workspace)
            session = next(row["thread_id"] for row in map(json.loads, events.splitlines())
                           if row.get("type") == "thread.started")
        else:
            session = str(uuid.uuid4())
        Mailbox(database, peer).register(workspace, session, runtime)
        return peer, session

    with ThreadPoolExecutor(4) as pool:
        sessions = dict(pool.map(initialize, WORK))
    print(json.dumps({"sessions": sessions}), flush=True)

    def send(peer):
        target, task, label = WORK[peer]
        mid = str(uuid.uuid4())
        prompt = (brief + f"Call gateway send with message_id {mid} and destination {target}. "
                  f"Body: {task} Start reply with {label}. Then return SENT.")
        sid = sessions[peer]
        if peer.startswith("codex"):
            run(codex_command(workspace, codex_config(database, workspace, sid, peer)) +
                ["resume", "--json", sid, prompt], workspace)
        else:
            result = json.loads(run([
                "claude", "-p", prompt, "--session-id", sid, "--output-format", "json",
                "--tools", "", "--strict-mcp-config",
                "--mcp-config", claude_config(database, workspace, sid, peer),
                "--permission-mode", "dontAsk", "--allowedTools", "mcp__gateway",
            ], workspace))
            assert result["session_id"] == sid and not result["is_error"], peer
        receipt = Mailbox(database, peer).call("status", {"message_id": mid})
        assert receipt["destination"] == target and receipt["state"] == "pending", receipt

    with ThreadPoolExecutor(4) as pool:
        list(pool.map(send, WORK))
    print("Four named sessions sent directly through the same mailbox", flush=True)
    deliveries = pump(database, limit=4, idle_verified=True, timeout=90)
    assert len(deliveries) == 4, deliveries
    for item in messages(database):
        expected = WORK[item["sender"]][2]
        assert item["state"] == "completed" and expected in item["result"].upper(), item
        print(json.dumps(item, ensure_ascii=False), flush=True)
    assert not pump(database, limit=4, idle_verified=True, timeout=90)
    print("Four replies verified; repeated pump had no work", flush=True)


if __name__ == "__main__":
    main()
