"""Exercise a fictional marketing collaboration using two disposable sessions."""
import json
from pathlib import Path
import subprocess
import tempfile
import uuid

from dispatch import claude_config, codex_config, dispatch
from gateway import Mailbox


def run(argv, workspace):
    process = subprocess.run(argv, cwd=workspace, capture_output=True, text=True, timeout=110)
    if process.returncode:
        raise RuntimeError(f"{argv[0]} failed: {process.stderr[-1200:]}")
    return process.stdout


def codex_command(workspace, config=()):
    return ["codex", "-C", workspace, *config, "exec", "--skip-git-repo-check",
            "--sandbox", "read-only"]


def main():
    with tempfile.TemporaryDirectory(prefix="gateway-marketing-") as workspace:
        database = Path(workspace) / "mailbox.sqlite"
        codex_message, claude_message, claude_id = (str(uuid.uuid4()) for _ in range(3))
        codex = Mailbox(database, "codex")
        claude = Mailbox(database, "claude")
        context = ("Fictional marketing sandbox: LumenDesk sells a reusable desk planner. "
                   "The audience is remote team leads. The pilot lasts 14 days. "
                   "Email and organic LinkedIn only. CTA: join the waitlist. "
                   "Use no external accounts, posting, tools other than gateway, or file edits. ")
        events = run(codex_command(workspace) + [
            "--json", context + "Reply READY and wait for a later brief."
        ], workspace)
        codex_id = next(event["thread_id"] for event in map(json.loads, events.splitlines())
                        if event.get("type") == "thread.started")
        codex.register(workspace, codex_id)
        claude.register(workspace, claude_id)

        def send_prompt(destination, message_id, body):
            return (f"Use MCP gateway send to destination {destination}, message_id {message_id}, "
                    f"with exactly this body: {body} After the tool succeeds, return SENT.")

        run(codex_command(workspace, codex_config(database, workspace, codex_id)) + [
            "resume", "--json", codex_id, send_prompt("claude", codex_message,
                "Draft a LinkedIn headline and a one-sentence audience insight for the "
                "LumenDesk waitlist pilot. Label your reply HEADLINE and INSIGHT.")
        ], workspace)
        claude_result = json.loads(run([
            "claude", "-p", context + send_prompt("codex", claude_message,
                "For the LumenDesk pilot, propose two measurable success metrics. "
                "Clarify whether our CTA is a waitlist or an immediate purchase. "
                "Label your reply METRICS and CTA."),
            "--session-id", claude_id, "--output-format", "json", "--tools", "",
            "--strict-mcp-config", "--mcp-config", claude_config(database, workspace, claude_id),
            "--permission-mode", "dontAsk", "--allowedTools", "mcp__gateway",
        ], workspace))
        if claude_result.get("session_id") != claude_id or claude_result.get("is_error"):
            raise RuntimeError("Claude setup returned an invalid session result")

        for sender, target, session_id, message_id, labels in [
            (codex, "claude", claude_id, codex_message, ("HEADLINE", "INSIGHT")),
            (claude, "codex", codex_id, claude_message, ("METRICS", "CTA")),
        ]:
            outcome = dispatch(sender, target, session_id, workspace, message_id,
                               "idle", idle_verified=True)
            receipt = sender.call("status", {"message_id": message_id})
            result = receipt["result"]
            if not result or not all(label in result.upper() for label in labels):
                raise RuntimeError(f"{sender.peer}: {outcome}, mailbox state {receipt}")
            print(json.dumps({"sender": sender.peer, "recipient": target,
                              "message_id": message_id, "reply": result},
                             ensure_ascii=False), flush=True)


        review_id = str(uuid.uuid4())
        run(codex_command(workspace, codex_config(database, workspace, codex_id)) + [
            "resume", "--json", codex_id,
            f"Read gateway status for {codex_message} to get Claude's headline and insight. "
            "Combine that with the metrics and waitlist CTA you worked on in the previous turn. "
            f"Use gateway send to claude with ID {review_id} and include your stitched draft. "
            "Ask Claude to review it for the original channels, 14-day duration, and waitlist CTA, "
            "and return APPROVED or CHANGES with one reason. Do not edit files or publish.",
        ], workspace)
        dispatch(codex, "claude", claude_id, workspace, review_id, "idle", idle_verified=True)
        review = codex.call("status", {"message_id": review_id})["result"]
        if not review or not any(label in review.upper() for label in ("APPROVED", "CHANGES")):
            raise RuntimeError("Final review was not returned to Codex")
        print(json.dumps({"stage": "final-review", "reply": review}, ensure_ascii=False),
              flush=True)


if __name__ == "__main__":
    main()
