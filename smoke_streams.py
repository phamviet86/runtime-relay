"""Opt-in feasibility test of long-lived native CLI protocols in a temporary workspace."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
import json
import os
from pathlib import Path
from queue import Queue
import signal
import subprocess
from threading import Thread
import tempfile
from time import monotonic
import uuid

from dispatch import claude_config, recover
from gateway import Mailbox
from native_adapter import _prompt


@contextmanager
def stream(argv, workspace):
    process = subprocess.Popen(argv, cwd=workspace, stdin=subprocess.PIPE,
                               stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                               text=True, start_new_session=True)
    events = Queue()

    def read():
        try:
            for line in process.stdout:
                events.put(json.loads(line))
        finally:
            events.put(None)

    reader = Thread(target=read, daemon=True)
    reader.start()

    def send(value):
        print(json.dumps(value), file=process.stdin, flush=True)

    def wait(predicate, seconds=85):
        deadline = monotonic() + seconds
        while True:
            event = events.get(timeout=max(0, deadline - monotonic()))
            if event is None:
                raise RuntimeError(f"{argv[0]} stream ended before the expected event")
            if predicate(event):
                return event

    def abort():
        os.killpg(process.pid, signal.SIGKILL)
        process.wait(timeout=5)

    try:
        yield send, wait, abort
    finally:
        try:
            process.stdin.close()
        except BrokenPipeError:
            pass
        try:
            process.wait(timeout=3)
        except subprocess.TimeoutExpired:
            os.killpg(process.pid, signal.SIGKILL)
            process.wait()
        reader.join(timeout=3)
        process.stdout.close()


def claude_stream(workspace):
    database = Path(workspace) / "claude-stream.sqlite"
    sid = str(uuid.uuid4())
    source, target = Mailbox(database, "codex"), Mailbox(database, "claude")
    source.register(workspace, str(uuid.uuid4()))
    target.register(workspace, sid)
    base = ["claude", "-p", "--input-format", "stream-json", "--output-format", "stream-json",
            "--verbose", "--replay-user-messages", "--permission-mode", "dontAsk",
            "--tools", "", "--strict-mcp-config", "--mcp-config", claude_config(database, workspace, sid),
            "--allowedTools", "mcp__gateway"]

    def store(label):
        mid = str(uuid.uuid4())
        source.call("send", {"message_id": mid, "destination": "claude",
                             "body": f"Read-only protocol test. Reply exactly STREAM-{label}."})
        return mid

    def write_and_ack(send, wait, mid):
        transport_id = str(uuid.uuid4())
        send({"type": "user", "uuid": transport_id, "session_id": sid, "parent_tool_use_id": None,
              "message": {"role": "user", "content": [{"type": "text", "text": _prompt(mid)}]}})
        wait(lambda event: event.get("type") == "user" and event.get("isReplay") is True
             and event.get("uuid") == transport_id)

    def deliver(send, wait, label, mid=None):
        mid = mid or store(label)
        write_and_ack(send, wait, mid)
        result = wait(lambda event: event.get("type") == "result")
        if result.get("session_id") != sid or result.get("is_error"):
            raise RuntimeError("Claude returned a different session or an errored turn")
        assert source.call("status", {"message_id": mid})["result"] == f"STREAM-{label}"

    with stream([*base, "--session-id", sid], workspace) as (send, wait, abort):
        deliver(send, wait, "ONE")
        deliver(send, wait, "TWO")
        interrupted = store("RECOVERED")
        write_and_ack(send, wait, interrupted)
        abort()
    assert source.call("status", {"message_id": interrupted})["state"] != "completed"
    recover(source, "claude", sid, workspace, interrupted)
    with stream([*base, "--resume", sid], workspace) as (send, wait, _abort):
        deliver(send, wait, "RECOVERED", interrupted)
        deliver(send, wait, "RESTART")
    return {"runtime": "claude", "session": sid, "replays": 5, "mcp_replies": 4,
            "resumed_after_restart": True, "recovered_after_replay_before_reply": True}


def codex_app_server(workspace):
    def rpc(send, wait, request_id, method, params):
        send({"id": request_id, "method": method, "params": params})
        response = wait(lambda event: event.get("id") == request_id and
                        ("result" in event or "error" in event))
        if "error" in response:
            raise RuntimeError(f"{method}: {response['error']}")
        return response["result"]

    argv = ["codex", "app-server", "--listen", "stdio://"]

    def initialize(send, wait):
        rpc(send, wait, 1, "initialize", {"clientInfo": {
            "name": "gateway-protocol-smoke", "version": "1.0",
        }})
        send({"method": "initialized"})

    def turn(send, wait, request_id, sid, label):
        prompt = f"Do not use any tools. Reply with exactly {label}."
        result = rpc(send, wait, request_id, "turn/start", {"threadId": sid,
          "input": [{"type": "text", "text": prompt}], "approvalPolicy": "never"})
        turn_id = result["turn"]["id"]
        labels = []

        def finished(event):
            params = event.get("params", {})
            if params.get("threadId") != sid or params.get("turnId", turn_id) != turn_id:
                return False
            item = params.get("item", {})
            if event.get("method") == "item/completed" and item.get("type") == "agentMessage":
                labels.append(item.get("text"))
            return event.get("method") == "turn/completed" and params["turn"]["id"] == turn_id

        end = wait(finished)
        assert end["params"]["turn"]["status"] == "completed" and label in labels, (labels, end)

    with stream(argv, workspace) as (send, wait, _abort):
        initialize(send, wait)
        thread = rpc(send, wait, 2, "thread/start", {"cwd": workspace,
                                                    "sandbox": "read-only", "approvalPolicy": "never"})
        sid = thread["thread"]["id"]
        turn(send, wait, 3, sid, "CODEX-ONE")
        turn(send, wait, 4, sid, "CODEX-TWO")
    with stream(argv, workspace) as (send, wait, _abort):
        initialize(send, wait)
        thread = rpc(send, wait, 2, "thread/resume", {"threadId": sid, "excludeTurns": True})
        assert thread["thread"]["id"] == sid
        turn(send, wait, 3, sid, "CODEX-RESTART")
    return {"runtime": "codex", "session": sid, "turns": 3, "resumed_after_restart": True}


if __name__ == "__main__":
    with tempfile.TemporaryDirectory(prefix="gateway-protocols-") as workspace:
        with ThreadPoolExecutor(2) as pool:
            jobs = [pool.submit(check, workspace) for check in (codex_app_server, claude_stream)]
            failed = False
            for job in jobs:
                try:
                    print(json.dumps(job.result()), flush=True)
                except Exception as error:
                    failed = True
                    print(f"Protocol check failed: {error!r}", flush=True)
            if failed:
                raise SystemExit(1)
