"""Opt-in live test of Codex queue on a disposable, busy App Server thread."""
import json
import os
from pathlib import Path
import signal
import subprocess
import tempfile
from time import monotonic, sleep
import uuid

from codex_app_server import client
from dispatch import codex_config
from gateway import Mailbox
from smoke_native import codex_command, run
from team import pump


def main():
    with tempfile.TemporaryDirectory(prefix="gateway-queue-") as workspace:
        root = Path(workspace)
        database, socket = root / "mailbox.sqlite", root / "app.sock"
        events = run(codex_command(workspace) + [
            "--json", "Read-only transport probe. Reply exactly READY."
        ], workspace)
        sid = next(event["thread_id"] for event in map(json.loads, events.splitlines())
                   if event.get("type") == "thread.started")
        sender = Mailbox(database, "claude")
        sender.register(workspace, str(uuid.uuid4()))
        Mailbox(database, "codex").register(workspace, sid)
        mid = str(uuid.uuid4())
        sender.call("send", {"destination": "codex", "message_id": mid,
                             "body": "Read-only transport probe. Reply exactly QUEUE-OK."})
        argv = ["codex", *codex_config(database, workspace, sid),
                "-c", 'approval_policy="never"', "-c", 'sandbox_mode="read-only"',
                "app-server", "--listen", f"unix://{socket}"]
        with (root / "app.log").open("w+") as log:
            process = subprocess.Popen(argv, cwd=workspace, stdin=subprocess.DEVNULL,
                                       stdout=log, stderr=log, start_new_session=True)
            try:
                deadline = monotonic() + 12
                while not socket.exists():
                    if process.poll() is not None or monotonic() >= deadline:
                        log.seek(0)
                        raise RuntimeError(f"Private App Server unavailable: {log.read()[-1600:]}")
                    sleep(0.05)
                Mailbox(database, "codex").configure_route("queue", socket)
                with client(socket) as (send, wait):
                    def rpc(number, method, params):
                        send({"id": number, "method": method, "params": params})
                        event = wait(lambda value: value.get("id") == number)
                        if "error" in event:
                            raise RuntimeError(f"{method}: {event['error']}")
                        return event["result"]

                    rpc(1, "initialize", {"clientInfo": {"name": "gateway-queue-test", "version": "1.0"}})
                    send({"method": "initialized"})
                    rpc(2, "thread/resume", {"threadId": sid, "excludeTurns": True})
                    busy = rpc(3, "turn/start", {"threadId": sid, "input": [{
                        "type": "text", "text": "Without tools, write a 450-word fictional tale about a lighthouse."
                    }]})["turn"]["id"]
                    receipt = pump(database, 1, False, 20, auto=True)
                    if len(receipt) != 1 or receipt[0]["transport"] != "accepted":
                        raise RuntimeError(f"Gateway queue receipt unavailable: {receipt}")
                    print(json.dumps({"gateway_receipt": receipt, "thread": sid}), flush=True)

                    def done(event):
                        return event.get("method") == "turn/completed" and event.get("params", {}).get("threadId") == sid

                    first, second = wait(done), wait(done)
                    if first["params"]["turn"]["id"] != busy or second["params"]["turn"]["id"] == busy:
                        raise RuntimeError("Queue did not respect the busy turn")
                    result = sender.call("status", {"message_id": mid})
                    if result["result"] != "QUEUE-OK":
                        raise RuntimeError(f"Native receipt did not produce a gateway reply: {result}")
                    claims = sum(event["event"] == "claimed" for event in result["events"])
                    assert claims == 1
                    print(json.dumps({"busy_turn_completed_first": True, "reply": result["result"],
                                      "claim_count": claims, "message_id": mid}), flush=True)
            finally:
                if process.poll() is None:
                    os.killpg(process.pid, signal.SIGTERM)
                    try:
                        process.wait(timeout=5)
                    except subprocess.TimeoutExpired:
                        os.killpg(process.pid, signal.SIGKILL)
                        process.wait()


if __name__ == "__main__":
    main()
