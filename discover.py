"""Refresh local session metadata for one Relay workspace on the host."""
import json
import os
import re
import selectors
import subprocess
from pathlib import Path
from time import monotonic
from uuid import UUID

LIMIT = 100
MAX_RECORD = 256 * 1024


def session_id(value):
    try:
        return value if str(UUID(value)) == value else None
    except (ValueError, AttributeError, TypeError):
        return None


def label(value):
    if not isinstance(value, str):
        return None
    return "".join(c for c in value[:160] if c.isprintable()).strip() or None


def codex_sessions(workspace):
    """Use the installed local App Server and its current-account filter."""
    args = ["codex", "-c", "analytics.enabled=false", "app-server", "--listen", "stdio://"]
    with subprocess.Popen(args, cwd=workspace, stdin=subprocess.PIPE,
                          stdout=subprocess.PIPE, stderr=subprocess.DEVNULL) as proc:
        buffer = bytearray()
        deadline = monotonic() + 15
        with selectors.DefaultSelector() as selector:
            selector.register(proc.stdout, selectors.EVENT_READ)

            def send(message):
                proc.stdin.write((json.dumps(message) + "\n").encode())
                proc.stdin.flush()

            def receive(expected_id):
                while monotonic() < deadline:
                    line, sep, rest = buffer.partition(b"\n")
                    if sep:
                        buffer[:] = rest
                        message = json.loads(line)
                        if message.get("id") == expected_id:
                            if "error" in message:
                                raise ValueError("Codex session listing refused")
                            return message["result"]
                    else:
                        if not selector.select(max(0, deadline - monotonic())):
                            break
                        chunk = os.read(proc.stdout.fileno(), 65536)
                        if not chunk:
                            raise ValueError("Codex session listing ended early")
                        buffer.extend(chunk)
                        if len(buffer) > 4 * 1024 * 1024:
                            raise ValueError("Codex session response exceeds the size limit")
                raise TimeoutError("Codex session listing timed out")

            try:
                send({"id": 1, "method": "initialize", "params": {
                    "clientInfo": {"name": "runtime-relay-discovery", "version": "1"}}})
                receive(1)
                send({"method": "initialized"})
                send({"id": 2, "method": "thread/list", "params": {
                    "cwd": str(workspace), "archived": False,
                    "currentAccountOnly": True, "limit": LIMIT,
                    "sourceKinds": ["cli", "vscode", "exec", "appServer"]}})
                result = receive(2)
            finally:
                if proc.poll() is None:
                    proc.terminate()
                try:
                    proc.wait(timeout=2)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait()
    rows = [(session_id(row.get("id")), label(row.get("name"))) for row in result["data"]
            if row.get("cwd") == str(workspace)]
    return [(sid, name) for sid, name in rows if sid], bool(result.get("nextCursor"))


def claude_sessions(workspace, config):
    """Read only bounded metadata from known local Claude session files."""
    folder = config / "projects" / re.sub(r"[^a-zA-Z0-9]", "-", str(workspace))
    if folder.is_symlink() or not folder.is_dir():
        return [], False
    candidates = [p for p in folder.glob("*.jsonl") if not p.is_symlink() and session_id(p.stem) and p.is_file()]
    candidates.sort(key=lambda p: p.stat().st_mtime, reverse=True)
    found = []
    for path in candidates[:LIMIT]:
        verified = False
        name = None
        with path.open("rb") as log:
            for _ in range(64):
                raw = log.readline(MAX_RECORD)
                if not raw or not raw.endswith(b"\n"):
                    break
                try:
                    row = json.loads(raw)
                except ValueError:
                    continue
                if not isinstance(row, dict) or row.get("sessionId") != path.stem:
                    continue
                if row.get("type") == "custom-title":
                    name = label(row.get("customTitle"))
                if row.get("cwd") == str(workspace) and not row.get("isSidechain"):
                    verified = True
                elif row.get("cwd") and row.get("cwd") != str(workspace):
                    verified = False
                    break
        if verified:
            found.append((path.stem, name))
    return found, len(candidates) > LIMIT


def refresh(mailbox):
    workspace = Path(mailbox.endpoint()["workspace"])
    claude_home = Path(os.environ.get("CLAUDE_CONFIG_DIR") or Path.home() / ".claude")
    readers = (("codex", lambda: codex_sessions(workspace)),
               ("claude", lambda: claude_sessions(workspace, claude_home)))
    for runtime, read in readers:
        try:
            rows, truncated = read()
        except (OSError, ValueError, TypeError, KeyError):
            mailbox.snapshot_sessions(runtime, [], available=False)
        else:
            mailbox.snapshot_sessions(runtime, rows, truncated=truncated)
    return mailbox.call("sessions", {})
