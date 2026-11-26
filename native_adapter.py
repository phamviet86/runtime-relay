"""native_adapter.py - transport-only notify for Codex/Claude sessions on one VPS."""
import json
import os
import signal
import re
import subprocess
import uuid
from pathlib import Path
from time import monotonic

from codex_app_server import steer
from runtimes import get_runtime

ACCEPTED, REJECTED, UNCERTAIN = "accepted", "rejected", "uncertain"
UNAVAILABLE = "unavailable"
_ID = re.compile(r"[A-Za-z0-9_-]{1,64}")


def _prompt(message_id):
    return (f"Gateway message ID: {message_id}. Call the gateway claim tool with this "
            "ID, do only the work it returns, then call the gateway reply tool. "
            "Do nothing else.")


def _run(argv, workspace, timeout):
    """-> (proc, None) or (None, (state, detail)). Spawn failure = pre-dispatch."""
    try:
        process = subprocess.Popen(argv, cwd=workspace, stdout=subprocess.PIPE,
                                   stderr=subprocess.PIPE, text=True, errors="replace",
                                   stdin=subprocess.DEVNULL, start_new_session=True)
    except OSError as error:
        return None, (UNAVAILABLE, "runtime_spawn_failed")
    with process:
        try:
            stdout, stderr = process.communicate(timeout=timeout)
        except (subprocess.TimeoutExpired, KeyboardInterrupt) as error:
            try:
                os.killpg(process.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            process.wait()
            if isinstance(error, KeyboardInterrupt):
                raise
            return None, (UNCERTAIN, "timeout after possible dispatch; local process group stopped")
        return subprocess.CompletedProcess(argv, process.returncode, stdout, stderr), None


def _codex_queue(sid, ws, mid, timeout, remote_socket=None):
    argv = ["codex", "queue", "--thread", sid, "--resume", "--message", _prompt(mid)]
    if remote_socket:
        argv.extend(["--remote", f"unix://{remote_socket}"])
    p, err = _run(argv, ws, timeout)
    if err:
        return err
    # A resume warning on stderr can accompany a successful enqueue: rc decides.
    if p.returncode != 0 and (
        "unrecognized subcommand 'queue'" in p.stderr or
        "unexpected argument '--resume' found" in p.stderr
    ):
        return REJECTED, "installed CLI does not support the queue route"
    if p.returncode == 0:
        return ACCEPTED, "queued (receipt only, not completion)" + (
            "; inspect recipient status" if p.stderr.strip() else "")
    return UNCERTAIN, f"queue rc={p.returncode} without a verified receipt"


def steer_or_queue(sid, workspace, mid, timeout, socket):
    deadline = monotonic() + timeout
    state, detail = steer(socket, sid, workspace, _prompt(mid), timeout)
    if state != "fallback":
        return state, detail
    remaining = deadline - monotonic()
    if remaining <= 0:
        return UNAVAILABLE, "Steer declined before delivery and queue budget expired"
    outcome, queue_detail = _codex_queue(sid, workspace, mid, remaining, socket)
    if outcome == REJECTED:
        outcome = UNAVAILABLE
    return outcome, f"{detail}; queue fallback: {queue_detail}"


def _codex_exec(sid, ws, mid, timeout, config):
    argv = ["codex", "-C", ws, *config, "exec", "--skip-git-repo-check", "--sandbox", "read-only", "resume", "--json",
            sid, _prompt(mid)]
    p, err = _run(argv, ws, timeout)
    if err:
        return err
    try:
        events = [json.loads(line) for line in p.stdout.splitlines()]
    except ValueError:
        return UNCERTAIN, "Codex did not return valid JSON events"
    for event in events:
        if event.get("type") not in {"turn.failed", "error"}:
            continue
        error = event.get("error", event)
        if isinstance(error, dict) and error.get("codexErrorInfo") == "usageLimitExceeded":
            return UNCERTAIN, "quota_exhausted"
    done = any(event.get("type") == "turn.completed" for event in events)
    correct_session = any(event.get("type") == "thread.started" and
                          event.get("thread_id") == sid for event in events)
    if p.returncode == 0 and done and correct_session:
        return ACCEPTED, "turn completed"
    return UNCERTAIN, f"exec rc={p.returncode}, completed={done}, correct_session={correct_session}"


def _claude_idle(sid, ws, mid, timeout, mcp_config):
    cfg = mcp_config or json.dumps({"mcpServers": {}})  # default: no MCP servers
    argv = ["claude", "-p", _prompt(mid), "--resume", sid, "--output-format", "json",
            "--permission-mode", "dontAsk", "--tools", "",
            "--strict-mcp-config", "--mcp-config", cfg]
    if mcp_config:  # server must be named "gateway"; dontAsk denies everything else
        argv += ["--allowedTools", "mcp__gateway"]
    p, err = _run(argv, ws, timeout)
    if err:
        return err
    try:
        out = json.loads(p.stdout)
    except ValueError:
        return UNCERTAIN, f"claude rc={p.returncode}, unparsable output"
    if not isinstance(out, dict):
        return UNCERTAIN, "invalid_runtime_output"
    if out.get("is_error") and str(out.get("api_error_status")) == "429":
        return UNCERTAIN, "rate_limited"
    if p.returncode == 0 and out.get("session_id") == sid and not out.get("is_error"):
        return ACCEPTED, "turn completed"
    return UNCERTAIN, f"claude rc={p.returncode}, is_error={out.get('is_error')}"


def codex_notify(sid, workspace, mid, mode, timeout, *, idle_verified,
                 codex_config, remote_socket, **_options):
    if mode == "idle":
        return _codex_exec(sid, workspace, mid, timeout, codex_config)
    state, detail = _codex_queue(sid, workspace, mid, timeout, remote_socket)
    if state == REJECTED and idle_verified:
        state, fallback = _codex_exec(sid, workspace, mid, timeout, codex_config)
        detail = f"{detail} -> fallback exec: {fallback}"
    return state, detail


def claude_notify(sid, workspace, mid, mode, timeout, *, mcp_config, **_options):
    if not mcp_config:
        return REJECTED, "gateway MCP config is required"
    return _claude_idle(sid, workspace, mid, timeout, mcp_config)


ADAPTERS = {"codex": codex_notify, "claude": claude_notify}


def notify(runtime, session_id, workspace, message_id, mode, timeout=60, mcp_config=None,
           *, idle_verified=False, codex_config=(), remote_socket=None):
    """Wake a native session and describe observed transport evidence."""
    try:
        sid = str(uuid.UUID(session_id))
        capabilities = get_runtime(runtime)
    except (ValueError, AttributeError, TypeError):
        return REJECTED, "invalid runtime or session_id"
    if not isinstance(message_id, str) or not _ID.fullmatch(message_id):
        return REJECTED, "invalid message_id"
    if not Path(workspace).is_dir():
        return UNAVAILABLE, "workspace_unavailable"
    if mode not in capabilities.routes or runtime not in ADAPTERS or mode == "channel":
        return REJECTED, f"unsupported runtime/mode: {runtime}/{mode}"
    if mode == "idle" and not idle_verified:
        return REJECTED, "idle ownership was not verified"
    return ADAPTERS[runtime](
        sid, str(Path(workspace).resolve()), message_id, mode, timeout,
        idle_verified=idle_verified, codex_config=codex_config,
        remote_socket=remote_socket, mcp_config=mcp_config,
    )
