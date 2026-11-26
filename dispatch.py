"""Operator command to notify a registered peer about a pending message."""
import argparse
from contextlib import contextmanager
import fcntl
import json
import os
from pathlib import Path
import sys

from gateway import Mailbox
from native_adapter import notify, steer_or_queue
from runtimes import RUNTIMES, get_runtime


def client_args(database, peer, workspace, session):
    server = str(Path(__file__).with_name("gateway.py").resolve())
    return [server, "--db", str(Path(database).resolve()), "--peer", peer,
            "--workspace", str(Path(workspace).resolve()), "--session", session]


def mcp_launch(database, workspace, session, peer, *, channel=False):
    args = client_args(database, peer, workspace, session)
    if channel:
        args.append("--channel")
    image = os.environ.get("RUNTIME_RELAY_IMAGE")
    if not image:
        return {"command": sys.executable, "args": args}

    state = Path(database).resolve().parent
    workspace = Path(workspace).resolve()
    mounts = [f"{state}:{state}:rw"]
    if not workspace.is_relative_to(state):
        mounts.append(f"{workspace}:{workspace}:ro")
    if any(":" in str(path) for path in (state, workspace)):
        raise ValueError("Docker mode requires paths without colons")
    docker = ["docker", "run", "--rm", "-i", "--network", "none", "--read-only",
              "--cap-drop", "ALL", "--security-opt", "no-new-privileges",
              "--user", f"{os.getuid()}:{os.getgid()}"]
    for mount in mounts:
        docker.extend(["-v", mount])
    docker.extend([image, *args[1:]])
    command = ["sudo", "-n", *docker] if os.environ.get("RUNTIME_RELAY_DOCKER_SUDO") == "1" else docker
    return {"command": command[0], "args": command[1:]}


def codex_config(database, workspace, session, peer="codex"):
    launch = mcp_launch(database, workspace, session, peer)
    return ("-c", f"mcp_servers.gateway.command={json.dumps(launch['command'])}",
            "-c", f"mcp_servers.gateway.args={json.dumps(launch['args'])}",
            "-c", 'mcp_servers.gateway.default_tools_approval_mode="approve"')


def claude_config(database, workspace, session, peer="claude", *, channel=False):
    return json.dumps({"mcpServers": {"gateway": mcp_launch(
        database, workspace, session, peer, channel=channel,
    )}})


MCP_CONFIG_BUILDERS = {
    "codex": ("codex_config", codex_config),
    "claude": ("mcp_config", claude_config),
}


def record_change(mailbox, connection, sender, message_id, event, detail, reason):
    previous = connection.execute(
        "SELECT event, detail, reason FROM events WHERE sender = ? AND message_id = ? "
        "ORDER BY rowid DESC LIMIT 1", (sender, message_id),
    ).fetchone()
    if previous is None or tuple(previous) != (event, detail, reason):
        mailbox.event(connection, sender, message_id, event, detail, reason)


def record_busy(mailbox, message_id, target, reason):
    with mailbox.transaction() as connection:
        status = mailbox.apply(connection, "status", {"message_id": message_id})
        if status["destination"] != target:
            raise ValueError("Message belongs to a different destination")
        if status["state"] == "pending" and status["delivery"]["receipt"] in {
            "not_attempted", "not_delivered",
        }:
            record_change(mailbox, connection, mailbox.peer, message_id, "dispatch_busy",
                          "Destination already has an active writer", reason)


@contextmanager
def session_lock(database, session_id):
    path = Path(database).resolve().parent / f".gateway-{session_id}.lock"
    fd = os.open(path, os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
    with os.fdopen(fd, "rb") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            yield False
        else:
            yield True


def session_visible(session_id):
    if session_id in {os.environ.get("CODEX_THREAD_ID"), os.environ.get("CLAUDE_CODE_SESSION_ID")}:
        return True
    needle = session_id.encode()
    for proc in Path("/proc").iterdir():
        if not proc.name.isdecimal():
            continue
        try:
            args = (proc / "cmdline").read_bytes().split(b"\0")
        except OSError:
            continue
        if needle not in args or not args[0]:
            continue
        command = Path(os.fsdecode(args[0])).name
        if command in {*(spec.executable for spec in RUNTIMES.values()), "gateway.py"}:
            return True
        # Python switches and Docker launch arguments can precede the script.
        # Match the gateway's explicit session binding in those command lines.
        if (any(os.path.basename(arg) == b"gateway.py" for arg in args[1:]) and
                (b"--session", needle) in zip(args, args[1:])):
            return True
    return False


def dispatch(mailbox, target, session_id, workspace, message_id, mode, idle_verified,
             timeout=100, remote_socket=None):
    source = mailbox.endpoint()
    destination = Mailbox(mailbox.database, target)
    destination.verify_peer(workspace, session_id)
    if source["engine"] == destination.endpoint()["engine"]:
        raise ValueError("Target must be the opposite runtime")
    with session_lock(mailbox.database, session_id) as acquired:
        if not acquired:
            record_busy(mailbox, message_id, target, "gateway_session_locked")
            return "busy", "Another gateway dispatch owns this session"
        if idle_verified and session_visible(session_id):
            record_busy(mailbox, message_id, target, "native_session_visible")
            return "busy", "Native session or its MCP process is still visible"
        return dispatch_locked(mailbox, target, session_id, workspace, message_id,
                               mode, idle_verified, timeout, remote_socket)


def dispatch_locked(mailbox, target, session_id, workspace, message_id, mode,
                    idle_verified, timeout, remote_socket=None):
    destination = Mailbox(mailbox.database, target)
    engine = destination.endpoint()["engine"]
    runtime = get_runtime(engine)
    if mode == "channel" and (not runtime.channel_capability or destination.route()["mode"] != "channel"):
        raise ValueError("Channel is not configured for this endpoint")
    config = {"idle_verified": idle_verified}
    builder = MCP_CONFIG_BUILDERS.get(engine)
    if builder:
        key_name, build = builder
        config[key_name] = build(mailbox.database, workspace, session_id, target)
    with mailbox.transaction() as connection:
        connection.execute("""
            CREATE TABLE IF NOT EXISTS dispatches (
                sender TEXT, message_id TEXT, target_session TEXT, outcome TEXT, detail TEXT,
                PRIMARY KEY (sender, message_id)
            )
        """)
        key = mailbox.peer, message_id
        message = mailbox.apply(connection, "status", {"message_id": message_id})
        if message["destination"] != target:
            raise ValueError("Message belongs to a different destination")
        if message["state"] != "pending":
            return message["state"], "Recipient already claimed or answered"
        previous = connection.execute(
            "SELECT target_session, outcome, detail FROM dispatches WHERE sender = ? AND message_id = ?",
            key,
        ).fetchone()
        if previous and previous["target_session"] != session_id:
            raise ValueError("Message is already bound to a different session")
        if previous and previous["outcome"] not in {"rejected", "unavailable"}:
            return previous["outcome"], previous["detail"]
        wants_steer = message["requested_delivery"] == "steer"
        if wants_steer and (mode != "queue" or not remote_socket or remote_socket != mailbox.steer_route(
                connection, mailbox.peer, target, require_grant=True)):
            record_change(mailbox, connection, *key, "dispatch_unavailable",
                          "Steer requires its authorized private queue route", "steer_route_unavailable")
            return "unavailable", "Steer requires its authorized private queue route"
        if remote_socket:
            try:
                destination.verify_socket(remote_socket)
            except (OSError, ValueError):
                record_change(mailbox, connection, *key, "dispatch_unavailable",
                              "Registered App Server socket is unavailable", "app_server_unavailable")
                return "unavailable", "Registered App Server socket is unavailable"
        connection.execute(
            "INSERT OR REPLACE INTO dispatches VALUES (?, ?, ?, 'uncertain', ?)",
            (*key, session_id, "Dispatch in progress or interrupted before recording outcome"),
        )

        mailbox.event(connection, *key, "dispatch_started", "steer" if wants_steer else mode)

        if mode == "channel":
            connection.execute("INSERT INTO channel_notices (sender, message_id, destination) "
                               "VALUES (?, ?, ?) ON CONFLICT(sender, message_id) DO NOTHING",
                               (*key, target))
            detail = "Stored notification for the registered Claude Channel"
            connection.execute("UPDATE dispatches SET outcome = 'accepted', detail = ? "
                               "WHERE sender = ? AND message_id = ?", (detail, *key))
            mailbox.event(connection, *key, "dispatch_accepted", detail)
            return "accepted", detail

    if remote_socket:
        config["remote_socket"] = remote_socket
    if wants_steer:
        outcome, detail = steer_or_queue(session_id, workspace, message_id, timeout, remote_socket)
    else:
        outcome, detail = notify(engine, session_id, workspace, message_id, mode, timeout, **config)

    with mailbox.transaction() as connection:
        state = mailbox.apply(connection, "status", {"message_id": message_id})["state"]
        if outcome == "accepted" and (mode == "idle" or "fallback exec" in detail) and state == "pending":
            outcome, detail = "uncertain", "Native turn ended without a mailbox claim"
        connection.execute(
            "UPDATE dispatches SET outcome = ?, detail = ? WHERE sender = ? AND message_id = ?",
            (outcome, detail, *key),
        )
        reason = next((code for code in ("quota_exhausted", "rate_limited",
                                         "runtime_spawn_failed", "workspace_unavailable")
                       if detail == code or detail.endswith(f"fallback exec: {code}")), None)
        mailbox.event(connection, *key, "dispatch_" + outcome, detail, reason)
    return outcome, detail


def recover(mailbox, target, session_id, workspace, message_id):
    """Use only after verifying the old owner stopped and reconciling its effects."""
    source = mailbox.endpoint()
    destination = Mailbox(mailbox.database, target)
    destination.verify_peer(workspace, session_id)
    if source["engine"] == destination.endpoint()["engine"]:
        raise ValueError("Target must be the opposite runtime")
    with session_lock(mailbox.database, session_id) as acquired:
        if not acquired or session_visible(session_id):
            raise ValueError("Destination session is still visible or owned by the gateway")
        with mailbox.transaction() as connection:
            message = mailbox.apply(connection, "status", {"message_id": message_id})
            if message["destination"] != target:
                raise ValueError("Message belongs to a different destination")
            if message["state"] in {"completed", "withdrawn"}:
                raise ValueError("Completed or withdrawn messages cannot be recovered")
            key = mailbox.peer, message_id
            connection.execute("UPDATE messages SET claim_token = NULL "
                               "WHERE sender = ? AND message_id = ?", key)
            if connection.execute("SELECT 1 FROM sqlite_master WHERE name = 'dispatches'").fetchone():
                connection.execute("DELETE FROM dispatches WHERE sender = ? AND message_id = ?", key)
            connection.execute("DELETE FROM channel_notices WHERE sender = ? AND message_id = ?", key)
            mailbox.event(connection, *key, "recovered", target)
    return "pending", "Previous claim invalidated"



def main():
    os.umask(0o077)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", required=True, type=Path)
    parser.add_argument("--workspace", required=True, type=Path)
    parser.add_argument("--target", required=True)
    parser.add_argument("--sender")
    parser.add_argument("--runtime", choices=sorted(RUNTIMES))
    parser.add_argument("--session", required=True)
    parser.add_argument("--message")
    parser.add_argument("--register", action="store_true")
    parser.add_argument("--mode", choices=("queue", "idle", "channel"))
    parser.add_argument("--idle-verified", action="store_true")
    parser.add_argument("--recover-after-verification", action="store_true")
    args = parser.parse_args()
    if args.register:
        Mailbox(args.db, args.target).register(args.workspace, args.session, args.runtime)
        print(json.dumps({"outcome": "registered", "target": args.target}))
        return
    if not args.message:
        parser.error("--message is required unless registering a peer")
    target = Mailbox(args.db, args.target).endpoint()
    if args.target not in {"codex", "claude"} and not args.sender:
        parser.error("--sender is required for named endpoints")
    mailbox = Mailbox(args.db, args.sender or ("codex" if args.target == "claude" else "claude"))
    mode = args.mode or ("queue" if target["engine"] == "codex" else "idle")
    if args.recover_after_verification:
        outcome, detail = recover(mailbox, args.target, args.session, args.workspace, args.message)
    else:
        outcome, detail = dispatch(mailbox, args.target, args.session, args.workspace,
                                   args.message, mode, args.idle_verified)
    print(json.dumps({"outcome": outcome, "detail": detail}))


if __name__ == "__main__":
    main()
