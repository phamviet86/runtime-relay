"""Operate the gateway for named Codex and Claude sessions on one VPS."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import shutil
import json
import os
from time import monotonic, sleep
from pathlib import Path

from dispatch import claude_config, dispatch, mcp_launch, session_lock, session_visible
from discover import refresh
from gateway import Mailbox
from runtimes import get_runtime


def messages(database, pending_only=False):
    mailbox = Mailbox(database, "")
    with mailbox.transaction() as connection:
        rows = connection.execute("""
            SELECT * FROM messages
            WHERE ? = 0 OR (claim_token IS NULL AND withdrawn = 0)
            ORDER BY rowid
        """, (pending_only,)).fetchall()
        return [{"sender": row["sender"], **mailbox.message_status(connection, row)}
                for row in rows]


def delivery_state(item, now, stale_after=120):
    events = item["events"]
    attempt = next((event for event in events if event["event"].startswith("dispatch_")
                    or event["event"] == "recovered"), None)
    if item["state"] in {"completed", "withdrawn"}:
        return item["state"]
    if item["state"] == "claimed":
        claimed = next((event for event in events if event["event"] == "claimed"), None)
        if claimed and event_age(claimed, now) >= stale_after:
            return "stale_claimed"
        return "claimed"
    if not attempt or attempt["event"] == "recovered":
        return "pending"
    if attempt["event"] == "dispatch_accepted":
        return "stale_queued" if event_age(attempt, now) >= stale_after else "queued"
    if attempt["event"] in {"dispatch_rejected", "dispatch_unavailable", "dispatch_busy"}:
        return attempt["event"].removeprefix("dispatch_")
    return "uncertain"


def event_age(event, now):
    stamp = datetime.fromisoformat(event["created_at"]).replace(tzinfo=timezone.utc)
    return (now - stamp).total_seconds()


def doctor(database):
    mailbox = Mailbox(database, "")
    with mailbox.transaction() as connection:
        peers = [dict(row) for row in connection.execute(
            "SELECT runtime AS name, engine, session_id, workspace, provisional FROM peers ORDER BY runtime"
        )]
    for peer in peers:
        peer["cli_path"] = shutil.which(get_runtime(peer["engine"]).executable)
        peer["workspace_exists"] = Path(peer["workspace"]).is_dir()
        peer["route"] = Mailbox(database, peer["name"]).route()["mode"]
        peer["visible_owner"] = session_visible(peer["session_id"])
        peer["headless"] = ("unavailable" if not peer["cli_path"] or not peer["workspace_exists"]
                            else "busy" if peer["visible_owner"] else "verify_idle")
    states = {}
    now = datetime.now(timezone.utc)
    for item in messages(database):
        state = delivery_state(item, now)
        states[state] = states.get(state, 0) + 1
    return {"peers": peers, "messages": states}


def pump(database, limit, idle_verified, timeout, budget=360, workers=1, auto=False):
    if min(limit, timeout, budget, workers) <= 0:
        raise ValueError("Pump limits must be positive")
    with session_lock(database, "pump") as acquired:
        if not acquired:
            return []
        return pump_snapshot(database, limit, idle_verified, timeout, budget, workers, auto)


def pump_snapshot(database, limit, idle_verified, timeout, budget, workers, auto=False):
    groups = {}
    deadline = monotonic() + budget
    now = datetime.now(timezone.utc)
    selected = 0
    snapshot = messages(database)
    for item in sorted(snapshot, key=lambda item: item["requested_delivery"] != "steer"):
        state = delivery_state(item, now)
        # A claim or uncertain delivery belongs to one message. Leave it for
        # the recipient or operator while dispatching eligible siblings in order.
        if state not in {"pending", "rejected", "busy"}:
            continue
        failures = sum(event["event"] == "dispatch_rejected" for event in item["events"])
        if failures >= 3 and state == "rejected":
            continue
        recipient = Mailbox(database, item["destination"])
        target = recipient.endpoint()
        route = recipient.route() if auto else {
            "mode": "idle" if idle_verified else "queue", "socket_path": None,
        }
        if route["mode"] == "manual" or route["mode"] not in get_runtime(target["engine"]).routes:
            continue
        groups.setdefault(item["destination"], (target, route, []))[2].append(item)
        selected += 1
        if selected == limit:
            break

    def deliver(group):
        target, route, items = group
        outputs = []
        for item in items:
            remaining = deadline - monotonic()
            if remaining <= 0:
                break
            options = {"remote_socket": route["socket_path"]} if route["socket_path"] else {}
            result = dispatch(Mailbox(database, item["sender"]), item["destination"],
                              target["session_id"], target["workspace"], item["message_id"],
                              route["mode"], route["mode"] == "idle", min(timeout, remaining),
                              **options)
            outputs.append({"message_id": item["message_id"], "destination": item["destination"],
                            "transport": result[0], "detail": result[1]})
            if result[0] in {"busy", "uncertain", "unavailable"}:
                break
        return outputs

    with ThreadPoolExecutor(max_workers=workers) as pool:
        return [item for output in pool.map(deliver, groups.values()) for item in output]


def watch(database, seconds, limit, workers, timeout, max_attempts=64):
    with session_lock(database, "watch") as acquired:
        if not acquired:
            raise RuntimeError("Another watch process owns this mailbox")
        deadline = monotonic() + seconds
        while max_attempts > 0 and (remaining := deadline - monotonic()) > 0:
            outcomes = pump(database, min(limit, max_attempts), False, timeout,
                            remaining, workers, auto=True)
            max_attempts -= len(outcomes)
            for outcome in outcomes:
                print(json.dumps(outcome, ensure_ascii=False), flush=True)
            sleep(min(1, max(0, deadline - monotonic())))


def main():
    os.umask(0o077)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", required=True, type=Path)
    parser.add_argument("operation", choices=("status", "doctor", "discover", "pump", "send", "watch", "route", "channel-config", "mcp-config", "steer-policy"))
    parser.add_argument("--idle-verified", action="store_true",
                        help="Confirm no external writer owns any target selected for a headless turn")
    parser.add_argument("--peer")
    parser.add_argument("--mode", choices=("idle", "queue", "channel", "manual"))
    parser.add_argument("--socket")
    parser.add_argument("--seconds", type=int, default=120)
    parser.add_argument("--max-attempts", type=int, default=64)
    parser.add_argument("--sender")
    parser.add_argument("--to")
    parser.add_argument("--message-id")
    parser.add_argument("--body")
    parser.add_argument("--limit", type=int, default=8)
    parser.add_argument("--timeout", type=int, default=75)
    parser.add_argument("--workers", type=int, choices=range(1, 5), default=1)
    parser.add_argument("--steer", choices=("allow", "revoke"))
    parser.add_argument("--delivery", choices=("queue", "steer"), default="queue")
    args = parser.parse_args()
    if min(args.limit, args.timeout, args.seconds, args.max_attempts) < 1:
        parser.error("limit and timeout must be positive")
    if args.operation == "steer-policy":
        if not all((args.peer, args.sender, args.steer)):
            parser.error("steer-policy requires --peer, --sender, and --steer")
        Mailbox(args.db, args.peer).configure_steer(args.sender, args.steer == "allow")
        print(json.dumps({"sender": args.sender, "destination": args.peer, "steer": args.steer}))
        return
    if args.operation == "watch":
        watch(args.db, args.seconds, args.limit, args.workers, args.timeout, args.max_attempts)
        return
    if args.operation in {"route", "channel-config", "mcp-config"}:
        if not args.peer:
            parser.error("--peer is required")
        peer = Mailbox(args.db, args.peer)
        if args.operation == "route":
            if not args.mode:
                parser.error("--mode is required")
            peer.configure_route(args.mode, args.socket)
            result = peer.route()
        elif args.operation == "channel-config":
            endpoint = peer.endpoint()
            if peer.route()["mode"] != "channel":
                parser.error("Configure the peer for channel mode first")
            result = json.loads(claude_config(args.db, endpoint["workspace"],
                                              endpoint["session_id"], args.peer, channel=True))
        else:
            endpoint = peer.endpoint()
            result = mcp_launch(args.db, endpoint["workspace"], endpoint["session_id"], args.peer)
    elif args.operation == "discover":
        if not args.peer:
            parser.error("--peer is required")
        result = refresh(Mailbox(args.db, args.peer))
    elif args.operation == "status":
        now = datetime.now(timezone.utc)
        result = [{**item, "delivery_state": delivery_state(item, now)} for item in messages(args.db)]
    elif args.operation == "doctor":
        result = doctor(args.db)
    elif args.operation == "send":
        if not all((args.sender, args.to, args.message_id, args.body)):
            parser.error("send requires --sender, --to, --message-id, and --body")
        result = Mailbox(args.db, args.sender).call("send", {
            "destination": args.to, "message_id": args.message_id, "body": args.body,
            "delivery": args.delivery,
        })
    else:
        result = pump(args.db, args.limit, args.idle_verified, args.timeout, workers=args.workers)
    print(json.dumps(result, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
