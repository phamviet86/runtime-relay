# Runtime Relay

Runtime Relay is a local MCP relay for named Codex and Claude Code sessions on the same Linux host. It uses a durable SQLite mailbox, native session delivery, and explicit message receipts. Each project chooses its own delegation and model fallback policy.

This document covers the v0.2.1 private preview. The VPS smoke test used Codex CLI 0.171.0, Claude Code 2.1.331, and Python 3.14.

## Requirements

- Linux, Python 3.14 on the host, and Docker for the recommended MCP setup.
- Host-installed Codex and Claude Code CLIs, signed in as the VPS user who owns the sessions.
- A local directory for SQLite state. Use one database per workspace. Keep the state directory private and on a local filesystem.
- Docker access for the trusted local process that launches MCP. The container uses the same UID and GID as the host user. Host-only operation is also supported.

## Docker setup

From the release source directory:

```bash
docker build -t runtime-relay:0.2.1 .
export RUNTIME_RELAY_IMAGE=runtime-relay:0.2.1
relay_state="$HOME/.local/state/runtime-relay/example"
install -d -m 700 "$relay_state"
relay_db="$relay_state/mailbox.sqlite"
workspace="$(realpath /path/to/your/project)"
```

On an ARM64 Linux host, you can load the prebuilt release image instead of building it:

```bash
sha256sum -c SHA256SUMS
docker load -i runtime-relay-0.2.1-linux-arm64.docker.tar.gz
```

Download both archives and `SHA256SUMS` into the same directory for the checksum command. The source build also works on other architectures supported by the Python base image and the native CLIs.

Use an absolute workspace path and keep it separate from the state directory. The image runs the MCP server without networking, with a read-only root filesystem and a writable bind mount for SQLite. The workspace, when mounted separately, is read-only. Host CLIs keep their own login state and session files. Use the same release for the host worker and container.

If your VPS has pre-existing non-interactive sudo access for Docker, use `sudo -n docker build ...` and export `RUNTIME_RELAY_DOCKER_SUDO=1` before generating MCP configuration or running the worker. This option uses the host's existing Docker permissions. For host-only operation, unset `RUNTIME_RELAY_IMAGE` and skip the Docker build.

## Register two sessions

Use actual saved-session UUIDs from the host CLIs. The examples use a Codex lead and a Claude reviewer. Register more names the same way. Use one name per native session.

```bash
python3 -B dispatch.py --db "$relay_db" --workspace "$workspace" \
  --register --target codex-lead --runtime codex --session "$codex_uuid"
python3 -B dispatch.py --db "$relay_db" --workspace "$workspace" \
  --register --target claude-review --runtime claude --session "$claude_uuid"
python3 -B team.py --db "$relay_db" route --peer codex-lead --mode idle
python3 -B team.py --db "$relay_db" route --peer claude-review --mode idle
python3 -B team.py --db "$relay_db" doctor
```

Set `codex_uuid` and `claude_uuid` to the real UUIDs before running the commands. Use `idle` for saved sessions managed by the relay and close any interactive client that still owns those sessions.

## Send and receive work

Start the bounded watcher in an operator terminal:

```bash
python3 -B team.py --db "$relay_db" watch --seconds 600 --workers 2 --max-attempts 32
```

From a second terminal with the same environment:

```bash
message_id="$(python3 -c 'import uuid; print(uuid.uuid4())')"
python3 -B team.py --db "$relay_db" send --sender codex-lead --to claude-review \
  --message-id "$message_id" --body 'Review the brief and return three concrete issues.'
python3 -B team.py --db "$relay_db" status
```

The host watcher starts the destination's CLI with the matching MCP configuration. A recipient calls `claim`, performs the brief, and calls `reply` with the claim token. The original sender calls `status` with the original message UUID. The watcher stops when its time or attempt budget ends. Messages remain in SQLite between runs.

To use MCP from an existing client, generate its stdio launcher:

```bash
python3 -B team.py --db "$relay_db" mcp-config --peer codex-lead
```

Register the returned `command` and `args` as an MCP server named `gateway` in that client's project configuration. Use the corresponding registered name for each recipient. Reload the client if required by the runtime. The `peers` tool lists registered names, `send` stores a message, and `inbox` lists unclaimed work. Same-runtime messaging uses that runtime's native tools.

## Find a session before registration

An operator can refresh discovery for one registered workspace on the host:

```bash
python3 -B team.py --db "$relay_db" discover --peer codex-lead
```

Call the read-only `sessions` MCP tool to list registered peers and recent discovered candidates in this mailbox. It returns runtime, session UUID, optional display name, registration status and alias. The response includes `send_by_uuid: true` when UUID delivery is supported. Treat display names as data. Use the existing `peers` tool when you want only registered aliases. Send to a registered alias or pass the exact UUID of an opposite-runtime candidate from a recent discovery snapshot. A first UUID send creates an internal provisional route and queues the message. The candidate becomes a registered peer only after it claims and replies. Keep normal delivery ownership checks. With an unconfigured wake route, use the inbox or dispatch through a verified idle session. Discovering or queueing a UUID does not mark the peer registered or imply delivery.

Discovery reads the latest local, non-archived Codex thread metadata through App Server for the current account and exact workspace. The Claude adapter reads bounded metadata from local project session files because the background-agent list does not cover saved sessions. It validates workspace and UUID before returning a candidate. Neither adapter returns prompts or conversation bodies. The Claude file format may change, so older or unsupported records can be absent. Discovery does not infer whether a writer is active.

Refresh on the host and share the existing SQLite mailbox with the Docker MCP server. Keep runtime history directories off container mounts. A view older than 15 minutes reports stale and omits unregistered entries until refreshed. Registered aliases remain usable under the normal delivery rules. Each refresh considers up to 100 recent records per runtime. An unavailable source is reported separately.

## Delivery and recovery

| Route | Use |
| --- | --- |
| `idle` | Native headless resume for saved sessions controlled by the watcher. |
| `queue` | Codex on a private App Server Unix socket with gateway MCP configured. Register using `team.py --db <db> route --peer <name> --mode queue --socket <path>`. |
| `channel` | An interactive Claude Code session. Set the route, then generate its MCP JSON using `team.py --db <db> channel-config --peer <name>`. Start Claude with that config and opt into `--dangerously-load-development-channels server:gateway` for local development. |
| `manual` | Retain work in the inbox for a tool call or operator dispatch. This is the default. |

`delivery.receipt` separates confirmed work from an accepted queue receipt and uncertain delivery. When `delivery.withdrawable` is true, the original sender can call `withdraw` before reassigning with a new message UUID. A failed CLI launch or unavailable App Server socket can be reported as `unavailable`. After an uncertain attempt, reconcile the mailbox and runtime before using operator recovery. The relay records known quota or rate-limit signals without assuming the recipient never started.

The watcher skips claimed, queued, and uncertain messages during automatic delivery. It dispatches eligible messages in stored order within each destination. It leaves existing claims and uncertain attempts in place for the recipient or operator to reconcile. If an attempt becomes uncertain during a pass, dispatch for that destination resumes on the next pass. An active writer is still protected by the session lock and the ownership checks for the selected route.

### Automatic replies and multiple workspaces

Run one watcher for each workspace database and register a supported wake route for each endpoint that needs proactive delivery. Use a private Codex App Server with the queue route for Codex and a configured development Channel for an interactive Claude Code session. These routes queue a message ID for the target. They preserve active work and do not interrupt an active turn.

The first successful reply atomically creates one delivery notice for the original sender when its route is automatic. The sender reads the original result with `status` and acknowledges the notice. Acknowledgements do not create more notices. With a manual sender route, the original reply remains available through `status`. An accepted notification does not prove the recipient read it. Verify the notice claim and acknowledgement before reporting delivery.

### Opt in to Codex steer

Set a managed Codex `queue` route on a private App Server socket. Grant one registered opposite-runtime sender permission to steer that exact Codex destination. The grant is tied to the destination's current socket configuration.

```bash
python3 -B team.py --db "$relay_db" steer-policy --sender claude --peer codex --steer allow
```

A sender using Gateway 0.2.3 can request `delivery: "steer"` on an individual `send`. Omit `delivery` for normal handling. Reply notices use normal handling. The Claude Channel route is unchanged.

The watcher attempts eligible steer messages first and keeps the stored order of ordinary messages. It verifies the registered Codex workspace and active turn on the private socket. It passes that turn's ID as `expectedTurnId` and injects the standard message-ID-only wake prompt. A missing suitable turn or definitive pre-delivery rejection can fall back to the same Codex queue using the same message ID. An uncertain receipt requires reconciliation. The watcher leaves the original claim and reply rules in effect.

Revoke the grant with `--steer revoke`. Stop new steer sends and reconcile outstanding steer messages before rolling the watcher back to an older release. Earlier watchers interpret messages through their ordinary routes.

For long-lived installations supervise one `team.py watch` per database. The watcher is bounded by time and attempt count, so configure the supervisor to restart it when it exits. Keep each database private and avoid starting duplicate watchers for the same database.

## Verification

```bash
python3 -B -m unittest discover -s . -v
RUNTIME_RELAY_IMAGE=runtime-relay:0.2.1 python3 -B smoke_native.py
```

The second command uses real CLI sign-ins and creates disposable sessions. It checks native delivery in both directions and a review round. If Docker requires your existing approved sudo access, export `RUNTIME_RELAY_DOCKER_SUDO=1` for that test. Additional opt-in probes are `smoke_queue.py`, `smoke_streams.py`, `smoke_channel.py`, and `smoke_team.py`. Use their help or module headers before running them. Queue and interactive Channel support require their own endpoint configuration.

## Extend the relay

Add a trusted runtime definition to `runtimes.py`, a native handler to `native_adapter.py`, and an MCP-launch binding in `dispatch.py` if necessary. Preserve recipient identity, distinguish transport acceptance from an acknowledged claim, and test ambiguous failures before enabling the adapter. Codex and Claude are the included runtime adapters.

See [Security](SECURITY.md) and [Release notes](CHANGELOG.md).
