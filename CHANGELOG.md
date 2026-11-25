# Release notes

## v0.2.0

- Session discovery for one registered workspace: `team.py discover --peer <alias>` refreshes a host-side snapshot and the read-only `sessions` MCP tool lists registered peers and recent candidates.
- Send by exact UUID: a discovered opposite-runtime UUID creates a provisional route. The peer is registered only after it claims and replies. Discovering or queueing a UUID does not register it or imply delivery. A registered alias remains the normal path.
- Limits: Codex discovery uses the local App Server thread list for the current account and exact workspace. Claude discovery reads bounded metadata from local project session files because the background-agent list does not cover saved sessions. That file format is not a stable interface, so records can be missing. Neither adapter returns prompts or conversation bodies, and discovery never infers whether a writer is active. A snapshot older than 15 minutes is stale and hides unregistered entries.
- Fallback: if discovery is unavailable or stale, register the session with `dispatch.py --register` and send to its alias.
- Docker image includes `discover.py`. The `.dockerignore` allow-list now matches the Dockerfile.

## v0.1.0

- Named local Codex and Claude peers with a persistent SQLite mailbox.
- Headless, private Codex queue, Claude development Channel, and manual delivery modes.
- Bounded automatic routing, per-session locks, message history, ambiguous-delivery handling, and sender withdrawal before confirmed delivery.
- Docker packaging for the MCP service, with native delivery on the host.
- Read-only protocol probes, end-to-end smoke tests, and unit tests.
