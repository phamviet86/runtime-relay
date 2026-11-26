# Release notes

## v0.2.3

- Add per-message Codex steer for sender/destination pairs enabled by the operator. Use the registered private App Server socket and an active-turn ID precondition.
- Keep normal queue ordering, Claude Channel delivery, claim ownership and automatic reply notices. Fall back to queue after a definite refusal or in the absence of a suitable turn. Retain uncertain handoffs for reconciliation.

## v0.2.2

- Isolate claimed and uncertain messages during watcher delivery. Eligible messages for the same destination keep their stored order. The watcher preserves existing claims and skips attempts with uncertain delivery so the recipient or operator can reconcile them.
- Recognize Gateway session ownership with Python switches and Docker launch arguments before allowing idle resume.
- Cover stale claims, active reply acknowledgements, uncertain dispatch, multiple destinations, and idle writer ownership.

## v0.2.1

- Automatic reply notices: when a recipient completes a message sent by a peer with an automatic wake route (idle or channel), the gateway queues one delivery notice for the original sender in the same transaction as the reply. The sender reads the result with `status` and acknowledges the notice. Acknowledgements do not create further notices, a retried reply does not create a duplicate, and a sender with a manual route receives none. An accepted notice does not prove the recipient read it.
- Two new unit tests cover the single notice without an acknowledgement loop and the manual-sender case.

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
