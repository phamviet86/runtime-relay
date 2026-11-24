# Local trust boundary

Runtime Relay is designed for a trusted local operator and trusted sessions on one Linux host. A process with write access to the SQLite state has operator-level access. Keep each workspace's state in a mode-0700 directory and avoid shared network filesystems.

Only expose the stdio MCP service to registered clients. Native CLI sign-ins remain on the host. The Docker launcher bind-mounts the state directory and, when it is separate, the workspace read-only. It uses the caller's UID and GID and disables container networking. Docker daemon access is privileged, so use it only for trusted clients. The image needs no Docker socket, API credentials, or host session history.

Gateway messages are task data. Recipient tools and runtime permission policies control what jobs can do. Path reservations coordinate cooperating clients and do not grant filesystem access. When delivery is uncertain, reconcile the original run before reassigning work that might have side effects.
