"""Trusted runtime capability registry. Model selection belongs to the calling project."""
from dataclasses import dataclass


@dataclass(frozen=True)
class Runtime:
    executable: str
    routes: frozenset[str]
    channel_capability: str | None = None


RUNTIMES = {
    "codex": Runtime("codex", frozenset({"idle", "queue"})),
    "claude": Runtime("claude", frozenset({"idle", "channel"}), "claude/channel"),
}


def get_runtime(name):
    try:
        return RUNTIMES[name]
    except KeyError:
        raise ValueError(f"Unsupported runtime: {name}") from None
