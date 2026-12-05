import json
import re
from dataclasses import dataclass
from datetime import datetime
from pathlib import PurePosixPath
from typing import Callable, ClassVar

PREFIX = "lumiqo.events.issue."
FILTER = PREFIX + "*"
MAX_ARTIFACT_READ_BYTES = 8 * 1024 * 1024
SHA = re.compile(r"[0-9a-f]{40}")
ARTIFACT_TYPE = re.compile(r"[a-z0-9][a-z0-9-]{0,63}")
KEY = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,127}")
SLUG = re.compile(r"[A-Za-z0-9_-][A-Za-z0-9_.-]*/[A-Za-z0-9_-][A-Za-z0-9_.-]*")


class Retryable(RuntimeError):
    """Temporary failure or an Issue POST that needs reconciliation."""


class Rejected(ValueError):
    """An event or artifact failed a permanent validation check."""


def utc_time(value):
    parsed = datetime.fromisoformat(value)
    if parsed.utcoffset() is None:
        raise ValueError("expected a timestamp with a timezone")
    return parsed.timestamp()


def relative_path(value):
    if not isinstance(value, str) or not value or "\\" in value:
        raise ValueError("expected a relative file path")
    path = PurePosixPath(value)
    if (not path.parts or path.is_absolute() or path.as_posix() != value
            or any(part in (".", "..") or part.lower() == ".git" for part in value.split("/"))
            or any(ord(character) < 32 or ord(character) == 127 for character in value)):
        raise ValueError("expected a safe relative file path")
    return path


@dataclass(frozen=True)
class Task:
    key: str
    title: str
    body: str


@dataclass(frozen=True)
class Artifact:
    """Verified artifact metadata with content access during a synchronous hook."""

    issue: int
    type: str
    repository: str
    branch: str
    sha: str
    paths: tuple[str, ...]

    # Runtime state is excluded from the dataclass metadata and SQLite snapshots.
    _verified_files: ClassVar[dict[str, bytes] | None] = None
    _reader: ClassVar[Callable[[str], bytes] | None] = None

    def read_bytes(self, path: str) -> bytes:
        """Read an allowlisted relative path during the hook, up to 8 MiB."""
        relative_path(path)
        if path not in self.paths:
            raise ValueError("path is not a verified artifact file")
        reader = self._reader
        if reader is None:
            raise RuntimeError("artifact content is only available during its hook")
        return reader(path)

    def read_text(self, path: str, encoding: str = "utf-8") -> str:
        """Read and strictly decode an allowlisted file during the hook."""
        return self.read_bytes(path).decode(encoding)


def decode_event(subject, payload, provider, repository):
    try:
        event = json.loads(payload)
        if not isinstance(event, dict):
            return None
        if (type(event.get("version")) is not int or event["version"] != 1
                or event.get("type") != subject
                or subject not in {PREFIX + state for state in ("started", "completed", "failed")}
                or event.get("status") != subject.removeprefix(PREFIX)
                or event.get("provider") != provider or event.get("repository") != repository):
            return None
        for key, minimum in (("issue_number", 1), ("turn", 1), ("attempt", 0)):
            if type(event.get(key)) is not int or not minimum <= event[key] < 2**63:
                return None
        for key in ("event_id", "job_id", "timestamp"):
            if not isinstance(event.get(key), str) or not event[key] or len(event[key]) > 128:
                return None
            event[key].encode("utf-8")
        event["recorded_at"] = utc_time(event["timestamp"])
        kind = event.get("artifact_type")
        if kind is not None and (not isinstance(kind, str) or not ARTIFACT_TYPE.fullmatch(kind)):
            return None
        # Keep only known protocol fields in the inbox.
        commit = event.get("artifact_commit")
        event["artifact_commit"] = {
            name: commit[name]
            for name in ("repository", "branch", "sha")
            if isinstance(commit, dict) and isinstance(commit.get(name), str)
            and len(commit[name]) <= 512 and commit[name].isascii()
        }
        return {key: event.get(key) for key in (
            "event_id", "job_id", "issue_number", "turn", "attempt", "status",
            "recorded_at", "artifact_type", "artifact_commit",
        )}
    except (ValueError, OverflowError, RecursionError):
        return None
