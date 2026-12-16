import json
import re
from contextvars import ContextVar
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from math import isfinite
from pathlib import PurePosixPath

PREFIX = "lumiqo.events.issue."
FILTER = PREFIX + "*"
MAX_ARTIFACT_READ_BYTES = 8 * 1024 * 1024
MAX_ATTACHMENT_READ_BYTES = 64 * 1024 * 1024
ARTIFACT_KIND = "workflow-results"
RESULTS_PATH = "results.jsonl"
OUTPUT_INSTRUCTIONS = (
    "Write `$LUMIQO_ARTIFACT_DIR/results.jsonl` as UTF-8 with one JSON value per line. "
    "Create a zero-byte file for zero results. Do not include blank lines. "
    "Put attachments under `$LUMIQO_ARTIFACT_DIR/files/` and list their relative paths "
    "in the relevant JSON object's `files` array (for example, `files/report.md`). "
    "Before finishing, run `workflow-results-check` if the command is available and fix "
    "every problem it reports; it applies the same checks the workflow uses to accept "
    "the output."
)
SHA = re.compile(r"[0-9a-f]{40}")
ARTIFACT_TYPE = re.compile(r"[a-z0-9][a-z0-9-]{0,63}")
KEY = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,127}")
SLUG = re.compile(r"[A-Za-z0-9_-][A-Za-z0-9_.-]*/[A-Za-z0-9_-][A-Za-z0-9_.-]*")


# Set by the runtime while a workflow runs; reads one attachment at an exact artifact commit.
ARTIFACT_READER = ContextVar("lumiqot_artifact_reader", default=None)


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
class Artifact:
    """Publication identity of a verified results.jsonl file."""

    issue: int
    issue_repository: str
    repository: str
    branch: str
    sha: str

    @property
    def path(self):
        return f"results/{self.issue}/{RESULTS_PATH}"


@dataclass(frozen=True)
class Record:
    """One JSON value with its original artifact, line number and file references."""

    value: object
    artifact: Artifact
    line: int
    files: tuple[str, ...] = ()

    def __getitem__(self, key):
        return self.value[key]

    async def read_file(self, path):
        """Return a referenced attachment as bytes, read at this artifact's exact commit SHA.

        path must be one of `files` (for example "files/report.md"). Nothing is read from the
        latest branch and no checkout is required."""
        if not isinstance(path, str) or path not in self.files:
            raise ValueError("path is not an attachment listed in this record's files")
        reader = ARTIFACT_READER.get()
        if reader is None:
            raise RuntimeError("read_file is only available while a workflow is running")
        return await reader(self.artifact, path)


@dataclass(frozen=True)
class Results(Sequence[Record]):
    """Records for one Issue, including provenance for an empty result."""

    artifact: Artifact
    records: tuple[Record, ...]
    # Worker job that produced the Issue's completed event. None when it is unknown
    # (a result stored by an older SDK whose event is no longer in the ledger).
    job_id: str | None = None

    def __len__(self):
        return len(self.records)

    def __getitem__(self, index):
        return self.records[index]


def _invalid_constant(_value):
    raise ValueError("non-JSON constant")


def _finite_float(value):
    number = float(value)
    if not isfinite(number):
        raise ValueError("number outside supported floating point range")
    return number


def parse_records(content, artifact, available_files):
    try:
        lines = content.decode("utf-8").split("\n")
    except UnicodeError:
        raise Rejected("results.jsonl is not UTF-8") from None
    if lines[-1] == "":
        lines.pop()
    records = []
    for line, text in enumerate(lines, 1):
        try:
            value = json.loads(text, parse_constant=_invalid_constant, parse_float=_finite_float)
            files = value.get("files", []) if isinstance(value, dict) else []
            if not isinstance(files, list):
                raise ValueError("files must be an array")
            for name in files:
                path = relative_path(name)
                if len(path.parts) < 2 or path.parts[0] != "files" or name not in available_files:
                    raise ValueError("missing attachment or unsafe attachment path")
        except (ValueError, RecursionError):
            raise Rejected(f"invalid JSON record or attachment at results.jsonl line {line}") from None
        records.append(Record(value, artifact, line, tuple(files)))
    return Results(artifact, tuple(records))


def decode_event(subject, payload, provider, repository):
    try:
        event = json.loads(payload)
        if not isinstance(event, dict):
            return None
        if (type(event.get("version")) is not int or event["version"] != 1
                or event.get("type") != subject
                or subject not in {PREFIX + state for state in ("started", "completed", "failed", "turn_finished")}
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
        turn_fields = ()
        if event["status"] == "turn_finished":
            if (not isinstance(event.get("result"), str)
                    or not re.fullmatch(r"[a-z_]{1,64}", event["result"])
                    or event.get("issue_state") not in ("open", "closed")
                    or event.get("publication") not in ("none", "local", "pushed")
                    or type(event.get("awaiting_input")) is not bool):
                return None
            if not isinstance(event.get("message"), str):
                event["message"] = None
            turn_fields = ("result", "issue_state", "publication", "awaiting_input", "message")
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
            "recorded_at", "artifact_type", "artifact_commit", *turn_fields,
        )}
    except (ValueError, OverflowError, RecursionError):
        return None
