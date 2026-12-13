"""Worker Evaluator CLI (evaluate, promote, eval-status) as durable workflow calls."""

import asyncio
import hashlib
import json
import re
from collections.abc import Mapping
from dataclasses import dataclass, field

from .model import SLUG

REQUEST_ID = re.compile(r"[A-Za-z0-9][A-Za-z0-9_-]{0,63}")
REVISION = re.compile(r"[0-9a-f]{40}|[0-9a-f]{64}")
REPOSITORY = re.compile(r"[A-Za-z0-9_-][A-Za-z0-9_.-]*(\.gitea)?/[A-Za-z0-9_-][A-Za-z0-9_.-]*")
BRANCH_COMPONENT = re.compile(r"[A-Za-z0-9_][A-Za-z0-9_.+@-]*")
MAX_REQUEST_BYTES = 1024 * 1024
ACTIVE = frozenset({"preparing", "running", "publishing"})
# Statuses of a stored result that will never change without a new request.
TERMINAL = frozenset({
    "passed", "failed", "timed_out", "promoted", "partial", "rejected",
    "interrupted", "blocked", "error", "abandoned",
})
# CLI diagnostics (no result JSON) that mean "nothing was accepted; send it again later".
RETRYABLE_DIAGNOSTIC = re.compile(
    r"busy|in use|in-use|already (running|active|in progress)|another program|program is running|"
    r"draining|drain|reserved|reservation|locked|blocked by|temporar|try again|"
    r"connection refused|no such file or directory|cannot connect|connect:|broken pipe|"
    r"connection reset|unavailable|timed out connecting",
    re.IGNORECASE,
)
LOG_EXCERPT = 4096
POLL_INTERVAL = 1.0
RETRY_INTERVAL = 2.0


class EvaluatorError(RuntimeError):
    """The Worker CLI failed without an Evaluator result that the SDK can classify as retryable."""

    def __init__(self, message, *, exit_code=None, diagnostic=""):
        super().__init__(message)
        self.exit_code = exit_code
        self.diagnostic = diagnostic


@dataclass(frozen=True)
class EvaluationResult:
    """Result of an evaluate or promote operation.

    Fields a status does not carry (for example exit_code of a promotion or before a
    program ran) are None, or empty for members. raw keeps the complete Worker JSON.
    """

    id: str
    status: str
    passed: bool
    exit_code: int | None = None
    stdout: str | None = None
    stderr: str | None = None
    directory: str | None = None
    members: tuple[Mapping, ...] = ()
    logs_truncated: bool = False
    raw: Mapping = field(default_factory=dict, compare=False)

    @property
    def kind(self):
        return self.raw.get("kind")

    @classmethod
    def from_json(cls, data):
        """Build from a Worker result object (or a value saved by to_json)."""
        if not isinstance(data, Mapping) or not isinstance(data.get("id"), str) or not isinstance(data.get("status"), str):
            raise ValueError("not a Worker Evaluator result")
        members = data.get("members")
        members = tuple(row for row in members if isinstance(row, Mapping)) if isinstance(members, list) else ()
        code = data.get("exit_code")
        return cls(
            id=data["id"], status=data["status"], passed=data["status"] == "passed",
            exit_code=code if type(code) is int else None,
            stdout=data["stdout"] if isinstance(data.get("stdout"), str) else None,
            stderr=data["stderr"] if isinstance(data.get("stderr"), str) else None,
            directory=data["directory"] if isinstance(data.get("directory"), str) else None,
            members=members, logs_truncated=data.get("logs_truncated") is True, raw=dict(data),
        )

    def to_json(self):
        """The complete Worker JSON, which from_json reads back identically."""
        return dict(self.raw)

    def __getitem__(self, key):
        return self.raw[key]

    def reference(self):
        """Compact input reference for agent(inputs=[result]).

        Logs and output/ live on the Worker host under `directory`; the child Issue reads
        them from there. Only a short excerpt of each log is inlined."""
        entry = {
            "program": {
                "id": self.id, "kind": self.kind, "status": self.status, "passed": self.passed,
                "exit_code": self.exit_code, "directory": self.directory,
                "logs_truncated": self.logs_truncated,
                "members": [dict(row) for row in self.members],
            },
        }
        if self.directory:
            entry["files"] = {name: f"{self.directory}/{name}"
                              for name in ("stdout.log", "stderr.log", "members.json", "output")}
        for name in ("stdout", "stderr"):
            text = getattr(self, name)
            if text:
                entry["program"][name] = text if len(text) <= LOG_EXCERPT else text[-LOG_EXCERPT:]
                entry["program"][name + "_excerpt_truncated"] = len(text) > LOG_EXCERPT
        return entry


# Former names, kept as aliases.
ProgramError = EvaluatorError
ProgramResult = EvaluationResult


def request_id(prefix, identity):
    """Deterministic 1-64 character Worker request ID, unique per workflow call position."""
    digest = hashlib.sha256(json.dumps(identity, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
    return f"{prefix}-{digest[:48]}"


def _text(value, name, *, allow_empty=False):
    if not isinstance(value, str) or (not value and not allow_empty) or "\x00" in value:
        raise ValueError(f"{name} must be a{'' if allow_empty else ' non-empty'} string without NUL")
    return value


def branch_name(value, name="branch"):
    _text(value, name)
    parts = value.split("/")
    if (len(value) > 255 or not all(BRANCH_COMPONENT.fullmatch(part) for part in parts)
            or ".." in value or value.endswith(".") or any(part.endswith(".lock") for part in parts)
            or "@{" in value or value == "@"):
        raise ValueError(f"{name} must be a valid Git branch name")
    return value


def invoke_request(*, job_id, repository, branch, revisions, cwd_repository, cwd, command, stdin,
                   timeout_seconds):
    """Validate evaluate() arguments and return the Worker JSON without request_id."""
    if (job_id is None) == (repository is None):
        raise ValueError("evaluate expects exactly one of job_id or repository")
    request = {}
    if job_id is not None:
        _text(job_id, "job_id")
        if len(job_id) > 128:
            raise ValueError("job_id is too long")
        request["job_id"] = job_id
        if branch is not ...:
            raise ValueError("branch applies only to a repository invocation")
    else:
        _text(repository, "repository")
        if not REPOSITORY.fullmatch(repository):
            raise ValueError("repository must be owner/repo (owner.gitea/repo for Gitea)")
        request["repository"] = repository
        if branch is not ...:
            request["branch"] = branch_name(branch)
    if revisions is not ... and revisions is not None:
        if (not isinstance(revisions, Mapping) or any(
                not isinstance(k, str) or not k or not isinstance(v, str) or not REVISION.fullmatch(v)
                for k, v in revisions.items())):
            raise ValueError("revisions maps workspace aliases to full lowercase commit SHAs")
        request["revisions"] = dict(revisions)
    if (not isinstance(command, (list, tuple)) or not command
            or any(not isinstance(part, str) or "\x00" in part for part in command) or not command[0]):
        raise ValueError("command must be a non-empty list of strings with an executable first")
    request["command"] = list(command)
    if cwd_repository is not None:
        request["cwd_repository"] = _text(cwd_repository, "cwd_repository")
    request["cwd"] = _text(cwd, "cwd")
    request["stdin"] = _text(stdin, "stdin", allow_empty=True)
    if type(timeout_seconds) is not int or not 1 <= timeout_seconds <= 86400:
        raise ValueError("timeout_seconds must be an integer from 1 to 86400")
    request["timeout_seconds"] = timeout_seconds
    _size(request)
    return request


def promote_request(*, candidate_id, target_branch):
    if not isinstance(candidate_id, str) or not REQUEST_ID.fullmatch(candidate_id):
        raise ValueError("candidate_id must be a Worker Evaluator ID (the id of a passed EvaluationResult)")
    return {"candidate_id": candidate_id, "target_branch": branch_name(target_branch, "target_branch")}


def _size(request):
    if len(json.dumps(request).encode()) > MAX_REQUEST_BYTES - 256:
        raise ValueError("Evaluator request is larger than 1 MiB")


@dataclass(frozen=True)
class Outcome:
    """One CLI process: exit code, parsed stdout JSON object (or None) and stderr text."""

    code: int
    data: dict | None
    stderr: str
    stdout: str = ""


class WorkerCli:
    """Asynchronous wrapper around `lumiqo-worker evaluate|promote|eval-status`."""

    # The SDK records evaluate calls with the kind "invoke" for replay compatibility.
    SUBCOMMANDS = {"invoke": "evaluate", "promote": "promote"}

    def __init__(self, worker, config):
        self.worker = str(worker)
        self.config = str(config)

    async def _run(self, args, payload=None):
        process = await asyncio.create_subprocess_exec(
            self.worker, *args, "-config", self.config,
            stdin=asyncio.subprocess.PIPE if payload is not None else asyncio.subprocess.DEVNULL,
            stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
        )
        try:
            out, err = await process.communicate(payload)
        except BaseException:
            # A CLI disconnect never cancels an accepted program; recovery asks for it by ID.
            if process.returncode is None:
                process.kill()
            await process.wait()
            raise
        text = out.decode("utf-8", "replace")
        try:
            data = json.loads(text)
        except (ValueError, RecursionError):
            data = None
        return Outcome(process.returncode, data if isinstance(data, dict) else None,
                       err.decode("utf-8", "replace").strip(), text.strip())

    def submit(self, kind, request):
        return self._run([self.SUBCOMMANDS[kind]], json.dumps(request).encode())

    def status(self, request):
        return self._run(["eval-status", "-request-id", request])


def _result_for(outcome, rid):
    data = outcome.data
    if (data and data.get("id") == rid and type(data.get("version")) is int
            and isinstance(data.get("status"), str) and isinstance(data.get("kind"), str)):
        return EvaluationResult.from_json(data)
    return None


async def execute(cli, kind, request, rid, *, sleep=None):
    """Submit and follow one Worker operation until it has a terminal result.

    Returns an EvaluationResult. Acceptance conflicts and RPC disconnects are recovered with
    eval-status or by resending the same request_id (never a new one). Raises
    EvaluatorError for diagnostics that are neither a result nor a known retryable condition."""
    sleep = sleep or asyncio.sleep
    body = {"request_id": rid, **request}
    status_poll = False
    while True:
        if status_poll:
            outcome = await cli.status(rid)
        else:
            outcome = await cli.submit(kind, body)
        result = _result_for(outcome, rid)
        if result is not None:
            if result.status in ACTIVE:
                status_poll = True  # accepted and still working; follow it by ID
                await sleep(POLL_INTERVAL)
                continue
            if result.status in TERMINAL:
                return result
            raise EvaluatorError(f"unknown Worker Evaluator status {result.status!r}", exit_code=outcome.code)
        if outcome.code == 2:
            raise EvaluatorError("Worker rejected the request input", exit_code=2,
                               diagnostic=outcome.stderr or outcome.stdout)
        diagnostic = outcome.stderr or outcome.stdout
        if not status_poll:
            # No usable result: either not accepted, or accepted and the connection was lost.
            probe = await cli.status(rid)
            result = _result_for(probe, rid)
            if result is not None:
                status_poll = True
                if result.status in TERMINAL:
                    return result
                await sleep(POLL_INTERVAL)
                continue
        if RETRYABLE_DIAGNOSTIC.search(diagnostic or ""):
            await sleep(RETRY_INTERVAL)
            continue
        raise EvaluatorError(f"Worker CLI failed with exit code {outcome.code}: {diagnostic[:500]}",
                           exit_code=outcome.code, diagnostic=diagnostic)
