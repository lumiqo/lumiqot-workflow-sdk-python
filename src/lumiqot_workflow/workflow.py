import asyncio
import fcntl
import hashlib
import itertools
import json
import logging
import math
import os
import re
import socket
import sqlite3
import sys
import time
from collections.abc import Iterable
from contextvars import ContextVar
from dataclasses import asdict, dataclass, field, replace
from pathlib import Path

from ._logging import error_type, event_id
from .model import (
    ARTIFACT_KIND, ARTIFACT_READER, OUTPUT_INSTRUCTIONS, Artifact, Record, Rejected, Results,
    Retryable, decode_event, utc_time,
)
from .program import (
    EvaluationResult, branch_name, execute, invoke_request, promote_request, request_id,
)
from .services import has_label, issue_author, issue_lines

LOG = logging.getLogger(__name__)
# Loops wait for wake() after every database write; this interval is only a safety net
# for a missed wake-up (for example a control command written while the socket was absent).
POLL_INTERVAL = 10.0
WAKE_SOCKET = "wake.sock"
ACTIVE_RUN_STATES = ("ready", "running", "blocked")
FINISHED_ISSUE_STATES = ("verified", "failed", "rejected")
MAX_CANCEL_REASON = 200
MAX_PENDING_POSTS = 8
DEFAULT_PROFILE = "codex"
PROFILE_PATTERN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,63}$")
DIRECTIVE = f"/ai artifact-type {ARTIFACT_KIND}"
EVENT_RANK = {"started": 0, "failed": 1, "completed": 2, "turn_finished": 2}
SCHEMA = """
CREATE TABLE IF NOT EXISTS settings (key TEXT PRIMARY KEY, value TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS events (
    id TEXT PRIMARY KEY, issue INTEGER NOT NULL, payload TEXT NOT NULL,
    outcome TEXT, retry_at REAL NOT NULL DEFAULT 0, last_error TEXT
);
CREATE INDEX IF NOT EXISTS events_work ON events(outcome, retry_at);
CREATE TABLE IF NOT EXISTS issues (
    number INTEGER PRIMARY KEY, root INTEGER NOT NULL,
    state TEXT NOT NULL DEFAULT 'waiting', result TEXT,
    turn INTEGER NOT NULL DEFAULT 0, attempt INTEGER NOT NULL DEFAULT 0,
    event_rank INTEGER NOT NULL DEFAULT 0, recorded_at REAL NOT NULL DEFAULT 0,
    event_id TEXT, error TEXT
);
CREATE TABLE IF NOT EXISTS runs (
    root INTEGER PRIMARY KEY, state TEXT NOT NULL DEFAULT 'ready',
    blocked_issue INTEGER, blocked_event TEXT,
    input TEXT, created_at REAL, started_at REAL, finished_at REAL, result TEXT, error TEXT
);
CREATE INDEX IF NOT EXISTS runs_state ON runs(state);
-- plan: canonical JSON of the execution-relevant call plan, compared strictly on replay.
-- metadata: JSON for observation only (never compared, may be extended freely).
CREATE TABLE IF NOT EXISTS plans (
    root INTEGER NOT NULL, position INTEGER NOT NULL, version INTEGER NOT NULL,
    plan TEXT NOT NULL, metadata TEXT NOT NULL DEFAULT '{}',
    PRIMARY KEY (root, position)
);
CREATE TABLE IF NOT EXISTS outbox (
    marker TEXT PRIMARY KEY, root INTEGER NOT NULL, title TEXT NOT NULL, body TEXT NOT NULL,
    actor INTEGER, number INTEGER UNIQUE, retry_at REAL NOT NULL DEFAULT 0, last_error TEXT,
    profile TEXT NOT NULL DEFAULT 'codex'
);
CREATE TABLE IF NOT EXISTS programs (
    root INTEGER NOT NULL, position INTEGER NOT NULL, kind TEXT NOT NULL,
    request_id TEXT NOT NULL UNIQUE, result TEXT,
    PRIMARY KEY (root, position)
);
CREATE INDEX IF NOT EXISTS outbox_work ON outbox(number, retry_at);
-- `/ai stop` comments queued for child Issues of a force-stopped run.
CREATE TABLE IF NOT EXISTS stops (
    number INTEGER PRIMARY KEY, root INTEGER NOT NULL,
    sent_at REAL, retry_at REAL NOT NULL DEFAULT 0, last_error TEXT
);
"""

# Columns added after the first v2 release; existing databases gain them in place.
MIGRATIONS = {
    "outbox": {"profile": "TEXT NOT NULL DEFAULT 'codex'", "wait_turn": "INTEGER NOT NULL DEFAULT 0",
               "cancelled_at": "REAL"},
    "runs": {"input": "TEXT", "created_at": "REAL", "started_at": "REAL",
             "finished_at": "REAL", "result": "TEXT", "error": "TEXT",
             "revision": "INTEGER", "source_sha256": "TEXT", "lock_sha256": "TEXT",
             "cancel_requested_at": "REAL", "cancel_reason": "TEXT",
             "cancel_children": "INTEGER NOT NULL DEFAULT 0"},
}
MAX_INPUT_BYTES = 1024 * 1024

PLAN_VERSION = 1

CURRENT_RUN = ContextVar("lumiqot_workflow_run", default=None)
PACKAGE_DIR = os.path.dirname(os.path.abspath(__file__))


def call_site():
    """Where the Workflow source made the current SDK call, for observation only.

    Returns {file, line, column, end_line, end_column} or None. Lines and columns are one-based
    and end_column is exclusive; columns count UTF-8 bytes as the interpreter reports them.
    Frames inside this package are skipped, so wrappers report their caller."""
    frame = sys._getframe(1)
    while frame is not None and os.path.dirname(os.path.abspath(frame.f_code.co_filename)) == PACKAGE_DIR:
        frame = frame.f_back
    if frame is None or frame.f_lasti < 0:
        return None
    try:
        line, end_line, column, end_column = next(itertools.islice(
            frame.f_code.co_positions(), frame.f_lasti // 2, None))
    except (StopIteration, AttributeError):
        return None
    if line is None:
        return None
    return {"file": frame.f_code.co_filename, "line": line, "end_line": end_line or line,
            "column": None if column is None else column + 1,
            "end_column": None if end_column is None else end_column + 1}


@dataclass(frozen=True)
class TurnResult:
    """Outcome of a child Issue turn. Only verified output is exposed in results."""

    number: int
    job_id: str
    turn: int
    attempt: int
    status: str
    issue_state: str
    publication: str
    awaiting_input: bool
    results: Results | None
    artifact_error: str | None


class IssueFailed(RuntimeError):
    """A child Issue stopped or its published output failed verification."""

    def __init__(self, number, event, reason):
        super().__init__(f"Issue #{number}: {reason}")
        self.number = number
        self.event = event


class ReplayMismatch(RuntimeError):
    """The script produced a different call plan during replay."""


def snapshot(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)


def plan_json(mode, **body):
    """Canonical, versioned execution plan: the only thing replay compares."""
    return snapshot({"version": PLAN_VERSION, "mode": mode, **body})


def result_from_json(encoded):
    data = json.loads(encoded)
    artifact = Artifact(**data["artifact"])
    records = tuple(Record(row["value"], artifact, row["line"], tuple(row["files"]))
                    for row in data["records"])
    return Results(artifact, records, data.get("job_id"))


def run_id(root):
    """Direct runs use negative roots so they never collide with Issue numbers."""
    return f"run-{-root}" if root < 0 else f"issue-{root}"


def parse_run_id(text):
    match = re.fullmatch(r"(run|issue)-([0-9]{1,15})", text or "")
    if not match or int(match[2]) < 1:
        raise ValueError("run IDs look like run-1")
    return -int(match[2]) if match[1] == "run" else int(match[2])


def connect(path, timeout=30):
    """Open the workflow database, creating the schema and applying column migrations."""
    path = Path(path)
    fd = os.open(path, os.O_CREAT | os.O_RDWR, 0o600)
    os.close(fd)
    db = sqlite3.connect(path, isolation_level="IMMEDIATE", timeout=timeout)
    db.row_factory = sqlite3.Row
    try:
        db.executescript(SCHEMA)
        for table, columns in MIGRATIONS.items():
            have = {row["name"] for row in db.execute(f"PRAGMA table_info({table})")}
            for name, definition in columns.items():
                if name not in have:
                    try:
                        db.execute(f"ALTER TABLE {table} ADD COLUMN {name} {definition}")
                    except sqlite3.OperationalError:
                        if name not in {row["name"] for row in db.execute(f"PRAGMA table_info({table})")}:
                            raise
        db.commit()
    except BaseException:
        db.close()
        raise
    return db


def submit_run(db, value, revision=None, source_sha256=None, lock_sha256=None):
    """Durably record a new run of the workflow. Call notify() afterwards to start it at once.

    The optional revision fields bind the run to the installed source and dependency lock."""
    encoded = snapshot(value)
    if len(encoded.encode()) > MAX_INPUT_BYTES:
        raise ValueError("workflow input is larger than 1 MiB")
    with db:
        cursor = db.execute(
            "INSERT INTO runs(root, state, input, created_at, revision, source_sha256, lock_sha256) "
            "SELECT COALESCE(MIN(root), 0) - 1, 'ready', ?, ?, ?, ?, ? FROM runs WHERE root < 0",
            (encoded, time.time(), revision, source_sha256, lock_sha256),
        )
        root = cursor.lastrowid
    return root


def notify(state_dir):
    """Wake the running service after a control command wrote its database (best effort).

    A missing service or socket is fine: the service polls as a safety net and reads the
    database when it starts."""
    try:
        with socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM) as sock:
            sock.setblocking(False)
            sock.sendto(b"\x01", str(Path(state_dir) / WAKE_SOCKET))
    except OSError:
        pass


def cancel_reason(reason):
    """Validate an optional single-line force-stop reason."""
    if reason is None:
        return None
    reason = reason.strip()
    if (not reason or len(reason) > MAX_CANCEL_REASON
            or any(not character.isprintable() for character in reason)):
        raise ValueError(f"--reason must be one printable line of at most {MAX_CANCEL_REASON} characters")
    return reason


def request_cancel(db, root, *, children=False, reason=None):
    """Durably request a force stop of one run. The service applies it; returns True if recorded.

    Only the service changes the run state, so a request never races a running callback.
    Asking again may add `children` (also to an already cancelled run) but keeps the first time
    and reason."""
    row = db.execute("SELECT state, cancel_requested_at FROM runs WHERE root=?", (root,)).fetchone()
    if row is None:
        raise ValueError(f"unknown run {run_id(root)}")
    if row["state"] not in ACTIVE_RUN_STATES and row["state"] != "cancelled":
        return False
    db.execute("""
        UPDATE runs SET cancel_requested_at=COALESCE(cancel_requested_at, ?),
            cancel_reason=COALESCE(cancel_reason, ?), cancel_children=MAX(cancel_children, ?)
        WHERE root=?
    """, (time.time(), reason, int(children), root))
    queue_child_stops(db, root)
    return True


def queue_child_stops(db, root):
    """Queue `/ai stop` for unfinished child Issues of a run force-stopped with its children."""
    return db.execute(f"""
        INSERT OR IGNORE INTO stops(number, root)
        SELECT o.number, o.root FROM outbox o JOIN runs r ON r.root=o.root
        LEFT JOIN issues i ON i.number=o.number
        WHERE o.root=? AND r.cancel_requested_at IS NOT NULL AND r.cancel_children=1
          AND o.number IS NOT NULL
          AND COALESCE(i.state, 'waiting') NOT IN ({",".join("?" for _ in FINISHED_ISSUE_STATES)})
    """, (root, *FINISHED_ISSUE_STATES)).rowcount


def stop_comment(root, reason):
    text = f"/ai stop Workflow run {run_id(root)} was force-stopped"
    return f"{text}: {reason}" if reason else text


def _encode(value):
    if isinstance(value, TurnResult):
        return vars(value)
    if isinstance(value, Results):
        return {"artifact": asdict(value.artifact), "job_id": value.job_id,
                "records": [_encode(row) for row in value]}
    if isinstance(value, EvaluationResult):
        return value.to_json()
    if isinstance(value, Record):
        return {"value": value.value, "line": value.line, "files": list(value.files)}
    raise TypeError("not JSON serializable")


def result_value(value):
    try:
        return json.dumps(value, default=_encode, allow_nan=False)
    except (TypeError, ValueError, RecursionError):
        return json.dumps({"repr": repr(value)[:2000]})


def input_reference(value):
    if isinstance(value, EvaluationResult):
        return value.reference()
    if isinstance(value, (Record, Results)):
        artifact = value.artifact
        result = {**asdict(artifact), "path": artifact.path}
        if isinstance(value, Record):
            result.update(line=value.line, files=list(value.files))
        return result
    return {"value": value}


@dataclass(frozen=True)
class _AgentCall:
    title: str
    inputs: str
    profile: str = DEFAULT_PROFILE
    branch: str | None = None
    source: dict | None = field(default=None, compare=False)  # observation only

    def wait_turn(self):
        """Submit this request and return the first turn outcome, including pending or failure."""
        return self._wait_turn(call_site())

    async def _wait_turn(self, site) -> TurnResult:
        run = _current_run()
        marker, = run.plan([self], mode="turn", source=site)
        return await run.wait(marker)

    def wait_completed(self):
        """Same completion and recovery semantics as awaiting the request directly."""
        return _single(self, call_site())

    def plan_entry(self):
        return {"task": self.title, "inputs": self.inputs, "profile": self.profile,
                "branch": self.branch}

    def __await__(self):
        return _single(self, call_site()).__await__()


def agent(task: str, *, inputs: Iterable = (), profile: str = DEFAULT_PROFILE,
          branch: str | None = None) -> _AgentCall:
    """Prepare an Issue request. Await it directly or pass it to parallel().

    profile names the Worker profile label (for example "codex" or "claude") of the child Issue.
    branch adds `/ai branch NAME` to the child Issue so the Worker commits to that branch.
    """
    if branch is not None:
        branch_name(branch)
    if not isinstance(profile, str) or not PROFILE_PATTERN.fullmatch(profile):
        raise ValueError("agent expects a Worker profile label name")
    if (not isinstance(task, str) or not task.strip() or "\x00" in task
            or any(line.lstrip().startswith(("/ai", "<!-- lumiqot-workflow"))
                   for line in task.splitlines())):
        raise ValueError("agent expects plain task instructions")
    return _AgentCall(task, snapshot([input_reference(value) for value in inputs]), profile, branch,
                      call_site())


def _current_run():
    run = CURRENT_RUN.get()
    if run is None or run.owner is not asyncio.current_task():
        raise RuntimeError("await agent or parallel directly inside the workflow task")
    return run


async def _single(call, site=None):
    run = _current_run()
    marker, = run.plan([call], mode="agent", source=site)
    return await run.wait(marker)


def evaluate(*, job_id: str | None = None, repository: str | None = None, branch=...,
             revisions=..., cwd_repository: str | None = None, cwd: str = ".",
             command, stdin: str = "", timeout_seconds: int = 900):
    """Run a program on a fresh Worker workspace (no AI) and return its EvaluationResult.

    Give exactly one of job_id (a completed Issue's Results.job_id) or repository
    (optionally with branch and revisions). The request_id is generated by the SDK."""
    return _evaluate(call_site(), job_id=job_id, repository=repository, branch=branch,
                     revisions=revisions, cwd_repository=cwd_repository, cwd=cwd, command=command,
                     stdin=stdin, timeout_seconds=timeout_seconds)


async def _evaluate(site, *, job_id, repository, branch, revisions, cwd_repository, cwd, command,
                    stdin, timeout_seconds) -> EvaluationResult:
    request = invoke_request(
        job_id=job_id, repository=repository, branch=branch, revisions=revisions,
        cwd_repository=cwd_repository, cwd=cwd, command=command, stdin=stdin,
        timeout_seconds=timeout_seconds,
    )
    return await _current_run().program("evaluate", request, source=site)


invoke = evaluate  # former name


def promote(*, candidate_id: str, target_branch: str = "main"):
    """Fast-forward the SHAs of a passed evaluate result (EvaluationResult.id) to target_branch."""
    return _promote(call_site(), candidate_id, target_branch)


async def _promote(site, candidate_id, target_branch) -> EvaluationResult:
    request = promote_request(candidate_id=candidate_id, target_branch=target_branch)
    return await _current_run().program("promote", request, source=site)


async def _outcome(run, marker):
    try:
        return await run.wait(marker)
    except IssueFailed as failure:
        return failure


def parallel(calls: Iterable[_AgentCall]):
    """Dispatch a group of agent requests and wait for every child outcome.

    Returns one entry per request, in order: Results, or the IssueFailed of a child that
    failed (returned as a value, not raised; raise it to block the run for recovery).
    Unexpected errors and cancellation still propagate."""
    return _parallel(calls, call_site())


async def _parallel(calls, site) -> list[Results | IssueFailed]:
    group = list(calls)
    if any(not isinstance(call, _AgentCall) for call in group):
        raise TypeError("parallel expects requests produced by agent")
    run = _current_run()
    markers = run.plan(group, mode="parallel", source=site)
    tasks = [asyncio.create_task(_outcome(run, marker)) for marker in markers]
    try:
        return await asyncio.gather(*tasks)
    finally:
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)


class _Run:
    def __init__(self, workflow, db, root):
        self.workflow = workflow
        self.db = db
        self.root = root
        self.position = 0
        self.owner = asyncio.current_task()

    def plan(self, group, *, mode, source=None):
        position = self.position
        encoded = plan_json(mode, entries=[call.plan_entry() for call in group])
        markers = []
        for index, call in enumerate(group):
            identity = [self.workflow.name, self.workflow.gitea.task_repo_id,
                        self.workflow.gitea.definition_sha, self.root, position, index]
            if call.branch is not None:
                identity.append(call.branch)
            identity = snapshot(identity)
            markers.append(f"<!-- lumiqot-workflow:{hashlib.sha256(identity.encode()).hexdigest()} -->")
        origin = f"Workflow run {run_id(self.root)}." if self.root < 0 else f"Workflow root #{self.root}."
        with self.db:
            existing = self._check_call(position, encoded)
            if not existing:
                self._save_call(position, encoded, mode, source, members=[
                    {"index": index, "marker": marker, "source": call.source}
                    for index, (marker, call) in enumerate(zip(markers, group))])
            for call, marker in zip(group, markers):
                if existing:
                    continue
                title = next(line.strip() for line in call.title.splitlines() if line.strip())[:200]
                branch = f"/ai branch {call.branch}\n" if call.branch is not None else ""
                body = (
                    f"{DIRECTIVE}\n{branch}\n{call.title}\n\n{origin}\n\n"
                    "Inputs below are JSON. Artifact paths are in the indicated +local repository "
                    "at the specified SHA. If a line is provided, read just that JSONL record. "
                    "Attachment paths are relative to the source Issue's results directory.\n\n"
                    f"{call.inputs}\n\n{OUTPUT_INSTRUCTIONS}\n\n{marker}\n"
                )
                self.db.execute(
                    "INSERT INTO outbox(marker, root, title, body, profile, wait_turn) VALUES (?, ?, ?, ?, ?, ?)",
                    (marker, self.root, title, body, call.profile, mode == "turn"),
                )
        if not existing:
            self.workflow.wake()
        self.position += 1
        return markers

    def _check_call(self, position, encoded):
        """Compare only the versioned plan; metadata never takes part in replay checks."""
        existing = self.db.execute(
            "SELECT version, plan FROM plans WHERE root=? AND position=?", (self.root, position),
        ).fetchone()
        if existing and (existing["version"], existing["plan"]) != (PLAN_VERSION, encoded):
            raise ReplayMismatch(f"call {position + 1} differs from its saved dispatch plan")
        return existing

    def _save_call(self, position, encoded, mode, source, **extra):
        """Record observation metadata once, when the call is first planned (never on replay)."""
        gitea = self.workflow.gitea
        metadata = snapshot({
            "recorded_at": time.time(), "mode": mode, "source": source,
            "definition_sha": gitea.definition_sha, "repository": gitea.task_repo, **extra,
        })
        self.db.execute("INSERT INTO plans(root, position, version, plan, metadata) VALUES (?, ?, ?, ?, ?)",
                        (self.root, position, PLAN_VERSION, encoded, metadata))

    async def program(self, kind, request, source=None):
        """Run one evaluate/promote call at the next call position, reusing a saved result."""
        position = self.position
        gitea = self.workflow.gitea
        rid = request_id(
            "inv" if kind == "evaluate" else "pro",
            [self.workflow.name, gitea.task_repo_id, gitea.definition_sha, self.root, position, kind],
        )
        encoded = plan_json(kind, request=request)
        with self.db:
            if not self._check_call(position, encoded):
                self._save_call(position, encoded, kind, source, request_id=rid)
            self.db.execute("INSERT OR IGNORE INTO programs(root, position, kind, request_id) VALUES (?, ?, ?, ?)",
                            (self.root, position, kind, rid))
        self.position += 1
        saved = self.db.execute("SELECT result FROM programs WHERE root=? AND position=?",
                                (self.root, position)).fetchone()
        if saved["result"] is not None:
            return EvaluationResult.from_json(json.loads(saved["result"]))
        cli = self.workflow.program_cli
        if cli is None:
            raise RuntimeError("the Worker Evaluator CLI is not configured for this workflow")
        result = await execute(cli, kind, request, rid)
        with self.db:
            self.db.execute("UPDATE programs SET result=? WHERE root=? AND position=?",
                            (json.dumps(result.to_json(), sort_keys=True), self.root, position))
        return result

    async def wait(self, marker):
        while True:
            issue = self.db.execute("""
                SELECT i.* FROM outbox o JOIN issues i ON i.number=o.number WHERE o.marker=?
            """, (marker,)).fetchone()
            if issue and issue["state"] == "turn_finished":
                row = self.db.execute("SELECT payload FROM events WHERE id=?", (issue["event_id"],)).fetchone()
                event = json.loads(row["payload"])
                return TurnResult(
                    issue["number"], event["job_id"], event["turn"], event["attempt"],
                    event["result"], event["issue_state"], event["publication"], event["awaiting_input"],
                    result_from_json(issue["result"]) if issue["result"] else None, issue["error"],
                )
            if issue and issue["state"] == "verified":
                result = result_from_json(issue["result"])
                if result.job_id is None:  # saved before job_id was stored; the event still has it
                    result = replace(result, job_id=self._event_job(issue["event_id"]))
                return result
            if issue and issue["state"] in ("failed", "rejected"):
                raise IssueFailed(issue["number"], issue["event_id"], issue["error"])
            await self.workflow._idle()

    def _event_job(self, event):
        row = self.db.execute("SELECT payload FROM events WHERE id=?", (event,)).fetchone()
        try:
            job = json.loads(row["payload"]).get("job_id") if row else None
        except ValueError:
            return None
        return job if isinstance(job, str) and job else None

    def finish(self, value=None):
        if self.db.execute(
            "SELECT 1 FROM plans WHERE root=? AND position>=? LIMIT 1", (self.root, self.position),
        ).fetchone():
            raise ReplayMismatch("workflow returned before reaching all saved calls")
        with self.db:
            self.db.execute(
                # A force stop requested meanwhile wins; the service finishes it as cancelled.
                "UPDATE runs SET state='done', result=?, error=NULL, finished_at=? "
                "WHERE root=? AND cancel_requested_at IS NULL",
                (result_value(value), time.time(), self.root),
            )


async def external(function, *args):
    """Wait for an in-flight command during shutdown before releasing the DB lock."""
    job = asyncio.create_task(asyncio.to_thread(function, *args))
    try:
        return await asyncio.shield(job)
    except asyncio.CancelledError:
        await asyncio.gather(job, return_exceptions=True)
        raise


class Runtime:
    """Durable execution for one installed Gitea repository."""

    stream = "LUMIQO_EVENTS"

    def __init__(self, name, database, gitea, root_author):
        self.name = name
        self.database = Path(database)
        self.gitea = gitea
        self.root_author = root_author
        self._notify_systemd = False
        self.program_cli = None  # WorkerCli, set by the installed entry point
        self._wakeup = asyncio.Event()

    def wake(self):
        """Wake every waiting loop and call after a database write (broadcast, never lost:
        a waiter always checks the database after the last wake-up before it waits)."""
        wakeup, self._wakeup = self._wakeup, asyncio.Event()
        wakeup.set()

    async def _idle(self, stop=None, due=None):
        """Wait for wake(), stop, the next due retry time or the safety-net interval."""
        timeout = POLL_INTERVAL if due is None else min(POLL_INTERVAL, max(0.0, due - time.time()))
        waiters = [asyncio.ensure_future(self._wakeup.wait())]
        if stop is not None:
            waiters.append(asyncio.ensure_future(stop.wait()))
        try:
            await asyncio.wait(waiters, timeout=timeout, return_when=asyncio.FIRST_COMPLETED)
        finally:
            for waiter in waiters:
                waiter.cancel()

    @staticmethod
    def _due(db, table, condition):
        """The earliest future retry time of the rows a loop is waiting to retry."""
        return db.execute(f"SELECT MIN(retry_at) FROM {table} WHERE {condition} AND retry_at>?",
                          (time.time(),)).fetchone()[0]

    def _log_fields(self, **fields):
        return {"workflow_id": self.name, "repo": self.gitea.worker_repository, **fields}

    @property
    def root_marker(self):
        return f"<!-- lumiqot-workflow-root:{self.name} -->"

    def _open(self):
        db = connect(self.database)
        try:
            config = asdict(self.gitea)
            for field in ("login", "tea", "gt", "gt_config_dir", "git_credential_helper"):
                config.pop(field)
            identity = snapshot([2, self.name, self.stream, self.root_author, config])
            fresh = db.execute("SELECT 1 FROM settings WHERE key='identity'").fetchone() is None
            with db:
                # Root Issues created before this cutover still start runs (legacy in-flight work);
                # a fresh database admits none, because runs are submitted directly.
                db.execute("INSERT OR IGNORE INTO settings VALUES ('direct_cutover', ?)",
                           ("0" if fresh else str(time.time()),))
                db.execute("INSERT OR IGNORE INTO settings VALUES ('identity', ?)", (identity,))
                db.execute("INSERT OR IGNORE INTO settings VALUES ('since', ?)", (str(time.time()),))
                if db.execute("SELECT value FROM settings WHERE key='identity'").fetchone()[0] != identity:
                    raise ValueError("workflow revision or repository differs from its database")
        except BaseException:
            db.close()
            raise
        return db

    def _receive(self, db, subject, payload):
        event = decode_event(subject, payload, "gitea", self.gitea.worker_repository)
        if event is None or event["artifact_type"] != ARTIFACT_KIND:
            return {}
        fields = {"event_id": event_id(event["event_id"]), "issue": event["issue_number"]}
        with db:
            db.execute(
                "INSERT OR IGNORE INTO events(id, issue, payload) VALUES (?, ?, ?)",
                (event["event_id"], event["issue_number"], snapshot(event)),
            )
        self.wake()
        return fields

    def _admit(self, db, event, actual):
        if actual.get("pull_request") is not None:
            return
        lines = issue_lines(actual)
        actor = issue_author(actual)
        for line in lines:
            if line.startswith("<!-- lumiqot-workflow:"):
                pending = db.execute("SELECT actor FROM outbox WHERE marker=? AND number IS NULL",
                                     (line,)).fetchone()
                if pending and pending["actor"] == actor and actor is not None:
                    raise Retryable("Issue is awaiting dispatch reconciliation")
        if (actor != self.root_author or self.root_marker not in lines
                or DIRECTIVE not in lines or not has_label(actual, "codex")):
            return
        since = float(db.execute("SELECT value FROM settings WHERE key='since'").fetchone()[0])
        try:
            created = utc_time(actual["created_at"])
        except (TypeError, KeyError, ValueError):
            raise Retryable("invalid Gitea Issue timestamp") from None
        cutover = float(db.execute("SELECT value FROM settings WHERE key='direct_cutover'").fetchone()[0])
        if created < math.floor(since) or created > event["recorded_at"] or created >= cutover:
            return
        number = event["issue_number"]
        with db:
            db.execute("INSERT OR IGNORE INTO issues(number, root) VALUES (?, ?)", (number, number))
        LOG.info("root_accepted", extra=self._log_fields(root=number))

    async def _event(self, db, row):
        event = json.loads(row["payload"])
        number = event["issue_number"]
        issue = db.execute("SELECT * FROM issues WHERE number=?", (number,)).fetchone()
        if not issue:
            since = float(db.execute("SELECT value FROM settings WHERE key='since'").fetchone()[0])
            if event["recorded_at"] >= since:
                actual = await external(self.gitea.issue, number)
                # Dispatch may have finished while the tracker lookup was in flight.
                self._admit(db, event, actual)
                issue = db.execute("SELECT * FROM issues WHERE number=?", (number,)).fetchone()
        # A turn request consumes only the turn outcome. Its companion completed/failed
        # message may arrive first. Freeze the first outcome for deterministic replay.
        if issue and issue["state"] not in ("verified", "turn_finished"):
            request = db.execute("SELECT wait_turn FROM outbox WHERE number=?", (number,)).fetchone()
            turn = bool(request and request["wait_turn"])
            state = event["status"]
            matches = state == "started" or (state == "turn_finished") == turn
            incoming = (event["turn"], event["attempt"], EVENT_RANK[state], event["recorded_at"])
            current = (issue["turn"], issue["attempt"], issue["event_rank"], issue["recorded_at"])
            if matches and incoming >= current:
                await self._apply_event(db, event, issue)
                return
        with db:
            db.execute("UPDATE events SET outcome='ignored', last_error=NULL WHERE id=?", (row["id"],))

    def _store_event(self, db, event, state, result=None, error=None):
        db.execute("""
            UPDATE issues SET state=?, result=?, turn=?, attempt=?, event_rank=?,
                recorded_at=?, event_id=?, error=? WHERE number=?
        """, (state, result, event["turn"], event["attempt"], EVENT_RANK[event["status"]],
              event["recorded_at"], event["event_id"], error, event["issue_number"]))

    async def _apply_event(self, db, event, issue):
        state = event["status"]
        result = error = None
        verify_turn = state == "turn_finished" and event["result"] in (
            "implemented", "answered", "implemented_pending",
        )
        if state == "completed" or verify_turn:
            try:
                verified = await external(self.gitea.verify, issue["number"], event["artifact_commit"])
                result = snapshot({
                    "artifact": asdict(verified.artifact),
                    "job_id": event["job_id"],
                    "records": [{"value": record.value, "line": record.line, "files": record.files}
                                for record in verified],
                })
                state = "turn_finished" if verify_turn else "verified"
            except Retryable:
                with db:
                    self._store_event(db, event, "verifying")
                raise
            except Rejected as exc:
                state, error = ("turn_finished" if verify_turn else "rejected"), str(exc)
        elif state == "failed":
            error = "Worker stopped; waiting for Issue recovery"
        with db:
            self._store_event(db, event, state, result, error)
            db.execute("UPDATE events SET outcome=?, last_error=? WHERE id=?",
                       (state, error, event["event_id"]))
            if state == "verified" and issue["root"] == issue["number"]:
                db.execute("INSERT OR IGNORE INTO runs(root) VALUES (?)", (issue["root"],))
        LOG.log(logging.WARNING if error else logging.INFO, "issue_" + state,
                extra=self._log_fields(root=issue["root"], issue=issue["number"]))

    async def _dispatch(self, db, row):
        marker = row["marker"]
        actor = await external(self.gitea.actor)
        if row["actor"] is not None and row["actor"] != actor:
            raise Retryable("Gitea actor differs from recorded POST actor")
        number = await external(self.gitea.matching_issues, marker, actor)
        if number is None:
            if row["actor"] is not None:
                raise Retryable("Issue POST unconfirmed; awaiting reconciliation")
            await external(self.gitea.check_definition)
            profile = row["profile"]
            if profile == DEFAULT_PROFILE:
                label = await external(self.gitea.codex_label)
            else:
                label = await external(self.gitea.profile_label, profile)
            with db:
                # A force stop marks unsent requests cancelled; never send one after that.
                claimed = db.execute("UPDATE outbox SET actor=? WHERE marker=? AND cancelled_at IS NULL",
                                     (actor, marker)).rowcount
            if not claimed:
                return
            number = await external(self.gitea.create, row["title"], row["body"], label)
        actual = await external(self.gitea.issue, number)
        if (actual.get("pull_request") is not None or issue_author(actual) != actor
                or marker not in issue_lines(actual) or DIRECTIVE not in issue_lines(actual)
                or not has_label(actual, row["profile"])):
            raise Retryable("cannot confirm child Issue identity and labels")
        with db:
            db.execute("UPDATE outbox SET number=?, actor=?, last_error=NULL WHERE marker=?",
                       (number, actor, marker))
            db.execute("INSERT INTO issues(number, root) VALUES (?, ?)", (number, row["root"]))
            # Events that arrived before this confirmation were deferred; retry them now.
            db.execute("UPDATE events SET retry_at=0 WHERE issue=? AND outcome IS NULL", (number,))
            # An Issue confirmed after its run was force-stopped with children is stopped too.
            queue_child_stops(db, row["root"])
        LOG.info("issue_dispatched", extra=self._log_fields(root=row["root"], issue=number))

    async def _process(self, db, row, table, key, handler):
        try:
            await handler(db, row)
        except (Retryable, Rejected) as exc:
            self._retry(db, row, table, key, exc)
        finally:
            self.wake()

    def _retry(self, db, row, table, key, exc):
        error = str(exc)
        if row["last_error"] != error:
            fields = self._log_fields(error_type=error_type(exc))
            if table == "outbox":
                saved = db.execute("SELECT actor FROM outbox WHERE marker=?", (row[key],)).fetchone()
                fields.update(root=row["root"], task_id=row[key].removeprefix("<!-- lumiqot-workflow:").removesuffix(" -->"))
                message = "dispatch_unconfirmed" if saved["actor"] is not None else "dispatch_retry"
            elif table == "stops":
                fields.update(root=row["root"], issue=row[key])
                message = "child_stop_retry"
            else:
                fields.update(issue=row["issue"], event_id=event_id(row[key]))
                message = "event_retry"
            LOG.warning(message, extra=fields)
        with db:
            db.execute(f"UPDATE {table} SET retry_at=?, last_error=? WHERE {key}=?",
                       (time.time() + 5, error, row[key]))

    async def _events(self, db, stop):
        while not stop.is_set():
            row = db.execute("""
                SELECT * FROM events WHERE outcome IS NULL AND retry_at<=?
                ORDER BY rowid LIMIT 1
            """, (time.time(),)).fetchone()
            if row is None:
                await self._idle(stop, self._due(db, "events", "outcome IS NULL"))
            else:
                await self._process(db, row, "events", "id", self._event)

    async def _dispatches(self, db, stop):
        active = {}
        async with asyncio.TaskGroup() as group:
            while not stop.is_set():
                active = {marker: task for marker, task in active.items() if not task.done()}
                if len(active) < MAX_PENDING_POSTS:
                    # The exclusion happens before LIMIT, so one slow POST cannot stall other calls.
                    placeholders = ",".join("?" for _ in active)
                    condition = f"AND marker NOT IN ({placeholders})" if active else ""
                    rows = db.execute(f"""
                        SELECT * FROM outbox WHERE number IS NULL AND cancelled_at IS NULL
                            AND retry_at<=? {condition}
                        ORDER BY rowid LIMIT ?
                    """, (time.time(), *active, MAX_PENDING_POSTS - len(active))).fetchall()
                    for row in rows:
                        active[row["marker"]] = group.create_task(
                            self._process(db, row, "outbox", "marker", self._dispatch),
                        )
                await self._idle(stop, self._due(db, "outbox", "number IS NULL AND cancelled_at IS NULL"))
            for task in active.values():
                task.cancel()

    async def _read_attachment(self, artifact, name):
        return await external(self.gitea.read_file, artifact, name)

    async def _run_root(self, db, callback, row):
        root = row["root"]
        run = _Run(self, db, root)
        token = CURRENT_RUN.set(run)
        reader_token = ARTIFACT_READER.set(self._read_attachment)
        try:
            # Every state write below yields to a force stop requested meanwhile: the run is then
            # left for _runs, which records it as cancelled once this task has ended.
            with db:
                started = db.execute(
                    "UPDATE runs SET state='running', started_at=COALESCE(started_at, ?) "
                    "WHERE root=? AND cancel_requested_at IS NULL", (time.time(), root)).rowcount
            if not started:
                return
            value = json.loads(row["input"]) if root < 0 else result_from_json(row["result"])
            run.finish(await callback(value))
        except IssueFailed as exc:
            with db:
                db.execute("UPDATE runs SET state='blocked', blocked_issue=?, blocked_event=?, error=? "
                           "WHERE root=? AND cancel_requested_at IS NULL",
                           (exc.number, exc.event, str(exc)[:500], root))
            LOG.warning("root_waiting_for_recovery", extra=self._log_fields(root=root, issue=exc.number))
        except sqlite3.Error:
            raise
        except Exception as exc:
            with db:
                db.execute("UPDATE runs SET state='error', error=?, finished_at=? "
                           "WHERE root=? AND cancel_requested_at IS NULL",
                           (f"{error_type(exc)}: {exc}"[:500], time.time(), root))
            LOG.error("root_error", extra=self._log_fields(root=root, error_type=error_type(exc)))
        else:
            LOG.info("root_completed", extra=self._log_fields(root=root))
        finally:
            ARTIFACT_READER.reset(reader_token)
            CURRENT_RUN.reset(token)
            self.wake()

    def _cancel_run(self, db, root):
        """Record a requested force stop of a run that has no running task."""
        now = time.time()
        with db:
            reason = db.execute("SELECT cancel_reason FROM runs WHERE root=?", (root,)).fetchone()[0]
            db.execute(
                "UPDATE runs SET state='cancelled', error=?, finished_at=? WHERE root=?",
                ("cancelled by force-stop" + (f": {reason}" if reason else ""), now, root))
            # Requests never sent are dropped. A request whose POST may have happened stays in
            # reconciliation so a created Issue is still found (and stopped with --children).
            db.execute("UPDATE outbox SET cancelled_at=? WHERE root=? AND number IS NULL "
                       "AND actor IS NULL AND cancelled_at IS NULL", (now, root))
            queue_child_stops(db, root)
        self.wake()
        LOG.warning("run_cancelled", extra=self._log_fields(root=root))

    async def _runs(self, db, stop, callback):
        active, cancelling = {}, set()
        async with asyncio.TaskGroup() as group:
            while not stop.is_set():
                active = {root: task for root, task in active.items() if not task.done()}
                cancelling &= active.keys()
                requested = db.execute(
                    f"SELECT root FROM runs WHERE cancel_requested_at IS NOT NULL "
                    f"AND state IN ({','.join('?' for _ in ACTIVE_RUN_STATES)})", ACTIVE_RUN_STATES,
                ).fetchall()
                for row in requested:
                    root = row["root"]
                    if root not in active:
                        self._cancel_run(db, root)
                    elif root not in cancelling:
                        # Cancel once: a second cancel would interrupt the wait for an in-flight command.
                        cancelling.add(root)
                        active[root].cancel()
                        LOG.warning("run_cancelling", extra=self._log_fields(root=root))
                rows = db.execute("""
                    SELECT r.root, r.input, i.result FROM runs r LEFT JOIN issues i ON i.number=r.root
                    LEFT JOIN issues b ON b.number=r.blocked_issue
                    WHERE r.cancel_requested_at IS NULL AND (
                        r.state IN ('ready', 'running') OR (r.state='blocked' AND b.event_id<>r.blocked_event))
                """).fetchall()
                for row in rows:
                    root = row["root"]
                    if root not in active:
                        active[root] = group.create_task(self._run_root(db, callback, row))
                await self._idle(stop)
            for task in active.values():
                task.cancel()

    async def _send_stop(self, db, row):
        reason = db.execute("SELECT cancel_reason FROM runs WHERE root=?", (row["root"],)).fetchone()[0]
        await external(self.gitea.comment, row["number"], stop_comment(row["root"], reason))
        with db:
            db.execute("UPDATE stops SET sent_at=?, last_error=NULL WHERE number=?",
                       (time.time(), row["number"]))
        LOG.warning("child_stop_requested", extra=self._log_fields(root=row["root"], issue=row["number"]))

    async def _stops(self, db, stop):
        while not stop.is_set():
            row = db.execute("SELECT * FROM stops WHERE sent_at IS NULL AND retry_at<=? ORDER BY rowid LIMIT 1",
                             (time.time(),)).fetchone()
            if row is None:
                await self._idle(stop, self._due(db, "stops", "sent_at IS NULL"))
            else:
                await self._process(db, row, "stops", "number", self._send_stop)

    def _listen(self):
        """Bind the wake-up socket that control commands notify after writing the database."""
        path = self.database.parent / WAKE_SOCKET
        sock = socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM)
        try:
            path.unlink(missing_ok=True)  # left by an earlier process; the state lock is held
            sock.bind(str(path))
            sock.setblocking(False)
        except OSError:
            sock.close()
            LOG.warning("wake_socket_unavailable", extra=self._log_fields())
            return None

        def drain():
            try:
                while True:
                    sock.recv(64)
            except OSError:
                pass
            self.wake()

        asyncio.get_running_loop().add_reader(sock.fileno(), drain)
        return sock

    async def run(self, callback, stop):
        from .transport import serve

        self.database.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        with self.database.with_suffix(".lock").open("a") as lock:
            try:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                raise RuntimeError("workflow database already in use") from None
            db = self._open()
            ready = asyncio.Event()
            listener = self._listen()
            try:
                async with asyncio.TaskGroup() as group:
                    group.create_task(serve(self, db, stop, ready))
                    await ready.wait()
                    group.create_task(self._events(db, stop))
                    group.create_task(self._dispatches(db, stop))
                    group.create_task(self._runs(db, stop, callback))
                    group.create_task(self._stops(db, stop))
            finally:
                if listener is not None:
                    asyncio.get_running_loop().remove_reader(listener.fileno())
                    listener.close()
                    (self.database.parent / WAKE_SOCKET).unlink(missing_ok=True)
                db.close()
