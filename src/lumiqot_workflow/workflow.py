import asyncio
import fcntl
import hashlib
import json
import logging
import math
import os
import sqlite3
import time
from collections import OrderedDict
from contextlib import ExitStack
from dataclasses import asdict
from pathlib import Path

from ._logging import elapsed_ms, error_type, event_id
from .model import (
    ARTIFACT_TYPE, KEY, Artifact, Rejected, Retryable, Task,
    decode_event, relative_path, utc_time,
)
from .services import Gitea, has_label, issue_author, issue_lines

LOG = logging.getLogger(__name__)
SCHEMA = """
CREATE TABLE IF NOT EXISTS settings (key TEXT PRIMARY KEY, value TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS events (
    id TEXT PRIMARY KEY, issue INTEGER NOT NULL, payload TEXT NOT NULL,
    outcome TEXT, retry_at REAL NOT NULL DEFAULT 0, last_error TEXT
);
CREATE TABLE IF NOT EXISTS issues (
    number INTEGER PRIMARY KEY, root INTEGER NOT NULL, parent INTEGER,
    kind TEXT NOT NULL, state TEXT NOT NULL DEFAULT 'waiting',
    artifact TEXT, recorded_at REAL NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS plans (
    root INTEGER NOT NULL, kind TEXT NOT NULL, parent INTEGER NOT NULL,
    hook TEXT NOT NULL, tasks TEXT NOT NULL, PRIMARY KEY (root, kind)
);
CREATE TABLE IF NOT EXISTS outbox (
    marker TEXT PRIMARY KEY, root INTEGER NOT NULL, parent INTEGER NOT NULL,
    kind TEXT NOT NULL, title TEXT NOT NULL, body TEXT NOT NULL, actor INTEGER,
    number INTEGER UNIQUE, retry_at REAL NOT NULL DEFAULT 0, last_error TEXT, task_key TEXT
);
CREATE TABLE IF NOT EXISTS hooks (
    id TEXT PRIMARY KEY, mode TEXT NOT NULL, root INTEGER NOT NULL,
    kind TEXT NOT NULL, issue INTEGER, done INTEGER NOT NULL DEFAULT 0,
    retry_at REAL NOT NULL DEFAULT 0, last_error TEXT
);
CREATE INDEX IF NOT EXISTS events_work ON events(outcome, retry_at);
CREATE INDEX IF NOT EXISTS hooks_work ON hooks(done, retry_at);
CREATE INDEX IF NOT EXISTS outbox_work ON outbox(number, retry_at);
CREATE INDEX IF NOT EXISTS outbox_plan ON outbox(root, kind);
"""


class Context:
    """References available to a hook and its transactional Issue planning API."""

    def __init__(self, workflow, db, hook, artifacts):
        self.root = hook["root"]
        self.parent = hook["issue"] if hook["mode"] == "map" else self.root
        self.artifacts = artifacts
        self._workflow = workflow
        self._db = db
        self._hook = hook["id"]
        self._plans = []

    def create_issues(self, artifact_type: str, tasks, *, inputs=None) -> None:
        """Queue a complete, nonempty batch. By default all hook artifacts are inputs."""
        if self._db is None or not self._db.in_transaction:
            raise RuntimeError("create_issues must be called inside a hook")
        workflow = self._workflow
        if artifact_type not in workflow.paths or artifact_type in workflow.root_types:
            raise ValueError("child type must be configured and distinct from root types")
        tasks = tuple(tasks)
        if not tasks or any(
            not isinstance(task, Task) or not KEY.fullmatch(task.key)
            or not task.title.strip()
            or any(line.lstrip().startswith(("/ai", "<!-- lumiqot-workflow:"))
                   for line in task.body.splitlines())
            for task in tasks
        ):
            raise ValueError("expected tasks with valid keys, titles and plain instructions")
        if len({task.key for task in tasks}) != len(tasks):
            raise ValueError("task keys must be unique within the batch")
        inputs = self.artifacts if inputs is None else tuple(inputs)
        if any(artifact not in self.artifacts for artifact in inputs):
            raise ValueError("inputs must be verified artifacts from this hook")
        tasks = sorted(tasks, key=lambda task: task.key)
        snapshot = json.dumps({"tasks": [asdict(task) for task in tasks],
                               "inputs": [asdict(artifact) for artifact in inputs]})
        existing = self._db.execute(
            "SELECT parent, hook, tasks FROM plans WHERE root=? AND kind=?",
            (self.root, artifact_type),
        ).fetchone()
        if existing:
            if tuple(existing) != (self.parent, self._hook, snapshot):
                raise ValueError("a different batch already owns this root and artifact type")
            return
        self._db.execute("INSERT INTO plans VALUES (?, ?, ?, ?, ?)",
                         (self.root, artifact_type, self.parent, self._hook, snapshot))
        references = "\n".join(
            f"- #{artifact.issue} {artifact.repository}@{artifact.sha} "
            f"`results/{artifact.issue}/{path}`"
            for artifact in inputs for path in artifact.paths
        )
        for task in tasks:
            identity = json.dumps([workflow.name, workflow.gitea.task_repo_id,
                                   self.root, artifact_type, task.key])
            digest = hashlib.sha256(identity.encode()).hexdigest()
            marker = f"<!-- lumiqot-workflow:{digest} -->"
            body = (f"/ai artifact-type {artifact_type}\n\n{task.body}\n\n"
                    f"Workflow root #{self.root}, parent #{self.parent}.\n\n"
                    f"Verified inputs:\n{references}\n\n{marker}\n")
            self._db.execute(
                """INSERT INTO outbox(marker, root, parent, kind, title, body, task_key)
                   VALUES (?, ?, ?, ?, ?, ?, ?)""",
                (marker, self.root, self.parent, artifact_type, task.title, body, task.key),
            )

        self._plans.append((artifact_type, len(tasks)))


class Workflow:
    """A durable workflow for one Gitea task repository and its +local companion."""

    def __init__(self, name: str, *, database, gitea: Gitea, root_types, root_authors,
                 artifact_paths, stream="LUMIQO_EVENTS"):
        if not KEY.fullmatch(name) or "." in name or not KEY.fullmatch(stream):
            raise ValueError("invalid Workflow or stream name")
        self.name = name
        self.database = Path(database)
        self.gitea = gitea
        self.root_types = frozenset(root_types)
        self.root_authors = frozenset(root_authors)
        self.stream = stream
        self.paths = {}
        for kind, paths in artifact_paths.items():
            if not ARTIFACT_TYPE.fullmatch(kind) or isinstance(paths, str):
                raise ValueError("expected artifact types mapped to collections of paths")
            paths = tuple(sorted(str(relative_path(path)) for path in paths))
            if not paths or len(set(paths)) != len(paths):
                raise ValueError("expected nonempty, unique artifact paths per type")
            self.paths[kind] = paths
        if (not self.root_types or not self.root_types <= self.paths.keys()
                or not self.root_authors or any(type(n) is not int or n < 1 for n in self.root_authors)):
            raise ValueError("expected configured root types and allowed Gitea author IDs")
        self._notify_systemd = False
        self._maps = {}
        self._reduces = {}
        self._recent_artifacts = OrderedDict()

    def _log_fields(self, **fields):
        return {"workflow_id": self.name, "repo": self.gitea.worker_repository, **fields}

    @property
    def root_marker(self):
        return f"<!-- lumiqot-workflow-root:{self.name} -->"

    def on_artifact(self, artifact_type):
        """Register one synchronous callback taking (context, artifact)."""
        return self._register(self._maps, artifact_type)

    def on_all_artifacts(self, artifact_type):
        """Register one synchronous callback taking (context, artifacts)."""
        if artifact_type in self.root_types:
            raise ValueError("only child batches have a reduce hook")
        return self._register(self._reduces, artifact_type)

    def _register(self, registry, kind):
        if kind not in self.paths or kind in registry:
            raise ValueError("expected a configured artifact type with no existing hook")

        def register(callback):
            if asyncio.iscoroutinefunction(callback) or kind in registry:
                raise ValueError("expected a single synchronous hook")
            registry[kind] = callback
            return callback

        return register

    def _open(self):
        self.database.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        fd = os.open(self.database, os.O_CREAT | os.O_RDWR, 0o600)
        os.close(fd)
        db = sqlite3.connect(self.database, check_same_thread=False, isolation_level="IMMEDIATE")
        db.row_factory = sqlite3.Row
        try:
            db.executescript(SCHEMA)
            config = asdict(self.gitea)
            config.pop("login")
            config.pop("tea")
            config.update(name=self.name, stream=self.stream, types=sorted(self.root_types),
                          authors=sorted(self.root_authors), paths=self.paths,
                          maps=sorted(self._maps), reduces=sorted(self._reduces))
            identity = json.dumps(config, sort_keys=True)
            with db:
                db.execute("BEGIN IMMEDIATE")
                columns = {row["name"] for row in db.execute("PRAGMA table_info(outbox)")}
                if "task_key" not in columns:
                    db.execute("ALTER TABLE outbox ADD COLUMN task_key TEXT")
                issue_columns = {row["name"] for row in db.execute("PRAGMA table_info(issues)")}
                if "event_turn" not in issue_columns:
                    db.execute("ALTER TABLE issues ADD COLUMN event_turn INTEGER NOT NULL DEFAULT 0")
                    db.execute("ALTER TABLE issues ADD COLUMN event_attempt INTEGER NOT NULL DEFAULT 0")
                    # Recover the ordering of the state saved by earlier versions.
                    for row in db.execute("""
                        SELECT i.number, i.recorded_at, e.payload
                        FROM events e JOIN issues i ON i.number=e.issue AND i.state=e.outcome
                        WHERE i.state IN ('started', 'failed', 'rejected')
                        ORDER BY e.rowid DESC
                    """):
                        event = json.loads(row["payload"])
                        if event["recorded_at"] == row["recorded_at"]:
                            db.execute(
                                """UPDATE issues SET event_turn=?, event_attempt=?
                                   WHERE number=? AND event_turn=0""",
                                (event["turn"], event["attempt"], row["number"]),
                            )
                fresh = db.execute(
                    "INSERT OR IGNORE INTO settings VALUES ('identity', ?)", (identity,),
                ).rowcount
                db.execute("INSERT OR IGNORE INTO settings VALUES ('since', ?)", (str(time.time()),))
                if db.execute("SELECT value FROM settings WHERE key='identity'").fetchone()[0] != identity:
                    raise ValueError("workflow configuration differs from its database")
            if not fresh and LOG.isEnabledFor(logging.INFO):
                pending = db.execute(
                    """SELECT
                       (SELECT COUNT(*) FROM events WHERE outcome IS NULL) AS pending_events,
                       (SELECT COUNT(*) FROM hooks WHERE done=0) AS pending_hooks,
                       (SELECT COUNT(*) FROM outbox WHERE number IS NULL) AS pending_issues,
                       (SELECT COUNT(*) FROM outbox WHERE number IS NULL AND actor IS NOT NULL)
                           AS unconfirmed_issues"""
                ).fetchone()
                LOG.info("workflow_recovered", extra=self._log_fields(**dict(pending)))
        except BaseException:
            db.close()
            raise
        return db

    def _receive(self, db, subject, payload):
        event = decode_event(subject, payload, "gitea", self.gitea.worker_repository)
        if event is None:
            LOG.debug("event_filtered", extra=self._log_fields(reason="invalid_or_out_of_scope"))
            return self._log_fields()
        fields = self._log_fields(event_id=event_id(event["event_id"]),
                                  issue=event["issue_number"], artifact_type=event["artifact_type"])
        with db:
            inserted = db.execute(
                "INSERT OR IGNORE INTO events(id, issue, payload) VALUES (?, ?, ?)",
                (event["event_id"], event["issue_number"], json.dumps(event)),
            ).rowcount
        LOG.debug("event_received" if inserted else "event_duplicate", extra=fields)
        return fields

    def _issue(self, db, event):
        number = event["issue_number"]
        issue = db.execute("SELECT * FROM issues WHERE number=?", (number,)).fetchone()
        if issue:
            return issue
        since = float(db.execute("SELECT value FROM settings WHERE key='since'").fetchone()[0])
        if event["recorded_at"] < since or event["artifact_type"] not in self.paths:
            return None
        actual = self.gitea.issue(number)
        if actual.get("pull_request") is not None:
            return None
        lines = issue_lines(actual)
        for line in lines:
            if not line.startswith("<!-- lumiqot-workflow:"):
                continue
            pending = db.execute("SELECT actor FROM outbox WHERE marker=? AND number IS NULL",
                                 (line,)).fetchone()
            if pending and pending["actor"] == issue_author(actual):
                raise Retryable("Issue is awaiting outbox reconciliation")
        kind = event["artifact_type"]
        if (kind not in self.root_types or issue_author(actual) not in self.root_authors
                or self.root_marker not in lines or f"/ai artifact-type {kind}" not in lines
                or not has_label(actual, "codex")):
            return None
        try:
            created = utc_time(actual["created_at"])
        except (TypeError, KeyError, ValueError):
            raise Retryable("invalid Gitea Issue timestamp") from None
        # Gitea can truncate created_at to whole seconds. Keep the precise
        # event cutoff and allow a root created in the initialization second.
        if created < math.floor(since) or created > event["recorded_at"]:
            return None
        with db:
            db.execute("INSERT INTO issues(number, root, kind) VALUES (?, ?, ?)", (number, number, kind))
        LOG.info("root_accepted", extra=self._log_fields(
            root=number, issue=number, artifact_type=kind, event_id=event_id(event["event_id"]),
        ))
        return db.execute("SELECT * FROM issues WHERE number=?", (number,)).fetchone()

    def _record_issue_event(self, db, event, state, artifact=None):
        snapshot = json.dumps(asdict(artifact)) if artifact is not None else None
        db.execute(
            """UPDATE issues SET state=?, artifact=?, recorded_at=?, event_turn=?, event_attempt=?
               WHERE number=?""",
            (state, snapshot, event["recorded_at"], event["turn"], event["attempt"],
             event["issue_number"]),
        )

    def _event(self, db, row):
        start = time.monotonic()
        event = json.loads(row["payload"])
        issue = self._issue(db, event)
        fields = self._log_fields(
            event_id=event_id(row["id"]), issue=row["issue"], artifact_type=event["artifact_type"],
            root=issue["root"] if issue else None, parent=issue["parent"] if issue else None,
        )
        state = event["status"]
        outcome = "ignored"
        verified = None
        diagnosis = None
        if issue and issue["kind"] == event["artifact_type"] and issue["state"] != "verified":
            incoming = (event["turn"], event["attempt"], state != "started", event["recorded_at"])
            current = (issue["event_turn"], issue["event_attempt"],
                       issue["state"] != "started", issue["recorded_at"])
            if incoming < current:
                outcome = "stale"
            elif state == "completed":
                verify_start = time.monotonic()
                try:
                    verified = self.gitea.verify(
                        issue["number"], issue["kind"], event["artifact_commit"],
                        self.paths[issue["kind"]],
                    )
                except Rejected as exc:
                    outcome = "rejected"
                    diagnosis = str(exc)
                    LOG.warning("artifact_verification", extra={
                        **fields, "outcome": outcome, "error_type": error_type(exc),
                        "duration_ms": elapsed_ms(verify_start),
                    })
                except Exception as exc:
                    if isinstance(exc, Retryable):
                        # Fence off older attempts while this completion waits for verification.
                        with db:
                            self._record_issue_event(db, event, "verifying")
                        if issue["state"] != "verifying":
                            self._log_reduce_progress(db, issue["root"], issue["kind"],
                                                      event_id=fields["event_id"], issue=row["issue"])
                    LOG.warning("artifact_verification", extra={
                        **fields, "outcome": "error", "error_type": error_type(exc),
                        "duration_ms": elapsed_ms(verify_start),
                    })
                    raise
                else:
                    outcome = "verified"
                    LOG.info("artifact_verification", extra={
                        **fields, "outcome": outcome, "duration_ms": elapsed_ms(verify_start),
                    })
            elif state == "failed":
                outcome = "failed"
            else:
                outcome = "started"
        with db:
            if outcome in ("verified", "failed", "rejected", "started"):
                self._record_issue_event(db, event, outcome, verified)
            if verified:
                if issue["kind"] in self._maps:
                    db.execute(
                        "INSERT INTO hooks(id, mode, root, kind, issue) VALUES (?, 'map', ?, ?, ?)",
                        (f"map:{issue['number']}", issue["root"], issue["kind"], issue["number"]),
                    )
                self._schedule_reduce(db, issue["root"], issue["kind"])
            db.execute("UPDATE events SET outcome=?, last_error=? WHERE id=?",
                       (outcome, diagnosis, row["id"]))
        if outcome in ("ignored", "stale"):
            if outcome == "stale":
                reason = "stale_event"
            elif not issue:
                reason = "out_of_scope"
            elif issue["kind"] != event["artifact_type"]:
                reason = "artifact_type_mismatch"
            else:
                reason = "already_verified"
            LOG.debug("event_processed", extra={
                **fields, "outcome": "ignored", "reason": reason, "duration_ms": elapsed_ms(start),
            })
        else:
            LOG.log(logging.WARNING if outcome == "failed" else logging.INFO, "event_processed",
                    extra={**fields, "event_status": state, "outcome": outcome,
                           "duration_ms": elapsed_ms(start)})
            self._log_reduce_progress(db, issue["root"], issue["kind"],
                                      event_id=fields["event_id"], issue=row["issue"])
        if verified and verified._verified_files:
            self._recent_artifacts[verified] = verified._verified_files
            if len(self._recent_artifacts) > 4:
                self._recent_artifacts.popitem(last=False)

    def _schedule_reduce(self, db, root, kind):
        if kind not in self._reduces:
            return
        batch = db.execute(
            """SELECT COUNT(*), COUNT(CASE WHEN i.state='verified' THEN 1 END)
               FROM outbox o LEFT JOIN issues i ON i.number=o.number
               WHERE o.root=? AND o.kind=?""",
            (root, kind),
        ).fetchone()
        if batch[0] > 0 and batch[0] == batch[1]:
            db.execute(
                "INSERT OR IGNORE INTO hooks(id, mode, root, kind) VALUES (?, 'reduce', ?, ?)",
                (f"reduce:{root}:{kind}", root, kind),
            )

    def _log_reduce_progress(self, db, root, kind, **fields):
        if kind not in self._reduces or not LOG.isEnabledFor(logging.INFO):
            return
        counts = db.execute(
            """SELECT COUNT(*) AS total,
                      COUNT(CASE WHEN i.state='verified' THEN 1 END) AS completed,
                      COUNT(CASE WHEN i.state='failed' THEN 1 END) AS failed,
                      COUNT(CASE WHEN i.state='rejected' THEN 1 END) AS rejected,
                      COUNT(CASE WHEN o.number IS NULL THEN 1 END) AS pending_issues,
                      COUNT(CASE WHEN i.state IN ('waiting', 'started', 'verifying') THEN 1 END)
                          AS waiting_artifacts
               FROM outbox o LEFT JOIN issues i ON i.number=o.number
               WHERE o.root=? AND o.kind=?""",
            (root, kind),
        ).fetchone()
        if counts["total"]:
            outcome = "waiting"
            if counts["completed"] == counts["total"]:
                outcome = "ready"
            elif counts["failed"] or counts["rejected"]:
                outcome = "blocked"
            LOG.info("reduce_progress", extra=self._log_fields(
                root=root, artifact_type=kind, outcome=outcome, **dict(counts), **fields,
            ))

    def _hook(self, db, hook):
        kind = hook["kind"]
        if hook["mode"] == "map":
            rows = db.execute("SELECT artifact FROM issues WHERE number=?", (hook["issue"],))
            callback = self._maps[kind]
        else:
            rows = db.execute(
                """SELECT i.artifact FROM outbox o JOIN issues i ON i.number=o.number
                   WHERE o.root=? AND o.kind=? ORDER BY i.number""",
                (hook["root"], kind),
            )
            callback = self._reduces[kind]
        artifacts = []
        for row in rows:
            fields = json.loads(row["artifact"])
            fields["paths"] = tuple(fields["paths"])
            artifacts.append(Artifact(**fields))
        artifacts = tuple(artifacts)
        with db, ExitStack() as resources:
            # Begin before the callback so all plan writes roll back if it fails.
            db.execute("BEGIN IMMEDIATE")
            context = Context(self, db, hook, artifacts)
            try:
                for artifact in artifacts:
                    cached = self._recent_artifacts.get(artifact, {})
                    reader = self.gitea._artifact_reader(artifact, cached, resources)
                    object.__setattr__(artifact, "_reader", reader)
                result = callback(context, artifacts[0] if hook["mode"] == "map" else artifacts)
                if asyncio.iscoroutine(result):
                    result.close()
                    raise TypeError("hook must be synchronous")
            finally:
                for artifact in artifacts:
                    object.__setattr__(artifact, "_reader", None)
                context._db = None
            db.execute("UPDATE hooks SET done=1, last_error=NULL WHERE id=?", (hook["id"],))

        for child_kind, count in context._plans:
            LOG.info("fanout_planned", extra=self._log_fields(
                root=context.root, parent=context.parent, artifact_type=child_kind, total=count,
            ))
            self._log_reduce_progress(db, context.root, child_kind, parent=context.parent)

    def _outbox_fields(self, row):
        task_id = row["marker"].removeprefix("<!-- lumiqot-workflow:").removesuffix(" -->")
        return self._log_fields(root=row["root"], parent=row["parent"], artifact_type=row["kind"],
                                task_key=row["task_key"], task_id=task_id)

    def _dispatch(self, db, row):
        start = time.monotonic()
        actor = self.gitea.actor()
        marker = row["marker"]
        if row["actor"] is not None and row["actor"] != actor:
            raise Retryable("Gitea actor differs from recorded POST actor")
        number = self.gitea.matching_issues(marker, actor)
        reconciled = number is not None
        if number is None:
            if row["actor"] is not None:
                raise Retryable("Issue POST is unconfirmed; reconciliation required")
            self.gitea.check_definition(row["kind"])
            label = self.gitea.codex_label()
            with db:
                db.execute("UPDATE outbox SET actor=? WHERE marker=?", (actor, marker))
            number = self.gitea.create(row["title"], row["body"], label)
        actual = self.gitea.issue(number)
        if (issue_author(actual) != actor or marker not in issue_lines(actual)
                or f"/ai artifact-type {row['kind']}" not in issue_lines(actual)
                or not has_label(actual, "codex") or actual.get("pull_request") is not None):
            raise Retryable("cannot confirm child Issue identity and labels")
        with db:
            db.execute("UPDATE outbox SET number=?, actor=?, last_error=NULL WHERE marker=?",
                       (number, actor, marker))
            db.execute("INSERT INTO issues(number, root, parent, kind) VALUES (?, ?, ?, ?)",
                       (number, row["root"], row["parent"], row["kind"]))

        LOG.info("fanout_issue_confirmed", extra={
            **self._outbox_fields(row), "issue": number,
            "outcome": "reconciled" if reconciled else "created", "duration_ms": elapsed_ms(start),
        })
        self._log_reduce_progress(db, row["root"], row["kind"], parent=row["parent"], issue=number)

    def _step(self, db):
        for table, key, condition, method in (
            ("outbox", "marker", "number IS NULL", self._dispatch),
            ("events", "id", "outcome IS NULL", self._event),
            ("hooks", "id", "done=0", self._hook),
        ):
            rows = db.execute(
                f"SELECT * FROM {table} WHERE {condition} AND retry_at<=? ORDER BY rowid LIMIT 1",
                (time.time(),),
            ).fetchall()
            for row in rows:
                self._process(db, table, key, method, row)

    def _process(self, db, table, key, method, row):
        start = time.monotonic()
        try:
            if table == "hooks":
                LOG.info("hook_started", extra=self._hook_fields(row))
            method(db, row)
        except Exception as exc:
            retry = not isinstance(exc, sqlite3.Error) and (
                table == "hooks" or isinstance(exc, (Retryable, Rejected))
            )
            outcome = "retry" if retry else "failed"
            if table == "outbox":
                fields = self._outbox_fields(row)
                # The actor is persisted before POST. A missing number may mean the POST succeeded.
                if not isinstance(exc, sqlite3.Error):
                    saved = db.execute("SELECT actor, number FROM outbox WHERE marker=?",
                                       (row["marker"],)).fetchone()
                    if saved["actor"] is not None and saved["number"] is None:
                        outcome = "post_unconfirmed"
                message = "fanout_issue_failed"
            elif table == "events":
                fields = self._log_fields(event_id=event_id(row["id"]), issue=row["issue"])
                if retry:
                    issue = db.execute("SELECT root, parent FROM issues WHERE number=?",
                                       (row["issue"],)).fetchone()
                    fields.update(artifact_type=json.loads(row["payload"])["artifact_type"])
                    if issue:
                        fields.update(dict(issue))
                message = "event_processing_failed"
            else:
                fields = self._hook_fields(row)
                message = "hook_finished"
            # Preserve database diagnostics. Log only classifications, including for adapters.
            error = str(exc) if retry and table != "hooks" else "hook raised an exception"
            if not retry or table == "hooks" or row["last_error"] != error:
                LOG.log(logging.WARNING if retry else logging.ERROR, message,
                        extra={**fields, "outcome": outcome, "error_type": error_type(exc),
                               "duration_ms": elapsed_ms(start), "will_retry": retry})
            if not retry:
                raise
            with db:
                db.execute(f"UPDATE {table} SET retry_at=?, last_error=? WHERE {key}=?",
                           (time.time() + 15, error, row[key]))
        else:
            if table == "hooks":
                LOG.info("hook_finished", extra={
                    **self._hook_fields(row), "outcome": "completed", "duration_ms": elapsed_ms(start),
                })

    def _hook_fields(self, hook):
        return self._log_fields(root=hook["root"], issue=hook["issue"],
                                parent=hook["issue"] if hook["mode"] == "map" else hook["root"],
                                artifact_type=hook["kind"], hook_mode=hook["mode"])

    async def run(self, *, stop: asyncio.Event | None = None) -> None:
        """Bind a durable JetStream consumer and drain the SQLite inbox and outbox."""
        from .transport import serve

        start = time.monotonic()
        operation = "lock_database"
        try:
            self.database.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
            with self.database.with_suffix(self.database.suffix + ".lock").open("a") as lock:
                try:
                    fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
                except BlockingIOError:
                    raise RuntimeError("workflow database already in use") from None
                operation = "open_database"
                db = self._open()
                try:
                    operation = "serve"
                    await serve(self, db, stop)
                finally:
                    self._recent_artifacts.clear()
                    db.close()
        except Exception as exc:
            LOG.error("workflow_failed", extra=self._log_fields(
                operation=operation, error_type=error_type(exc), duration_ms=elapsed_ms(start),
            ))
            raise
