import asyncio
import fcntl
import hashlib
import json
import logging
import os
import sqlite3
import time
from collections import OrderedDict
from contextlib import ExitStack
from dataclasses import asdict
from pathlib import Path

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
    number INTEGER UNIQUE, retry_at REAL NOT NULL DEFAULT 0, last_error TEXT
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
                "INSERT INTO outbox(marker, root, parent, kind, title, body) VALUES (?, ?, ?, ?, ?, ?)",
                (marker, self.root, self.parent, artifact_type, task.title, body),
            )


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
        self._maps = {}
        self._reduces = {}
        self._recent_artifacts = OrderedDict()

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
                db.execute("INSERT OR IGNORE INTO settings VALUES ('identity', ?)", (identity,))
                db.execute("INSERT OR IGNORE INTO settings VALUES ('since', ?)", (str(time.time()),))
                if db.execute("SELECT value FROM settings WHERE key='identity'").fetchone()[0] != identity:
                    raise ValueError("workflow configuration differs from its database")
        except BaseException:
            db.close()
            raise
        return db

    def _receive(self, db, subject, payload):
        event = decode_event(subject, payload, "gitea", self.gitea.worker_repository)
        if event is not None:
            with db:
                db.execute("INSERT OR IGNORE INTO events(id, issue, payload) VALUES (?, ?, ?)",
                           (event["event_id"], event["issue_number"], json.dumps(event)))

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
        if created < since or created > event["recorded_at"]:
            return None
        with db:
            db.execute("INSERT INTO issues(number, root, kind) VALUES (?, ?, ?)", (number, number, kind))
        return db.execute("SELECT * FROM issues WHERE number=?", (number,)).fetchone()

    def _event(self, db, row):
        event = json.loads(row["payload"])
        issue = self._issue(db, event)
        state = event["status"]
        outcome = "ignored"
        verified = None
        diagnosis = None
        if issue and issue["kind"] == event["artifact_type"] and issue["state"] != "verified":
            if state == "completed":
                try:
                    verified = self.gitea.verify(
                        issue["number"], issue["kind"], event["artifact_commit"],
                        self.paths[issue["kind"]],
                    )
                except Rejected as exc:
                    outcome = "rejected"
                    diagnosis = str(exc)
                else:
                    outcome = "verified"
            elif state == "failed":
                outcome = "failed"
            else:
                outcome = "started"
        with db:
            if verified:
                db.execute(
                    "UPDATE issues SET state='verified', artifact=?, recorded_at=? WHERE number=?",
                    (json.dumps(asdict(verified)), event["recorded_at"], issue["number"]),
                )
                if issue["kind"] in self._maps:
                    db.execute(
                        "INSERT INTO hooks(id, mode, root, kind, issue) VALUES (?, 'map', ?, ?, ?)",
                        (f"map:{issue['number']}", issue["root"], issue["kind"], issue["number"]),
                    )
                self._schedule_reduce(db, issue["root"], issue["kind"])
            elif outcome in ("failed", "rejected", "started"):
                db.execute(
                    "UPDATE issues SET state=?, recorded_at=? WHERE number=? AND recorded_at<=?",
                    (outcome, event["recorded_at"], issue["number"], event["recorded_at"]),
                )
            db.execute("UPDATE events SET outcome=?, last_error=? WHERE id=?",
                       (outcome, diagnosis, row["id"]))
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

    def _dispatch(self, db, row):
        actor = self.gitea.actor()
        marker = row["marker"]
        if row["actor"] is not None and row["actor"] != actor:
            raise Retryable("Gitea actor differs from recorded POST actor")
        number = self.gitea.matching_issues(marker, actor)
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
                try:
                    method(db, row)
                except Exception as exc:
                    if isinstance(exc, sqlite3.Error) or (table != "hooks" and
                            not isinstance(exc, (Retryable, Rejected))):
                        raise
                    # Adapter errors are fixed strings. User hook errors may contain secrets.
                    error = str(exc) if table != "hooks" else "hook raised an exception"
                    if row["last_error"] != error:
                        LOG.warning("%s: %s", table, error)
                    with db:
                        db.execute(f"UPDATE {table} SET retry_at=?, last_error=? WHERE {key}=?",
                                   (time.time() + 15, error, row[key]))

    async def run(self, *, stop: asyncio.Event | None = None) -> None:
        """Bind a durable JetStream consumer and drain the SQLite inbox and outbox."""
        from .transport import serve

        self.database.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        with self.database.with_suffix(self.database.suffix + ".lock").open("a") as lock:
            try:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                raise RuntimeError("workflow database already in use") from None
            db = self._open()
            try:
                await serve(self, db, stop)
            finally:
                self._recent_artifacts.clear()
                db.close()
