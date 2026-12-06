import asyncio
import json
import os
import shutil
import socket
import sqlite3
import subprocess
import tempfile
import unittest
from contextlib import closing
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import patch

import nats
from nats.aio.msg import Msg

from lumiqot_workflow import Artifact, Gitea, Task, Workflow
from lumiqot_workflow.model import PREFIX, Rejected, Retryable, utc_time
from lumiqot_workflow.services import fetch_commit
from lumiqot_workflow.transport import bind
from lumiqot_workflow.workflow import SCHEMA

DEFINITION = """version: 1
name: report
artifacts:
  report:
    suffixes: [.md]
    min_count: 1
    max_count: 1
"""


def config():
    return Gitea(
        "https://example.invalid", "test", "demo/tasks", 1, "demo/artifacts", 2,
        "demo.local.gitea/gitea.tasks.local", "a" * 40,
    )


def stamp(seconds=0):
    return (datetime.now(timezone.utc) + timedelta(seconds=seconds)).isoformat()


def envelope(number, kind, event_id, state="completed"):
    return {
        "version": 1, "event_id": event_id, "job_id": "job",
        "issue_number": number, "provider": "gitea", "repository": "demo.gitea/tasks",
        "turn": 1, "attempt": 1, "timestamp": stamp(2), "status": state,
        "type": PREFIX + state, "artifact_type": kind,
        "artifact_commit": {"repository": config().artifact_identity, "branch": "main", "sha": "b" * 40},
    }


def issue(number, body, author, created_at):
    return {"number": number, "body": body, "user": {"id": author},
            "created_at": created_at, "labels": [{"name": "codex"}]}


class WorkflowTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.workflow = Workflow(
            "workflow-test", database=Path(self.tmp.name) / "state.db",
            gitea=config(), root_types={"plan"}, root_authors={20},
            artifact_paths={"plan": ["plan.md"], "report": ["report.md"]},
        )
        self.issues = {}
        self.map_calls = []
        self.reduce_calls = []
        self.posts = []

        @self.workflow.on_artifact("plan")
        def fan_out(ctx, artifact):
            self.map_calls.append((ctx.root, ctx.parent, artifact))
            ctx.create_issues("report", [Task("one", "One", "First"),
                                         Task("two", "Two", "Second")])

        @self.workflow.on_all_artifacts("report")
        def reduce(ctx, artifacts):
            self.reduce_calls.append((ctx.root, ctx.parent, artifacts))

        self.db = self.workflow._open()
        self.addCleanup(lambda: self.db.close())
        self.issues[10] = issue(10, f"/ai artifact-type plan\n{self.workflow.root_marker}",
                                20, stamp(1))
        for name, method in {
            "issue": lambda _self, number: self.issues[number],
            "verify": self.verify,
            "actor": lambda _: 30,
            "matching_issues": self.match,
            "codex_label": lambda _: 100,
            "check_definition": lambda _self, kind: None,
            "create": self.create,
        }.items():
            mock = patch.object(Gitea, name, autospec=True, side_effect=method)
            mock.start()
            self.addCleanup(mock.stop)

    def verify(self, gitea, number, kind, commit, paths):
        if "sha" not in commit:
            raise Rejected("missing artifact SHA")
        return Artifact(number, kind, gitea.artifact_identity, "main", commit["sha"], paths)

    def match(self, _gitea, marker, actor):
        return next((number for number, row in self.issues.items()
                     if row["user"]["id"] == actor and marker in row["body"].splitlines()), None)

    def create(self, _gitea, title, body, label):
        number = len(self.posts) + 11
        self.posts.append((title, body, label))
        self.issues[number] = issue(number, body, 30, stamp())
        if number == 11:
            raise Retryable("simulated lost POST response")
        return number

    def receive(self, event):
        self.workflow._receive(self.db, event["type"], json.dumps(event).encode())

    def step(self, count=1):
        for _ in range(count):
            self.workflow._step(self.db)

    def exercise_restart_partial_fanout_and_lost_response(self):
        root = envelope(10, "plan", "root")
        self.receive(root)
        self.receive(root)
        self.step()
        self.assertEqual(self.db.execute("SELECT COUNT(*) FROM outbox").fetchone()[0], 2)
        self.assertEqual(self.posts, [])
        self.step()
        self.assertEqual(len(self.posts), 1)
        self.assertEqual(self.db.execute("SELECT number FROM outbox").fetchone()[0], None)

        self.db.close()
        self.db = self.workflow._open()
        self.receive(envelope(11, "report", "ambiguous-child"))
        self.step()
        self.assertEqual(self.reduce_calls, [])
        self.assertEqual(len(self.posts), 2)
        self.assertIn("Workflow root #10, parent #10", self.posts[0][1])
        self.assertIn("results/10/plan.md", self.posts[0][1])
        self.db.execute("UPDATE outbox SET retry_at=0")
        self.db.execute("UPDATE events SET retry_at=0")
        self.db.commit()
        self.step()
        self.assertEqual(len(self.posts), 2)
        self.assertEqual(self.reduce_calls, [])
        self.receive(envelope(12, "report", "failed", "failed"))
        self.step()
        self.assertEqual(self.db.execute("SELECT state FROM issues WHERE number=12").fetchone()[0],
                         "failed")
        unverified = envelope(12, "report", "unverified")
        unverified.pop("artifact_commit")
        self.receive(unverified)
        self.step()
        self.assertEqual(self.reduce_calls, [])
        completed = envelope(12, "report", "recovered")
        self.receive(completed)
        self.receive(completed)
        self.receive(envelope(12, "report", "other-completion"))
        self.step(2)
        self.assertEqual(len(self.map_calls), 1)
        self.assertEqual(len(self.reduce_calls), 1)
        self.assertEqual(self.reduce_calls[0][:2], (10, 10))
        self.assertEqual([artifact.issue for artifact in self.reduce_calls[0][2]], [11, 12])

    def test_structured_logs_follow_fanout_and_reduce_through_recovery(self):
        with self.assertLogs("lumiqot_workflow", "DEBUG") as captured:
            self.exercise_restart_partial_fanout_and_lost_response()

        def records(message):
            return [record for record in captured.records if record.msg == message]

        root, = records("root_accepted")
        self.assertEqual((root.workflow_id, root.repo, root.root, root.event_id, root.artifact_type),
                         ("workflow-test", "demo.gitea/tasks", 10, "root", "plan"))
        planned, = records("fanout_planned")
        self.assertEqual((planned.parent, planned.artifact_type, planned.total), (10, "report", 2))
        self.assertTrue(any(r.outcome == "post_unconfirmed" and r.task_key == "one" and r.will_retry
                            for r in records("fanout_issue_failed")))
        self.assertEqual({(r.issue, r.task_key, r.outcome) for r in records("fanout_issue_confirmed")},
                         {(11, "one", "reconciled"), (12, "two", "created")})
        recovery, = records("workflow_recovered")
        self.assertEqual((recovery.pending_issues, recovery.unconfirmed_issues), (2, 1))
        progress = records("reduce_progress")
        self.assertTrue(any(r.completed == 1 and r.failed == 1 and r.outcome == "blocked"
                            for r in progress))
        self.assertTrue(any(r.completed == 1 and r.rejected == 1 for r in progress))
        self.assertEqual((progress[-1].completed, progress[-1].total, progress[-1].outcome),
                         (2, 2, "ready"))
        self.assertEqual([(r.hook_mode, r.outcome) for r in records("hook_finished")],
                         [("map", "completed"), ("reduce", "completed")])
        self.assertTrue(all(r.duration_ms >= 0 for r in records("hook_finished")))
        self.assertEqual({r.outcome for r in records("artifact_verification")}, {"verified", "rejected"})
        self.assertTrue(all(r.levelname == "DEBUG" for r in records("event_duplicate")))
        self.assertTrue(records("event_duplicate"))

    def test_attempt_order_survives_restart(self):
        failed = envelope(10, "plan", "failure", "failed")
        failed.update(turn=2, attempt=2)
        self.receive(failed)
        self.step()
        self.db.close()
        self.db = self.workflow._open()

        old_completion = dict(envelope(10, "plan", "old-completion"), turn=2, attempt=1,
                              timestamp=stamp(30))
        old_failure = dict(envelope(10, "plan", "old-failure", "failed"), turn=1, attempt=9,
                           timestamp=stamp(30))
        late_start = dict(envelope(10, "plan", "late-start", "started"), turn=2, attempt=2,
                          timestamp=stamp(30))
        for event in (old_completion, old_failure, late_start):
            self.receive(event)
            self.step()
        self.assertEqual(self.map_calls, [])
        self.assertEqual(self.db.execute("SELECT state FROM issues").fetchone()[0], "failed")
        self.assertEqual(self.db.execute(
            "SELECT COUNT(*) FROM events WHERE outcome='stale'").fetchone()[0], 3)

        retry = dict(envelope(10, "plan", "retry", "started"), turn=3, timestamp=stamp(2))
        self.receive(retry)
        self.step()
        self.assertEqual(self.db.execute("SELECT state FROM issues").fetchone()[0], "started")
        self.receive(dict(envelope(10, "plan", "success"), turn=3, timestamp=stamp(3)))
        self.step()
        self.assertEqual(len(self.map_calls), 1)
        self.assertEqual(self.db.execute("SELECT state FROM issues").fetchone()[0], "verified")

    def test_legacy_failed_issue_keeps_attempt_order_after_upgrade(self):
        self.db.close()
        self.workflow.database.unlink()
        failed = dict(envelope(10, "plan", "legacy-failure", "failed"), turn=2, attempt=3)
        failed["recorded_at"] = utc_time(failed["timestamp"])
        with closing(sqlite3.connect(self.workflow.database)) as legacy, legacy:
            legacy.executescript(SCHEMA)
            legacy.execute(
                "INSERT INTO issues(number, root, kind, state, recorded_at) VALUES (10, 10, 'plan', 'failed', ?)",
                (failed["recorded_at"],),
            )
            legacy.execute(
                "INSERT INTO events(id, issue, payload, outcome) VALUES (?, 10, ?, 'failed')",
                (failed["event_id"], json.dumps(failed)),
            )
        self.db = self.workflow._open()
        self.receive(dict(envelope(10, "plan", "old"), turn=2, attempt=2, timestamp=stamp(30)))
        self.step()
        saved = self.db.execute("SELECT state, event_turn, event_attempt FROM issues").fetchone()
        self.assertEqual(tuple(saved), ("failed", 2, 3))
        self.assertEqual(self.map_calls, [])

    def test_completion_waiting_for_verification_fences_older_attempt(self):
        current = dict(envelope(10, "plan", "current"), attempt=2)
        self.receive(current)
        with patch.object(Gitea, "verify", side_effect=Retryable("temporary fetch error")):
            self.step()
        self.assertEqual(self.db.execute("SELECT state FROM issues").fetchone()[0], "verifying")
        self.receive(envelope(10, "plan", "old"))
        self.step()
        self.assertEqual(self.map_calls, [])
        with self.db:
            self.db.execute("UPDATE events SET retry_at=0 WHERE id='current'")
        self.step()
        self.assertEqual(len(self.map_calls), 1)

    def test_logs_never_include_exception_messages_payloads_or_unsafe_event_ids(self):
        secret = "https://user:credential@example.invalid/object"
        event = envelope(10, "plan", secret + "\nforged")
        event["body"] = "private issue body"
        event["artifact_commit"]["repository"] = secret
        callback = self.workflow._maps["plan"]

        def fail(ctx, artifact):
            callback(ctx, artifact)
            raise RuntimeError(secret)

        self.workflow._maps["plan"] = fail
        with self.assertLogs("lumiqot_workflow", "DEBUG") as captured:
            self.receive(event)
            self.step()
        self.assertNotIn(secret, repr([record.__dict__ for record in captured.records]))
        self.assertNotIn("private issue body", repr([record.__dict__ for record in captured.records]))
        self.assertTrue(all(record.exc_info is None for record in captured.records))
        receipt = next(record for record in captured.records if record.msg == "event_received")
        self.assertTrue(receipt.event_id.startswith("sha256:"))
        failure = next(record for record in captured.records if record.msg == "hook_finished")
        self.assertEqual((failure.outcome, failure.error_type, failure.will_retry),
                         ("retry", "RuntimeError", True))
        self.assertFalse(any(record.msg == "fanout_planned" for record in captured.records))

    def test_existing_outbox_is_recovered_without_task_key(self):
        self.receive(envelope(10, "plan", "root"))
        self.step(2)
        with self.db:
            self.db.execute("ALTER TABLE outbox DROP COLUMN task_key")
            self.db.execute("UPDATE outbox SET retry_at=0")
        self.db.close()
        self.db = self.workflow._open()
        with self.assertLogs("lumiqot_workflow", "INFO") as captured:
            self.step()
        confirmed = next(record for record in captured.records if record.msg == "fanout_issue_confirmed")
        self.assertEqual((confirmed.issue, confirmed.outcome, confirmed.task_key),
                         (11, "reconciled", None))
        self.assertEqual(len(confirmed.task_id), 64)
        self.assertEqual(len(self.posts), 1)

    def test_idle_steps_do_not_log(self):
        with self.assertNoLogs("lumiqot_workflow", "DEBUG"):
            self.step(5)

    def test_reject_external_old_untrusted_and_unmarked_issues(self):
        self.issues[7] = issue(7, f"/ai artifact-type plan\n{self.workflow.root_marker}",
                               20, stamp(-300))
        self.issues[8] = issue(8, f"/ai artifact-type plan\n{self.workflow.root_marker}",
                               99, stamp(1))
        self.issues[9] = issue(9, "/ai artifact-type plan", 20, stamp(1))
        self.receive(envelope(7, "plan", "old-issue"))
        self.receive(envelope(8, "plan", "wrong-creator"))
        self.receive(envelope(9, "plan", "wrong-marker"))
        old_event = envelope(10, "plan", "old-event")
        old_event["timestamp"] = stamp(-300)
        self.receive(old_event)
        foreign = envelope(10, "plan", "foreign")
        foreign["repository"] = "another.gitea/repo"
        self.receive(foreign)
        self.step(5)
        self.assertEqual(self.map_calls, [])
        self.assertEqual(self.db.execute("SELECT COUNT(*) FROM issues").fetchone()[0], 0)
        self.assertEqual(self.db.execute("SELECT COUNT(*) FROM events WHERE outcome='ignored'")
                         .fetchone()[0], 4)

    def test_accept_root_created_in_initialization_second(self):
        since = datetime.now(timezone.utc).replace(microsecond=0)
        with self.db:
            self.db.execute("UPDATE settings SET value=? WHERE key='since'",
                            (str(since.timestamp() + .5),))
        self.issues[10]["created_at"] = since.isoformat()
        self.receive(envelope(10, "plan", "same-second", "started"))
        self.step()
        self.assertEqual(self.db.execute("SELECT root FROM issues WHERE number=10").fetchone()[0], 10)

    def test_plan_rolled_back_with_failing_hook(self):
        callback = self.workflow._maps["plan"]

        def fail(ctx, artifact):
            callback(ctx, artifact)
            raise RuntimeError("hook contents must stay out of diagnostics")

        self.workflow._maps["plan"] = fail
        self.receive(envelope(10, "plan", "root"))
        self.step()
        self.assertEqual(self.db.execute("SELECT COUNT(*) FROM outbox").fetchone()[0], 0)
        self.assertEqual(self.db.execute("SELECT COUNT(*) FROM plans").fetchone()[0], 0)
        self.assertEqual(self.db.execute("SELECT last_error FROM hooks").fetchone()[0],
                         "hook raised an exception")

    def test_post_is_never_retried_without_proof(self):
        self.receive(envelope(10, "plan", "root"))
        self.step(2)
        del self.issues[11]  # Reconciliation cannot find the first POST.
        self.db.execute("UPDATE outbox SET retry_at=0")
        self.db.commit()
        self.step()
        self.assertEqual(len(self.posts), 1)
        self.assertIn("unconfirmed", self.db.execute(
            "SELECT last_error FROM outbox WHERE actor=30").fetchone()[0])


class GiteaTests(unittest.TestCase):
    def test_authenticated_post_uses_json_stdin(self):
        gitea = config()
        with patch("lumiqot_workflow.services.subprocess.run") as run:
            run.return_value = subprocess.CompletedProcess([], 0, b'{"number":42}', b"")
            self.assertEqual(gitea.create("Example", "Task body", 7), 42)
            self.assertEqual(run.call_args.args[0], [
                "tea", "api", "--login", "test", "--method", "POST", "--data", "@-",
                "https://example.invalid/api/v1/repos/demo/tasks/issues",
            ])
            self.assertEqual(json.loads(run.call_args.kwargs["input"]), {
                "title": "Example", "body": "Task body", "labels": [7],
            })
            run.return_value = subprocess.CompletedProcess([], 1, b"", b"private stderr")
            with self.assertRaisesRegex(Retryable, "^external command failed$"):
                gitea.create("Example", "Task body", 7)

    def test_reconciliation_checks_all_pages_and_creator(self):
        gitea = config()
        marker = "<!-- example-marker -->"

        def api(_self, endpoint):
            if endpoint == "repos/demo/tasks":
                return {"id": 1, "full_name": "demo/tasks"}
            prefix = "repos/demo/tasks/issues?state=all&type=issues&limit=50&page="
            self.assertTrue(endpoint.startswith(prefix))
            return {
                "1": [issue(40, marker, 99, stamp())],
                "2": [issue(42, marker, 30, stamp())],
                "3": [],
            }[endpoint.removeprefix(prefix)]

        with patch.object(Gitea, "api", autospec=True, side_effect=api):
            self.assertEqual(gitea.matching_issues(marker, 30), 42)


@unittest.skipUnless(shutil.which("git") and shutil.which("artifact-collector"),
                     "requires Git and artifact-collector")
class CollectorTests(unittest.TestCase):
    def git(self, root, *args):
        return subprocess.check_output(["git", "-C", str(root), *args],
                                       stderr=subprocess.PIPE).decode().strip()

    def repository(self, root, files):
        root.mkdir()
        self.git(root, "init", "--quiet", "--initial-branch=main")
        for name, content in files.items():
            path = root / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(content)
        return self.commit(root)

    def commit(self, root):
        self.git(root, "add", "--all")
        self.git(root, "-c", "user.name=Test", "-c", "user.email=test@example.invalid",
                 "-c", "commit.gpgsign=false", "commit", "-m", "test")
        return self.git(root, "rev-parse", "HEAD")

    def test_fixed_definition_published_sha_and_collector(self):
        with tempfile.TemporaryDirectory() as tmp:
            definitions = Path(tmp) / "task"
            artifacts = Path(tmp) / "artifact"
            definition = ".lumiqo/artifacts/report.yaml"
            pinned = self.repository(definitions, {definition: DEFINITION})
            sha = self.repository(artifacts, {"results/42/report.md": "hello"})
            (definitions / definition).write_text(DEFINITION.replace(".md", ".other"))
            self.commit(definitions)
            gitea = replace(config(), definition_sha=pinned)
            commit = {"repository": gitea.artifact_identity, "sha": sha, "branch": "main"}
            with patch.object(Gitea, "identity", autospec=True,
                              side_effect=lambda _, slug, _id: str(
                                  definitions if slug == gitea.task_repo else artifacts)):
                with self.assertRaises(Rejected):
                    gitea.check_definition("report")
                actual = gitea.verify(42, "report", commit, ("report.md",))
                self.assertEqual(actual.sha, sha)
                with self.assertRaises(Rejected):
                    gitea.verify(42, "report", commit, ("other.md",))
                with self.assertRaises(Rejected):
                    gitea.verify(42, "report", {**commit, "repository": "different"}, ("report.md",))
                (artifacts / "results/42/extra.md").write_text("exceeds max_count")
                bad_sha = self.commit(artifacts)
                with self.assertRaises(Rejected):
                    gitea.verify(42, "report", {**commit, "sha": bad_sha}, ("report.md",))
                self.git(artifacts, "branch", "other", bad_sha)
                self.git(artifacts, "reset", "--hard", sha)
                # The commit remains available only on the other branch.
                with self.assertRaises((Rejected, Retryable)):
                    gitea.verify(42, "report", {**commit, "sha": bad_sha}, ("report.md",))

    def test_hook_reads_cached_bytes_and_restores_old_sha_after_restart(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            definitions = root / "task"
            artifacts = root / "artifact"
            pinned = self.repository(definitions, {".lumiqo/artifacts/report.yaml": DEFINITION})
            path = "results/42/report.md"
            sha = self.repository(artifacts, {path: "café", "results/43/report.md": "private"})
            gitea = replace(config(), definition_sha=pinned)
            seen = []

            def new_workflow():
                workflow = Workflow(
                    "artifact-read", database=root / "state.db", gitea=gitea,
                    root_types={"report"}, root_authors={20},
                    artifact_paths={"report": ["report.md"]},
                )

                @workflow.on_artifact("report")
                def read(ctx, artifact):
                    for rejected in ("../43/report.md", "results/42/report.md", "./report.md",
                                     "/report.md", "report.md\\", "other.md", "."):
                        with self.assertRaises(ValueError):
                            artifact.read_bytes(rejected)
                    self.assertEqual(artifact.read_bytes("report.md"), "café".encode())
                    self.assertEqual(artifact.read_text("report.md"), "café")
                    self.assertEqual(artifact.read_text("report.md", "latin-1"), "cafÃ©")
                    seen.append(artifact)

                return workflow

            workflow = new_workflow()
            actual_issue = issue(42, f"/ai artifact-type report\n{workflow.root_marker}",
                                 20, stamp(1))
            event = envelope(42, "report", "completed")
            event["artifact_commit"]["sha"] = sha
            with (
                patch.object(Gitea, "issue", return_value=actual_issue),
                patch.object(Gitea, "identity", autospec=True,
                             side_effect=lambda _, slug, _id: str(
                                 definitions if slug == gitea.task_repo else artifacts)) as identity,
                patch("lumiqot_workflow.services.fetch_commit", wraps=fetch_commit) as fetch,
            ):
                with closing(workflow._open()) as db:
                    workflow._receive(db, event["type"], json.dumps(event).encode())
                    workflow._event(db, db.execute("SELECT * FROM events").fetchone())
                    hook = db.execute("SELECT * FROM hooks").fetchone()
                    metadata = json.loads(db.execute("SELECT artifact FROM issues").fetchone()[0])
                    self.assertEqual(metadata, {
                        "issue": 42, "type": "report", "repository": gitea.artifact_identity,
                        "branch": "main", "sha": sha, "paths": ["report.md"],
                    })
                    identity.reset_mock()
                    workflow._hook(db, hook)
                    identity.assert_not_called()
                    fetch.assert_not_called()
                    with self.assertRaises(RuntimeError):
                        seen[-1].read_bytes("report.md")
                    # Model a still-pending hook in a reopened database.
                    with db:
                        db.execute("UPDATE hooks SET done=0")

                (artifacts / path).write_text("updated branch contents")
                self.commit(artifacts)
                restarted = new_workflow()
                with closing(restarted._open()) as db:
                    hook = db.execute("SELECT * FROM hooks").fetchone()
                    shallow = root / "shallow"
                    subprocess.run(
                        ["git", "clone", "--quiet", "--depth=1", artifacts.as_uri(), str(shallow)],
                        check=True,
                    )
                    with patch.object(Gitea, "identity", return_value=str(shallow)):
                        with self.assertRaises(Retryable):
                            restarted._hook(db, hook)
                    self.assertEqual(db.execute("SELECT done FROM hooks").fetchone()[0], 0)

                    with patch("lumiqot_workflow.services.MAX_ARTIFACT_READ_BYTES", 4):
                        with self.assertRaisesRegex(ValueError, "read limit"):
                            restarted._hook(db, hook)
                    self.assertEqual(db.execute("SELECT done FROM hooks").fetchone()[0], 0)
                    fetch.reset_mock()
                    restarted._hook(db, hook)
                    self.assertEqual(fetch.call_count, 1)
                    self.assertEqual(fetch.call_args.args[2], sha)
                    self.assertEqual(db.execute("SELECT done FROM hooks").fetchone()[0], 1)
                    self.assertEqual(len(seen), 2)
                    with self.assertRaises(RuntimeError):
                        seen[-1].read_text("report.md")


@unittest.skipUnless(shutil.which("nats-server"), "requires nats-server")
class JetStreamTests(unittest.IsolatedAsyncioTestCase):
    async def test_durable_new_only_and_ack_after_persist(self):
        with tempfile.TemporaryDirectory() as tmp:
            with socket.socket() as sock:
                sock.bind(("127.0.0.1", 0))
                port = sock.getsockname()[1]
            token = "test-only"
            broker = subprocess.Popen(
                ["nats-server", "-js", "-a", "127.0.0.1", "-p", str(port),
                 "-sd", tmp, "--auth", token],
                stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
            )
            try:
                await self.check_broker(tmp, port, token, broker)
            finally:
                broker.terminate()
                try:
                    broker.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    broker.kill()
                    broker.wait()

    async def check_broker(self, tmp, port, token, broker):
        for _ in range(100):
            self.assertIsNone(broker.poll())
            try:
                _, writer = await asyncio.open_connection("127.0.0.1", port)
            except ConnectionError:
                await asyncio.sleep(.02)
            else:
                writer.close()
                await writer.wait_closed()
                break
        else:
            self.fail("isolated NATS did not start")
        url = f"nats://127.0.0.1:{port}"
        nc = await nats.connect(url, token=token)
        try:
            await self.check_consumer(tmp, url, token, nc.jetstream())
        finally:
            await nc.close()

    async def check_consumer(self, tmp, url, token, js):
        await js.add_stream(name="LUMIQO_EVENTS", subjects=[PREFIX + "*"])
        old = envelope(10, "plan", "before-consumer", "started")
        await js.publish(old["type"], json.dumps(old).encode())
        workflow = Workflow(
            "integration", database=Path(tmp) / "sdk.db", gitea=config(),
            root_types={"plan"}, root_authors={20}, artifact_paths={"plan": ["plan.md"]},
        )
        workflow._notify_systemd = True
        notify = self.enterContext(socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM))
        address = str(Path(tmp) / "notify")
        notify.bind(address)
        notify.setblocking(False)
        stop = asyncio.Event()
        original_ack = Msg.ack_sync
        test = self

        async def check_saved_before_ack(msg, **kwargs):
            with closing(sqlite3.connect(workflow.database)) as independent_db:
                saved = independent_db.execute("SELECT id FROM events").fetchall()
            test.assertEqual(saved, [("after-consumer",)])
            return await original_ack(msg, **kwargs)

        with (
            patch.dict(os.environ, {"NATS_URL": url, "NATS_TOKEN": token, "NOTIFY_SOCKET": address}),
            patch.object(Gitea, "issue", return_value=issue(
                10, f"/ai artifact-type plan\n{workflow.root_marker}", 20, stamp(1)
            )),
            patch.object(Msg, "ack_sync", check_saved_before_ack),
            self.assertLogs("lumiqot_workflow", "DEBUG") as captured,
        ):
            running = asyncio.create_task(workflow.run(stop=stop))
            try:
                ready = await asyncio.wait_for(asyncio.get_running_loop().sock_recv(notify, 128), 5)
                self.assertEqual(ready, b"READY=1")
                await js.consumer_info("LUMIQO_EVENTS", workflow.name)
                event = envelope(10, "plan", "after-consumer", "started")
                data = json.dumps(event).encode()
                await js.publish(event["type"], data)
                await js.publish(event["type"], data)
                await self.until(lambda: js.consumer_info("LUMIQO_EVENTS", "integration"),
                                 lambda info: info.ack_floor.consumer_seq == 2)
            finally:
                stop.set()
                await asyncio.wait_for(running, 5)
        acknowledgments = [r for r in captured.records if r.msg == "event_acknowledged"]
        self.assertEqual([(r.levelname, r.event_id, r.issue) for r in acknowledgments],
                         [("DEBUG", "after-consumer", 10)] * 2)
        self.assertTrue(any(r.msg == "jetstream_consumer_ready" for r in captured.records))
        db = workflow._open()
        try:
            self.assertEqual([row[0] for row in db.execute("SELECT id FROM events")],
                             ["after-consumer"])
            await bind(workflow, db, js)
            other = sqlite3.connect(":memory:")
            try:
                other.execute("CREATE TABLE settings (key TEXT PRIMARY KEY, value TEXT NOT NULL)")
                with self.assertRaisesRegex(RuntimeError, "different database"):
                    await bind(workflow, other, js)
            finally:
                other.close()
            await js.delete_consumer("LUMIQO_EVENTS", "integration")
            with self.assertRaisesRegex(RuntimeError, "deleted"):
                await bind(workflow, db, js)
        finally:
            db.close()

    async def until(self, get, condition):
        async with asyncio.timeout(5):
            while not condition(await get()):
                await asyncio.sleep(.02)


if __name__ == "__main__":
    unittest.main()
