import asyncio
import contextlib
import io
import json
import os
import shutil
import signal
import socket
import sqlite3
import subprocess
import sys
import tempfile
import time
import unittest
from contextlib import closing
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import patch

import nats
from nats.aio.msg import Msg

from lumiqot_workflow import Artifact, TurnResult, agent, parallel, workflow
from lumiqot_workflow.model import (
    ARTIFACT_KIND, MAX_ARTIFACT_READ_BYTES, PREFIX, Rejected, Retryable, parse_records,
)
from lumiqot_workflow.services import Gitea, validate_definition
from lumiqot_workflow.transport import bind
from lumiqot_workflow import control
from lumiqot_workflow.workflow import (
    CURRENT_RUN, DIRECTIVE, Runtime, _Run, connect, result_from_json, run_id, submit_run,
)

DEFINITION = """version: 1
name: workflow-results
artifacts:
  workflow-results:
    suffixes: [results.jsonl]
    min_count: 1
    max_count: 1
    schema: {}
"""


def config():
    return Gitea(
        "https://example.invalid", "test", "demo/tasks", 1, "demo/artifacts", 2,
        "demo.local.gitea/gitea.tasks.local", "a" * 40,
    )


def stamp(seconds=0):
    return (datetime.now(timezone.utc) + timedelta(seconds=seconds)).isoformat()


def envelope(number, event_id, state="completed", *, attempt=1):
    return {
        "version": 1, "event_id": event_id, "job_id": "job",
        "issue_number": number, "provider": "gitea", "repository": "demo.gitea/tasks",
        "turn": 1, "attempt": attempt, "timestamp": stamp(1), "status": state,
        "type": PREFIX + state, "artifact_type": ARTIFACT_KIND,
        "artifact_commit": {"repository": config().artifact_identity, "branch": "main", "sha": "b" * 40},
    }


def issue(number, body, author, created_at):
    return {"number": number, "body": body, "user": {"id": author},
            "created_at": created_at, "labels": [{"name": "codex"}]}


def artifact(number):
    gitea = config()
    return Artifact(number, gitea.worker_repository, gitea.artifact_identity, "main", "b" * 40)


class RecordTests(unittest.TestCase):
    def test_jsonl_records_and_provenance(self):
        result = parse_records(b'{"files":["files/a.png"]}\r\n42\nnull', artifact(7), {"files/a.png"})
        self.assertEqual(len(result), 3)
        self.assertEqual(result[0].files, ("files/a.png",))
        self.assertEqual(result[0].artifact.path, "results/7/results.jsonl")
        self.assertEqual(result[1].line, 2)
        self.assertEqual(result[1].value, 42)
        self.assertIsNone(result[2].value)
        self.assertEqual(len(parse_records(b"", artifact(8), {})), 0)

    def test_malformed_jsonl_and_unsafe_paths(self):
        for data in (b"\n", b"null\n\n", b"[", b"NaN", b"1e999", b"\xff",
                     b'{"files":["files/../escape"]}', b'{"files":["/etc/passwd"]}',
                     b'{"files":["files/missing"]}', b'{"files":["files\\a.png"]}',
                     b'{"files":"files/a.png"}'):
            with self.subTest(data=data), self.assertRaises(Rejected):
                parse_records(data, artifact(7), {"files/a.png", "files/../escape", "/etc/passwd"})


class DefinitionTests(unittest.TestCase):
    def test_rejects_invalid_or_custom_definition(self):
        validate_definition(DEFINITION.encode())
        for data in (DEFINITION.replace("schema: {}", "schema: {type: object}"),
                     DEFINITION.replace("min_count: 1", "min_count: true"),
                     DEFINITION.replace("max_count: 1", "max_count: 0"),
                     DEFINITION.replace("version: 1", "version: 2\nversion: 1"),
                     "artifacts: [", "artifacts: !!map [1]", ""):
            with self.subTest(data=data), self.assertRaises(Rejected):
                validate_definition(data.encode())


class GiteaTests(unittest.TestCase):
    def test_authenticated_post_uses_json_stdin(self):
        gitea = config()
        with patch("lumiqot_workflow.services.subprocess.run") as run:
            run.return_value = subprocess.CompletedProcess([], 0, b'{"number":42}', b"")
            self.assertEqual(gitea.create("Example", "Task body", 7), 42)
            self.assertEqual(run.call_args.args[0], [
                "gt", "api", "--host", "https://example.invalid", "--user", "test", "--no-input",
                "repos/demo/tasks/issues", "--method", "POST", "--input", "-",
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


@unittest.skipUnless(shutil.which("git"), "requires Git")
class ArtifactTests(unittest.TestCase):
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

    def test_published_sha_jsonl_and_attachments(self):
        with tempfile.TemporaryDirectory() as tmp:
            definitions, artifacts = Path(tmp) / "task", Path(tmp) / "artifact"
            definition = self.repository(definitions, {
                ".lumiqo/artifacts/workflow-results.yaml": DEFINITION,
            })
            path = "results/42/results.jsonl"
            sha = self.repository(artifacts, {
                path: '{"name":"old","files":["files/report.md"]}\n',
                "results/42/files/report.md": "Report",
                "results/43/results.jsonl": "",
                "results/44/extraresults.jsonl": "{}",
                "results/45/results.jsonl": "not-json",
                "results/46/results.jsonl": "0" + " " * MAX_ARTIFACT_READ_BYTES,
                "results/47/results.jsonl": '{"files":["files/report.md"]}',
                "results/47/files/report.md": "version https://git-lfs.github.com/spec/v1\n",
                "results/48/results.jsonl": '{"files":["files/../report.md"]}',
                "results/49/results.jsonl": '{"files":["files/missing.md"]}',
                "results/50/results.jsonl": "0" + " " * (MAX_ARTIFACT_READ_BYTES - 1),
            })
            (artifacts / path).write_text('{"name":"new"}')
            self.commit(artifacts)
            gitea = replace(config(), definition_sha=definition)
            commit = {"repository": gitea.artifact_identity, "branch": "main", "sha": sha}
            repositories = {gitea.task_repo: definitions, gitea.artifact_repo: artifacts}
            with patch.object(Gitea, "identity", side_effect=lambda repo, _id: str(repositories[repo])):
                result = gitea.verify(42, commit)
                self.assertEqual(result.artifact.sha, sha)
                self.assertEqual(result[0]["name"], "old")
                self.assertEqual(result[0].files, ("files/report.md",))
                empty = gitea.verify(43, commit)
                self.assertFalse(empty)
                self.assertEqual(empty.artifact.issue, 43)
                with self.assertRaisesRegex(Rejected, "missing results.jsonl"):
                    gitea.verify(44, commit)
                with self.assertRaisesRegex(Rejected, "line 1"):
                    gitea.verify(45, commit)
                for number, error in ((46, "exceeds 8 MiB"), (47, "Git LFS pointer"),
                                      (48, "line 1"), (49, "line 1")):
                    with self.subTest(number=number), self.assertRaisesRegex(Rejected, error):
                        gitea.verify(number, commit)
                self.assertEqual(gitea.verify(50, commit)[0].value, 0)
                (artifacts / "results/42/files/report.md").unlink()
                (artifacts / "results/42/files/report.md").symlink_to("/etc/passwd")
                bad = self.commit(artifacts)
                with self.assertRaisesRegex(Rejected, "non-regular"):
                    gitea.verify(42, {**commit, "sha": bad})

    def test_read_file_uses_exact_published_sha(self):
        with tempfile.TemporaryDirectory() as tmp:
            artifacts = Path(tmp) / "artifact"
            sha = self.repository(artifacts, {
                "results/42/results.jsonl": '{"files":["files/report.md"]}\n',
                "results/42/files/report.md": "old",
                "results/43/files/lfs.md": "version https://git-lfs.github.com/spec/v1\n",
            })
            (artifacts / "results/42/files/report.md").write_text("new")
            self.commit(artifacts)
            gitea = config()
            published = Artifact(42, gitea.worker_repository, gitea.artifact_identity, "main", sha)
            with patch.object(Gitea, "identity", return_value=str(artifacts)):
                self.assertEqual(gitea.read_file(published, "files/report.md"), b"old")
                for name in ("results.jsonl", "files/../results.jsonl", "files/missing.md"):
                    with self.subTest(name=name), self.assertRaises(Rejected):
                        gitea.read_file(published, name)
                with self.assertRaises(Rejected):
                    gitea.read_file(replace(published, issue=43), "files/lfs.md")
                with self.assertRaises(Retryable):  # unpublished SHA is never read
                    gitea.read_file(replace(published, sha="c" * 40), "files/report.md")

    def test_checks_pinned_definition_and_task_branch_drift(self):
        with tempfile.TemporaryDirectory() as tmp:
            task, artifacts = Path(tmp) / "task", Path(tmp) / "artifact"
            definition_path = ".lumiqo/artifacts/workflow-results.yaml"
            valid = self.repository(task, {definition_path: DEFINITION})
            sha = self.repository(artifacts, {"results/42/results.jsonl": "null"})
            gitea = replace(config(), definition_sha=valid)
            commit = {"repository": gitea.artifact_identity, "branch": "main", "sha": sha}
            repositories = {gitea.task_repo: task, gitea.artifact_repo: artifacts}
            with patch.object(Gitea, "identity", side_effect=lambda repo, _id: str(repositories[repo])):
                gitea.check_definition()
                (task / definition_path).write_text(DEFINITION.replace("schema: {}", "schema: false"))
                invalid = self.commit(task)
                with self.assertRaisesRegex(Rejected, "differs from pinned revision"):
                    gitea.check_definition()
                self.assertEqual(gitea.verify(42, commit).artifact.sha, sha)
                with self.assertRaisesRegex(Rejected, "unsupported workflow artifact definition"):
                    replace(gitea, definition_sha=invalid).verify(42, commit)

    def test_rejects_wrong_repository_and_unpublished_sha(self):
        gitea = config()
        with self.assertRaisesRegex(Rejected, "invalid artifact commit"):
            gitea.verify(42, {"repository": "other", "branch": "main", "sha": "b" * 40})
        with tempfile.TemporaryDirectory() as tmp:
            repo = Path(tmp) / "artifact"
            base = self.repository(repo, {"README": "base"})
            self.git(repo, "checkout", "--quiet", "-b", "draft")
            (repo / "results.jsonl").write_text("{}")
            sha = self.commit(repo)
            self.assertNotEqual(sha, base)
            with patch.object(Gitea, "identity", return_value=str(repo)):
                with self.assertRaises((Rejected, Retryable)):
                    gitea.verify(42, {"repository": gitea.artifact_identity, "branch": "main", "sha": sha})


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
        old = envelope(10, "before-consumer", "started")
        await js.publish(old["type"], json.dumps(old).encode())
        workflow = Runtime("integration", Path(tmp) / "sdk.db", config(), 20)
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
                10, f"{DIRECTIVE}\n{workflow.root_marker}", 20, stamp(1)
            )),
            patch.object(Msg, "ack_sync", check_saved_before_ack),
            self.assertLogs("lumiqot_workflow", "DEBUG") as captured,
        ):
            async def callback(_root):
                test.fail("started event must not run the workflow")

            running = asyncio.create_task(workflow.run(callback, stop))
            try:
                ready = await asyncio.wait_for(asyncio.get_running_loop().sock_recv(notify, 128), 5)
                self.assertEqual(ready, b"READY=1")
                await js.consumer_info("LUMIQO_EVENTS", workflow.name)
                event = envelope(10, "after-consumer", "started")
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


def crash():
    os.kill(os.getpid(), signal.SIGKILL)


class TrackerFixture:
    """Persistent stand-in for Gitea Issues. Git reads use the production verifier."""

    def __init__(self, root, mode="normal"):
        self.root = Path(root)
        self.mode = mode
        self.database = self.root / "tracker.sqlite"
        with closing(sqlite3.connect(self.database)) as db, db:
            db.execute("""
                CREATE TABLE IF NOT EXISTS issues (
                    number INTEGER PRIMARY KEY, title TEXT NOT NULL, body TEXT NOT NULL,
                    created TEXT NOT NULL
                )
            """)

    def rows(self):
        with closing(sqlite3.connect(self.database)) as db:
            return db.execute("SELECT * FROM issues ORDER BY number").fetchall()

    def add(self, title, body):
        with closing(sqlite3.connect(self.database)) as db, db:
            return db.execute(
                "INSERT INTO issues(title,body,created) VALUES (?,?,?)", (title, body, stamp()),
            ).lastrowid

    def issue(self, _gitea, number):
        for n, _title, body, created in self.rows():
            if n == number:
                return issue(n, body, 20, created)
        raise AssertionError(f"unknown fixture Issue #{number}")

    def matching(self, _gitea, marker, actor):
        if self.mode == "before-post":
            crash()
        matches = [number for number, _, body, _ in self.rows() if marker in body.splitlines()]
        if actor != 20 or len(matches) > 1:
            raise AssertionError("invalid reconciliation")
        return next(iter(matches), None)

    def create(self, _gitea, title, body, label):
        if label != 7:
            raise AssertionError("bad fixture label")
        number = self.add(title, body)
        if self.mode == "after-post":
            crash()
        return number

    def identity(self, gitea, slug, repo_id):
        if (slug, repo_id) == (gitea.task_repo, gitea.task_repo_id):
            return str(self.root / "task")
        if (slug, repo_id) == (gitea.artifact_repo, gitea.artifact_repo_id):
            return str(self.root / "artifact")
        raise AssertionError("repository identity changed")


async def fixture_script(root):
    targets = await agent("Enumerate products", inputs=[root])
    findings = await parallel(agent(f"Inspect {target['name']}", inputs=[target]) for target in targets.results)
    if not any(findings):
        raise AssertionError("fixture expected a nonempty map")
    assert await parallel([]) == []
    followup = await parallel(agent(f"Refine {record['name']}", inputs=[record])
                              for result in findings for record in result.results)
    return (await agent("Write report", inputs=[o.results for o in followup])).results


def run_fixture(root, mode):
    tracker = TrackerFixture(root, mode)
    status = {
        "url": "http://127.0.0.1:4567", "instance_id": "a" * 32,
        "data_dir": root, "tea": f"{root}/tea",
    }
    companion = {"description": "fixture-marker"}
    with (
        patch("lumiqot_workflow.managed._managed_status", return_value=status),
        patch.object(Gitea, "_repository", return_value=companion),
        patch.object(Gitea, "identity", autospec=True, side_effect=tracker.identity),
        patch.object(Gitea, "actor", return_value=20),
        patch.object(Gitea, "codex_label", return_value=7),
        patch.object(Gitea, "issue", autospec=True, side_effect=tracker.issue),
        patch.object(Gitea, "matching_issues", autospec=True, side_effect=tracker.matching),
        patch.object(Gitea, "create", autospec=True, side_effect=tracker.create),
    ):
        workflow(fixture_script)()


@unittest.skipUnless(shutil.which("nats-server") and shutil.which("git"),
                     "requires isolated NATS and Git")
class RestartTests(unittest.IsolatedAsyncioTestCase):
    async def until(self, predicate):
        async with asyncio.timeout(20):
            while not (value := predicate()):
                await asyncio.sleep(0.05)
            return value

    async def test_process_crashes_and_recovers_parallel_workflow(self):
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        git = ArtifactTests()
        revision = git.repository(root / "task", {".lumiqo/artifacts/workflow-results.yaml": DEFINITION})
        git.repository(root / "artifact", {"README": "fake Worker artifact companion"})
        tracker = TrackerFixture(root)
        gitea = config()
        workflow_id = "wf-" + "b" * 32
        state_dir = root / "state"
        run = Runtime(workflow_id, state_dir / "workflow-v2.sqlite3", gitea, 20)
        registration, worker_config = root / "registration.json", root / "worker.json"
        worker_config.write_text("{}")
        instance = "a" * 32
        registration.write_text(json.dumps({
            "version": 2, "name": "tasks", "workflow_id": workflow_id, "status": "installed",
            "state_directory": str(state_dir), "root_author": 20,
            "worker_path": str(root / "worker"), "worker_config": str(worker_config),
            "repository": {
                "slug": "workflow/tasks", "host": "http://127.0.0.1:4567", "instance_id": instance,
                "repository_id": gitea.task_repo_id, "initial_commit": revision, "published": True,
            },
        }))
        (root / "persistent-local.json").write_text(json.dumps({"repositories": {
            f"gitea:{instance}:{gitea.task_repo_id}": {
                "name": gitea.artifact_identity, "id": gitea.artifact_repo_id, "instance": instance,
                "source": "workflow.gitea/tasks", "marker": "fixture-marker",
            },
        }}))
        with socket.socket() as reserving:
            reserving.bind(("127.0.0.1", 0))
            port = reserving.getsockname()[1]
        token = "fixture-only"
        broker = await asyncio.create_subprocess_exec(
            "nats-server", "-js", "-a", "127.0.0.1", "-p", str(port), "-sd", str(root / "broker"),
            "--auth", token, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
        )

        async def stop_process(process):
            if process.returncode is None:
                process.kill()
                await process.wait()

        self.addAsyncCleanup(stop_process, broker)
        url = f"nats://127.0.0.1:{port}"
        async with asyncio.timeout(5):
            while True:
                try:
                    _, writer = await asyncio.open_connection("127.0.0.1", port)
                except OSError:
                    await asyncio.sleep(0.02)
                else:
                    writer.close()
                    await writer.wait_closed()
                    break
        nc = await nats.connect(url, token=token)
        self.addAsyncCleanup(nc.close)
        js = nc.jetstream()
        await js.add_stream(name=run.stream, subjects=[PREFIX + "*"])

        async def start(mode):
            address = root / f"{mode}.sock"
            address.unlink(missing_ok=True)
            with socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM) as notice:
                notice.bind(str(address))
                notice.setblocking(False)
                process = await asyncio.create_subprocess_exec(
                    sys.executable, __file__, "--fixture", str(root), mode,
                    env={**os.environ, "NATS_URL": url, "NATS_TOKEN": token,
                         "NOTIFY_SOCKET": str(address), "LUMIQOT_WORKFLOW_CONFIG": str(registration),
                         "LUMIQOT_WORKFLOW_STATE_DIR": str(state_dir)},
                    stderr=subprocess.DEVNULL,
                )
                self.addAsyncCleanup(stop_process, process)
                ready = await asyncio.wait_for(asyncio.get_running_loop().sock_recv(notice, 128), 8)
                self.assertEqual(ready, b"READY=1")
                return process

        async def publish(number, name, state="completed", data=None, *, attempt=1):
            event = envelope(number, name, state, attempt=attempt)
            if state == "completed":
                event.update(type=PREFIX + "turn_finished", status="turn_finished", result="implemented",
                             issue_state="closed", publication="pushed", awaiting_input=False)
            event["repository"] = "workflow.gitea/tasks"
            if data is not None:
                out = root / "artifact" / "results" / str(number)
                out.mkdir(parents=True, exist_ok=True)
                (out / "results.jsonl").write_text(data)
                if "files/report.md" in data:
                    (out / "files").mkdir()
                    (out / "files/report.md").write_text("Verified report")
                event["artifact_commit"]["sha"] = git.commit(root / "artifact")
            await js.publish(event["type"], json.dumps(event).encode())
            return event

        def one(query, *args):
            with closing(sqlite3.connect(run.database)) as db:
                return db.execute(query, args).fetchone()

        def number(title):
            return next((n for n, t, _, _ in tracker.rows() if t == title), None)

        def outcome(name, state):
            return one("SELECT outcome FROM events WHERE id=?", name) == (state,)

        state_dir.mkdir()
        with closing(connect(run.database)) as db:
            self.assertEqual(run_id(submit_run(db, {"run": "fixture"})), "run-1")
        first = await start("before-post")
        self.assertEqual(await asyncio.wait_for(first.wait(), 12), -signal.SIGKILL)
        self.assertEqual(len(tracker.rows()), 0)
        self.assertEqual(one("SELECT COUNT(*), COUNT(actor) FROM outbox"), (1, 0))

        second = await start("after-post")
        self.assertEqual(await asyncio.wait_for(second.wait(), 12), -signal.SIGKILL)
        enumeration = number("Enumerate products")
        self.assertIsNotNone(enumeration)
        self.assertEqual(one("SELECT actor, number FROM outbox"), (20, None))
        await publish(enumeration, "enumerated", data='{"name":"first"}\n{"name":"second"}\n')

        third = await start("normal")
        map_second = await self.until(lambda: number("Inspect second"))
        map_first = await self.until(lambda: number("Inspect first"))
        await publish(map_second, "second-done", data='{"name":"second"}\n')
        await self.until(lambda: outcome("second-done", "turn_finished"))
        await publish(map_first, "first-failed", "failed")
        await self.until(lambda: outcome("first-failed", "ignored"))
        self.assertIsNone(number("Refine second"))
        await stop_process(third)
        self.assertEqual(third.returncode, -signal.SIGKILL)

        await publish(map_first, "first-recovered", "started", attempt=2)
        await publish(map_first, "first-done", data='{"name":"first"}\n', attempt=2)
        await publish(map_first, "delayed-old-failure", "failed", attempt=1)
        fourth = await start("normal")
        first_refinement = await self.until(lambda: number("Refine first"))
        second_refinement = await self.until(lambda: number("Refine second"))
        await publish(second_refinement, "refined-second", data='{"name":"second"}\n')
        await publish(first_refinement, "refined-first", data='{"name":"first"}\n')
        report = await self.until(lambda: number("Write report"))
        report_body = next(body for n, _, body, _ in tracker.rows() if n == report)
        self.assertLess(report_body.index(f"results/{first_refinement}/results.jsonl"),
                        report_body.index(f"results/{second_refinement}/results.jsonl"))
        self.assertIn(f"results/{enumeration}/results.jsonl",
                      next(body for n, _, body, _ in tracker.rows() if n == map_second))
        report_event = await publish(
            report, "report-done", data='{"files":["files/report.md"]}\n',
        )
        await self.until(lambda: one("SELECT state FROM runs") == ("done",))
        self.assertTrue(outcome("delayed-old-failure", "ignored"))
        self.assertEqual(len(tracker.rows()), 6)
        encoded, = one("SELECT result FROM issues WHERE number=?", report)
        result = result_from_json(encoded)
        self.assertEqual(result.artifact.sha, report_event["artifact_commit"]["sha"])
        self.assertEqual(result[0].files, ("files/report.md",))
        fourth.terminate()
        self.assertEqual(await asyncio.wait_for(fourth.wait(), 8), 0)
        final_process = await start("normal")
        final_process.terminate()
        self.assertEqual(await asyncio.wait_for(final_process.wait(), 8), 0)
        self.assertEqual(len(tracker.rows()), 6)
        self.assertEqual(one("SELECT state, error, result FROM runs"),
                         ("done", None, '{"artifact": {"issue": %d, "issue_repository": "workflow.gitea/tasks", '
                          '"repository": "%s", "branch": "main", "sha": "%s"}, "job_id": "job", "records": '
                          '[{"value": {"files": ["files/report.md"]}, "line": 1, "files": ["files/report.md"]}]}'
                          % (report, gitea.artifact_identity, result.artifact.sha)))


class ReplayTests(unittest.IsolatedAsyncioTestCase):
    async def test_turn_waits_and_completion_replay(self):
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        runtime = Runtime("turn-test", root / "db", config(), 20)
        outcomes = ("implemented_pending", "pending", "failed", "invalid", "answered",
                    "abandoned", "stopped", "implemented", "answered")
        message = "Stopped by user.\nWorking directory: /tmp/作業"
        with closing(runtime._open()) as db:
            run = _Run(runtime, db, 1)
            run.plan([agent(status) for status in outcomes[:7]], mode="parallel")
            for status in outcomes[7:]:
                run.plan([agent(status)], mode="agent")
            self.finish_children(db, dict.fromkeys(range(len(outcomes)), "waiting"))

            async def receive(event):
                runtime._receive(db, event["type"], json.dumps(event))
                row = db.execute("SELECT * FROM events WHERE id=? AND outcome IS NULL",
                                 (event["event_id"],)).fetchone()
                if row:
                    await runtime._event(db, row)

            for i, status in enumerate(outcomes):
                number = 100 + i
                event = dict(envelope(number, str(i), "turn_finished"), result=status,
                             issue_state="closed" if status in ("answered", "implemented", "invalid", "abandoned") else "open",
                             publication="pushed" if i in (0, 7, 8) else "none",
                             awaiting_input=status.endswith("pending") or status == "stopped")
                if status in ("failed", "abandoned", "stopped"):
                    event["message"] = message
                if i == 0:
                    await receive(dict(event, event_id="malformed", awaiting_input=1))
                    self.assertEqual(db.execute("SELECT COUNT(*) FROM events").fetchone()[0], 0)
                await receive(envelope(number, f"prior-{i}", "failed" if i == 2 else "completed"))
                self.assertEqual(db.execute("SELECT state FROM issues WHERE number=?", (number,)).fetchone()[0],
                                 "waiting")
                if i == 0:
                    with patch.object(Gitea, "verify", side_effect=Retryable("offline")):
                        with self.assertRaises(Retryable):
                            await receive(event)
                    await receive(dict(event, event_id="during-retry", turn=2, result="abandoned"))
                if i in (0, 7, 8):
                    verified = parse_records(b"" if i == 8 else b"42", artifact(number), set())
                    with patch.object(Gitea, "verify", return_value=verified) as verify:
                        await receive(event)
                        await receive(event)
                        verify.assert_called_once()
                else:
                    event.pop("artifact_commit")
                    await receive(event)
                await receive(dict(event, event_id=f"next-{i}", turn=2, result="abandoned"))
                await receive(envelope(number, f"late-{i}", "started", attempt=2))

        for _ in range(2):
            with closing(runtime._open()) as db:
                token = CURRENT_RUN.set(_Run(runtime, db, 1))
                try:
                    async with asyncio.timeout(1):
                        saved = await parallel(agent(status) for status in outcomes[:7])
                        saved.append(await agent("implemented"))
                        saved.append(await agent("answered").wait_completed())
                    children = control._children(db, 1)
                    for i, (status, outcome) in enumerate(zip(outcomes, saved, strict=True)):
                        self.assertEqual(children[i]["success"], outcome.success)
                        self.assertEqual(children[i]["message"], outcome.message)
                        self.assertEqual(children[i]["status"], status)
                        self.assertIsInstance(outcome, TurnResult)
                        self.assertEqual(outcome.status, status)
                        self.assertEqual(outcome.success, i in (0, 7, 8))
                        self.assertEqual(outcome.message, message if i in (2, 5, 6) else None)
                        self.assertEqual(outcome.awaiting_input, status.endswith("pending") or status == "stopped")
                        self.assertEqual(bool(outcome.artifact_error), i == 4)
                        if outcome.success:
                            self.assertEqual(outcome.results.job_id, "job")
                            self.assertEqual(len(outcome.results), 0 if i == 8 else 1)
                        else:
                            self.assertIsNone(outcome.results)
                finally:
                    CURRENT_RUN.reset(token)

    async def test_replay_checks_batch_shape_before_dispatch(self):
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        runtime = Runtime("replay-test", root / "db", config(), 20)
        self.addCleanup(runtime.database.unlink, missing_ok=True)
        with closing(runtime._open()) as db:
            first = _Run(runtime, db, 1)
            markers = first.plan([agent("same"), agent("same")], mode="parallel")
            self.assertNotEqual(*markers)
            self.assertEqual(first.plan([], mode="parallel"), [])
        with closing(runtime._open()) as db:
            replay = _Run(runtime, db, 1)
            with self.assertRaisesRegex(RuntimeError, "differs"):
                replay.plan([agent("same")], mode="parallel")
            self.assertEqual(replay.plan([agent("same"), agent("same")], mode="parallel"), markers)
            with self.assertRaisesRegex(RuntimeError, "before reaching all saved calls"):
                replay.finish()
            self.assertEqual(db.execute("SELECT COUNT(*) FROM outbox").fetchone()[0], 2)

    async def test_profile_defaults_replays_and_dispatches_label(self):
        with self.assertRaises(ValueError):
            agent("x", profile="")
        with self.assertRaises(ValueError):
            agent("x", profile="bad label")
        self.assertEqual(agent("x").profile, "codex")
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        runtime = Runtime("profile-test", root / "db", config(), 20)
        with closing(runtime._open()) as db:
            run = _Run(runtime, db, 1)
            default, custom = run.plan([agent("one"), agent("two", profile="claude")], mode="parallel")
            saved = json.loads(db.execute("SELECT plan FROM plans").fetchone()[0])
            self.assertEqual([e["profile"] for e in saved["entries"]], ["codex", "claude"])
            profiles = {r["marker"]: r["profile"] for r in db.execute("SELECT * FROM outbox")}
            self.assertEqual(profiles, {default: "codex", custom: "claude"})
        with closing(runtime._open()) as db:
            replay = _Run(runtime, db, 1)
            with self.assertRaisesRegex(RuntimeError, "differs"):
                replay.plan([agent("one"), agent("two")], mode="parallel")
            with self.assertRaisesRegex(RuntimeError, "differs"):
                replay.plan([agent("one", profile="claude"), agent("two", profile="claude")], mode="parallel")
            self.assertEqual(replay.plan([agent("one"), agent("two", profile="claude")], mode="parallel"),
                             [default, custom])
            for marker, profile, label in ((default, "codex", 7), (custom, "claude", 9)):
                row = db.execute("SELECT * FROM outbox WHERE marker=?", (marker,)).fetchone()
                created = {}

                def create(_self, title, body, label_id, created=created):
                    created["label"] = label_id
                    return 40 + label_id

                def actual(_self, number, marker=marker, profile=profile):
                    return {"number": number, "body": f"{DIRECTIVE}\n{marker}", "user": {"id": 20},
                            "labels": [{"name": profile}]}

                with (
                    patch.object(Gitea, "actor", return_value=20),
                    patch.object(Gitea, "matching_issues", return_value=None),
                    patch.object(Gitea, "check_definition"),
                    patch.object(Gitea, "codex_label", return_value=7),
                    patch.object(Gitea, "profile_label", return_value=9) as lookup,
                    patch.object(Gitea, "create", autospec=True, side_effect=create),
                    patch.object(Gitea, "issue", autospec=True, side_effect=actual),
                ):
                    await runtime._dispatch(db, row)
                self.assertEqual(created["label"], label)
                self.assertEqual(lookup.called, profile != "codex")
            # A child lacking the selected profile label is not confirmed.
            wrong = db.execute("SELECT * FROM outbox WHERE marker=?", (custom,)).fetchone()
            with (
                patch.object(Gitea, "actor", return_value=20),
                patch.object(Gitea, "matching_issues", return_value=50),
                patch.object(Gitea, "issue", return_value={
                    "number": 50, "body": f"{DIRECTIVE}\n{custom}", "user": {"id": 20},
                    "labels": [{"name": "codex"}]}),
            ):
                with self.assertRaisesRegex(Retryable, "cannot confirm"):
                    await runtime._dispatch(db, wrong)

    async def test_legacy_database_migrates_outbox_profile(self):
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        runtime = Runtime("legacy-test", root / "db", config(), 20)
        with closing(runtime._open()) as db:
            db.execute("DROP TABLE outbox")
            db.execute("""CREATE TABLE outbox (
                marker TEXT PRIMARY KEY, root INTEGER NOT NULL, title TEXT NOT NULL, body TEXT NOT NULL,
                actor INTEGER, number INTEGER UNIQUE, retry_at REAL NOT NULL DEFAULT 0, last_error TEXT)""")
            db.execute("INSERT INTO outbox(marker, root, title, body) VALUES ('m', 1, 't', 'b')")
            db.commit()
        with closing(runtime._open()) as db:
            self.assertEqual(db.execute("SELECT profile FROM outbox").fetchone()[0], "codex")

    async def run_service(self, runtime, callback, until):
        stop = asyncio.Event()
        with closing(runtime._open()) as db:
            task = asyncio.create_task(runtime._runs(db, stop, callback))
            try:
                async with asyncio.timeout(10):
                    while not until(db):
                        # Tests write the database directly; production writers call wake().
                        runtime.wake()
                        await asyncio.sleep(0.05)
            finally:
                stop.set()
                await task

    def submit(self, runtime, value):
        with closing(connect(runtime.database)) as db:
            return submit_run(db, value)

    async def test_direct_runs_without_agents_are_distinct(self):
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        runtime = Runtime("direct-test", root / "db", config(), 20)
        with closing(runtime._open()):
            pass
        first, second = self.submit(runtime, {"n": 1}), self.submit(runtime, [2, "x"])
        self.assertEqual((run_id(first), run_id(second)), ("run-1", "run-2"))
        seen = []

        async def callback(value):
            seen.append(value)
            if value == [2, "x"]:
                raise ValueError("boom")
            return {"echo": value}

        def finished(db):
            return db.execute("SELECT COUNT(*) FROM runs WHERE state IN ('done','error')").fetchone()[0] == 2

        await self.run_service(runtime, callback, finished)
        self.assertCountEqual(seen, [{"n": 1}, [2, "x"]])
        with closing(runtime._open()) as db:
            rows = {run_id(r["root"]): r for r in db.execute("SELECT * FROM runs")}
            self.assertEqual((rows["run-1"]["state"], json.loads(rows["run-1"]["result"])),
                             ("done", {"echo": {"n": 1}}))
            self.assertEqual(rows["run-2"]["state"], "error")
            self.assertIn("boom", rows["run-2"]["error"])
            self.assertEqual(db.execute("SELECT COUNT(*) FROM outbox").fetchone()[0], 0)
        # A finished run is not started again after a restart.
        await self.run_service(runtime, callback, lambda db: False if False else True)
        self.assertEqual(len(seen), 2)

    async def test_direct_run_dispatches_profiles_once_and_reports_status(self):
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        runtime = Runtime("status-test", root / "db", config(), 20)
        with closing(runtime._open()):
            pass
        first, second = self.submit(runtime, "a"), self.submit(runtime, "b")

        async def callback(value):
            return await parallel([agent(f"task {value}", inputs=[value]),
                                   agent(f"review {value}", profile="claude")])

        def planned(db):
            return db.execute("SELECT COUNT(*) FROM outbox").fetchone()[0] == 4

        await self.run_service(runtime, callback, planned)
        # Restart: replay must reuse the saved calls instead of adding Issues.
        await self.run_service(runtime, callback, lambda db: True)
        with closing(runtime._open()) as db:
            rows = db.execute("SELECT root, profile, title FROM outbox ORDER BY rowid").fetchall()
            self.assertEqual(len(rows), 4)
            self.assertEqual({(r["root"], r["profile"]) for r in rows},
                             {(first, "codex"), (first, "claude"), (second, "codex"), (second, "claude")})
            self.assertIn("Workflow run run-1.", db.execute(
                "SELECT body FROM outbox WHERE root=? LIMIT 1", (first,)).fetchone()[0])
            db.execute("INSERT INTO issues(number, root, state) VALUES (31, ?, 'started')", (first,))
            db.execute("UPDATE outbox SET number=31 WHERE root=? AND profile='claude'", (first,))
            db.commit()
        out = io.StringIO()
        with patch.dict(os.environ, {"LUMIQOT_WORKFLOW_STATE_DIR": str(root)}), \
                patch.object(control, "DATABASE", "db"), contextlib.redirect_stdout(out):
            self.assertEqual(control.main(["status", "--run", "run-1"]), 0)
        detail = json.loads(out.getvalue())["run"]
        self.assertEqual((detail["run_id"], detail["state"], detail["input"]), ("run-1", "running", "a"))
        self.assertEqual({(c["profile"], c["state"]) for c in detail["children"]},
                         {("codex", "dispatching"), ("claude", "started")})
        self.assertEqual(detail["children_by_state"], {"dispatching": 1, "started": 1})
        out = io.StringIO()
        with patch.dict(os.environ, {"LUMIQOT_WORKFLOW_STATE_DIR": str(root)}), \
                patch.object(control, "DATABASE", "db"), contextlib.redirect_stdout(out):
            self.assertEqual(control.main(["status"]), 0)
        latest = json.loads(out.getvalue())
        self.assertEqual(latest["run"]["run_id"], "run-2")
        self.assertEqual([r["run_id"] for r in latest["runs"]], ["run-2", "run-1"])
        with patch.dict(os.environ, {"LUMIQOT_WORKFLOW_STATE_DIR": str(root)}), \
                patch.object(control, "DATABASE", "db"), contextlib.redirect_stderr(io.StringIO()):
            self.assertEqual(control.main(["status", "--run", "run-9"]), 2)

    def finish_children(self, db, outcomes, number=100):
        """Give each outbox row an Issue and set its state; outcomes maps index to state."""
        rows = db.execute("SELECT marker FROM outbox ORDER BY rowid").fetchall()
        if len(rows) < len(outcomes):
            return False
        for index, state in outcomes.items():
            n = number + index
            if db.execute("SELECT 1 FROM issues WHERE number=?", (n,)).fetchone():
                db.execute("UPDATE issues SET state=?, result=?, error=?, event_id=? WHERE number=?",
                           (state, self.result(n) if state == "verified" else None,
                            "boom" if state == "failed" else None, f"{state}-{n}", n))
            else:
                db.execute("INSERT INTO issues(number, root, state, result, error, event_id) "
                           "VALUES (?, 1, ?, ?, ?, ?)",
                           (n, state, self.result(n) if state == "verified" else None,
                            "boom" if state == "failed" else None, f"{state}-{n}"))
                db.execute("UPDATE outbox SET number=? WHERE marker=?", (n, rows[index]["marker"]))
        db.commit()
        return True

    def result(self, number):
        return json.dumps({"artifact": {"issue": number, "issue_repository": "r", "repository": "a",
                                        "branch": "main", "sha": "b" * 40},
                           "records": [{"value": number, "line": 1, "files": []}]})

    async def parallel_run(self, callback, outcomes, until):
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        runtime = Runtime("failure-test", root / "db", config(), 20)
        with closing(runtime._open()):
            pass
        run = self.submit(runtime, None)
        state = {"fed": False}

        def step(db):
            if not state["fed"]:
                state["fed"] = self.finish_children(db, outcomes)
            return until(db)

        await self.run_service(runtime, callback, step)
        return runtime, run

    async def test_parallel_returns_ordered_mixed_outcomes_after_all_finish(self):
        seen = []

        async def callback(_):
            outcomes = await parallel([agent("a"), agent("b"), agent("c")])
            seen.extend(outcomes)
            return [type(o).__name__ for o in outcomes]

        runtime, _ = await self.parallel_run(
            callback, {2: "verified", 0: "failed", 1: "verified"},
            lambda db: db.execute("SELECT state FROM runs").fetchone()[0] == "done")
        self.assertFalse(seen[0].success)
        self.assertEqual(seen[0].number, 100)
        self.assertEqual([seen[1].results[0].value, seen[2].results[0].value], [101, 102])
        with closing(runtime._open()) as db:
            self.assertEqual(json.loads(db.execute("SELECT result FROM runs").fetchone()[0]),
                             ["TurnResult"] * 3)

    async def test_parallel_waits_for_remaining_children(self):
        events = []

        async def callback(_):
            outcomes = await parallel([agent("a"), agent("b")])
            events.append("returned")
            return len(outcomes)

        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        runtime = Runtime("wait-test", root / "db", config(), 20)
        with closing(runtime._open()):
            pass
        self.submit(runtime, None)
        step = {"phase": 0}

        def until(db):
            rows = db.execute("SELECT COUNT(*) FROM outbox").fetchone()[0]
            if step["phase"] == 0 and rows == 2:
                self.finish_children(db, {0: "failed", 1: "started"})
                step["phase"] = 1
                step["at"] = time.monotonic()
            elif step["phase"] == 1 and time.monotonic() - step["at"] > 1:
                # The failed child alone must not release the group.
                self.assertEqual(events, [])
                self.finish_children(db, {1: "verified"})
                step["phase"] = 2
            return step["phase"] == 2 and bool(events)

        await self.run_service(runtime, callback, until)
        self.assertEqual(events, ["returned"])

    async def test_parallel_all_failures_are_values(self):
        async def callback(_):
            outcomes = await parallel([agent("a"), agent("b")])
            return [o.number for o in outcomes if not o.success]

        runtime, _ = await self.parallel_run(
            callback, {0: "failed", 1: "rejected"},
            lambda db: db.execute("SELECT state FROM runs").fetchone()[0] == "done")
        with closing(runtime._open()) as db:
            self.assertEqual(json.loads(db.execute("SELECT result FROM runs").fetchone()[0]), [100, 101])

    async def test_failed_turn_continues_to_next_call_and_is_visible_in_trace(self):
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        runtime = Runtime("continue-test", root / "db", config(), 20)
        run = self.submit(runtime, None)

        async def callback(_):
            failed = await agent("a")
            if not failed.success:
                return [failed, await agent("fallback").wait_turn()]

        with closing(runtime._open()) as db:
            plan = _Run(runtime, db, run)
            steps = (("a", "agent", "abandoned"), ("fallback", "turn", "pending"))
            for i, (task, mode, status) in enumerate(steps):
                marker, = plan.plan([agent(task)], mode=mode)
                number = 101 + i
                with db:
                    db.execute("INSERT INTO issues(number, root) VALUES (?, ?)", (number, run))
                    db.execute("UPDATE outbox SET number=? WHERE marker=?", (number, marker))
                event = dict(envelope(number, task, "turn_finished"), result=status,
                             awaiting_input=bool(i), issue_state="open" if i else "closed", publication="none")
                if not i:
                    event["message"] = "Working directory: /work/a"
                runtime._receive(db, event["type"], json.dumps(event))
                await runtime._event(db, db.execute("SELECT * FROM events WHERE id=?", (task,)).fetchone())
        await self.run_service(runtime, callback, lambda db: db.execute(
            "SELECT state FROM runs").fetchone()[0] == "done")
        with closing(runtime._open()) as db:
            row = db.execute("SELECT * FROM runs").fetchone()
            saved = json.loads(row["result"])
            calls = control.trace(db, row)["calls"]
            self.assertEqual([item["status"] for item in saved], ["abandoned", "pending"])
            self.assertEqual(saved[0]["message"], "Working directory: /work/a")
            for call, outcome in zip(calls, saved, strict=True):
                self.assertFalse(outcome["success"])
                member = call["members"][0]
                for key in ("success", "status", "message"):
                    self.assertEqual(member[key], outcome[key])

    async def test_parallel_propagates_unexpected_errors(self):
        async def callback(_):
            await parallel([agent("a"), agent("b")])

        runtime, _ = await self.parallel_run(
            callback, {0: "verified", 1: "verified"},
            lambda db: db.execute("SELECT state FROM runs").fetchone()[0] == "done")
        # Corrupt result JSON is an unexpected internal error, not an IssueFailed value.
        async def broken(_):
            await parallel([agent("c")])

        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        runtime = Runtime("error-test", root / "db", config(), 20)
        with closing(runtime._open()):
            pass
        self.submit(runtime, None)

        def until(db):
            if db.execute("SELECT COUNT(*) FROM outbox").fetchone()[0] == 1 and not db.execute(
                    "SELECT 1 FROM issues").fetchone():
                db.execute("INSERT INTO issues(number, root, state, result) VALUES (7, 1, 'verified', 'not json')")
                db.execute("UPDATE outbox SET number=7")
                db.commit()
            return db.execute("SELECT state FROM runs").fetchone()[0] == "error"

        await self.run_service(runtime, broken, until)
        with closing(runtime._open()) as db:
            self.assertIn("Expecting value", db.execute("SELECT error FROM runs").fetchone()[0])

    async def test_record_read_file_in_workflow(self):
        calls = []

        def read_file(self, artifact, name):
            calls.append((artifact.sha, artifact.issue, name))
            return b"data"

        files_result = json.dumps({"artifact": {"issue": 100, "issue_repository": "r", "repository": "a",
                                                "branch": "main", "sha": "d" * 40},
                                   "records": [{"value": {}, "line": 1, "files": ["files/x.txt"]}]})
        out = []

        async def callback(_):
            results = (await agent("a")).results
            out.append(await results[0].read_file("files/x.txt"))
            with self.assertRaises(ValueError):
                await results[0].read_file("files/other.txt")
            return "ok"

        with patch.object(Gitea, "read_file", read_file):
            runtime, _ = await self.parallel_run(
                callback, {}, lambda db: self.feed_single(db, files_result)
                or db.execute("SELECT state FROM runs").fetchone()[0] == "done")
        self.assertEqual(out, [b"data"])
        self.assertEqual(calls, [("d" * 40, 100, "files/x.txt")])

    def feed_single(self, db, result):
        if db.execute("SELECT COUNT(*) FROM outbox").fetchone()[0] == 1 and not db.execute(
                "SELECT 1 FROM issues").fetchone():
            db.execute("INSERT INTO issues(number, root, state, result) VALUES (100, 1, 'verified', ?)", (result,))
            db.execute("UPDATE outbox SET number=100")
            db.commit()

    def test_submit_binds_run_to_revision(self):
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        environment = {"LUMIQOT_WORKFLOW_STATE_DIR": str(root), "LUMIQOT_WORKFLOW_REVISION": "3",
                       "LUMIQOT_WORKFLOW_SOURCE_SHA256": "a" * 64, "LUMIQOT_WORKFLOW_LOCK_SHA256": "b" * 64}
        out = io.StringIO()
        with patch.dict(os.environ, environment), patch.object(control, "DATABASE", "db"), \
                patch("sys.stdin", io.TextIOWrapper(io.BytesIO(b"null"))), contextlib.redirect_stdout(out):
            self.assertEqual(control.main(["submit"]), 0)
        self.assertEqual(json.loads(out.getvalue()), {"run_id": "run-1", "state": "submitted", "revision": 3})
        out = io.StringIO()
        with patch.dict(os.environ, {"LUMIQOT_WORKFLOW_STATE_DIR": str(root)}), \
                patch.object(control, "DATABASE", "db"), contextlib.redirect_stdout(out):
            self.assertEqual(control.main(["runs"]), 0)
        run = json.loads(out.getvalue())["runs"][0]
        self.assertEqual((run["revision"], run["source_sha256"], run["lock_sha256"], run["state"]),
                         (3, "a" * 64, "b" * 64, "submitted"))

    async def test_legacy_root_admission_only_before_cutover(self):
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        runtime = Runtime("cutover-test", root / "db", config(), 20)
        event = {"issue_number": 5, "recorded_at": time.time() + 5}
        actual = issue(5, f"{DIRECTIVE}\n{runtime.root_marker}", 20, stamp(1))
        with closing(runtime._open()) as db:  # fresh database: no root Issue starts a run
            runtime._admit(db, event, actual)
            self.assertIsNone(db.execute("SELECT 1 FROM issues").fetchone())
            self.assertEqual(db.execute("SELECT value FROM settings WHERE key='direct_cutover'").fetchone()[0], "0")
            # Database created by an earlier SDK: in-flight roots created before the upgrade continue.
            db.execute("DELETE FROM settings WHERE key='direct_cutover'")
            db.commit()
        with closing(runtime._open()) as db:
            cutover = float(db.execute("SELECT value FROM settings WHERE key='direct_cutover'").fetchone()[0])
            self.assertGreater(cutover, 0)
            db.execute("UPDATE settings SET value=? WHERE key='direct_cutover'", (str(time.time() + 600),))
            runtime._admit(db, event, actual)
            self.assertEqual(db.execute("SELECT number, root FROM issues").fetchall()[0][:], (5, 5))

    async def test_unconfirmed_request_is_never_reposted(self):
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        runtime = Runtime("replay-test", root / "db", config(), 20)
        with closing(runtime._open()) as db:
            _Run(runtime, db, 1).plan([agent("one")], mode="agent")
            row = db.execute("SELECT * FROM outbox").fetchone()
            with (
                patch.object(Gitea, "actor", return_value=20),
                patch.object(Gitea, "matching_issues", return_value=None),
                patch.object(Gitea, "codex_label", return_value=7),
                patch.object(Gitea, "check_definition"),
                patch.object(Gitea, "create", side_effect=Retryable("lost response")) as create,
            ):
                with self.assertRaisesRegex(Retryable, "lost response"):
                    await runtime._dispatch(db, row)
                saved = db.execute("SELECT * FROM outbox").fetchone()
                self.assertEqual(saved["actor"], 20)
                with self.assertRaisesRegex(Retryable, "awaiting reconciliation"):
                    await runtime._dispatch(db, saved)
                create.assert_called_once()


if __name__ == "__main__":
    if len(sys.argv) == 4 and sys.argv[1] == "--fixture":
        run_fixture(*sys.argv[2:])
    else:
        unittest.main()
