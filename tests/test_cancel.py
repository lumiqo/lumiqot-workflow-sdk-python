"""Wake-up driven loops and force-stopping runs (`workflow.py cancel`)."""

import asyncio
import contextlib
import importlib
import io
import json
import os
import tempfile
import time
import unittest
from contextlib import closing
from pathlib import Path
from unittest.mock import patch

from lumiqot_workflow import agent, parallel
from lumiqot_workflow import control
from lumiqot_workflow.model import Retryable, parse_records
from lumiqot_workflow.services import Gitea
from lumiqot_workflow.workflow import DIRECTIVE, Runtime, connect, run_id, submit_run

from test_workflow import artifact, config, envelope

# The package exports a `workflow` decorator under the submodule's name.
runtime_module = importlib.import_module("lumiqot_workflow.workflow")

# Far longer than any test may take: progress must come from wake-ups, not from polling.
NO_POLLING = 60.0


class Service:
    """Runs the service loops of a Runtime on an open database, without NATS."""

    def __init__(self, runtime, callback, loops=("_runs",)):
        self.runtime, self.callback, self.loops = runtime, callback, loops

    async def __aenter__(self):
        self.stop = asyncio.Event()
        self.db = self.runtime._open()
        self.listener = self.runtime._listen()
        self.tasks = []
        for name in self.loops:
            loop = getattr(self.runtime, name)
            args = (self.db, self.stop, self.callback) if name == "_runs" else (self.db, self.stop)
            self.tasks.append(asyncio.create_task(loop(*args)))
        return self

    async def __aexit__(self, *exc):
        self.stop.set()
        started = time.monotonic()
        try:
            # stop must end the waits at once, not after the safety-net interval.
            await asyncio.wait_for(asyncio.gather(*self.tasks), 2)
        finally:
            asyncio.get_running_loop().remove_reader(self.listener.fileno())
            self.listener.close()
            self.db.close()
        assert time.monotonic() - started < 2

    async def until(self, predicate, timeout=3):
        async with asyncio.timeout(timeout):
            while not predicate(self.db):
                await asyncio.sleep(0.02)


class Base(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.runtime = Runtime("cancel-test", self.root / "db", config(), 20)
        with closing(self.runtime._open()):
            pass
        self.enterContext(patch.object(runtime_module, "POLL_INTERVAL", NO_POLLING))

    def control(self, *args, code=0):
        out, err = io.StringIO(), io.StringIO()
        with patch.dict(os.environ, {"LUMIQOT_WORKFLOW_STATE_DIR": str(self.root)}), \
                patch.object(control, "DATABASE", "db"), \
                contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            self.assertEqual(control.main(list(args)), code, err.getvalue())
        return json.loads(out.getvalue()) if code == 0 else err.getvalue()

    def submit(self, value=None):
        with closing(connect(self.runtime.database)) as db:
            return submit_run(db, value)

    def one(self, query, *args):
        with closing(connect(self.runtime.database)) as db:
            return db.execute(query, args).fetchone()

    def gitea(self, number=50):
        """Patch the tracker so dispatch creates Issue `number` (then number+1, ...)."""
        created = {}
        counter = iter(range(number, number + 100))

        def create(_self, title, body, label):
            n = next(counter)
            created[n] = body
            return n

        def issue(_self, n):
            return {"number": n, "body": created[n], "user": {"id": 20}, "labels": [{"name": "codex"}]}

        for name, value in (("actor", 20), ("matching_issues", None), ("check_definition", None),
                            ("codex_label", "codex")):
            self.enterContext(patch.object(Gitea, name, return_value=value))
        self.enterContext(patch.object(Gitea, "create", create))
        self.enterContext(patch.object(Gitea, "issue", issue))
        return created


class WakeTests(Base):
    async def test_control_submit_wakes_the_service(self):
        seen = []

        async def callback(value):
            seen.append(value)
            return value

        async with Service(self.runtime, callback) as service:
            # The first pass found no runs; only the socket notification can start this one.
            await asyncio.sleep(0.1)
            with patch("sys.stdin", io.TextIOWrapper(io.BytesIO(b'{"x": 1}'))):
                self.assertEqual(self.control("submit")["run_id"], "run-1")
            await service.until(lambda db: db.execute("SELECT state FROM runs").fetchone()[0] == "done")
        self.assertEqual(seen, [{"x": 1}])

    async def test_in_process_writes_chain_without_polling(self):
        """plan -> dispatch -> received event -> verified -> wait() -> finish, all by wake-ups."""
        self.gitea()

        async def callback(_):
            return (await agent("child")).results[0].value

        self.submit()
        loops = ("_runs", "_dispatches", "_events")
        with patch.object(Gitea, "verify", return_value=parse_records(b"7", artifact(50), set())):
            async with Service(self.runtime, callback, loops) as service:
                await service.until(lambda db: db.execute("SELECT MAX(number) FROM outbox").fetchone()[0] == 50)
                event = dict(envelope(50, "done", "turn_finished"), result="implemented",
                             issue_state="closed", publication="pushed", awaiting_input=False)
                self.runtime._receive(service.db, event["type"], json.dumps(event))
                await service.until(lambda db: db.execute("SELECT state FROM runs").fetchone()[0] == "done")
        self.assertEqual(self.one("SELECT result FROM runs")[0], "7")

    async def test_confirmed_dispatch_retries_deferred_events_at_once(self):
        self.gitea()
        self.submit()
        with closing(self.runtime._open()) as db:
            with db:
                db.execute("INSERT INTO outbox(marker, root, title, body, actor) "
                           "VALUES ('<!-- lumiqot-workflow:a -->', -1, 't', 'b', 20)")
                # Arrived before the uncertain POST was reconciled, so it waits for a retry.
                db.execute("INSERT INTO events(id, issue, payload, retry_at, last_error) "
                           "VALUES ('e', 60, '{}', 1e12, 'Issue is awaiting dispatch reconciliation')")
            row = db.execute("SELECT * FROM outbox").fetchone()
            with patch.object(Gitea, "matching_issues", return_value=60), \
                    patch.object(Gitea, "issue", return_value={
                        "number": 60, "body": f"{DIRECTIVE}\n{row['marker']}", "user": {"id": 20},
                        "labels": [{"name": "codex"}]}):
                await self.runtime._dispatch(db, row)
            self.assertEqual(db.execute("SELECT retry_at FROM events").fetchone()[0], 0)

    async def test_idle_wakes_for_due_retry(self):
        started = time.monotonic()
        await self.runtime._idle(due=time.time() + 0.1)
        self.assertLess(time.monotonic() - started, 1)

    async def test_failed_dispatch_is_retried_when_due(self):
        self.gitea()
        calls = []

        def actor(_self):
            calls.append(time.monotonic())
            if len(calls) == 1:
                raise Retryable("tracker unavailable")
            return 20

        async def callback(_):
            await agent("child")

        self.submit()
        # The retry delay is 5 seconds; the loop must wake for it although nothing else happens.
        async with Service(self.runtime, callback, ("_runs", "_dispatches")) as service:
            with patch.object(Gitea, "actor", actor):
                await service.until(lambda db: db.execute("SELECT MAX(number) FROM outbox").fetchone()[0], 8)
        self.assertEqual(len(calls), 2)
        self.assertLess(calls[1] - calls[0], 6.5)


class CancelTests(Base):
    async def test_force_stop_running_run_with_children(self):
        created = self.gitea()
        started = []

        async def callback(_):
            started.append(True)
            await parallel([agent("first"), agent("second")])

        self.submit()
        comments = []
        loops = ("_runs", "_dispatches", "_stops")
        with patch.object(Gitea, "comment", lambda _self, n, body: comments.append((n, body))):
            async with Service(self.runtime, callback, loops) as service:
                await service.until(lambda db: db.execute(
                    "SELECT COUNT(number) FROM outbox").fetchone()[0] == 2)
                with closing(connect(self.runtime.database)) as db, db:
                    # A request not yet sent (not due), and one child that already finished.
                    db.execute("INSERT INTO outbox(marker, root, title, body, retry_at) "
                               "VALUES ('m', -1, 't', 'b', 1e12)")
                    running, finished = [r[0] for r in db.execute(
                        "SELECT number FROM outbox WHERE number IS NOT NULL ORDER BY rowid")]
                    result = json.dumps({"artifact": {"issue": finished, "issue_repository": "r",
                                                      "repository": "a", "branch": "main", "sha": "b" * 40},
                                         "records": [], "job_id": "job"})
                    db.execute("UPDATE issues SET state='verified', result=? WHERE number=?", (result, finished))
                result = self.control("cancel", "--run", "run-1", "--children", "--reason", "runaway loop")
                self.assertEqual(result["runs"][0]["state"], "cancelling")
                self.assertTrue(result["runs"][0]["requested"])
                await service.until(lambda db: db.execute("SELECT state FROM runs").fetchone()[0] == "cancelled")
                await service.until(lambda db: db.execute(
                    "SELECT COUNT(*) FROM stops WHERE sent_at IS NOT NULL").fetchone()[0] == 1)
        self.assertEqual(comments, [(running, "/ai stop Workflow run run-1 was force-stopped: runaway loop")])
        self.assertEqual(sorted(created), [50, 51])
        self.assertIsNotNone(self.one("SELECT cancelled_at FROM outbox WHERE marker='m'")[0])
        status = self.control("status", "--run", "run-1")["run"]
        self.assertEqual((status["state"], status["error"]),
                         ("cancelled", "cancelled by force-stop: runaway loop"))
        self.assertEqual([(c["state"], c["stop"]) for c in status["children"]],
                         [("waiting", "sent"), ("verified", None), ("cancelled", None)])
        # A restart neither replays the run nor sends the stop again.
        async with Service(self.runtime, callback, loops) as service:
            await asyncio.sleep(0.2)
        self.assertEqual(len(started), 1)
        self.assertEqual(len(comments), 1)

    async def test_request_before_start_never_runs_and_is_durable(self):
        async def callback(_):
            self.fail("a force-stopped run must not start")

        self.submit()
        # The service is down: the request waits in the database and status says so.
        self.assertEqual(self.control("cancel", "--run", "run-1")["runs"][0]["state"], "cancelling")
        self.assertEqual(self.control("status")["run"]["state"], "cancelling")
        async with Service(self.runtime, callback) as service:
            await service.until(lambda db: db.execute("SELECT state FROM runs").fetchone()[0] == "cancelled")
        self.assertEqual(self.one("SELECT COUNT(*) FROM stops")[0], 0)

    async def test_blocked_run_and_all(self):
        async def callback(value):
            await asyncio.Event().wait()

        with closing(connect(self.runtime.database)) as db, db:
            for state in ("blocked", "done", "error"):
                root = submit_run(db, state)
                db.execute("UPDATE runs SET state=? WHERE root=?", (state, root))
        self.submit("running")
        async with Service(self.runtime, callback) as service:
            await service.until(lambda db: db.execute(
                "SELECT state FROM runs WHERE root=-4").fetchone()[0] == "running")
            result = self.control("cancel", "--all")
            self.assertEqual({r["run_id"] for r in result["runs"]}, {"run-1", "run-4"})
            await service.until(lambda db: db.execute(
                "SELECT COUNT(*) FROM runs WHERE state='cancelled'").fetchone()[0] == 2)
        with closing(connect(self.runtime.database)) as db:
            states = {run_id(r[0]): r[1] for r in db.execute("SELECT root, state FROM runs")}
        self.assertEqual(states, {"run-1": "cancelled", "run-2": "done", "run-3": "error", "run-4": "cancelled"})

    async def test_finished_run_is_not_cancelled_and_children_can_be_added_later(self):
        self.submit()
        with closing(connect(self.runtime.database)) as db, db:
            db.execute("UPDATE runs SET state='done'")
        result = self.control("cancel", "--run", "run-1")["runs"][0]
        self.assertEqual((result["state"], result["requested"]), ("completed", False))
        self.assertIsNone(self.one("SELECT cancel_requested_at FROM runs")[0])
        # A cancelled run can still have its children stopped afterwards.
        with closing(connect(self.runtime.database)) as db, db:
            db.execute("UPDATE runs SET state='cancelled', cancel_requested_at=1")
            db.execute("INSERT INTO outbox(marker, root, title, body, number) VALUES ('m', -1, 't', 'b', 70)")
            db.execute("INSERT INTO issues(number, root, state) VALUES (70, -1, 'started')")
        result = self.control("cancel", "--run", "run-1", "--children")["runs"][0]
        self.assertEqual((result["state"], result["requested"], result["cancel_children"]),
                         ("cancelled", True, True))
        self.assertEqual(self.one("SELECT number FROM stops")[0], 70)

    async def test_callback_that_ignores_cancellation_cannot_complete(self):
        async def callback(_):
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                return "swallowed"

        self.submit()
        async with Service(self.runtime, callback) as service:
            await service.until(lambda db: db.execute("SELECT state FROM runs").fetchone()[0] == "running")
            self.control("cancel", "--run", "run-1")
            await service.until(lambda db: db.execute("SELECT state FROM runs").fetchone()[0] == "cancelled")
        self.assertIsNone(self.one("SELECT result FROM runs")[0])

    async def test_dispatch_after_cancel_never_posts_and_late_issue_is_stopped(self):
        self.gitea()
        self.submit()
        with closing(connect(self.runtime.database)) as db:
            with db:
                db.execute("INSERT INTO outbox(marker, root, title, body) VALUES ('<!-- lumiqot-workflow:a -->', -1, 't', 'b')")
                db.execute("INSERT INTO outbox(marker, root, title, body, actor) VALUES ('<!-- lumiqot-workflow:b -->', -1, 't', 'b', 20)")
                db.execute("UPDATE runs SET state='cancelled', cancel_requested_at=1, cancel_children=1")
                db.execute("UPDATE outbox SET cancelled_at=1 WHERE actor IS NULL")
            unsent, uncertain = db.execute("SELECT * FROM outbox ORDER BY rowid").fetchall()
            with patch.object(Gitea, "create", side_effect=AssertionError("must not POST")):
                await self.runtime._dispatch(db, unsent)
            # The uncertain POST did create Issue 60: reconciliation binds it and queues its stop.
            body = f"{DIRECTIVE}\n{uncertain['marker']}"
            with patch.object(Gitea, "matching_issues", return_value=60), \
                    patch.object(Gitea, "issue", return_value={
                        "number": 60, "body": body, "user": {"id": 20}, "labels": [{"name": "codex"}]}):
                await self.runtime._dispatch(db, uncertain)
            self.assertEqual([tuple(r) for r in db.execute("SELECT number, sent_at FROM stops")], [(60, None)])

    async def test_usage(self):
        self.submit()
        for args in (["cancel"], ["cancel", "--run"], ["cancel", "--run", "run-1", "--all"],
                     ["cancel", "--all", "--extra"], ["cancel", "--run", "run-1", "--reason", ""],
                     ["cancel", "--run", "run-1", "--reason", "a\nb"],
                     ["cancel", "--run", "run-1", "--reason", "x" * 201],
                     ["cancel", "--run", "run-9"]):
            with self.subTest(args=args):
                self.control(*args, code=2)
        self.assertIsNone(self.one("SELECT cancel_requested_at FROM runs")[0])


if __name__ == "__main__":
    unittest.main()
