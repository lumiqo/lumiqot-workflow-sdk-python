import asyncio
import contextlib
import io
import json
import os
import tempfile
import unittest
from contextlib import closing
from pathlib import Path
from unittest.mock import AsyncMock, patch

from lumiqot_workflow import agent, evaluate, parallel, promote
from lumiqot_workflow import control
from lumiqot_workflow.program import EvaluationResult
from lumiqot_workflow.workflow import Runtime, connect, submit_run

from test_workflow import config


def make_result(rid, status="passed"):
    return EvaluationResult.from_json({"id": rid, "kind": "evaluate", "status": status, "exit_code": 0})


class TraceTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.runtime = Runtime("trace-test", self.root / "db", config(), 20)
        self.runtime.program_cli = object()
        with closing(self.runtime._open()):
            pass
        with closing(connect(self.runtime.database)) as db:
            self.run = submit_run(db, 3, revision=4)

    def finish_children(self, db):
        """Verify every dispatched child except the one titled "one"."""
        result = json.dumps({"artifact": {"issue": 1, "issue_repository": "r", "repository": "a",
                                          "branch": "main", "sha": "b" * 40},
                             "records": [], "job_id": "job"})
        for row in db.execute("SELECT marker, number, title FROM outbox ORDER BY rowid").fetchall():
            if row["number"] is None and row["title"] != "one":
                number = 100 + db.execute("SELECT COUNT(*) FROM issues").fetchone()[0]
                db.execute("INSERT INTO issues(number, root, state, result, event_id) "
                           "VALUES (?, ?, 'verified', ?, 'e')", (number, self.run, result))
                db.execute("UPDATE outbox SET number=? WHERE marker=?", (number, row["marker"]))
        db.commit()

    async def serve(self, callback, until, finish=False):
        stop = asyncio.Event()
        with closing(self.runtime._open()) as db:
            task = asyncio.create_task(self.runtime._runs(db, stop, callback))
            try:
                async with asyncio.timeout(10):
                    while not until(db):
                        if finish:
                            self.finish_children(db)
                            # Tests write the database directly; production writers call wake().
                            self.runtime.wake()
                        await asyncio.sleep(0.05)
            finally:
                stop.set()
                await task

    def trace(self):
        out = io.StringIO()
        with patch.dict(os.environ, {"LUMIQOT_WORKFLOW_STATE_DIR": str(self.root)}), \
                patch.object(control, "DATABASE", "db"), contextlib.redirect_stdout(out):
            self.assertEqual(control.main(["trace", "--run", "run-1", "--json"]), 0)
        return json.loads(out.getvalue())

    def planned(self, count):
        return lambda db: db.execute("SELECT COUNT(*) FROM plans").fetchone()[0] >= count

    async def test_sources_groups_loops_and_replay(self):
        lines = {}

        async def script(n):
            single = agent("one")
            lines["single"] = single.source["line"]
            await parallel([])
            for _ in range(2):
                await parallel(agent("loop") for _ in range(2))
            await parallel([agent("a"), agent("b", profile="claude")])
            await single

        await self.serve(script, self.planned(5), finish=True)
        first = self.trace()
        await self.serve(script, self.planned(5), finish=True)  # restart replays the same run
        trace = self.trace()
        self.assertEqual([c["position"] for c in trace["calls"]], [0, 1, 2, 3, 4])
        self.assertEqual([c["mode"] for c in trace["calls"]],
                         ["parallel", "parallel", "parallel", "parallel", "agent"])
        self.assertEqual([c["member_count"] for c in trace["calls"]], [0, 2, 2, 2, 1])
        self.assertEqual([c["recorded_at"] for c in first["calls"]],
                         [c["recorded_at"] for c in trace["calls"]])
        empty, loop1, loop2, mixed, single = trace["calls"]
        self.assertEqual(trace["run"]["revision"], 4)
        self.assertTrue(empty["source"]["file"].endswith("test_trace.py"))
        self.assertGreater(empty["source"]["column"], 0)
        # same source repeated by a loop: same location, increasing occurrence
        self.assertEqual(loop1["source"], loop2["source"])
        self.assertEqual((loop1["occurrence"], loop2["occurrence"]), (0, 1))
        self.assertEqual({m["source"]["line"] for m in loop1["members"]},
                         {loop1["source"]["line"]})
        self.assertEqual(loop1["members"][0]["source"], loop1["members"][1]["source"])
        # distinct agent() sites within one group
        self.assertNotEqual(mixed["members"][0]["source"]["column"], mixed["members"][1]["source"]["column"])
        self.assertEqual([m["profile"] for m in mixed["members"]], ["codex", "claude"])
        # awaiting a request created earlier: request site and await site are separate
        self.assertEqual(single["members"][0]["source"]["line"], lines["single"])
        self.assertGreater(single["source"]["line"], lines["single"])
        self.assertEqual(single["members"][0]["state"], "dispatching")
        self.assertEqual(single["members"][0]["issue"], None)
        self.assertEqual(single["members"][0]["repository"], "demo/tasks")
        self.assertEqual(trace["calls"][0]["definition_sha"], "a" * 40)
        with closing(self.runtime._open()) as db:
            self.assertEqual(db.execute("SELECT COUNT(*) FROM plans").fetchone()[0], 5)
            self.assertEqual(db.execute("SELECT COUNT(*) FROM outbox").fetchone()[0], 7)

    async def test_member_states_and_turn_calls(self):
        async def script(_):
            await parallel([agent("x"), agent("y"), agent("z")])
            await agent("t").wait_turn()
            await agent("c").wait_completed()

        await self.serve(script, self.planned(1))
        with closing(self.runtime._open()) as db:
            rows = db.execute("SELECT marker FROM outbox ORDER BY rowid").fetchall()
            for number, (row, state) in enumerate(zip(rows, ("verified", "failed", None)), 40):
                if state:
                    db.execute("INSERT INTO issues(number, root, state, error) VALUES (?, ?, ?, ?)",
                               (number, self.run, state, "boom" if state == "failed" else None))
                    db.execute("UPDATE outbox SET number=? WHERE marker=?", (number, row["marker"]))
            db.commit()
        members = self.trace()["calls"][0]["members"]
        self.assertEqual([(m["index"], m["state"], m["issue"]) for m in members],
                         [(0, "verified", 40), (1, "failed", 41), (2, "dispatching", None)])
        self.assertEqual(members[1]["error"], "boom")
        self.assertEqual(self.trace()["calls"][0]["members_by_state"],
                         {"verified": 1, "failed": 1, "dispatching": 1})

    async def test_turn_and_completed_waits_have_call_sources(self):
        async def script(_):
            await agent("t").wait_turn()
            await agent("c").wait_completed()
        await self.serve(script, self.planned(1))
        first = self.trace()["calls"][0]
        self.assertEqual(first["mode"], "turn")
        self.assertEqual(first["members"][0]["source"]["line"], first["source"]["line"])
        # the wait_turn() call spans the whole chain, wider than the agent() call it extends
        self.assertGreater(first["source"]["end_column"], first["members"][0]["source"]["end_column"])

    async def test_evaluate_and_promote(self):
        async def script(_):
            result = await evaluate(repository="o/r", command=["true"])
            await promote(candidate_id=result.id)

        with patch("lumiqot_workflow.workflow.execute", AsyncMock(
                side_effect=[make_result("c1"), make_result("p1", "promoted")])):
            await self.serve(script, lambda db: db.execute(
                "SELECT state FROM runs").fetchone()[0] == "done")
        calls = self.trace()["calls"]
        self.assertEqual([(c["mode"], c["status"]) for c in calls],
                         [("evaluate", "passed"), ("promote", "promoted")])
        self.assertTrue(calls[0]["request_id"].startswith("inv-"))
        self.assertTrue(calls[1]["request_id"].startswith("pro-"))
        self.assertEqual(calls[0]["candidate_id"], "c1")
        self.assertEqual(calls[0]["source"]["line"] + 1, calls[1]["source"]["line"])
        # an unfinished evaluation is pending
        with closing(self.runtime._open()) as db:
            db.execute("UPDATE programs SET result=NULL WHERE position=1")
            db.commit()
        self.assertEqual(self.trace()["calls"][1]["status"], "pending")

    def test_errors(self):
        with patch.dict(os.environ, {"LUMIQOT_WORKFLOW_STATE_DIR": str(self.root)}), \
                patch.object(control, "DATABASE", "db"), contextlib.redirect_stderr(io.StringIO()):
            self.assertEqual(control.main(["trace", "--run", "run-9"]), 2)
            self.assertEqual(control.main(["trace"]), 2)


if __name__ == "__main__":
    unittest.main()
