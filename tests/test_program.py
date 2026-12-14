import asyncio
import json
import os
import stat
import sys
import tempfile
import unittest
from contextlib import closing
from pathlib import Path
from unittest.mock import patch

from lumiqot_workflow import (
    EvaluationResult, EvaluatorError, ProgramResult, ReplayMismatch, agent, evaluate, invoke, promote,
)
from lumiqot_workflow import program as program_module
from lumiqot_workflow.model import Artifact, Record, Results
from lumiqot_workflow.program import ProgramError, WorkerCli, request_id
from lumiqot_workflow.workflow import (
    DIRECTIVE, CURRENT_RUN, Runtime, _Run, input_reference, result_from_json, result_value,
)

from test_workflow import artifact, config, envelope

FAKE = r'''#!/usr/bin/env python3
import json, os, sys
state = os.environ["FAKE_STATE"]
def load():
    try:
        return json.load(open(state))
    except FileNotFoundError:
        return {"calls": [], "results": {}, "script": []}
def save(d):
    json.dump(d, open(state, "w"))
d = load()
cmd = sys.argv[1]
d["calls"].append([cmd, sys.argv[2:], sys.stdin.read() if cmd in ("evaluate", "promote") else None])
script = d["script"]
step = script.pop(0) if script and cmd != "eval-status" else "ok"
rid = None
if cmd == "eval-status":
    rid = sys.argv[sys.argv.index("-request-id") + 1]
else:
    body = json.loads(d["calls"][-1][2])
    rid = body["request_id"]
def result(status, **extra):
    return {"version": 1, "id": rid, "kind": "promote" if cmd == "promote" else "invoke",
            "status": status, "members": [{"name": "p", "sha": "a" * 40}], **extra}
save(d)
if step == "busy":
    print("program already running; try again later", file=sys.stderr); sys.exit(3)
if step == "fatal":
    print("unknown failure", file=sys.stderr); sys.exit(3)
if step == "disconnect":  # accepted, but the CLI lost the connection
    d = load(); d["results"][rid] = result("passed", exit_code=0, stdout="s\n", directory="/x"); save(d)
    print("rpc: EOF", file=sys.stderr); sys.exit(3)
if cmd == "eval-status":
    r = d["results"].get(rid)
    if r is None:
        print("unknown request", file=sys.stderr); sys.exit(3)
    print(json.dumps(r)); sys.exit(0)
status = {"ok": "passed", "fail": "failed", "partial": "partial"}.get(step, "passed")
if cmd == "promote":
    status = "partial" if step == "partial" else "promoted"
r = result(status, exit_code=1 if status == "failed" else None if cmd == "promote" else 0,
           stdout="score: 0.9\n", directory="/state/" + rid, logs_truncated=False)
d = load(); d["results"][rid] = r; save(d)
print(json.dumps(r)); sys.exit({"passed": 0, "promoted": 0, "failed": 1}.get(status, 3))
'''


class ProgramTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        worker = self.root / "worker"
        worker.write_text(FAKE)
        worker.chmod(worker.stat().st_mode | stat.S_IEXEC)
        self.state = self.root / "state.json"
        env = patch.dict(os.environ, {"FAKE_STATE": str(self.state)})
        env.start()
        self.addCleanup(env.stop)
        for name in ("POLL_INTERVAL", "RETRY_INTERVAL"):
            patcher = patch.object(program_module, name, 0.01)
            patcher.start()
            self.addCleanup(patcher.stop)
        self.runtime = Runtime("program-test", self.root / "db", config(), 20)
        self.runtime.program_cli = WorkerCli(worker, self.root / "worker.json")

    def script(self, *steps):
        self.state.write_text(json.dumps({"calls": [], "results": {}, "script": list(steps)}))

    def calls(self):
        return json.loads(self.state.read_text())["calls"]

    async def run_in(self, db, callback, root=1):
        run = _Run(self.runtime, db, root)
        token = CURRENT_RUN.set(run)
        try:
            return await callback()
        finally:
            CURRENT_RUN.reset(token)

    async def test_program_plan_parameters_are_strict(self):
        self.script()
        with closing(self.runtime._open()) as db:
            await self.run_in(db, lambda: evaluate(job_id="j", command=["a"], timeout_seconds=10))
            db.execute("UPDATE plans SET metadata='{\"x\":1}'")
            db.commit()
            await self.run_in(db, lambda: evaluate(job_id="j", command=["a"], timeout_seconds=10))
            with self.assertRaises(ReplayMismatch):
                await self.run_in(db, lambda: evaluate(job_id="j", command=["a"], timeout_seconds=11))
            with self.assertRaises(ReplayMismatch):
                await self.run_in(db, lambda: promote(candidate_id="c"))
            self.assertEqual(db.execute("SELECT kind FROM programs").fetchone()[0], "evaluate")

    def test_former_names_are_aliases(self):
        self.assertIs(invoke, evaluate)
        self.assertIs(ProgramResult, EvaluationResult)
        self.assertIs(ProgramError, EvaluatorError)

    async def test_invoke_json_request_id_and_result_reuse(self):
        self.script()
        async def flow():
            return await evaluate(repository="demo/repo", branch="research/t-1", cwd_repository="demo/repo",
                                  command=["bash", "b.sh"], stdin="x")
        with closing(self.runtime._open()) as db:
            first = await self.run_in(db, flow)
        self.assertEqual((first.status, first.passed, first.exit_code, first.stdout), ("passed", True, 0, "score: 0.9\n"))
        self.assertEqual(first.directory, "/state/" + first.id)
        self.assertEqual(first.raw["kind"], "invoke")
        (name, args, stdin), = self.calls()
        self.assertEqual((name, args), ("evaluate", ["-config", str(self.root / "worker.json")]))
        body = json.loads(stdin)
        self.assertEqual(body, {
            "request_id": first.id, "repository": "demo/repo", "branch": "research/t-1",
            "cwd_repository": "demo/repo", "cwd": ".", "command": ["bash", "b.sh"],
            "stdin": "x", "timeout_seconds": 900})
        self.assertRegex(first.id, r"^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$")
        # Replay after a restart: saved result, no CLI call, same ID.
        with closing(self.runtime._open()) as db:
            again = await self.run_in(db, flow)
        self.assertEqual(again, first)
        self.assertEqual(again.raw, first.raw)
        self.assertEqual(len(self.calls()), 1)

    async def test_request_id_is_stable_and_position_specific(self):
        self.script()
        ids = []
        for _ in range(2):
            with closing(self.runtime._open()) as db:
                async def flow():
                    a = await invoke(job_id="job", command=["true"])
                    b = await invoke(job_id="job", command=["true"])
                    return a.id, b.id
                ids.append(await self.run_in(db, flow))
        self.assertEqual(ids[0], ids[1])
        self.assertNotEqual(*ids[0])
        with closing(self.runtime._open()) as db:
            other = await self.run_in(db, lambda: invoke(job_id="job", command=["true"]), root=2)
        self.assertNotIn(other.id, ids[0])
        self.assertEqual(request_id("inv", [1]), request_id("inv", [1]))

    async def test_replay_mismatch_for_mixed_plans(self):
        self.script()
        with closing(self.runtime._open()) as db:
            await self.run_in(db, lambda: invoke(job_id="j", command=["a"]))
        with closing(self.runtime._open()) as db:
            with self.assertRaises(ReplayMismatch):
                await self.run_in(db, lambda: invoke(job_id="j", command=["b"]))
            with self.assertRaises(ReplayMismatch):
                await self.run_in(db, lambda: promote(candidate_id="x"))
            run = _Run(self.runtime, db, 1)
            with self.assertRaises(ReplayMismatch):
                run.plan([agent("t")], mode="agent")
        with closing(self.runtime._open()) as db:
            run = _Run(self.runtime, db, 2)
            run.plan([agent("t")], mode="agent")
            with self.assertRaises(ReplayMismatch):
                await self.run_in(db, lambda: invoke(job_id="j", command=["a"]), root=2)

    async def test_promote_request_and_partial_result(self):
        self.script("ok", "partial")
        with closing(self.runtime._open()) as db:
            async def flow():
                c = await invoke(job_id="j", command=["a"])
                return c, await promote(candidate_id=c.id, target_branch="release/v2")
            check, published = await self.run_in(db, flow)
        body = json.loads(self.calls()[1][2])
        self.assertEqual(self.calls()[1][0], "promote")
        self.assertEqual(body, {"request_id": published.id, "candidate_id": check.id,
                                "target_branch": "release/v2"})
        self.assertEqual((published.status, published.passed), ("partial", False))
        self.assertNotEqual(published.id, check.id)
        self.assertIsNone(published.exit_code)
        # A partial result is saved, not resent, on replay.
        with closing(self.runtime._open()) as db:
            async def replay():
                c = await invoke(job_id="j", command=["a"])
                return await promote(candidate_id=c.id, target_branch="release/v2")
            self.assertEqual(await self.run_in(db, replay), published)
        self.assertEqual(len(self.calls()), 2)

    async def test_failed_check_is_a_result(self):
        self.script("fail")
        with closing(self.runtime._open()) as db:
            result = await self.run_in(db, lambda: invoke(job_id="j", command=["a"]))
        self.assertEqual((result.status, result.passed, result.exit_code), ("failed", False, 1))

    async def test_busy_is_resent_with_same_request_id(self):
        self.script("busy", "busy", "ok")
        with closing(self.runtime._open()) as db:
            result = await self.run_in(db, lambda: invoke(job_id="j", command=["a"]))
        self.assertEqual(result.status, "passed")
        submits = [json.loads(c[2])["request_id"] for c in self.calls() if c[0] == "evaluate"]
        self.assertEqual(submits, [result.id] * 3)

    async def test_disconnect_recovers_by_program_status(self):
        self.script("disconnect")
        with closing(self.runtime._open()) as db:
            result = await self.run_in(db, lambda: invoke(job_id="j", command=["a"]))
        self.assertEqual((result.status, result.stdout), ("passed", "s\n"))
        self.assertEqual([c[0] for c in self.calls()], ["evaluate", "eval-status"])

    async def test_unrecognized_cli_failure_raises_and_is_not_saved(self):
        self.script("fatal")
        with closing(self.runtime._open()) as db:
            with self.assertRaises(ProgramError) as caught:
                await self.run_in(db, lambda: invoke(job_id="j", command=["a"]))
            self.assertEqual(caught.exception.exit_code, 3)
            self.assertIn("unknown failure", caught.exception.diagnostic)
            self.assertIsNone(db.execute("SELECT result FROM programs").fetchone()[0])

    async def test_input_validation(self):
        bad = [
            dict(command=["a"]),
            dict(job_id="j", repository="a/b", command=["a"]),
            dict(job_id="j", branch="main", command=["a"]),
            dict(repository="a/b", branch="bad branch", command=["a"]),
            dict(repository="a/b", revisions={"x": "abc"}, command=["a"]),
            dict(job_id="j", command=[]),
            dict(job_id="j", command=["a"], timeout_seconds=0),
            dict(job_id="j", command=["a"], timeout_seconds=True),
            dict(job_id="j", command="a b"),
            dict(job_id="j", command=["a"], stdin="x" * (1024 * 1024)),
        ]
        with closing(self.runtime._open()) as db:
            for kwargs in bad:
                with self.subTest(kwargs=list(kwargs)), self.assertRaises(ValueError):
                    await self.run_in(db, lambda kwargs=kwargs: invoke(**kwargs))
            for kwargs in ({"candidate_id": ""}, {"candidate_id": "a", "target_branch": "../x"}):
                with self.assertRaises(ValueError):
                    await self.run_in(db, lambda kwargs=kwargs: promote(**kwargs))
            self.assertEqual(db.execute("SELECT COUNT(*) FROM plans").fetchone()[0], 0)
        self.assertFalse(self.state.exists())

    def test_program_result_serialization_and_missing_fields(self):
        raw = {"version": 1, "id": "p1", "kind": "invoke", "status": "interrupted", "extra": [1]}
        result = ProgramResult.from_json(raw)
        self.assertEqual((result.exit_code, result.stdout, result.stderr, result.directory, result.members,
                          result.logs_truncated, result.passed), (None, None, None, None, (), False, False))
        self.assertEqual(result.raw, raw)
        encoded = json.loads(result_value([result]))
        self.assertEqual(encoded, [raw])
        self.assertEqual(ProgramResult.from_json(encoded[0]), result)
        with self.assertRaises(ValueError):
            ProgramResult.from_json({"id": "x"})
        full = ProgramResult.from_json({**raw, "status": "passed", "exit_code": 0, "stdout": "o" * 5000,
                                        "directory": "/d", "logs_truncated": True,
                                        "members": [{"name": "p"}]})
        reference = input_reference(full)
        self.assertEqual(reference["files"]["stdout.log"], "/d/stdout.log")
        self.assertEqual(len(reference["program"]["stdout"]), 4096)
        self.assertTrue(reference["program"]["logs_truncated"])
        json.dumps(reference)


class AgentBranchTests(unittest.IsolatedAsyncioTestCase):
    async def test_branch_directive_identity_and_legacy_plan(self):
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        runtime = Runtime("branch-test", root / "db", config(), 20)
        for bad in ("", "a b", "../x", "-x", "a//b", "x.lock", "a..b"):
            with self.assertRaises(ValueError):
                agent("t", branch=bad)
        with closing(runtime._open()) as db:
            run = _Run(runtime, db, 1)
            plain, branched = run.plan([agent("t"), agent("t", branch="research/trial-001")], mode="parallel")
            self.assertNotEqual(plain, branched)
            plain_body = db.execute("SELECT body FROM outbox WHERE marker=?", (plain,)).fetchone()[0]
            body = db.execute("SELECT body FROM outbox WHERE marker=?", (branched,)).fetchone()[0]
            lines = body.splitlines()
            self.assertEqual(lines[:2], [DIRECTIVE, "/ai branch research/trial-001"])
            self.assertNotIn("/ai branch", plain_body)
            self.assertTrue(plain_body.startswith(f"{DIRECTIVE}\n\nt\n"))
            saved = json.loads(db.execute("SELECT plan FROM plans").fetchone()[0])
            self.assertEqual(saved["version"], 1)
            self.assertEqual([e["branch"] for e in saved["entries"]], [None, "research/trial-001"])
        with closing(runtime._open()) as db:
            replay = _Run(runtime, db, 1)
            with self.assertRaises(ReplayMismatch):
                replay.plan([agent("t"), agent("t", branch="research/trial-002")], mode="parallel")
            with self.assertRaises(ReplayMismatch):
                replay.plan([agent("t"), agent("t")], mode="parallel")
            self.assertEqual(replay.plan([agent("t"), agent("t", branch="research/trial-001")],
                                         mode="parallel"), [plain, branched])
        self.assertEqual(agent("t").plan_entry(),
                         {"task": "t", "inputs": "[]", "profile": "codex", "branch": None})

    async def test_metadata_is_ignored_and_plan_is_strict(self):
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        runtime = Runtime("meta-test", root / "db", config(), 20)
        group = lambda: [agent("a", inputs=[]), agent("b", profile="claude", branch="x/y")]
        with closing(runtime._open()) as db:
            markers = _Run(runtime, db, 1).plan(group(), mode="parallel")
            row = db.execute("SELECT version, plan, metadata FROM plans").fetchone()
            self.assertEqual(row["version"], 1)
            self.assertEqual(json.loads(row["plan"])["mode"], "parallel")
            db.execute("UPDATE plans SET metadata=?", ('{"source": {"line": 9}, "new": true}',))
            db.commit()
            # Changed or extended metadata does not disturb replay, Issue identity or the outbox.
            self.assertEqual(_Run(runtime, db, 1).plan(group(), mode="parallel"), markers)
            self.assertEqual(db.execute("SELECT COUNT(*) FROM outbox").fetchone()[0], 2)
            for changed, mode in (([agent("a"), agent("b", profile="claude", branch="x/z")], "parallel"),
                                  ([agent("a"), agent("b", profile="claude", branch="x/y")][:1], "parallel"),
                                  ([agent("b", profile="claude", branch="x/y"), agent("a")], "parallel"),
                                  ([agent("a", inputs=[1]), agent("b", profile="claude", branch="x/y")], "parallel"),
                                  (group(), "agent")):
                with self.assertRaises(ReplayMismatch):
                    _Run(runtime, db, 1).plan(changed, mode=mode)

    async def test_job_id_persists_and_legacy_results_recover_it(self):
        art = artifact(5)
        stored = Results(art, (Record({"a": 1}, art, 1),), "job-9")
        encoded = json.loads(result_value(stored))
        self.assertEqual(encoded["job_id"], "job-9")
        self.assertEqual(result_from_json(json.dumps(encoded)), stored)
        legacy = {k: v for k, v in encoded.items() if k != "job_id"}
        self.assertIsNone(result_from_json(json.dumps(legacy)).job_id)
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        runtime = Runtime("jobid-test", root / "db", config(), 20)
        with closing(runtime._open()) as db:
            run = _Run(runtime, db, 1)
            marker, = run.plan([agent("t")], mode="agent")
            event = envelope(7, "ev-1")
            event["job_id"] = "legacy-job"
            db.execute("INSERT INTO events(id, issue, payload, outcome) VALUES ('ev-1', 7, ?, 'verified')",
                       (json.dumps(event),))
            db.execute("UPDATE outbox SET number=7 WHERE marker=?", (marker,))
            db.execute("INSERT INTO issues(number, root, state, result, event_id) VALUES (7, 1, 'verified', ?, 'ev-1')",
                       (json.dumps(legacy),))
            db.commit()
            self.assertEqual((await run.wait(marker)).job_id, "legacy-job")
            db.execute("UPDATE issues SET result=?", (json.dumps(encoded),))
            self.assertEqual((await run.wait(marker)).job_id, "job-9")

    async def test_new_completion_stores_job_id(self):
        from unittest.mock import AsyncMock
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        runtime = Runtime("complete-test", root / "db", config(), 20)
        art = artifact(7)
        with closing(runtime._open()) as db:
            db.execute("INSERT INTO issues(number, root) VALUES (7, 1)")
            event = {**envelope(7, "ev-2"), "recorded_at": 1.0, "artifact_commit": {}}
            db.execute("INSERT INTO events(id, issue, payload) VALUES ('ev-2', 7, '{}')")
            db.commit()
            issue = db.execute("SELECT * FROM issues WHERE number=7").fetchone()
            with patch("lumiqot_workflow.workflow.external", AsyncMock(return_value=Results(art, ()))):
                await runtime._apply_event(db, event, issue)
            saved = db.execute("SELECT result FROM issues WHERE number=7").fetchone()[0]
            self.assertEqual(result_from_json(saved).job_id, "job")


if __name__ == "__main__":
    unittest.main()
