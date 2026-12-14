"""Control commands for an installed workflow: submit runs and report their state.

The installed script runs these when started with arguments (``workflow.py submit``);
the service itself starts without arguments. They only need the workflow state directory.
"""

import json
import os
import sys
from pathlib import Path

from .workflow import (
    MAX_INPUT_BYTES, connect, parse_run_id, run_id, snapshot, submit_run,
)

STATES = {"ready": "submitted", "running": "running", "blocked": "blocked",
          "error": "failed", "done": "completed"}
DATABASE = "workflow-v2.sqlite3"


def _database():
    state = os.environ.get("LUMIQOT_WORKFLOW_STATE_DIR")
    if not state or not Path(state).is_absolute():
        raise ValueError("LUMIQOT_WORKFLOW_STATE_DIR must be an absolute path")
    return connect(Path(state) / DATABASE)


def _loads(text):
    return None if text is None else json.loads(text)


def _revision():
    """The installed revision, supplied by the installer so runs are bound to it."""
    text = os.environ.get("LUMIQOT_WORKFLOW_REVISION")
    if not text:
        return None, None, None
    if not text.isdigit() or int(text) < 1:
        raise ValueError("LUMIQOT_WORKFLOW_REVISION must be a positive integer")
    return (int(text), os.environ.get("LUMIQOT_WORKFLOW_SOURCE_SHA256") or None,
            os.environ.get("LUMIQOT_WORKFLOW_LOCK_SHA256") or None)


def _summary(row):
    return {
        "run_id": run_id(row["root"]), "state": STATES.get(row["state"], row["state"]),
        "revision": row["revision"], "source_sha256": row["source_sha256"],
        "lock_sha256": row["lock_sha256"],
        "legacy": row["root"] > 0, "created_at": row["created_at"],
        "started_at": row["started_at"], "finished_at": row["finished_at"],
    }


def _children(db, root):
    rows = db.execute("""
        SELECT o.title, o.profile, o.number, o.last_error, i.state, i.error
        FROM outbox o LEFT JOIN issues i ON i.number=o.number WHERE o.root=? ORDER BY o.rowid
    """, (root,)).fetchall()
    return [{
        "title": row["title"], "profile": row["profile"], "issue": row["number"],
        "state": row["state"] or "dispatching", "error": row["error"] or row["last_error"],
    } for row in rows]


def _detail(db, row):
    children = _children(db, row["root"])
    counts = {}
    for child in children:
        counts[child["state"]] = counts.get(child["state"], 0) + 1
    detail = _summary(row)
    detail.update(
        input=_loads(row["input"]), result=_loads(row["result"]), error=row["error"],
        blocked_issue=row["blocked_issue"] if row["state"] == "blocked" else None,
        # Dynamic workflows decide their calls as they go; this counts known tasks only.
        children=children, children_by_state=counts,
    )
    return detail


def _site(source):
    return source if isinstance(source, dict) else None


def trace(db, row):
    """Structured execution trace of one run: every planned call with source position and state.

    Built from the saved plans (execution plan plus observation metadata), the outbox and the
    Issue and program tables. Groups are identified by the existing (run_id, position) and
    members by their index; no other identifiers exist. member_count comes from the saved plan,
    so Issues that are not yet created are listed with state "planned"/"dispatching"."""
    root = row["root"]
    calls, seen = [], {}
    for plan_row in db.execute("SELECT * FROM plans WHERE root=? ORDER BY position", (root,)):
        plan, meta = json.loads(plan_row["plan"]), _loads(plan_row["metadata"]) or {}
        mode, source = plan["mode"], _site(meta.get("source"))
        key = (mode, snapshot(source))
        occurrence = seen[key] = seen.get(key, -1) + 1
        call = {
            "run_id": run_id(root), "position": plan_row["position"], "mode": mode,
            "source": source, "occurrence": occurrence,
            "definition_sha": meta.get("definition_sha"), "recorded_at": meta.get("recorded_at"),
        }
        if "entries" in plan:
            saved = {item["index"]: item for item in meta.get("members", [])}
            members, counts = [], {}
            for index, entry in enumerate(plan["entries"]):
                item = saved.get(index, {})
                child = db.execute(
                    "SELECT o.number, o.last_error, i.state, i.error FROM outbox o "
                    "LEFT JOIN issues i ON i.number=o.number WHERE o.marker=?",
                    (item.get("marker"),)).fetchone() if item.get("marker") else None
                state = (child["state"] or "dispatching") if child else "planned"
                counts[state] = counts.get(state, 0) + 1
                members.append({
                    "index": index, "source": _site(item.get("source")), "title": entry["task"].strip().splitlines()[0][:200] if entry["task"].strip() else "",
                    "profile": entry["profile"], "branch": entry["branch"],
                    "issue": child["number"] if child else None,
                    "repository": meta.get("repository"), "state": state,
                    "error": (child["error"] or child["last_error"]) if child else None,
                })
            call.update(member_count=len(members), members=members, members_by_state=counts)
        else:
            program = db.execute("SELECT request_id, result FROM programs WHERE root=? AND position=?",
                                 (root, plan_row["position"])).fetchone()
            result = _loads(program["result"]) if program else None
            call.update(
                request_id=program["request_id"] if program else meta.get("request_id"),
                status=result.get("status") if result else "pending",
                candidate_id=result.get("id") if result else None,
                exit_code=result.get("exit_code") if result else None,
            )
        calls.append(call)
    return {"run": _summary(row), "calls": calls}


def _order(db):
    return db.execute("SELECT * FROM runs ORDER BY COALESCE(created_at, 0) DESC, ABS(root) DESC").fetchall()


def main(args):
    try:
        command, rest = args[0], args[1:]
        if command == "submit" and not rest:
            data = sys.stdin.buffer.read(MAX_INPUT_BYTES + 1)
            if len(data) > MAX_INPUT_BYTES:
                raise ValueError("workflow input is larger than 1 MiB")
            try:
                value = json.loads(data, parse_constant=lambda _: (_ for _ in ()).throw(ValueError()))
            except (ValueError, RecursionError):
                raise ValueError("input must be one valid JSON value") from None
            snapshot(value)
            db = _database()
            try:
                revision, source, lock = _revision()
                root = submit_run(db, value, revision, source, lock)
            finally:
                db.close()
            print(json.dumps({"run_id": run_id(root), "state": "submitted", "revision": revision}))
        elif command == "runs" and not rest:
            db = _database()
            try:
                print(json.dumps({"runs": [_summary(row) for row in _order(db)]}))
            finally:
                db.close()
        elif command == "status" and (not rest or (len(rest) == 2 and rest[0] == "--run")):
            db = _database()
            try:
                if rest:
                    row = db.execute("SELECT * FROM runs WHERE root=?", (parse_run_id(rest[1]),)).fetchone()
                    if row is None:
                        raise ValueError(f"unknown run {rest[1]}")
                else:
                    rows = _order(db)
                    row = rows[0] if rows else None
                print(json.dumps({
                    "run": _detail(db, row) if row else None,
                    "runs": [_summary(item) for item in _order(db)],
                }))
            finally:
                db.close()
        elif command == "trace" and len(rest) in (2, 3) and rest[0] == "--run" and rest[2:] in ([], ["--json"]):
            db = _database()
            try:
                row = db.execute("SELECT * FROM runs WHERE root=?", (parse_run_id(rest[1]),)).fetchone()
                if row is None:
                    raise ValueError(f"unknown run {rest[1]}")
                print(json.dumps(trace(db, row)))
            finally:
                db.close()
        else:
            raise ValueError("usage: submit | runs | status [--run ID] | trace --run ID [--json]")
    except (ValueError, OSError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2
    return 0
