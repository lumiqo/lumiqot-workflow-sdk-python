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
        else:
            raise ValueError("usage: submit | runs | status [--run ID]")
    except (ValueError, OSError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2
    return 0
