"""Control commands for an installed workflow: submit, force-stop and report runs.

The installed script runs these when started with arguments (``workflow.py submit``);
the service itself starts without arguments. They only need the workflow state directory;
after a write they wake the running service through its socket (best effort).
"""

import json
import os
import sys
from pathlib import Path

from .workflow import (
    ACTIVE_RUN_STATES, MAX_INPUT_BYTES, cancel_reason, connect, notify, parse_run_id,
    request_cancel, run_id, snapshot, submit_run, turn_success,
)

STATES = {"ready": "submitted", "running": "running", "blocked": "blocked",
          "error": "failed", "done": "completed", "cancelled": "cancelled"}
DATABASE = "workflow-v2.sqlite3"


def _state_dir():
    state = os.environ.get("LUMIQOT_WORKFLOW_STATE_DIR")
    if not state or not Path(state).is_absolute():
        raise ValueError("LUMIQOT_WORKFLOW_STATE_DIR must be an absolute path")
    return Path(state)


def _database():
    return connect(_state_dir() / DATABASE)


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


def _state(row):
    if row["cancel_requested_at"] is not None and row["state"] in ACTIVE_RUN_STATES:
        return "cancelling"  # requested; the service has not applied it yet
    return STATES.get(row["state"], row["state"])


def _summary(row):
    return {
        "run_id": run_id(row["root"]), "state": _state(row),
        "revision": row["revision"], "source_sha256": row["source_sha256"],
        "lock_sha256": row["lock_sha256"],
        "legacy": row["root"] > 0, "created_at": row["created_at"],
        "started_at": row["started_at"], "finished_at": row["finished_at"],
        "cancel_requested_at": row["cancel_requested_at"],
        "cancel_children": bool(row["cancel_children"]),
    }


def _child_state(state, cancelled_at):
    return state or ("cancelled" if cancelled_at is not None else "dispatching")


def _stop(row):
    if row["stop_number"] is None:
        return None
    return "sent" if row["stop_sent_at"] is not None else "pending"


def _turn_fields(row):
    if not row or row["state"] != "turn_finished":
        return {}
    event = _loads(row["payload"])
    return {
        "status": event["result"], "message": event.get("message"),
        "success": turn_success(event["result"], bool(row["has_result"]), row["error"]),
    }


def _children(db, root):
    rows = db.execute("""
        SELECT o.title, o.profile, o.number, o.last_error, o.cancelled_at, i.state, i.error,
            s.number AS stop_number, s.sent_at AS stop_sent_at, e.payload,
            (i.result IS NOT NULL) AS has_result
        FROM outbox o LEFT JOIN issues i ON i.number=o.number LEFT JOIN stops s ON s.number=o.number
        LEFT JOIN events e ON e.id=i.event_id
        WHERE o.root=? ORDER BY o.rowid
    """, (root,)).fetchall()
    return [{
        **_turn_fields(row),
        "title": row["title"], "profile": row["profile"], "issue": row["number"],
        "state": _child_state(row["state"], row["cancelled_at"]),
        "error": row["error"] or row["last_error"], "stop": _stop(row),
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
                    "SELECT o.number, o.last_error, o.cancelled_at, i.state, i.error, "
                    "e.payload, (i.result IS NOT NULL) AS has_result FROM outbox o "
                    "LEFT JOIN issues i ON i.number=o.number LEFT JOIN events e ON e.id=i.event_id WHERE o.marker=?",
                    (item.get("marker"),)).fetchone() if item.get("marker") else None
                state = _child_state(child["state"], child["cancelled_at"]) if child else "planned"
                counts[state] = counts.get(state, 0) + 1
                members.append({
                    **_turn_fields(child),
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


def _cancel_options(rest):
    usage = ValueError("usage: cancel (--run ID | --all) [--children] [--reason TEXT]")
    target, children, reason = None, False, None
    items = iter(rest)
    for item in items:
        if item == "--run" and target is None:
            target = parse_run_id(next(items, ""))
        elif item == "--all" and target is None:
            target = "all"
        elif item == "--children" and not children:
            children = True
        elif item == "--reason" and reason is None:
            reason = cancel_reason(next(items, None) or "")
        else:
            raise usage
    if target is None:
        raise usage
    return target, children, reason


def cancel(rest):
    """Durably request a force stop of one run (--run) or every unfinished run (--all)."""
    target, children, reason = _cancel_options(rest)
    db = _database()
    try:
        with db:
            if target == "all":
                roots = [row["root"] for row in db.execute(
                    f"SELECT root FROM runs WHERE state IN ({','.join('?' for _ in ACTIVE_RUN_STATES)})",
                    ACTIVE_RUN_STATES)]
            else:
                roots = [target]
            requested = {root: request_cancel(db, root, children=children, reason=reason) for root in roots}
        rows = [db.execute("SELECT * FROM runs WHERE root=?", (root,)).fetchone() for root in roots]
    finally:
        db.close()
    if any(requested.values()):
        notify(_state_dir())
    return {"runs": [dict(_summary(row), requested=requested[row["root"]]) for row in rows]}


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
            notify(_state_dir())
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
        elif command == "cancel":
            print(json.dumps(cancel(rest)))
        else:
            raise ValueError("usage: submit | runs | status [--run ID] | trace --run ID [--json] | "
                             "cancel (--run ID | --all) [--children] [--reason TEXT]")
    except (ValueError, OSError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2
    return 0
