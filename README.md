# Lumiqot Workflow SDK v2

Write one Python script with PEP 723 metadata. The CLI installs the script as
a service. `lumiqot workflow run NAME < input.json` starts a run with a JSON
value, which the SDK passes directly to the async function. No root Issue is
involved.

```python
from lumiqot_workflow import agent, parallel, workflow

@workflow
async def main(brief):  # the JSON value given to `workflow run`
    targets = await agent("List competing products, one object with a name per line", inputs=[brief])
    findings = await parallel(
        agent(f"Research features of {target['name']}", inputs=[target])
        for target in targets
    )
    return await agent("Write a comparison and attach files/report.md", inputs=[*findings])

if __name__ == "__main__":
    main()
```

## Install and start

[examples/workflow.py](examples/workflow.py) includes metadata and a complete
Map/Reduce example. Its dependency points to the SDK's Git distribution.
You can pin a Git revision in that URL. The installer resolves and locks
dependencies during installation. The CLI and SDK must both support v2.

```sh
lumiqot workflow submit --input '{"category": "project management tools"}' < examples/workflow.py
# {"workflow":"competitive-research","revision":1,"commit_sha":"...","run_id":"run-1","state":"submitted"}
lumiqot workflow install < examples/workflow.py > installed.json   # register or update without running
echo '{"category": "project management tools"}' | lumiqot workflow run competitive-research
# {"run_id":"run-1","state":"submitted","workflow":"competitive-research"}
lumiqot workflow list --json
lumiqot workflow status competitive-research --run run-1 --json
lumiqot workflow logs competitive-research --run run-1
lumiqot workflow force-stop competitive-research --run run-1 --children --reason "runaway loop"
```

`submit` saves the script, resolves and locks its dependencies, registers or
updates the workflow and queues a run, all in one step. Its input defaults to
JSON `null`; `--input JSON` supplies one explicitly. Nothing runs if the
installation or update fails. `run` records the run durably and returns its ID without waiting. A run
needs no `agent()` call: the function may process the input in plain Python
and return a JSON-serializable value, which `status` reports as the result.
For AI preprocessing, call `agent()` explicitly with the input. Each run has
its own ID, input, state, child Issues and result. `status` reports the
state (`submitted`, `running`, `blocked`, `completed`, `failed`), the child
tasks created so far with their states, and the result or error. Dynamic
workflows have no fixed total. A force-stopped run is `cancelling` until the
service applies the request, then `cancelled`.

The SDK serves these commands itself when the installed script starts with
`submit`, `runs`, `status`, `trace` or `cancel` arguments, reading the SQLite state directly.
Commands that write the state (`submit`, `cancel`) then wake the running service through
the datagram socket `wake.sock` in the state directory; if the service is not running the
request simply waits in the database.

The custom TOML block requires only `name`. Optional `description` describes
the registration. Optional `repositories` lists `owner/repo` GitHub or
`owner.gitea/repo` Internal Gitea identities. The installer creates read-only
workspace members for them. The installer generates the common artifact
definition, prepares the companion repository, and supplies NATS and Gitea
configuration. Script code owns the workflow logic and calls the decorated
function once under `if __name__ == "__main__"` to start the service.

## Execution trace

`status` stays a summary of a run. For the structure of a run, use the script's `trace` command
(`workflow.py trace --run run-1 [--json]`; output is always JSON). The SDK serves it like `submit`,
`runs` and `status`, reading the SQLite state without a running service.

```sh
lumiqot workflow trace competitive-research --run run-1 --json
```

The installed `lumiqot workflow` CLI lives outside this repository. It needs a `trace NAME --run ID --json`
subcommand that runs the installed script with `trace --run ID` (as it already does for `status`) and
prints its stdout. Until then, run the script directly with `LUMIQOT_WORKFLOW_STATE_DIR` set.

```json
{"run": {"run_id": "run-1", "state": "running", "revision": 3, "...": "same fields as status"},
 "calls": [
  {"run_id": "run-1", "position": 0, "mode": "agent", "occurrence": 0, "definition_sha": "...",
   "source": {"file": "workflow.py", "line": 15, "column": 15, "end_line": 15, "end_column": 99},
   "member_count": 1, "members_by_state": {"verified": 1},
   "members": [{"index": 0, "source": {"file": "workflow.py", "line": 15, "column": 15, "...": 0},
                "title": "List competing products...", "profile": "codex", "branch": null,
                "issue": 41, "repository": "workflow/competitive-research",
                "state": "verified", "error": null}]},
  {"position": 1, "mode": "parallel", "member_count": 3, "members_by_state": {"verified": 1, "planned": 2}, "...": 0},
  {"position": 2, "mode": "evaluate", "request_id": "inv-...", "status": "passed", "candidate_id": "...", "exit_code": 0}
 ]}
```

- A call is identified by the existing `(run_id, position)` and a group member by its `index`. There
  are no other IDs. `mode` is `agent` (single await), `turn` (`wait_turn`), `parallel`, `evaluate` or `promote`
  (`wait_completed` is recorded as `agent`).
- `source` is where the Workflow code called `agent()` (per member), `parallel()`, `evaluate()`
  or `promote()`, or awaited / called `wait_turn()` / `wait_completed()` on a request (the group's `source`).
  Lines and columns are one-based, `end_column` is exclusive, and columns are UTF-8 byte offsets. They are captured
  automatically from the Python frame; Workflow authors add nothing.
- `member_count` and every member (title, profile, branch, `index`) are known when the plan is saved, so not-yet-created
  Issues are listed with `issue: null` and state `dispatching` (created soon) or `planned`
  (legacy rows). An empty `parallel([])` is a call with `member_count: 0`.
  `occurrence` counts how often the same source position and mode ran earlier in this run, which separates loop
  iterations from a group whose members come from different `agent()` sites (compare the members' `source`).
- Member `state` is the Issue state the service tracks: `verified`, `turn_finished`, `failed`, `rejected`, `started`, ...
- `evaluate`/`promote` calls expose the `request_id` and the Evaluator `status` (`pending` until a result is saved),
  `candidate_id` (the `EvaluationResult.id`) and `exit_code`.
- The data is stored in `plans.metadata` once, when a call is first planned. Replay never rewrites it, never
  compares it, and databases saved before this release simply show `source: null`.

## Waiting for one Worker turn

Use `wait_turn()` when the workflow needs to act on a partial result or a request for input.
Install a Worker that publishes `lumiqo.events.issue.turn_finished` before using this API.
Older Workers cannot wake these waits. Reinstall the workflow with the updated SDK dependency.

```python
turn = await agent("Prepare a draft for review").wait_turn()
if turn.awaiting_input:
    return {"review_issue": turn.number, "status": turn.status, "draft": turn.results}
if turn.status in ("implemented", "answered") and turn.results is not None:
    return turn.results
return {"issue": turn.number, "status": turn.status, "error": turn.artifact_error}
```

The first accepted outcome is saved for replay. `TurnResult.status` is the Worker's
`result` field. It can be `pending`, `implemented_pending`, `answered`, `implemented`,
`invalid` or `failed`. Failure is returned as a value. The object also exposes
`number`, `job_id`, `turn`, `attempt`, `issue_state`, `publication` and `awaiting_input`.
Only verified artifacts appear in `results`. A rejected artifact leaves `results` empty
(`None`) and sets `artifact_error`. Temporary verification errors are retried.

Choose one wait per request. Each await creates a separate call in the dispatch plan.
`await agent(...).wait_completed()` is equivalent to `await agent(...)`.
These calls and `parallel()` retain the existing Issue completion and recovery behavior.

## Results and input references

- `agent(task, inputs=...)` prepares a request. Await it directly to dispatch
  one Issue, or pass requests to `await parallel(...)`. Each call returns
  verified `Results` for one Issue. A `for` loop or multiple parallel groups
  can use the same artifact contract throughout.
- `agent(..., profile="codex")` selects the Worker profile for that child
  Issue, for example `profile="claude"` or `"qwen-bridge"`. The SDK creates
  the Issue with the matching label, which must exist in the task repository,
  and confirms it on reconciliation. The default is `"codex"`. The profile is part of the saved call
  plan, so changing it on replay halts the run like any other plan change.
  Plans and databases saved before profiles existed continue as `codex`.
- `parallel` accepts an iterable of agent requests. It always waits for every
  child outcome and returns a `list[Results | IssueFailed]` in input order,
  even if Issue numbering or completion order differs. A failed child is a
  returned `IssueFailed` value, not an exception (there is no
  `return_exceptions` option). Unexpected internal exceptions and
  cancellation still propagate. See "Parallel failures" below. An empty group returns `[]`. The service bounds concurrent Issue
  submissions. Worker scheduling for the shared repository still applies.
- `Results` is a sequence, including when empty. `len(results)` is the
  number of JSONL records. A `Record` exposes `value` for any JSON value,
  supports indexing like `record["name"]` for an object, and exposes the
  one-based `line` and any `files`. Both `Results.artifact` and
  `Record.artifact` give the source repository and Issue number, plus
  the companion repository, branch, verified SHA and JSONL path.
- `await record.read_file("files/report.md")` returns a listed attachment as
  `bytes`. It reads from the published companion repository at the exact
  artifact commit SHA, reusing the verification fetch, so it never sees the
  latest branch and needs no checkout. The path must be one of
  `record.files`, otherwise `ValueError`. It works inside the workflow
  function (up to 64 MiB per file; Git LFS pointers are rejected).

  ```python
  import csv, io

  results = await agent("Export the table as files/table.csv and list it in files")
  data = await results[0].read_file("files/table.csv")
  rows = list(csv.DictReader(io.StringIO(data.decode("utf-8"))))
  ```

- Pass `Results` as an input to reference the whole JSONL file. Pass a
  `Record` to reference one line and its attachments. Pass ordinary
  JSON-serializable values for inline inputs. The SDK writes these
  references and the output contract into each generated Issue body.

Every child task writes UTF-8 `$LUMIQO_ARTIFACT_DIR/results.jsonl`
with one JSON value per physical line and a maximum total size of 8 MiB.
A zero-byte file is a successful empty result. A missing file, blank line
or invalid record fails verification. A JSON object may declare
`"files": ["files/report.md", "files/figures/chart.png"]`.
The paths are relative to that Issue's output directory. Referenced files
must be regular Git blobs under `files/`, with no absolute paths, traversal
or symlinks. Keep attachment content in the files themselves. Git LFS
pointers are rejected as attachments. The SDK reads the verified JSONL
blob and records attachment references without loading large attachment
contents in Python. It verifies that the commit belongs to the published
companion branch and validates the output in Python. The pinned
`workflow-results` definition must match the installer's common format,
which declares one results file and an empty JSON schema. The SDK checks
that the task branch still uses the pinned definition before dispatch.

## Checking output before publication

`workflow-results-check` is a standalone Go command that applies the same
rules to a child task's unpublished output directory, so an AI Worker can
check its own work before the turn ends. Build or install it with Go 1.25 or
later and put it on `PATH`:

```sh
cd workflow-results-check && CGO_ENABLED=0 go build   # or: go install .
```

Inside a Worker turn it needs no arguments: the directory and definition come
from `LUMIQO_ARTIFACT_DIR` and `LUMIQO_ARTIFACT_DEFINITION`.

```sh
workflow-results-check            # text report
workflow-results-check --json     # one JSON object
workflow-results-check DIR --definition FILE   # or --no-definition
```

Exit status 0 means the SDK would accept the output, 1 that it would reject it
(the report shows the exact `Rejected` message the SDK would record as
`artifact_error`, plus a local detail such as the failing file or reason), and
2 a usage or I/O error, including an Issue whose `LUMIQO_ARTIFACT_TYPE` is not
`workflow-results`.

Inside a Git worktree the command evaluates what the Worker's `git add --all`
would publish: untracked ignored files are left out, tracked files are kept,
nested repositories become non-regular entries, and `.gitattributes` LFS
filters turn files into pointers. Outside a worktree it walks the filesystem.
It cannot check the published commit, branch or pinned definition revision,
Git content filters other than LFS, or line-ending conversion. JSON nesting is
limited to 900 levels, below every supported Python version's recursion limit.

The cases in `conformance/cases.json` run against both `Gitea.verify` on a
published commit and the command on the unpublished directory; any behavior
change to one must keep both test suites passing.

## Research loops: branches, evaluate and promote

```python
from lumiqot_workflow import workflow, agent, evaluate, promote

@workflow
async def main(theme):
    history = []
    for i in range(20):
        candidate = await agent(
            f"Try to improve performance of {theme}",
            inputs=history,
            branch=f"research/trial-{i:03d}",
        )
        result = await evaluate(
            job_id=candidate.job_id,
            cwd_repository="lumiqo/jsonlf",
            command=["bash", "benchmark.sh"],
        )
        history.append(result)
        if result.passed:
            published = await promote(candidate_id=result.id, target_branch="main")
            if published.status != "promoted":
                return published
    return history
```

The same example is in [examples/research_loop.py](examples/research_loop.py). These calls wrap the
Worker Evaluator CLI (`evaluate`, `promote`, `eval-status`; see the Worker's `docs/EVALUATOR.md`).
The Worker must run in `-mode poll`, which creates `<state_dir>/program.sock`. The SDK reuses the Worker
executable and config from the installation, and runs the CLI as an asynchronous subprocess with JSON on
stdin/stdout. A workflow can use `evaluate` with `repository=` and no `agent()` at all.

The former names `invoke`, `ProgramResult` and `ProgramError` remain as aliases of `evaluate`,
`EvaluationResult` and `EvaluatorError`. The SDK calls the Worker's `evaluate` and `eval-status`
subcommands, so it needs a Worker that has the Evaluator names.

- `agent(..., branch="research/trial-001")` adds `/ai branch research/trial-001` to the child Issue. The
  Worker creates a missing branch. Omit it for the previous behaviour; plans and markers saved without
  a branch are unchanged. A different branch on replay is a `ReplayMismatch`.
- `Results.job_id` is the `job_id` of the Worker's completed event, saved with the result and restored on
  replay. For results saved before this release it is recovered from the stored event; if that is not
  available it is `None`, and `evaluate(job_id=None, ...)` then needs `repository=`.
- `evaluate(*, job_id=None, repository=None, branch=..., revisions=..., cwd_repository=None, cwd=".", command,
  stdin="", timeout_seconds=900)` follows the Worker input: exactly one of `job_id` or `repository`;
  `branch` and `revisions` (alias to full commit SHA) are options of the repository form; `branch`
  defaults to `main` in the Worker. `cwd_repository` is passed through as given (canonical name or
  workspace alias). The SDK generates `request_id`. Invalid arguments raise `ValueError` before anything is
  recorded. `evaluate` does not create a missing branch, and runs no AI. Dependency installation is part of your command.
- `promote(*, candidate_id, target_branch="main")` takes the `id` of a `passed` EvaluationResult. The target
  branch must already exist in every upstream write repository. Worker resolves and pins the target SHAs,
  fast-forwards, and recovers partial publication. The SDK never abandons one automatically.

`EvaluationResult` fields: `id`, `status`, `passed` (`status == "passed"`), `exit_code`, `stdout`, `stderr`,
`directory`, `members`, `logs_truncated` and `raw` (the complete Worker JSON). Fields the Worker did not
return for a status (for example `exit_code` of a promotion or an interrupted program) are `None`, or an
empty tuple for `members`. `to_json()` returns `raw`, and `EvaluationResult.from_json(...)` rebuilds the value,
so results can be returned from a workflow and serialized like `Results`. Statuses `passed`, `failed`,
`timed_out`, `promoted`, `partial`, `rejected`, `interrupted`, `blocked`, `error` and `abandoned` are all
returned, not raised. `partial` means some repositories may be published: check `members` and `raw`,
resolve it with Worker procedures, and do not treat it as an ordinary failed check.

Passing an `EvaluationResult` in `agent(inputs=[...])` writes a JSON reference into the Issue: the status,
exit code, members, `directory`, the paths of `stdout.log`, `stderr.log`, `members.json` and `output/` under
that directory (on the Worker host), and the last 4 KiB of each log inline. Full logs and artifacts
stay on the Worker; the Worker does not garbage-collect them.

Persistence and recovery: evaluate/promote occupy a position in the same call plan as `agent` and
`parallel` (which is unchanged). The input is recorded before the CLI is called; a different input or call
kind at that position raises `ReplayMismatch`. The `request_id` is `inv-` or `pro-` plus 48 hex digits of
a SHA-256 over workflow name, task repository ID, definition SHA, run root, call position and kind, so it
is stable across restarts and unique across workflows. The terminal result is saved in the `programs`
table (added to existing databases automatically) and reused on replay; nothing is run or published again.
If the Worker rejects a request because another Evaluator operation is running, a repository is in use, or it is draining or
not yet listening, or if the CLI/RPC connection drops, the SDK first asks `eval-status` for that ID
and otherwise resends the same request with the same ID after a short wait. It never invents a new ID.
Statuses `preparing`, `running` and `publishing` are followed by polling `eval-status`.
A CLI failure whose exit code is 2 (bad input), or any other diagnostic that is not a result and not
a recognizable busy/connection condition, raises `EvaluatorError` (with `exit_code` and `diagnostic`); the
call is not saved, so a restart or recovery resends the same ID. Retryable conditions are recognized by
the CLI's stderr text, because the Worker exit code 3 covers both.

## Force stop

`workflow.py cancel (--run ID | --all) [--children] [--reason TEXT]` (the CLI's
`lumiqot workflow force-stop`) is the emergency stop. It prints
`{"runs": [{...run summary..., "requested": true|false}]}`.

- The request is stored in the run (`cancel_requested_at`, `cancel_reason`, `cancel_children`)
  before anything else happens, so it survives a stopped service, a restart or a lost wake-up.
  Only the service changes the run state: it cancels the run's asyncio task, waits for an
  in-flight Gitea command to finish, and records `state="cancelled"` with
  `error="cancelled by force-stop[: reason]"`. A cancelled run is never replayed. A run that
  never started is cancelled without running the function.
- Requests saved in the outbox but never sent are dropped (`children[].state` is `cancelled`).
  A request whose POST may already have happened stays in reconciliation, so an Issue it
  created is still found.
- Child Issues that are already running keep running by default. With `--children` the
  service posts `/ai stop Workflow run run-N was force-stopped[: reason]` to every child Issue
  that is not `verified`, `failed` or `rejected`, also to one confirmed later by
  reconciliation. Posting is retried until Gitea accepts it, and a lost response may post
  it twice (the Worker ignores a stop for a turn already stopped). `children[].stop` is
  `pending` or `sent`. Asking again with `--children` adds the child stops to a run that
  was already cancelled.
- `evaluate`/`promote` calls: the SDK kills its CLI subprocess, but a request the Worker
  already accepted finishes there (check it with `eval-status` if it matters).
- Code that catches `CancelledError` and continues cannot finish the run: its result is
  discarded and the run is still recorded as cancelled once the task ends. If the code never
  ends, stop or restart the service; the pending request is applied on the next start.
- Runs that are already `completed` or `failed` are returned with `requested: false` and are
  not changed. `--reason` is one printable line of at most 200 characters.

## Waking instead of polling

The service keeps every state change in SQLite first, as before. Its loops (events,
dispatches, runs, child stops and each awaited `agent()`) no longer poll every 0.25 seconds:
every write wakes them at once, retries wake them at their `retry_at`, and control
commands from other processes wake them through `wake.sock`. A safety-net poll every
10 seconds covers a missed wake-up. An event that arrived before its Issue's uncertain
creation was confirmed is retried as soon as the Issue is confirmed.

## Restart and recovery

The installer pins the script revision and locks its dependencies. The
service uses an exclusive SQLite state lock, persists JetStream deliveries
before ACK, and saves dispatch intents before each Issue POST. The durable
consumer, database and repository identity stay fixed across service
restarts. A run uses the repository identity and its own run number
(stored as a negative root so it never collides with an Issue number). Child work is identified by its actual Issue number once confirmed.

On restart, an unfinished function runs again from its saved JSON input. The SDK checks each repeated call, including the ordered contents
of a parallel group, against the stored plan. It reuses verified results,
waits for existing Issues, and submits intents that have yet to reach
the POST boundary. Keep the order, task text and inputs deterministic.
Arbitrary Python side effects may repeat, and nondeterministic branching may
produce a different plan and halt the run. Await agent requests directly or
through `parallel` to preserve call order.

If a POST response is lost, the service searches both open and closed
Issues for the persisted marker and author. When it sees the matching Issue
it binds that number and resumes. If the tracker shows no match after an
uncertain POST, the service keeps the intent pending and checks again. This
includes a stop between marking the send boundary and actually transmitting
the request. Gitea provides no atomic idempotency key for Issue creation
in this interface, so the same POST is never automatically sent again in
that case. An operator must reconcile the marker with Gitea and confirm
whether the request took effect before attempting recovery.

A Worker failure or rejected publication raises `IssueFailed` at the
await for that Issue (`IssueFailed` is exported from `lumiqot_workflow`). An uncaught `IssueFailed` blocks that run until
a new Worker event for the same Issue, then replays the run. Retry and
recover the existing Issue using Worker procedures. Verified results remain
fixed. Older events, duplicate deliveries, and delayed starts from a
finished attempt cannot replace them. A manual Issue close or absent
event is insufficient to establish success. If broker history has expired,
reconcile with the Worker before proceeding.

Use `lumiqot workflow logs NAME [--run ID]` (or
`journalctl -u lumiqot-workflow-script-NAME.service`) for the service
log; entries carry `run=ID`. Installing or submitting a changed script under an
existing name updates it in place: the repository, history, artifacts and run records
are kept, and a changed source or dependency lock becomes a new revision (a new Git
commit; identical content creates none). Every run records the revision, source
digest and lock digest it started with. For now an update that changes the revision
is rejected while any run is `submitted`, `running` or `blocked`; resubmitting the
same revision is always allowed. Uninstall retains
repositories, Issues, artifacts, and state. Existing v1 installations
retain their original state and may be uninstalled independently.

## Parallel failures

Behavior change: `parallel` no longer raises on the first child failure.
It waits for all children and returns `Results` or `IssueFailed` per slot.
Code that passed the list straight on must now check for failures:

```python
outcomes = await parallel(agent(f"Research {t['name']}", inputs=[t]) for t in targets)
for outcome in outcomes:
    if isinstance(outcome, IssueFailed):
        raise outcome  # require every child to succeed; blocks the run for recovery
```

A single `await agent()` is unchanged and raises `IssueFailed`. Failed
outcomes are not frozen or saved: on replay the SDK reads each child's
current state. Once a failed child is recovered, replay sees its new
results, which may take a different branch than the earlier run. The saved
dispatch plan is not altered, so a changed plan stops with the existing
`ReplayMismatch` error.

## Migration

Databases from earlier releases gain the run columns in place. Root Issues
created before the upgraded SDK first opened the database still start runs,
which finish and appear as `issue-N`; later root Issues are ignored, and
fresh databases admit none. A script already installed keeps its locked SDK
until a changed script is installed or submitted under the same name (legacy runs
from before revisions have no revision recorded). Existing child Issues, results and
state are unchanged.

## Tests

```sh
uv run --no-project --with . python -m unittest discover -s tests -v
(cd workflow-results-check && go test ./...)
```

The restart test uses an isolated `nats-server`, Git repositories,
and a persistent Issue tracker fixture. It kills the
SDK process before POST, after a tracker commit and before response, and
during a parallel run. The Linux CLI repository tests cover stdin parsing and test installer
publication against a loopback fixture.
