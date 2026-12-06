# lumiqot-workflow-sdk-python

A Python SDK for artifact-driven Lumiqot workflows. A workflow watches one
managed Gitea task repository and its Persistent Local companion. It consumes
Worker issue lifecycle events from JetStream and verifies published artifacts
before calling Python hooks.

## Setup

Use Python 3.11+ on Linux, Git with an existing Gitea credential helper, an
authenticated named `tea` login, the standard `artifact-collector` CLI, and NATS Server 2.10+ with JetStream.
The wheel requires `nats-py>=2.14.0,<3` for the JetStream consumer creation timestamp.
### Script workflows

Use `script_workflow()` in the script passed to `lumiqot workflow install`.
It reads the root author IDs, artifact types and file paths from the
registration created from the script's `lumiqot` metadata. Follow the
[installer and root Issue instructions](https://github.com/lumiqo/lumiqot-linux#script-workflows)
with the [report example](examples/workflow.py). Its PEP 723 dependency uses
the SDK's Git repository. Set the allowed Gitea user IDs before installing.

```python
from lumiqot_workflow import script_workflow

workflow = script_workflow()
```

The factory verifies the managed Gitea instance, the task and Persistent
Local repository IDs, and the companion marker. It pins artifact definitions
to the initial commit and stores the SQLite inbox and outbox in the
installation's state directory. The registration's `workflow_id` determines
both the durable name and the marker. `run()` signals systemd readiness after
the database and JetStream consumer are ready. It uses the
`LUMIQO_EVENTS` stream with the `lumiqo.events.issue.*` filter.

### Explicit configuration

For a manually provisioned repository pair, or to resume an existing
deployment with a different definition pin, durable, or database path,
continue to construct `Gitea(...)` and `Workflow(...)` directly.
Supply the verified REST slugs and IDs, Worker companion identifier,
credential-free base URL, named `tea` login, and full definition commit SHA.
`Gitea` defaults both branches to `main`. Preserve the existing workflow
name, database and consumer when resuming a deployment.

Build a wheel with `uv build --wheel`. Prepare the task repository with the
`codex` label and the Persistent Local companion before starting. Commit
version 1 definitions under `.lumiqo/artifacts/` at the pinned revision.
The following definition accepts one Markdown artifact of type `review`.

```yaml
version: 1
name: review
artifacts:
  review:
    suffixes: [.md]
    min_count: 1
    max_count: 1
```

The SDK compares the pinned definition with the task branch before creating a
child. Keep definitions stable on that branch while tasks are running. Git
fetches use the configured Gitea host and verified repository IDs. Validation
reads blobs from the event SHA after checking its presence on the configured
published branch. It stages regular files in a temporary directory for the
collector and requires the exact configured collector paths. Use ordinary Git
blobs for outputs. Git LFS materialization is outside this version's API.

## Start from an external Issue

Post with an allowlisted Gitea account after the consumer is ready. Apply the
`codex` label and include the exact root marker and artifact directive on
separate lines. The installer returns both lines in `root_issue.body_by_type`.
For the report example, ask for `report.md` in the artifact directory.

```text
/ai artifact-type report
<!-- lumiqot-workflow-root:wf-0123456789abcdef0123456789abcdef -->
```

The SDK compares the event timestamp with database initialization time.
Gitea Issue creation timestamps may be rounded to seconds, so a root
created in the initialization second is eligible. Use the same database
and durable across restarts. A newly created durable subscribes to new
messages only. Recreating it requires reconciling pending work and the
event cursor.

## Hooks and child Issues

- `@workflow.on_artifact(type)` receives `(ctx, artifact)` once a tracked
  Issue's artifact is verified.
- `@workflow.on_all_artifacts(type)` receives `(ctx, artifacts)` once every
  member of the sealed child batch for that root and type is verified.
- `ctx.create_issues(type, tasks, inputs=...)` records a whole nonempty batch
  of `Task(key, title, body)` entries. Keys must be unique within the batch
  and stable across runs. Omit `inputs` to attach all the hook's verified
  artifacts, or supply a subset. Issue bodies include root, parent, companion
  identifier, SHA, and paths. For artifact hooks the parent is the input
  Issue. For reduce hooks the parent is the root because the hook has multiple
  inputs.
- `await workflow.run(stop=stop_event)` operates the consumer and SQLite
  queues. Set the optional asyncio event to request a graceful stop.

### Reading verified files

Call `artifact.read_bytes(path)` or `artifact.read_text(path, encoding="utf-8")`
inside a map or reduce hook. Pass a relative string from `artifact.paths`,
such as `"reports/summary.md"`. The SDK rejects unsafe paths and files outside
the verified list. Each read returns the whole file and is limited to 8 MiB
per file. Invalid paths and oversized files raise `ValueError`. Text decoding
is strict. Reading an allowed path on a metadata-only artifact or after the
hook returns raises `RuntimeError`. You can keep the returned bytes or text
after the hook and continue using the artifact metadata.

The SDK reuses up to 8 MiB of verified file data per artifact for the four
most recently cached artifacts in the running workflow. On a cache miss
or after a restart, it fetches the recorded commit SHA from the configured,
identity-checked repository on the first uncached read for that artifact in
the hook. A missing commit or failed fetch fails the read. The SDK does not
substitute branch contents. The SQLite database stores artifact metadata.
Hooks that only use metadata need no content fetch.

The first version supports one sealed child batch per root and output type.
Use distinct types for separate stages. Plan the full set in one hook call.
Root types are reserved for external admission. Reducer input is a tuple
ordered by Issue number. Multiple-type joins are outside the initial API.

Hooks are synchronous functions. Keep them short and use
`ctx.create_issues` to plan side effects. Hook completion and all of its
Issue plans commit in one transaction. A hook that raises or is interrupted
before commit may run again. Any external effects performed directly by a hook
must be idempotent. Task text and artifact references are stored in SQLite and
posted to Gitea, so keep credentials out of them.

## Logging

The SDK uses Python's standard logging hierarchy under `lumiqot_workflow`.
Configure levels, handlers and formatting in your daemon entry point before
calling `workflow.run()`. This example sends one JSON record per line to stderr
and works with systemd's journal. Use `logging.DEBUG` on the SDK logger to see
filtered deliveries, duplicates and confirmed ACKs.

```python
import json
import logging


class WorkflowFormatter(logging.Formatter):
    def format(self, record):
        fields = (
            "workflow_id", "repo", "root", "parent", "issue", "artifact_type",
            "event_id", "event_status", "task_key", "task_id", "hook_mode",
            "stream", "operation", "outcome", "reason", "error_type", "will_retry",
            "duration_ms", "total", "completed", "failed", "rejected",
            "pending_issues", "waiting_artifacts", "pending_events",
            "pending_hooks", "unconfirmed_issues",
        )
        return json.dumps({
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
            **{key: getattr(record, key) for key in fields if hasattr(record, key)},
        })


handler = logging.StreamHandler()
handler.setFormatter(WorkflowFormatter())
sdk_logger = logging.getLogger("lumiqot_workflow")
sdk_logger.addHandler(handler)
sdk_logger.setLevel(logging.INFO)
sdk_logger.propagate = False
```

At INFO, follow `root_accepted`, `artifact_verification`, `hook_started`,
`hook_finished`, `fanout_planned`, `fanout_issue_confirmed`, `event_processed`
and `workflow_recovered`. `reduce_progress` reports verified artifacts as
`completed` out of `total`, with counts for pending Issue creation, waiting
artifacts, failed Issues and rejected artifacts. WARNING and ERROR records
include retry or failure outcomes and an exception category. For example,
`post_unconfirmed` means the outbox is awaiting Issue reconciliation.
The `task_id` correlates dispatch attempts with their final result, including
older outbox entries whose `task_key` is unavailable. Event IDs outside the
SDK's identifier syntax are represented by a SHA-256 digest. SDK log records
carry only correlation and status fields. Exception messages and tracebacks
are excluded from these records.

The service can capture the daemon's stderr with these systemd settings.

```ini
[Service]
StandardOutput=journal
StandardError=journal
```

Replace `example-workflow.service` with the service's unit name.

```sh
journalctl --user -u example-workflow.service -f -o cat
journalctl --user -u example-workflow.service --since today -o cat |
  jq -R 'fromjson? | select(.message == "reduce_progress" or .level == "WARNING" or .level == "ERROR")'
```

For a system service, omit `--user`. The SDK's log level is in the JSON
`level` field in this example.

## Recovery

The consumer ACKs scoped events only after persisting them in the SQLite
inbox, keyed by event ID. Unrelated and malformed messages are discarded.
SQLite then drives verification, hook execution, and Issue creation
independently. Every planned member, including an Issue with no number yet,
blocks the reducer until verified. The SDK saves a Worker `failed` event and
marks the matching Issue as failed. A failed Issue or rejected artifact
blocks reduce. `reduce_progress` reports `blocked` while any member is failed
or rejected, `waiting` while the batch is still collecting, and `ready` once all
artifacts are verified. These states do not trigger Issue retries.

Before verification, the SDK orders observed events by `turn` and then
`attempt`. A delayed `started` cannot replace a terminal state from the same
attempt. Terminal events within an attempt are compared by recorded time.
A completion awaiting verification also prevents an older attempt from
qualifying for reduce.
A new attempt can resume waiting, and a recovered completion can satisfy the
batch after artifact verification. An already verified Issue is terminal for
the SDK.

The SDK records a stable marker and the authenticated actor before attempting
a POST. On restart it looks for that marker and actor in open and closed
Issues. If it cannot prove a POST's result, it leaves the task unresolved and
continues reconciling without resending. A crash immediately before POST also
leaves an ambiguous intent. Inspect `outbox.last_error` and reconcile the
Issue with the recorded actor and marker. Once the original process is
stopped and an operator has conclusively verified that no Issue was created,
they can clear the affected row's `actor` to allow a new attempt. Preserve
the marker and the rest of the plan. Review `events.outcome`,
`events.last_error`, `hooks.last_error` and `issues.state` for blocked work.

Keep the SQLite file and JetStream durable together. After stream retention
loss, consumer deletion, or restoration from a stale backup, reconcile the
outstanding work before resuming. A closed Issue alone cannot prove successful
Worker completion.

## Tests

Install the wheel and run `python -m unittest discover -s tests -v`. The
integration tests use temporary Git repositories and the real collector, and
start an isolated loopback `nats-server` with temporary storage. They skip if
the corresponding binaries are missing. Gitea calls are mocked. No running
Lumiqot service is needed.

The factory tests use synthetic Installer and Worker configuration files,
an isolated environment, and mocked CLI responses.
