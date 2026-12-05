# lumiqot-workflow-sdk-python

A Python SDK for artifact-driven Lumiqot workflows. A workflow watches one
managed Gitea task repository and its Persistent Local companion. It consumes
Worker issue lifecycle events from JetStream and verifies published artifacts
before calling Python hooks.

## Setup

Use Python 3.11+ on Linux, Git with an existing Gitea credential helper, an
authenticated named `tea` login, the standard `artifact-collector` CLI, and NATS Server 2.10+ with JetStream.
The wheel requires `nats-py>=2.14.0,<3` for the JetStream consumer creation timestamp.
The task repository must already be enabled for the Worker, have Persistent
Local enabled, and have the `codex` label. The account used by `tea` must be
authorized to create Issues in that repository. Use a dedicated JetStream
durable name and persistent SQLite file for each workflow instance. Run one
process per database and durable. The SDK binds the durable to the database
using JetStream consumer metadata.

Build a wheel with `uv build --wheel` and install the resulting wheel in the
workflow environment. [The sample](examples/workflow.py) reads these settings
from the service environment.

| Variable | Value |
| --- | --- |
| `NATS_URL`, `NATS_TOKEN` | JetStream server URL without credentials and its token |
| `GITEA_URL`, `GITEA_LOGIN` | Gitea base URL without credentials or a trailing slash, and the named `tea` login for that instance |
| `TASK_REPO`, `TASK_REPO_ID` | Task repository REST slug and numeric Gitea repository ID |
| `ARTIFACT_REPO`, `ARTIFACT_REPO_ID` | Persistent Local companion REST slug and numeric Gitea repository ID |
| `ARTIFACT_IDENTITY` | Worker repository identifier for that companion, as used in `artifact_commit.repository` |
| `DEFINITION_SHA` | Full commit SHA in the ordinary task repository that pins the artifact definitions |
| `WORKFLOW_DB` | SQLite file in a private, persistent directory |
| `ROOT_AUTHOR_ID` | Gitea numeric user ID allowed to open sample root Issues |

Use the managed installation and Persistent Local mapping to configure the
repository pair. Both REST slugs belong to the configured Gitea instance.
`Gitea` defaults both branches to `main`. `Workflow` defaults to the
`LUMIQO_EVENTS` stream with the `lumiqo.events.issue.*` filter.

Commit version 1 definitions under `.lumiqo/artifacts/` in the task repository
at the pinned revision. For the sample, create `plan.yaml`, `review.yaml`, and
`summary.yaml` with the corresponding name, suffix, and count checks. A minimal `review.yaml` follows.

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

After the sample logs that the consumer is ready, an allowlisted author can open a tagged Issue
with the `codex` label in the configured task repository. For the sample,
include the following standalone lines and ask for `plan.md` in the artifact
directory.

```text
/ai artifact-type plan
<!-- lumiqot-workflow-root:review-demo -->
```

Admission requires both the Issue creation time and the event timestamp to be
after database initialization. Create the Issue after the consumer is ready
and the next UTC second has started, since Gitea may report creation timestamps
at second precision. Use the same database and durable across restarts. A new
durable subscribes to new messages only. Renaming or recreating a durable
requires explicit reconciliation of pending work and the event cursor.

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

## Recovery

The consumer ACKs scoped events only after persisting them in the SQLite
inbox, keyed by event ID. Unrelated and malformed messages are discarded.
SQLite then drives verification, hook execution, and Issue creation
independently. Every planned member, including an Issue with no number yet,
blocks the reducer until verified. A failed Worker event or rejected artifact
never qualifies for reduce. A later successful event can recover a failed
task. An already verified Issue is terminal for the SDK.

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
