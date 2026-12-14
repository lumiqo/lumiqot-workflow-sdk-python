"""Read the configuration supplied by a Lumiqot Workflow installation."""

import asyncio
import functools
import json
import logging
import os
import re
import signal
import sys
from pathlib import Path

from ._logging import error_type
from .model import SHA, SLUG, Rejected, Retryable
from .program import WorkerCli
from .services import Gitea, command
from .transport import nats_settings
from .workflow import Runtime, run_id


def _unique_mapping(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate configuration key")
        result[key] = value
    return result


def _json(data):
    return json.loads(data, object_pairs_hook=_unique_mapping)


def _record(path, source):
    try:
        result = _json(path.read_bytes())
    except (OSError, ValueError, TypeError, RecursionError):
        raise ValueError(f"cannot read {source}") from None
    if not isinstance(result, dict):
        raise ValueError(f"invalid {source}")
    return result


def _absolute_path(value, source):
    if not isinstance(value, (str, Path)) or "\x00" in str(value) or not Path(value).is_absolute():
        raise ValueError(f"{source} must be an absolute path")
    return Path(value)


def _matches(pattern, value):
    return isinstance(value, str) and pattern.fullmatch(value) is not None


def _repository_id(value):
    return type(value) is int and value > 0


def _managed_status(worker_config, worker):
    try:
        result = command([str(worker), "-config", str(worker_config), "-mode", "gitea-status"])
        status = _json(result.stdout)
    except (Retryable, ValueError, RecursionError):
        raise ValueError("Worker gitea-status failed") from None
    if not isinstance(status, dict) or status.get("phase") != "ready":
        raise ValueError("managed Gitea is not ready")
    host, instance = status.get("url"), status.get("instance_id")
    address = re.fullmatch(r"http://127\.0\.0\.1:([0-9]{1,5})", host) if isinstance(host, str) else None
    if (not address or not 1 <= int(address[1]) <= 65535
            or not _matches(re.compile(r"[0-9a-f]{32}"), instance)):
        raise ValueError("invalid managed Gitea connection in Worker status")
    return status


def _persistent_local(registry, instance, task_id, task_identity):
    entries = registry.get("repositories")
    if not isinstance(entries, dict) or any(not isinstance(row, dict) for row in entries.values()):
        raise ValueError("invalid Persistent Local registry")
    entry = entries.get(f"gitea:{instance}:{task_id}")
    if entry is None:
        raise ValueError("Persistent Local mapping is missing for the task repository")

    identity = entry.get("name")
    owner, _, repo = identity.partition("/") if isinstance(identity, str) else ("", "", "")
    slug = f"{owner.removesuffix('.gitea')}/{repo}"
    if (entry.get("instance") != instance or entry.get("source") != task_identity
            or not owner.endswith(".local.gitea") or not _matches(SLUG, slug)
            or not _repository_id(entry.get("id"))
            or not isinstance(entry.get("marker"), str) or not entry["marker"]):
        raise ValueError("invalid Persistent Local mapping for the task repository")

    for row in entries.values():
        if row is not entry and (
            str(row.get("name")).casefold() == identity.casefold()
            or (row.get("instance") == instance and (
                row.get("id") == entry["id"]
                or str(row.get("source")).casefold() == task_identity.casefold()
            ))
        ):
            raise ValueError("ambiguous Persistent Local mapping for the task repository")
    return slug, entry


def _installed_runtime() -> Runtime:
    config_file = _absolute_path(os.environ.get("LUMIQOT_WORKFLOW_CONFIG"), "LUMIQOT_WORKFLOW_CONFIG")
    state_dir = _absolute_path(os.environ.get("LUMIQOT_WORKFLOW_STATE_DIR"), "LUMIQOT_WORKFLOW_STATE_DIR")
    config = _record(config_file, "Workflow registration")
    name, task = config.get("workflow_id"), config.get("repository")
    if (type(config.get("version")) is not int or config["version"] != 2
            or config.get("status") not in ("installing", "installed")
            or not _matches(re.compile(r"wf-[a-f0-9]{32}"), name)
            or state_dir != _absolute_path(config.get("state_directory"), "registration state_directory")
            or not isinstance(task, dict) or task.get("published") is not True
            or task.get("slug") != f"workflow/{config.get('name')}"
            or not _repository_id(config.get("root_author"))):
        raise ValueError("invalid Workflow registration")
    worker = _absolute_path(config.get("worker_path"), "Workflow Worker executable")
    worker_config = _absolute_path(config.get("worker_config"), "Worker config")
    slug, task_id, sha = task.get("slug"), task.get("repository_id"), task.get("initial_commit")
    if (not _matches(SLUG, slug) or slug.split("/")[0].lower().endswith(".local")
            or not _repository_id(task_id) or not _matches(SHA, sha)):
        raise ValueError("invalid managed Gitea task repository identity")
    nats_settings()
    settings = _record(worker_config, "Worker config")
    gitea_settings = settings.get("gitea")
    if gitea_settings is not None and (
        not isinstance(gitea_settings, dict)
        or gitea_settings.get("persistent_local") is False
    ):
        raise ValueError("Worker Persistent Local must be enabled")

    status = _managed_status(worker_config, worker)
    host, instance = status["url"], status["instance_id"]
    if task.get("host") != host or task.get("instance_id") != instance:
        raise ValueError("installed task repository differs from the managed Gitea instance")
    data_dir = _absolute_path(status.get("data_dir"), "Worker status data_dir")
    if "gt" in status:
        helper = status.get("git_credential_helper")
        if not isinstance(helper, str) or not helper.startswith("!") or "\n" in helper or "\r" in helper:
            raise ValueError("invalid Worker status Git credential helper")
        cli = {
            "gt": str(_absolute_path(status["gt"], "Worker status gt")),
            "gt_config_dir": str(_absolute_path(status.get("gt_config_dir"), "Worker status gt_config_dir")),
            "git_credential_helper": helper,
            "login": "lumiqo",
        }
    else:  # Worker releases before gt.
        cli = {
            "tea": str(_absolute_path(status.get("tea"), "Worker status tea")),
            "login": f"lumiqo-worker-{instance[:12]}",
        }
    registry = _record(data_dir / "persistent-local.json", "Persistent Local registry")
    owner, repo = slug.split("/")
    artifact_slug, entry = _persistent_local(registry, instance, task_id, f"{owner}.gitea/{repo}")

    gitea = Gitea(host=host,
                  task_repo=slug, task_repo_id=task_id, artifact_repo=artifact_slug,
                  artifact_repo_id=entry["id"], artifact_identity=entry["name"], definition_sha=sha, **cli)
    workflow = Runtime(name, state_dir / "workflow-v2.sqlite3", gitea, config["root_author"])
    workflow._notify_systemd = True
    workflow.program_cli = WorkerCli(worker, worker_config)
    try:
        gitea.identity(slug, task_id)
        if gitea.actor() != config["root_author"]:
            raise ValueError("managed Gitea account differs from the registered root author")
        companion = gitea._repository(artifact_slug, entry["id"])
    except Retryable:
        raise ValueError("cannot verify managed Gitea repository IDs using Managed Gitea authentication") from None
    if companion.get("description") != entry["marker"]:
        raise ValueError("Gitea companion does not match the Persistent Local marker")
    try:
        gitea.check_definition()
    except (Retryable, Rejected):
        raise ValueError("cannot verify pinned workflow artifact definition") from None
    return workflow


def _label_run(record):
    root = getattr(record, "root", None)
    if type(root) is int:
        record.run = run_id(root)
    return True


def workflow(callback):
    """Turn an async workflow function into the installed service entry point."""
    if not asyncio.iscoroutinefunction(callback):
        raise TypeError("@workflow requires an async function")

    @functools.wraps(callback)
    def launch():
        if sys.argv[1:2] in (["submit"], ["runs"], ["status"], ["trace"], ["cancel"]):  # control commands
            from .control import main
            raise SystemExit(main(sys.argv[1:]))
        handler = logging.StreamHandler()
        handler.setFormatter(logging.Formatter(
            "%(asctime)s %(levelname)s %(name)s %(message)s "
            "root=%(root)s run=%(run)s issue=%(issue)s dispatch=%(task_id)s error=%(error_type)s",
            defaults={"root": "-", "run": "-", "issue": "-", "task_id": "-", "error_type": "-"},
        ))
        handler.addFilter(_label_run)
        logging.basicConfig(level=logging.INFO, handlers=[handler])

        async def serve():
            stop = asyncio.Event()
            loop = asyncio.get_running_loop()
            for sig in (signal.SIGTERM, signal.SIGINT):
                loop.add_signal_handler(sig, stop.set)
            runtime = await asyncio.to_thread(_installed_runtime)
            await runtime.run(callback, stop)

        try:
            asyncio.run(serve())
        except Exception as exc:
            logging.getLogger(__name__).error("workflow startup or service failed (%s)", error_type(exc))
            raise SystemExit(1) from None

    return launch
