"""Read the configuration supplied by a Lumiqot Workflow installation."""

import json
import os
import re
from pathlib import Path

import yaml

from .model import KEY, SHA, SLUG, Retryable
from .services import Gitea, command
from .transport import nats_settings
from .workflow import Workflow


def _unique_mapping(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate configuration key")
        result[key] = value
    return result


class _InstallationLoader(yaml.SafeLoader):
    def construct_mapping(self, node, deep=False):
        return _unique_mapping(self.construct_pairs(node, deep=deep))


def _json(data):
    return json.loads(data, object_pairs_hook=_unique_mapping)


def _record(path, parse, source):
    try:
        result = parse(path.read_bytes())
    except (OSError, ValueError, TypeError, RecursionError, yaml.YAMLError):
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


def _managed_status(worker_config):
    # run-worker uses the bundled Worker and the same config default as Installer.
    try:
        result = command(["lumiqot", "run-worker", "-config", str(worker_config),
                          "-mode", "gitea-status"])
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


def installed_workflow(repo_alias: str, name: str, *, root_types, root_authors,
                       artifact_paths, worker_config: str | Path | None = None,
                       stream: str = "LUMIQO_EVENTS") -> Workflow:
    """Build a Workflow from an Installer record and the managed Worker configuration."""
    if not _matches(KEY, name) or "." in name:
        raise ValueError("invalid Workflow name")
    config_file = _absolute_path(os.environ.get("LUMIQOT_WORKFLOW_CONFIG"), "LUMIQOT_WORKFLOW_CONFIG")
    state_dir = _absolute_path(os.environ.get("LUMIQOT_WORKFLOW_STATE_DIR"), "LUMIQOT_WORKFLOW_STATE_DIR")
    installation = _record(config_file, lambda data: yaml.load(data, Loader=_InstallationLoader),
                           "Workflow installation record")
    install_id = installation.get("id")
    if (type(installation.get("version")) is not int or installation["version"] != 1
            or not _matches(re.compile(r"[a-z0-9]{2,32}"), install_id)):
        raise ValueError("invalid Workflow installation version or ID")
    if state_dir != _absolute_path(installation.get("state_directory"), "installation state_directory"):
        raise ValueError("LUMIQOT_WORKFLOW_STATE_DIR differs from the installation record")
    durable = f"{install_id}-{name}"
    if not _matches(KEY, durable):
        raise ValueError("installation ID and Workflow name exceed the durable name limit")

    repos = installation.get("repositories")
    task = repos.get(repo_alias) if isinstance(repos, dict) and isinstance(repo_alias, str) else None
    if not isinstance(task, dict):
        raise ValueError("repository alias is missing from the Workflow installation")
    slug, task_id, sha = task.get("name"), task.get("repository_id"), task.get("initial_commit")
    if (task.get("provider") != "gitea" or task.get("published") is not True
            or not _matches(SLUG, slug) or slug.split("/")[0].lower().endswith(".local")
            or not _repository_id(task_id) or not _matches(SHA, sha)):
        raise ValueError("repository alias requires a published managed Gitea task repository with an initial_commit")

    nats_settings()
    if worker_config is None:
        worker_config = Path.home() / ".config/lumiqot/worker.json"
    worker_config = _absolute_path(worker_config, "Worker config")
    settings = _record(worker_config, _json, "Worker config")
    gitea_settings = settings.get("gitea")
    if gitea_settings is not None and (
        not isinstance(gitea_settings, dict)
        or gitea_settings.get("persistent_local") is False
    ):
        raise ValueError("Worker Persistent Local must be enabled")

    status = _managed_status(worker_config)
    host, instance = status["url"], status["instance_id"]
    if task.get("host") != host or task.get("instance_id") != instance:
        raise ValueError("installed task repository differs from the managed Gitea instance")
    data_dir = _absolute_path(status.get("data_dir"), "Worker status data_dir")
    tea = _absolute_path(status.get("tea"), "Worker status tea")
    registry = _record(data_dir / "persistent-local.json", _json, "Persistent Local registry")
    owner, repo = slug.split("/")
    artifact_slug, entry = _persistent_local(registry, instance, task_id, f"{owner}.gitea/{repo}")

    gitea = Gitea(host=host, login=f"lumiqo-worker-{instance[:12]}", tea=str(tea),
                  task_repo=slug, task_repo_id=task_id, artifact_repo=artifact_slug,
                  artifact_repo_id=entry["id"], artifact_identity=entry["name"], definition_sha=sha)
    workflow = Workflow(durable, database=state_dir / f"{name}.sqlite3", gitea=gitea,
                        root_types=root_types, root_authors=root_authors,
                        artifact_paths=artifact_paths, stream=stream)
    try:
        gitea.identity(slug, task_id)
        companion = gitea._repository(artifact_slug, entry["id"])
    except Retryable:
        raise ValueError("cannot verify managed Gitea repository IDs using the Worker tea login") from None
    if companion.get("description") != entry["marker"]:
        raise ValueError("Gitea companion does not match the Persistent Local marker")
    return workflow
