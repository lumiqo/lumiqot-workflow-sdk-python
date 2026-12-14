import json
import os
import shlex
import subprocess
from dataclasses import dataclass, field
from pathlib import Path
from tempfile import TemporaryDirectory
from urllib.parse import urlsplit

import yaml

from .model import (
    ARTIFACT_KIND, MAX_ARTIFACT_READ_BYTES, MAX_ATTACHMENT_READ_BYTES, RESULTS_PATH, Artifact,
    Rejected, Retryable, SHA, SLUG, parse_records, relative_path,
)


LFS_POINTER = b"version https://git-lfs.github.com/spec/v1\n"


def command(args, *, payload=None, timeout=30, accept=(0,), env=None):
    try:
        result = subprocess.run(
            args, input=payload, capture_output=True, timeout=timeout,
            env={**(os.environ if env is None else env), "GIT_TERMINAL_PROMPT": "0"},
        )
    except (OSError, subprocess.SubprocessError):
        raise Retryable("external command unavailable") from None
    if result.returncode not in accept:
        raise Retryable("external command failed")
    return result


def json_output(result):
    try:
        return json.loads(result.stdout)
    except (ValueError, RecursionError):
        raise Retryable("invalid command response") from None


@dataclass(frozen=True)
class Gitea:
    """Configuration for a repository pair on the authenticated Gitea instance."""

    host: str
    login: str = field(repr=False)
    task_repo: str
    task_repo_id: int
    artifact_repo: str
    artifact_repo_id: int
    artifact_identity: str
    definition_sha: str
    task_branch: str = "main"
    artifact_branch: str = "main"
    gt: str = field(default="gt", kw_only=True, repr=False)
    gt_config_dir: str | None = field(default=None, kw_only=True, repr=False)
    git_credential_helper: str | None = field(default=None, kw_only=True, repr=False)
    tea: str | None = field(default=None, kw_only=True, repr=False)

    def __post_init__(self):
        host = urlsplit(self.host)
        if (host.scheme not in ("https", "http") or not host.hostname
                or host.username is not None or host.password is not None
                or host.query or host.fragment or self.host.endswith("/")):
            raise ValueError("expected a Gitea base URL without credentials or trailing slash")
        if (not SLUG.fullmatch(self.task_repo) or not SLUG.fullmatch(self.artifact_repo)
                or self.task_repo == self.artifact_repo
                or any(type(n) is not int or n < 1 for n in (
                    self.task_repo_id, self.artifact_repo_id))
                or self.task_repo_id == self.artifact_repo_id
                or not self.login or not self.artifact_identity
                or not SHA.fullmatch(self.definition_sha)):
            raise ValueError("invalid repository configuration")

    @property
    def worker_repository(self):
        owner, repo = self.task_repo.split("/")
        return f"{owner}.gitea/{repo}"

    @property
    def endpoint(self):
        return f"repos/{self.task_repo}"

    def api(self, endpoint, payload=None):
        data = None if payload is None else json.dumps(payload).encode()
        if self.tea is not None:
            args = [self.tea, "api", "--login", self.login]
            if payload is not None:
                args.extend(["--method", "POST", "--data", "@-"])
            return json_output(command([*args, f"{self.host}/api/v1/{endpoint}"], payload=data))

        args = [self.gt, "api", "--host", self.host, "--user", self.login, "--no-input", endpoint]
        if payload is not None:
            args.extend(["--method", "POST", "--input", "-"])
        if self.gt_config_dir is None:
            return json_output(command(args, payload=data))
        env = {key: value for key, value in os.environ.items() if not key.startswith("GITEA_")}
        env.update(GITEA_CLI_CONFIG_DIR=self.gt_config_dir, GITEA_CLI_NO_UPDATE_NOTIFIER="1")
        return json_output(command(args, payload=data, env=env))

    def _git_helper(self):
        if self.git_credential_helper is not None:
            return self.git_credential_helper
        if self.tea is not None:
            return "!" + shlex.join([self.tea, "login", "helper"])
        return "!" + shlex.join([self.gt, "auth", "git-credential", "--host", self.host, "--user", self.login])

    def pages(self, endpoint, query=""):
        for page in range(1, 10001):
            rows = self.api(f"{endpoint}?{query}limit=50&page={page}")
            if not isinstance(rows, list) or any(not isinstance(row, dict) for row in rows):
                raise Retryable("invalid Gitea list")
            if not rows:
                return
            yield from rows
        raise Retryable("Gitea pagination limit exceeded")

    def _repository(self, repo, repo_id):
        result = self.api(f"repos/{repo}")
        if (not isinstance(result, dict) or type(result.get("id")) is not int
                or result["id"] != repo_id
                or result.get("full_name") != repo):
            raise Retryable("Gitea repository identity changed")
        return result

    def identity(self, repo, repo_id):
        self._repository(repo, repo_id)
        return f"{self.host}/{repo}.git"

    def issue(self, number):
        self.identity(self.task_repo, self.task_repo_id)
        result = self.api(f"{self.endpoint}/issues/{number}")
        if not isinstance(result, dict) or result.get("number") != number:
            raise Retryable("invalid Gitea Issue response")
        return result

    def actor(self):
        result = self.api("user")
        actor = result.get("id") if isinstance(result, dict) else None
        if type(actor) is not int or actor < 1:
            raise Retryable("invalid Gitea user response")
        return actor

    def profile_label(self, profile):
        for label in self.pages(f"{self.endpoint}/labels"):
            if label.get("name") == profile and type(label.get("id")) is int and label["id"] > 0:
                return label["id"]
        raise Retryable(f"{profile} label unavailable")

    def codex_label(self):
        return self.profile_label("codex")

    def matching_issues(self, marker, actor):
        self.identity(self.task_repo, self.task_repo_id)
        matches = set()
        for issue in self.pages(f"{self.endpoint}/issues", "state=all&type=issues&"):
            if issue_author(issue) == actor and marker in issue_lines(issue):
                number = issue.get("number")
                if type(number) is not int or number < 1:
                    raise Retryable("invalid matching Issue number")
                matches.add(number)
        if len(matches) > 1:
            raise Retryable("multiple Issues match an SDK task")
        return next(iter(matches), None)

    def create(self, task, body, label):
        result = self.api(f"{self.endpoint}/issues", {
            "title": task, "body": body, "labels": [label],
        })
        number = result.get("number") if isinstance(result, dict) else None
        if type(number) is not int or number < 1:
            raise Retryable("Issue POST needs reconciliation")
        return number

    def comment(self, number, body):
        """Post an Issue comment. A lost response may repeat it, so use idempotent commands only."""
        result = self.api(f"{self.endpoint}/issues/{number}/comments", {"body": body})
        if not isinstance(result, dict) or type(result.get("id")) is not int:
            raise Retryable("invalid Gitea comment response")

    def check_definition(self):
        with TemporaryDirectory() as tmp:
            self._check_definition(Path(tmp), check_head=True)

    def _check_definition(self, root, *, check_head=False):
        url = self.identity(self.task_repo, self.task_repo_id)
        git = fetch_git(root / "definition.git", url, self.task_branch, self.definition_sha, self._git_helper())
        path = f".lumiqo/artifacts/{ARTIFACT_KIND}.yaml"
        data = regular_blob(git, self.definition_sha, path)
        if check_head and regular_blob(git, "FETCH_HEAD", path) != data:
            raise Rejected("task branch definition differs from pinned revision")
        validate_definition(data)

    def read_file(self, artifact, name):
        """Read one attachment of an Issue's results at the artifact's exact commit SHA."""
        if (artifact.repository != self.artifact_identity or artifact.branch != self.artifact_branch
                or not SHA.fullmatch(artifact.sha)):
            raise Rejected("invalid artifact commit")
        try:
            path = relative_path(name)
        except ValueError:
            raise Rejected("invalid attachment path") from None
        if len(path.parts) < 2 or path.parts[0] != "files":
            raise Rejected("invalid attachment path")
        url = self.identity(self.artifact_repo, self.artifact_repo_id)
        with TemporaryDirectory() as tmp:
            git = fetch_git(Path(tmp) / "artifact.git", url, self.artifact_branch,
                            artifact.sha, self._git_helper())
            object_id = regular_blob_id(git, artifact.sha, f"results/{artifact.issue}/{name}")
            if blob_size(git, object_id) > MAX_ATTACHMENT_READ_BYTES:
                raise Rejected("attachment is too large to read")
            content = git_blob(git, object_id)
        if content.startswith(LFS_POINTER):
            raise Rejected("Git LFS pointer requires materialization")
        return content

    def verify(self, number, commit):
        sha = commit.get("sha", "")
        if (commit.get("repository") != self.artifact_identity
                or commit.get("branch") != self.artifact_branch or not SHA.fullmatch(sha)):
            raise Rejected("invalid artifact commit")
        url = self.identity(self.artifact_repo, self.artifact_repo_id)
        artifact = Artifact(number, self.worker_repository, self.artifact_identity,
                            self.artifact_branch, sha)
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            git = fetch_git(root / "artifact.git", url, self.artifact_branch, sha, self._git_helper())
            prefix = f"results/{number}/"
            entries = {}
            for mode, object_id, name in tree_entries(git, sha, prefix):
                if mode not in (b"100644 blob", b"100755 blob") or not name.startswith(prefix):
                    raise Rejected("artifact tree contains a non-regular entry")
                try:
                    relative = str(relative_path(name.removeprefix(prefix)))
                except ValueError:
                    raise Rejected("invalid artifact path") from None
                entries[relative] = object_id
            if RESULTS_PATH not in entries:
                raise Rejected("missing results.jsonl")
            object_id = entries[RESULTS_PATH]
            if blob_size(git, object_id) > MAX_ARTIFACT_READ_BYTES:
                raise Rejected("results.jsonl exceeds 8 MiB")
            content = git_blob(git, object_id)
            results = parse_records(content, artifact, entries)
            for name in {name for record in results for name in record.files}:
                object_id = entries[name]
                if blob_size(git, object_id) <= 1024 and git_blob(git, object_id).startswith(LFS_POINTER):
                    raise Rejected("Git LFS pointer requires materialization")

            self._check_definition(root)
        return results


class _DefinitionLoader(yaml.SafeLoader):
    def construct_mapping(self, node, deep=False):
        if isinstance(node, yaml.MappingNode) and any(
            key.tag != "tag:yaml.org,2002:str" for key, _ in node.value
        ):
            raise yaml.YAMLError("definition keys must be strings")
        mapping = super().construct_mapping(node, deep=deep)
        if len(mapping) != len(node.value):
            raise yaml.YAMLError("duplicate definition keys")
        return mapping


def validate_definition(data):
    # The installer provisions one common definition for every SDK task.
    # Reject custom constraints instead of silently ignoring them.
    expected = {
        "version": 1,
        "name": ARTIFACT_KIND,
        "artifacts": {
            ARTIFACT_KIND: {
                "suffixes": [RESULTS_PATH], "min_count": 1, "max_count": 1, "schema": {},
            },
        },
    }
    try:
        definition = yaml.load(data, Loader=_DefinitionLoader)
    except (yaml.YAMLError, ValueError, RecursionError):
        raise Rejected("invalid workflow artifact definition") from None
    if isinstance(definition, dict):
        description = definition.pop("description", "")
        if (isinstance(description, str) and definition == expected
                and type(definition["version"]) is int):
            artifact_type = definition["artifacts"][ARTIFACT_KIND]
            if type(artifact_type["min_count"]) is int and type(artifact_type["max_count"]) is int:
                return
    raise Rejected("unsupported workflow artifact definition")


def issue_lines(issue):
    body = issue.get("body")
    return body.splitlines() if isinstance(body, str) else []


def issue_author(issue):
    user = issue.get("user")
    actor = user.get("id") if isinstance(user, dict) else None
    return actor if type(actor) is int else None


def has_label(issue, name):
    labels = issue.get("labels")
    return isinstance(labels, list) and any(
        isinstance(label, dict) and label.get("name") == name for label in labels
    )


def init_git(directory, helper):
    directory.mkdir()
    git = ["git", "-C", str(directory), "-c", "credential.helper=",
           "-c", "credential.helper=" + helper]
    command([*git, "init", "--bare", "--quiet"])
    return git


def fetch_ref(git, url, ref):
    # Never follow a server redirect to another repository.
    command([*git, "-c", "http.followRedirects=false", "fetch", "--no-tags",
             url, ref], timeout=60)


def fetch_git(directory, url, branch, sha, helper):
    git = init_git(directory, helper)
    ref = f"refs/heads/{branch}"
    command([*git, "check-ref-format", ref])
    fetch_ref(git, url, ref)
    obj = command([*git, "cat-file", "-t", sha])
    if obj.stdout.strip() != b"commit":
        raise Rejected("expected a commit SHA")
    ancestor = command([*git, "merge-base", "--is-ancestor", sha, "FETCH_HEAD"], accept=(0, 1))
    if ancestor.returncode:
        raise Rejected("commit is outside the configured published branch")
    return git


def tree_entries(git, sha, path):
    listing = command([*git, "--literal-pathspecs", "ls-tree", "-rz", sha, "--", path]).stdout
    for entry in listing.split(b"\0")[:-1]:
        header, filename = entry.split(b"\t", 1)
        mode, object_id = header.rsplit(b" ", 1)
        try:
            yield mode, object_id.decode("ascii"), filename.decode("utf-8")
        except UnicodeError:
            raise Rejected("non-UTF-8 Git path") from None


def blob_size(git, object_id):
    return int(command([*git, "cat-file", "-s", object_id]).stdout)


def git_blob(git, object_id):
    return command([*git, "cat-file", "blob", object_id]).stdout


def regular_blob_id(git, sha, path):
    rows = list(tree_entries(git, sha, path))
    if len(rows) != 1 or rows[0][0] not in (b"100644 blob", b"100755 blob") or rows[0][2] != path:
        raise Rejected("missing regular Git blob")
    return rows[0][1]


def regular_blob(git, sha, path):
    return git_blob(git, regular_blob_id(git, sha, path))
