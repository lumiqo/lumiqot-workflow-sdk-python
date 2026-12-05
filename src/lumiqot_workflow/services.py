import json
import os
import subprocess
from dataclasses import dataclass, field
from pathlib import Path
from tempfile import TemporaryDirectory
from urllib.parse import urlsplit

from .model import MAX_ARTIFACT_READ_BYTES, Artifact, Rejected, Retryable, SHA, SLUG, relative_path


LFS_POINTER = b"version https://git-lfs.github.com/spec/v1\n"


def command(args, *, payload=None, timeout=30, accept=(0,)):
    try:
        result = subprocess.run(
            args, input=payload, capture_output=True, timeout=timeout,
            env={**os.environ, "GIT_TERMINAL_PROMPT": "0"},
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
    tea: str = field(default="tea", kw_only=True, repr=False)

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
        args = [self.tea, "api", "--login", self.login]
        if payload is not None:
            args.extend(["--method", "POST", "--data", "@-"])
        data = None if payload is None else json.dumps(payload).encode()
        return json_output(command([*args, f"{self.host}/api/v1/{endpoint}"], payload=data))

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

    def codex_label(self):
        for label in self.pages(f"{self.endpoint}/labels"):
            if label.get("name") == "codex" and type(label.get("id")) is int and label["id"] > 0:
                return label["id"]
        raise Retryable("codex label unavailable")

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

    def check_definition(self, kind):
        with TemporaryDirectory() as tmp:
            self._definition(Path(tmp), kind, check_head=True)

    def _definition(self, root, kind, *, check_head=False):
        url = self.identity(self.task_repo, self.task_repo_id)
        git = fetch_git(root / "definition.git", url, self.task_branch, self.definition_sha)
        path = f".lumiqo/artifacts/{kind}.yaml"
        data = regular_blob(git, self.definition_sha, path)
        if check_head and regular_blob(git, "FETCH_HEAD", path) != data:
            raise Rejected("task branch definition differs from pinned revision")
        definition = root / "definition.yaml"
        definition.write_bytes(data)
        return definition

    def verify(self, number, kind, commit, expected_paths):
        sha = commit.get("sha", "")
        if (commit.get("repository") != self.artifact_identity
                or commit.get("branch") != self.artifact_branch or not SHA.fullmatch(sha)):
            raise Rejected("invalid artifact commit")
        url = self.identity(self.artifact_repo, self.artifact_repo_id)
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            git = fetch_git(root / "artifact.git", url, self.artifact_branch, sha)
            definition = self._definition(root, kind)
            output = root / "output"
            output.mkdir()
            prefix = f"results/{number}/"
            cached = {}
            remaining = MAX_ARTIFACT_READ_BYTES
            for mode, object_id, name in tree_entries(git, sha, prefix):
                if mode not in (b"100644 blob", b"100755 blob") or not name.startswith(prefix):
                    raise Rejected("artifact tree contains a non-regular entry")
                try:
                    path = output / relative_path(name.removeprefix(prefix))
                except ValueError:
                    raise Rejected("invalid artifact path") from None
                path.parent.mkdir(parents=True, exist_ok=True)
                content = git_blob(git, object_id)
                if content.startswith(LFS_POINTER):
                    raise Rejected("Git LFS pointer requires materialization")
                path.write_bytes(content)
                relative = name.removeprefix(prefix)
                if relative in expected_paths and len(content) <= remaining:
                    cached[relative] = content
                    remaining -= len(content)
            result = command(
                ["artifact-collector", "scan", str(output), "--definition", str(definition), "--json"],
                accept=(0, 1),
            )
            if result.returncode != 0:
                raise Rejected("collector rejected artifact")
            report = json_output(result)
            if (not isinstance(report, dict) or report.get("valid") is not True
                    or report.get("name") != kind or not isinstance(report.get("files"), list)):
                raise Rejected("collector did not confirm artifact")
            files = report["files"]
            if any(not isinstance(file, dict) or file.get("valid") is not True
                   or not isinstance(file.get("path"), str) for file in files):
                raise Rejected("collector file validation failed")
            paths = tuple(sorted(file["path"] for file in files))
            if paths != expected_paths or any(not (output / path).is_file() for path in paths):
                raise Rejected("collector paths differ from expected paths")
        artifact = Artifact(number, kind, self.artifact_identity, self.artifact_branch, sha, paths)
        object.__setattr__(artifact, "_verified_files", cached)
        return artifact

    def _artifact_reader(self, artifact, cached, resources):
        git = None

        def read(path):
            nonlocal git
            if path in cached:
                return cached[path]
            if git is None:
                if (artifact.repository != self.artifact_identity
                        or artifact.branch != self.artifact_branch or not SHA.fullmatch(artifact.sha)
                        or type(artifact.issue) is not int or artifact.issue < 1):
                    raise Rejected("invalid recorded artifact commit")
                url = self.identity(self.artifact_repo, self.artifact_repo_id)
                root = Path(resources.enter_context(TemporaryDirectory()))
                git = fetch_commit(root / "artifact.git", url, artifact.sha)
            filename = f"results/{artifact.issue}/{path}"
            object_id = regular_blob_id(git, artifact.sha, filename)
            size = int(command([*git, "cat-file", "-s", object_id]).stdout)
            if size > MAX_ARTIFACT_READ_BYTES:
                raise ValueError("artifact file exceeds the 8 MiB read limit")
            content = git_blob(git, object_id)
            if content.startswith(LFS_POINTER):
                raise Rejected("Git LFS pointer requires materialization")
            return content

        return read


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


def init_git(directory):
    directory.mkdir()
    git = ["git", "-C", str(directory)]
    command([*git, "init", "--bare", "--quiet"])
    return git


def fetch_ref(git, url, ref):
    # Never follow a server redirect to another repository.
    command([*git, "-c", "http.followRedirects=false", "fetch", "--no-tags",
             url, ref], timeout=60)


def fetch_commit(directory, url, sha):
    git = init_git(directory)
    fetch_ref(git, url, sha)
    actual = command([*git, "rev-parse", "--verify", "FETCH_HEAD^{commit}"]).stdout.strip()
    if actual != sha.encode("ascii"):
        raise Rejected("fetched commit differs from verified SHA")
    return git


def fetch_git(directory, url, branch, sha):
    git = init_git(directory)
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


def git_blob(git, object_id):
    return command([*git, "cat-file", "blob", object_id]).stdout


def regular_blob_id(git, sha, path):
    rows = list(tree_entries(git, sha, path))
    if len(rows) != 1 or rows[0][0] not in (b"100644 blob", b"100755 blob") or rows[0][2] != path:
        raise Rejected("missing regular Git blob")
    return rows[0][1]


def regular_blob(git, sha, path):
    return git_blob(git, regular_blob_id(git, sha, path))
