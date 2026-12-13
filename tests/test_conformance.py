"""Shared conformance cases: Gitea.verify on a published commit.

workflow-results-check runs the same cases on the unpublished directory.
"""
import base64
import json
import os
import subprocess
import tempfile
import unittest
from dataclasses import replace
from pathlib import Path
from unittest.mock import patch

from lumiqot_workflow.model import Rejected
from lumiqot_workflow.services import Gitea

CASES = json.loads((Path(__file__).parents[1] / "conformance" / "cases.json").read_text())
NUMBER = 42
GIT_LFS = subprocess.run(["git", "config", "filter.lfs.clean"], capture_output=True).returncode == 0


def content(spec):
    if isinstance(spec, str):
        return spec.encode()
    if "base64" in spec:
        return base64.b64decode(spec["base64"])
    return (spec["prefix"] + spec["repeat"] * spec["count"] + spec["suffix"]).encode()


def git(root, *args):
    return subprocess.run(
        ["git", "-C", str(root), "-c", "user.name=Test", "-c", "user.email=test@example.invalid",
         "-c", "commit.gpgsign=false", "-c", "core.hooksPath=/dev/null", *args],
        check=True, capture_output=True,
    ).stdout.decode().strip()


def commit(root, files):
    root.mkdir()
    git(root, "init", "--quiet", "--initial-branch=main")
    for name, data in files.items():
        path = root / os.fsdecode(name)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(data)
    git(root, "add", "--all")
    git(root, "commit", "--quiet", "--allow-empty", "-m", "test")
    return git(root, "rev-parse", "HEAD")


def write_case(directory, case):
    """Materialize one case's artifact directory (shared layout with the Go tests)."""
    directory.mkdir(parents=True)
    for name, spec in case["files"].items():
        path = directory / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(content(spec))
    for name in case.get("executable", []):
        (directory / name).chmod(0o755)
    for name, target in case.get("symlinks", {}).items():
        (directory / name).parent.mkdir(parents=True, exist_ok=True)
        (directory / name).symlink_to(target)
    for raw in case.get("raw_names", []):
        path = os.path.join(os.fsencode(directory), base64.b64decode(raw["name"]))
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with open(path, "wb") as file:
            file.write(content(raw["content"]))
    for name in case.get("nested_repositories", []):
        nested = directory / name
        nested.mkdir(parents=True)
        git(nested, "init", "--quiet", "--initial-branch=main")
        git(nested, "commit", "--quiet", "--allow-empty", "-m", "nested")


class ConformanceTests(unittest.TestCase):
    def test_shared_cases(self):
        for case in CASES["cases"]:
            if case.get("requires_git_lfs") and not GIT_LFS:
                continue
            with self.subTest(case=case["name"]), tempfile.TemporaryDirectory() as tmp:
                task, artifacts = Path(tmp) / "task", Path(tmp) / "artifacts"
                definition = commit(task, {".lumiqo/artifacts/workflow-results.yaml":
                                           case.get("definition", CASES["default_definition"]).encode()})
                artifacts.mkdir()
                git(artifacts, "init", "--quiet", "--initial-branch=main")
                write_case(artifacts / "results" / str(NUMBER), case)
                git(artifacts, "add", "--all")
                git(artifacts, "commit", "--quiet", "--allow-empty", "-m", "results")
                sha = git(artifacts, "rev-parse", "HEAD")

                gitea = replace(Gitea(
                    "https://example.invalid", "test", "demo/tasks", 1, "demo/artifacts", 2,
                    "demo.local.gitea/gitea.tasks.local", "a" * 40,
                ), definition_sha=definition)
                repositories = {gitea.task_repo: task, gitea.artifact_repo: artifacts}
                commit_ref = {"repository": gitea.artifact_identity, "branch": "main", "sha": sha}
                with patch.object(Gitea, "identity", side_effect=lambda repo, _id: str(repositories[repo])):
                    if case["error"] is None:
                        self.assertEqual(len(gitea.verify(NUMBER, commit_ref)), case["records"])
                    else:
                        with self.assertRaises(Rejected) as raised:
                            gitea.verify(NUMBER, commit_ref)
                        self.assertEqual(str(raised.exception), case["error"])


if __name__ == "__main__":
    unittest.main()
