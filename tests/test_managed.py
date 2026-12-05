import json
import os
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import yaml

from lumiqot_workflow import installed_workflow


class InstalledWorkflowTest(unittest.TestCase):
    def setUp(self):
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.installation_path = root / "installation.yaml"
        self.worker_config = root / "worker.json"
        self.state = root / "state"
        self.data = root / "managed-gitea"
        self.data.mkdir()
        self.registry_path = self.data / "persistent-local.json"
        self.host = "http://127.0.0.1:4567"
        self.instance = "ab" * 16
        self.tea = self.data / "bin/tea"
        self.task_slug = "workflow/w7-review"
        self.sha = "cd" * 20
        self.task = {
            "provider": "gitea", "host": self.host, "instance_id": self.instance,
            "name": self.task_slug, "repository_id": 73, "initial_commit": self.sha,
            "published": True,
        }
        self.installation = {
            "version": 1, "id": "w7", "status": "installed",
            "state_directory": str(self.state), "repositories": {"review": self.task},
        }
        self.status = {
            "phase": "ready", "url": self.host, "instance_id": self.instance,
            "data_dir": str(self.data), "tea": str(self.tea),
        }
        self.artifact_slug = "workflow.local/gitea.w7-review.local"
        self.entry = {
            "source": "workflow.gitea/w7-review",
            "name": "workflow.local.gitea/gitea.w7-review.local",
            "id": 78, "instance": self.instance, "marker": "synthetic-marker",
        }
        self.entries = {f"gitea:{self.instance}:73": self.entry}
        self.metadata = {
            self.task_slug: {"full_name": self.task_slug, "id": 73},
            self.artifact_slug: {
                "full_name": self.artifact_slug, "id": 78, "description": self.entry["marker"],
            },
        }
        self.env = self.enterContext(patch.dict(os.environ, {
            "LUMIQOT_WORKFLOW_CONFIG": str(self.installation_path),
            "LUMIQOT_WORKFLOW_STATE_DIR": str(self.state),
            "NATS_URL": "nats://127.0.0.1:4223",
            "NATS_TOKEN": "synthetic-secret",
        }, clear=True))
        self.worker_config.write_text('{"state_dir": "/example/worker"}')
        self.commands = []
        self.enterContext(patch("lumiqot_workflow.services.subprocess.run", self.run_command))

    def run_command(self, argv, **kwargs):
        self.commands.append(argv)
        if argv == ["lumiqot", "run-worker", "-config", str(self.worker_config),
                    "-mode", "gitea-status"]:
            payload = self.status
        else:
            self.assertEqual(argv[:4], [
                str(self.tea), "api", "--login", f"lumiqo-worker-{self.instance[:12]}",
            ])
            self.assertEqual(len(argv), 5)
            prefix = f"{self.host}/api/v1/repos/"
            self.assertTrue(argv[4].startswith(prefix))
            payload = self.metadata[argv[4][len(prefix):]]
        return subprocess.CompletedProcess(argv, 0, stdout=json.dumps(payload).encode())

    def build(self, alias="review", **kwargs):
        self.registry_path.write_text(json.dumps({"repositories": self.entries}))
        self.installation_path.write_text(yaml.safe_dump(self.installation))
        settings = dict(root_types={"plan"}, root_authors={9}, artifact_paths={"plan": ["plan.md"]},
                        worker_config=self.worker_config)
        settings.update(kwargs)
        return installed_workflow(alias, "review-demo", **settings)

    def test_resolves_and_reuses_installation_identity(self):
        first, second = self.build(), self.build()
        self.assertEqual(first.gitea, second.gitea)
        self.assertEqual(first.gitea.task_repo_id, 73)
        self.assertEqual(first.gitea.artifact_repo_id, 78)
        self.assertEqual(first.gitea.artifact_identity, self.entry["name"])
        self.assertEqual(first.gitea.definition_sha, self.sha)
        self.assertEqual(first.name, second.name)
        self.assertEqual(first.name, "w7-review-demo")
        self.assertEqual(first.database, second.database)
        self.assertEqual(first.database, self.state / "review-demo.sqlite3")
        self.assertEqual(first.root_marker, "<!-- lumiqot-workflow-root:w7-review-demo -->")
        self.assertEqual(first.root_authors, {9})
        self.assertEqual(first.stream, "LUMIQO_EVENTS")
        self.assertEqual(len(self.commands), 6)
        self.assertFalse(self.state.exists())

    def test_default_worker_config(self):
        self.worker_config = self.worker_config.parent / ".config/lumiqot/worker.json"
        self.worker_config.parent.mkdir(parents=True)
        self.worker_config.write_text("{}")
        self.env["HOME"] = str(self.worker_config.parents[2])
        self.assertEqual(self.build(worker_config=None).gitea.host, self.host)

    def test_requires_published_task_and_pin(self):
        with self.assertRaisesRegex(ValueError, "alias is missing"):
            self.build(alias="unknown")
        for key, value in (("published", False), ("initial_commit", "main"), ("repository_id", True)):
            with self.subTest(key=key), patch.dict(self.task, {key: value}):
                with self.assertRaisesRegex(ValueError, "published managed Gitea"):
                    self.build()
        self.assertEqual(self.commands, [])

    def test_missing_or_conflicting_environment(self):
        with patch.dict(self.env, {"NATS_TOKEN": ""}):
            with self.assertRaisesRegex(ValueError, "NATS_TOKEN"):
                self.build()
        with patch.dict(self.env, {"NATS_URL": "nats://synthetic-secret@["}):
            with self.assertRaisesRegex(ValueError, "^set NATS_URL") as caught:
                self.build()
            self.assertNotIn("synthetic-secret", str(caught.exception))
        with patch.dict(self.env, {"LUMIQOT_WORKFLOW_STATE_DIR": "/other-state"}):
            with self.assertRaisesRegex(ValueError, "differs from the installation"):
                self.build()
        self.assertEqual(self.commands, [])

    def test_rejects_duplicate_yaml_alias(self):
        self.installation_path.write_text(
            yaml.safe_dump(self.installation) + "repositories: {}\n")
        with self.assertRaisesRegex(ValueError, "cannot read Workflow installation record"):
            installed_workflow("review", "review-demo", root_types={"plan"}, root_authors={9},
                               artifact_paths={"plan": ["plan.md"]}, worker_config=self.worker_config)

    def test_rejects_wrong_instance_and_disabled_persistent_local(self):
        with patch.dict(self.status, {"instance_id": "12" * 16}):
            with self.assertRaisesRegex(ValueError, "differs from the managed Gitea instance"):
                self.build()
        self.worker_config.write_text('{"gitea": {"persistent_local": false}}')
        with self.assertRaisesRegex(ValueError, "Persistent Local must be enabled"):
            self.build()
        self.assertEqual(len(self.commands), 1)

    def test_requires_registered_unambiguous_companion(self):
        entry = self.entries.pop(f"gitea:{self.instance}:73")
        with self.assertRaisesRegex(ValueError, "mapping is missing"):
            self.build()
        self.entries[f"gitea:{self.instance}:73"] = entry
        self.entries[f"gitea:{self.instance}:80"] = {**entry, "id": 81}
        with self.assertRaisesRegex(ValueError, "ambiguous Persistent Local mapping"):
            self.build()

    def test_checks_live_repository_ids_and_companion_marker(self):
        for slug in self.metadata:
            with self.subTest(slug=slug), patch.dict(self.metadata[slug], {"id": 999}):
                with self.assertRaisesRegex(ValueError, "verify managed Gitea repository IDs"):
                    self.build()
        with patch.dict(self.metadata[self.artifact_slug], {"description": "replacement"}):
            with self.assertRaisesRegex(ValueError, "Persistent Local marker"):
                self.build()

    def test_validates_root_allowlist_before_repository_calls(self):
        with self.assertRaisesRegex(ValueError, "allowed Gitea author IDs"):
            self.build(root_authors=set())
        self.assertEqual(len(self.commands), 1)


if __name__ == "__main__":
    unittest.main()
