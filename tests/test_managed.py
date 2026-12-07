import json
import os
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from lumiqot_workflow.managed import _installed_runtime


class ScriptWorkflowTest(unittest.TestCase):
    def setUp(self):
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.installation_path = root / "registration.json"
        self.worker_config = root / "worker.json"
        self.state = root / "state"
        self.data = root / "managed-gitea"
        self.data.mkdir()
        self.registry_path = self.data / "persistent-local.json"
        self.host = "http://127.0.0.1:4567"
        self.instance = "ab" * 16
        self.tea = self.data / "bin/tea"
        self.worker = root / "lumiqo-worker"
        self.workflow_id = "wf-" + "cd" * 16
        self.task_slug = "workflow/w7-review"
        self.sha = "cd" * 20
        self.task = {
            "host": self.host, "instance_id": self.instance,
            "slug": self.task_slug, "repository_id": 73, "initial_commit": self.sha,
            "published": True,
        }
        self.installation = {
            "version": 2, "name": "w7-review", "workflow_id": self.workflow_id, "status": "installing",
            "state_directory": str(self.state), "repository": self.task,
            "worker_path": str(self.worker), "worker_config": str(self.worker_config),
            "root_author": 9,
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
        self.enterContext(patch("lumiqot_workflow.services.Gitea.check_definition"))
        self.enterContext(patch("lumiqot_workflow.services.subprocess.run", self.run_command))

    def run_command(self, argv, **kwargs):
        self.commands.append(argv)
        if argv == [str(self.worker), "-config", str(self.worker_config),
                    "-mode", "gitea-status"]:
            payload = self.status
        elif argv[0] == self.status.get("gt"):
            self.assertEqual(argv[1:-1], ["api", "--host", self.host, "--user", "lumiqo", "--no-input"])
            env = kwargs["env"]
            self.assertEqual(env["GITEA_CLI_CONFIG_DIR"], self.status["gt_config_dir"])
            self.assertNotIn("GITEA_TOKEN", env)
            endpoint = argv[-1]
            payload = {"id": 9} if endpoint == "user" else self.metadata[endpoint.removeprefix("repos/")]
        elif argv[-1] == f"{self.host}/api/v1/user":
            payload = {"id": 9}
        else:
            self.assertEqual(argv[:4], [
                str(self.tea), "api", "--login", f"lumiqo-worker-{self.instance[:12]}",
            ])
            self.assertEqual(len(argv), 5)
            prefix = f"{self.host}/api/v1/repos/"
            self.assertTrue(argv[4].startswith(prefix))
            payload = self.metadata[argv[4][len(prefix):]]
        return subprocess.CompletedProcess(argv, 0, stdout=json.dumps(payload).encode())

    def build(self, **kwargs):
        self.registry_path.write_text(json.dumps({"repositories": self.entries}))
        self.installation_path.write_text(json.dumps({**self.installation, **kwargs}))
        return _installed_runtime()

    def test_gt_is_preferred_and_preserves_the_existing_database_identity(self):
        legacy = self.build()
        self.state.mkdir(exist_ok=True)
        legacy._open().close()
        self.status.update(
            gt=str(self.data / "bin/gt"),
            gt_config_dir=str(self.data / "gt-config"),
            git_credential_helper="!fixture-gt auth git-credential",
        )
        self.env["GITEA_TOKEN"] = "unrelated-fixture-token"
        current = self.build()
        self.assertIsNone(current.gitea.tea)
        self.assertEqual(current.gitea._git_helper(), self.status["git_credential_helper"])
        current._open().close()

    def test_resolves_and_reuses_installation_identity(self):
        first, second = self.build(), self.build()
        self.assertEqual(first.gitea, second.gitea)
        self.assertEqual(first.gitea.task_repo_id, 73)
        self.assertEqual(first.gitea.artifact_repo_id, 78)
        self.assertEqual(first.gitea.artifact_identity, self.entry["name"])
        self.assertEqual(first.gitea.definition_sha, self.sha)
        self.assertEqual(first.name, second.name)
        self.assertEqual(first.name, self.workflow_id)
        self.assertEqual(first.database, second.database)
        self.assertEqual(first.database, self.state / "workflow-v2.sqlite3")
        self.assertEqual(first.root_marker, f"<!-- lumiqot-workflow-root:{self.workflow_id} -->")
        self.assertEqual(first.root_author, 9)
        self.assertEqual(first.stream, "LUMIQO_EVENTS")
        self.assertEqual(len(self.commands), 8)
        self.assertFalse(self.state.exists())

    def test_requires_published_task_and_pin(self):
        with self.assertRaisesRegex(ValueError, "invalid Workflow registration"):
            self.build(repository={})
        for key, value in (("initial_commit", "main"), ("repository_id", True)):
            with self.subTest(key=key), patch.dict(self.task, {key: value}):
                with self.assertRaisesRegex(ValueError, "invalid managed Gitea task"):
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
            with self.assertRaisesRegex(ValueError, "invalid Workflow registration"):
                self.build()
        self.assertEqual(self.commands, [])

    def test_rejects_duplicate_json_keys(self):
        self.installation_path.write_text('{"version": 1, "version": 2}')
        with self.assertRaisesRegex(ValueError, "cannot read Workflow registration"):
            _installed_runtime()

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
        with self.assertRaisesRegex(ValueError, "invalid Workflow registration"):
            self.build(root_author=[])
        self.assertEqual(self.commands, [])
        with self.assertRaisesRegex(ValueError, "differs from the registered root author"):
            self.build(root_author=8)


if __name__ == "__main__":
    unittest.main()
