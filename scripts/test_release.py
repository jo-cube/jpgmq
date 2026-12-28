import importlib.util
import json
from pathlib import Path
import subprocess
import unittest
from unittest.mock import patch

spec = importlib.util.spec_from_file_location("release", Path(__file__).with_name("validate-release.py"))
release = importlib.util.module_from_spec(spec)
spec.loader.exec_module(release)


class ReleaseValidationTest(unittest.TestCase):
    @patch.object(release.subprocess, "check_output")
    def test_requires_a_successful_main_push_on_the_exact_commit(self, api):
        commit = "a" * 40
        green = dict(id=42, head_sha=commit, head_branch="main", event="push",
                     status="completed", conclusion="success")
        api.return_value = json.dumps({"workflow_runs": [green]})
        release.require_ci(commit)
        api.assert_called_once_with(
            ["gh", "api", "repos/{owner}/{repo}/actions/workflows/ci.yml/runs"
             f"?event=push&branch=main&head_sha={commit}&status=success"], text=True, timeout=30)
        for change in [None, dict(head_sha="b" * 40), dict(head_branch="dev"), dict(event="pull_request"),
                       dict(event="workflow_dispatch"), dict(conclusion="failure"), dict(status="in_progress")]:
            with self.subTest(change=change), self.assertRaisesRegex(ValueError, "No successful CI"):
                api.return_value = json.dumps({"workflow_runs": [] if change is None else [green | change]})
                release.require_ci(commit)
        api.side_effect = subprocess.CalledProcessError(1, "gh")
        with self.assertRaises(subprocess.CalledProcessError):
            release.require_ci(commit)

    def test_versions(self):
        for tag in ["v0.1.0-alpha.1", "v1.2.3", "v2.0.0-rc.12", "v1.0.0-beta-two"]:
            with self.subTest(tag=tag):
                self.assertEqual(tag[1:], release.version_from_tag(tag))

    def test_rejects_invalid_or_ambiguous_versions(self):
        for tag in ["1.2.3", "v01.2.3", "v1.2", "v1.2.3+build", "v1.2.3-SNAPSHOT", "v1.2.3-alpha-SNAPSHOT",
                    "v1.2.3-snapshot.1", "v1.2.3-alpha.01",
                    "v1.2.3-", "v1.2.3-alpha..1", "v1.2.3\nversion=evil", "$(command)"]:
            with self.subTest(tag=tag), self.assertRaises(ValueError):
                release.version_from_tag(tag)

    @patch.object(release.subprocess, "run")
    @patch.object(release.subprocess, "check_output", side_effect=["abc\n", "abc\n"])
    def test_exact_tag_and_main_ancestry(self, read, run):
        self.assertEqual(("0.1.0-alpha.1", "abc"), release.validate_source("v0.1.0-alpha.1"))
        read.assert_any_call(["git", "rev-parse", "--verify", "refs/tags/v0.1.0-alpha.1^{commit}"], text=True)
        run.assert_called_once_with(["git", "merge-base", "--is-ancestor", "abc", "refs/remotes/origin/main"], check=True)

    @patch.object(release.subprocess, "run")
    @patch.object(release.subprocess, "check_output", side_effect=["abc\n", "other\n"])
    def test_rejects_retargeted_tag(self, read, run):
        with self.assertRaises(ValueError):
            release.validate_source("v1.0.0")
        run.assert_not_called()

    @patch.object(release.subprocess, "run", side_effect=subprocess.CalledProcessError(1, "git"))
    @patch.object(release.subprocess, "check_output", side_effect=["abc\n", "abc\n"])
    def test_rejects_commit_outside_main(self, read, run):
        with self.assertRaises(subprocess.CalledProcessError):
            release.validate_source("v1.0.0")

    @patch.object(release.subprocess, "check_output")
    def test_rejects_invalid_tag_before_git(self, read):
        with self.assertRaises(ValueError):
            release.validate_source("main")
        read.assert_not_called()


if __name__ == "__main__":
    unittest.main()
