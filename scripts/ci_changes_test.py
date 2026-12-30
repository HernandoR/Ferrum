"""Check GitHub file listing and the fallback used by both Linux CI workflows."""
import json
import os
import subprocess
import unittest
from unittest.mock import patch

import ci_changes


class ChangedFilesTest(unittest.TestCase):
    def setUp(self):
        env = patch.dict(os.environ, {
            "EVENT": "push", "BEFORE": "old", "AFTER": "new",
            "REPOSITORY": "owner/project", "PULL_REQUEST": "42",
        }, clear=True)
        env.start()
        self.addCleanup(env.stop)

    @patch("subprocess.check_output")
    def test_compare_reads_only_the_first_page_even_with_many_commits(self, gh):
        # Page two in a paginated comparison contains commits but no files.
        gh.return_value = json.dumps({
            "status": "ahead", "total_commits": 153,
            "files": [{"filename": "docs/renamed", "previous_filename": "src/lib.rs"}],
        })
        paths = ci_changes.changed_files()
        gh.assert_called_once_with(["gh", "api", "repos/owner/project/compare/old...new"])
        self.assertCountEqual(paths, ["docs/renamed", "src/lib.rs"])
        self.assertTrue(all(ci_changes.classify(paths).values()))

    @patch("subprocess.check_output")
    def test_incomplete_or_non_forward_comparison_runs_everything(self, gh):
        docs = [{"filename": "README.md"}]
        for data in ({"status": "ahead", "files": docs * 300},
                     {"status": "ahead"}, {"status": "diverged", "files": docs}):
            with self.subTest(status=data["status"], count=len(data.get("files", []))):
                gh.return_value = json.dumps(data)
                self.assertIsNone(ci_changes.changed_files())
        gh.side_effect = subprocess.CalledProcessError(1, ["gh", "api"])
        self.assertIsNone(ci_changes.changed_files())
        self.assertTrue(all(ci_changes.classify(None).values()))

    @patch("subprocess.check_output")
    def test_pull_requests_still_read_all_pages_and_both_sides_of_renames(self, gh):
        os.environ["EVENT"] = "pull_request"
        gh.return_value = json.dumps([[{"filename": "docs/start"}],
                                      [{"filename": "docs/end", "previous_filename": "workers/src/lib.rs"}]])
        paths = ci_changes.changed_files()
        self.assertIn("--paginate", gh.call_args.args[0])
        self.assertCountEqual(paths, ["docs/start", "docs/end", "workers/src/lib.rs"])
        self.assertEqual(ci_changes.classify(paths), {"rust": False, "parity": False, "workers": True})
        gh.return_value = json.dumps([[{"filename": "docs/page"}] * 100] * 30)
        self.assertIsNone(ci_changes.changed_files())

    @patch("subprocess.check_output")
    def test_complete_docs_only_push_can_skip_builds(self, gh):
        gh.return_value = json.dumps({"status": "ahead", "files": [{"filename": "docs/upgrade.md"}]})
        self.assertFalse(any(ci_changes.classify(ci_changes.changed_files()).values()))


if __name__ == "__main__":
    unittest.main()
