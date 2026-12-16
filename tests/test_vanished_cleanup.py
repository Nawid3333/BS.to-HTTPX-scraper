"""The startup host report on series no host lists: a notice, never a prompt.

_vanished_in_host_report reads the mismatch report the startup host check
writes; _notify_vanished_at_startup only says how many there are and points
at option 1 or 2, whose site-changes screen settles them. These tests use
temporary files only and never touch the real data/ directory.
"""

from __future__ import annotations

import contextlib
import io
import json
import os
import tempfile
import unittest
from unittest.mock import patch

import config.config as cfg
import main


class VanishedNoticeTests(unittest.TestCase):
    """What the report says, and that it only ever says it."""

    def _make_index_entry(self, title: str, slug: str) -> dict:
        # Use a host and path shape that passes the project's URL validator.
        url = f"https://bs.cine.to/serie/{slug}"
        return {
            "title": title,
            "url": url,
            "total_seasons": 0,
            "total_episodes": 0,
            "watched_episodes": 0,
            "unwatched_episodes": 0,
            "seasons": [],
        }

    def _patch_paths(self, tmp: str):
        index_path = os.path.join(tmp, "series_index.json")
        mismatch_path = os.path.join(tmp, "mismatch_report.json")

        patches = [
            patch.object(cfg, "SERIES_INDEX_FILE", index_path),
            patch.object(cfg, "DATA_DIR", tmp),
            patch.object(main, "SERIES_INDEX_FILE", index_path),
            patch.object(main, "DATA_DIR", tmp),
        ]
        for p in patches:
            p.start()
        self.addCleanup(lambda: [p.stop() for p in patches])
        return index_path, mismatch_path

    def _write_index(self, path: str, entries: list[dict]):
        with open(path, "w", encoding="utf-8") as f:
            json.dump(entries, f)

    def _write_mismatch(self, path: str, only_in_index: list[str]):
        n = len(only_in_index)
        report = {
            "summary": {"added": 0, "removed": n, "changed": 0, "unchanged": 0, "total": n},
            "hosts": [
                {"host": "host1", "only_in_index": only_in_index, "missing_from_index": [], "mismatched": []},
                {"host": "host2", "only_in_index": only_in_index, "missing_from_index": [], "mismatched": []},
            ],
        }
        with open(path, "w", encoding="utf-8") as f:
            json.dump(report, f)

    def test_no_mismatch_report_returns_empty(self):
        with tempfile.TemporaryDirectory(prefix="bs_vanished_") as tmp:
            index_path, mismatch_path = self._patch_paths(tmp)
            self._write_index(index_path, [self._make_index_entry("Alpha", "alpha")])

            result = main._vanished_in_host_report()
            self.assertEqual(result, {})

    def test_vanished_found_when_present_on_all_hosts(self):
        with tempfile.TemporaryDirectory(prefix="bs_vanished_") as tmp:
            index_path, mismatch_path = self._patch_paths(tmp)
            self._write_index(index_path, [self._make_index_entry("Alpha", "alpha")])
            self._write_mismatch(mismatch_path, ["alpha"])

            result = main._vanished_in_host_report()
            self.assertEqual(result, {"alpha": "Alpha"})

    def test_vanished_skipped_when_not_unanimous(self):
        with tempfile.TemporaryDirectory(prefix="bs_vanished_") as tmp:
            index_path, mismatch_path = self._patch_paths(tmp)
            self._write_index(index_path, [self._make_index_entry("Alpha", "alpha")])
            report = {
                "summary": {"added": 0, "removed": 1, "changed": 0, "unchanged": 0, "total": 1},
                "hosts": [
                    {"host": "host1", "only_in_index": ["alpha"], "missing_from_index": [], "mismatched": []},
                    {"host": "host2", "only_in_index": [], "missing_from_index": [], "mismatched": []},
                ],
            }
            with open(mismatch_path, "w", encoding="utf-8") as f:
                json.dump(report, f)

            result = main._vanished_in_host_report()
            self.assertEqual(result, {})

    def test_what_the_last_run_read_is_not_reported(self):
        with tempfile.TemporaryDirectory(prefix="bs_vanished_") as tmp:
            index_path, mismatch_path = self._patch_paths(tmp)
            self._write_index(index_path, [self._make_index_entry("Alpha", "alpha")])
            self._write_mismatch(mismatch_path, ["alpha"])

            self.assertEqual(main._vanished_in_host_report(seen_slugs={"ALPHA"}), {})

    def test_the_notice_names_the_count_and_the_way_to_settle_it(self):
        with tempfile.TemporaryDirectory(prefix="bs_vanished_") as tmp:
            index_path, mismatch_path = self._patch_paths(tmp)
            self._write_index(index_path, [self._make_index_entry("Alpha", "alpha")])
            self._write_mismatch(mismatch_path, ["alpha"])

            out = io.StringIO()
            no_prompt = patch("builtins.input", side_effect=AssertionError("the notice must not ask anything"))
            with no_prompt, contextlib.redirect_stdout(out):
                main._notify_vanished_at_startup()

            self.assertIn("1 series in the index are not on the site", out.getvalue())
            self.assertIn("option 1 or 2", out.getvalue())
            with open(index_path, encoding="utf-8") as f:
                self.assertEqual([e["title"] for e in json.load(f)], ["Alpha"])

    def test_nothing_to_report_prints_nothing(self):
        with tempfile.TemporaryDirectory(prefix="bs_vanished_") as tmp:
            index_path, _mismatch_path = self._patch_paths(tmp)
            self._write_index(index_path, [self._make_index_entry("Alpha", "alpha")])

            out = io.StringIO()
            with contextlib.redirect_stdout(out):
                main._notify_vanished_at_startup()
            self.assertEqual(out.getvalue(), "")


if __name__ == "__main__":
    unittest.main()
