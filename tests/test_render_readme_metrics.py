#!/usr/bin/env python3
"""Hermetic offline unit tests for scripts/render_readme_metrics.py."""

import json
import os
import sys
import tempfile
import unittest

_REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
_SCRIPTS_DIR = os.path.join(_REPO_ROOT, "scripts")
if _SCRIPTS_DIR not in sys.path:
    sys.path.insert(0, _SCRIPTS_DIR)

import render_readme_metrics as rrm  # noqa: E402


def _manifest(total, coverage=None, **extra):
    data = {
        "generated_at_utc": "2026-12-03T05:48:34Z",
        "total_rows": total,
        "alias_count": 100,
        "franchise_link_count": 50,
        "schedule_id_count": 10,
        "rule_count": 5,
        "filler_range_count": 3,
        "coverage": coverage or {"mal_id": total, "title_english": 10, "recent_title_english": 4},
    }
    data.update(extra)
    return data


def _report(**services):
    return {"service_database_row_counts": services}


JOBS = {
    "jobs": [
        {
            "name": "Hermetic Unit Tests",
            "status": "completed",
            "conclusion": "success",
            "started_at": "2026-12-03T05:43:50Z",
            "completed_at": "2026-12-03T05:43:55Z",
            "steps": [],
        },
        {
            "name": "Build, Validate & Publish Mapping DB",
            "status": "completed",
            "conclusion": "success",
            "started_at": "2026-12-03T05:43:58Z",
            "completed_at": "2026-12-03T05:49:08Z",
            "steps": [
                {"name": "Validate Database Integrity, Indexes & Monotone Coverage", "conclusion": "success"},
            ],
        },
        {
            "name": rrm.SELF_JOB_NAME,
            "status": "in_progress",
            "conclusion": None,
            "started_at": "2026-12-03T05:49:10Z",
            "completed_at": None,
            "steps": [],
        },
    ]
}


class TestRenderReadmeMetrics(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp(prefix="otaku_readme_metrics_")

    def _write(self, name, data):
        path = os.path.join(self.tmp, name)
        with open(path, "w", encoding="utf-8") as fh:
            json.dump(data, fh)
        return path

    def _run(self, readme_text, prev=True, jobs=True):
        readme = os.path.join(self.tmp, "README.md")
        with open(readme, "w", encoding="utf-8") as fh:
            fh.write(readme_text)
        argv = [
            "--readme", readme,
            "--current-manifest", self._write("cur_m.json", _manifest(
                32320, {"mal_id": 32320, "title_english": 17, "mal_title": 32320, "recent_title_english": 9})),
            "--current-report", self._write("cur_r.json", _report(arm=37371, wikidata=38775, newsvc=5)),
            "--run-id", "123",
            "--run-url", "https://example.invalid/run/123",
            "--tag", "v2026.12.03",
        ]
        if prev:
            argv += [
                "--previous-manifest", self._write("prev_m.json", _manifest(
                    32318, {"mal_id": 32318, "title_english": 10, "mal_title": 32318, "recent_title_english": 4})),
                "--previous-report", self._write("prev_r.json", _report(arm=37331, wikidata=38648)),
                "--previous-tag", "v2026.12.02",
            ]
        if jobs:
            argv += ["--jobs-json", self._write("jobs.json", JOBS)]
        rc = rrm.main(argv)
        with open(readme, "r", encoding="utf-8") as fh:
            return rc, fh.read()

    def test_helpers_format_durations_deltas_and_badges(self):
        self.assertEqual(rrm.fmt_duration(5), "5s")
        self.assertEqual(rrm.fmt_duration(310), "5m 10s")
        self.assertEqual(rrm.fmt_delta(0), "0")
        self.assertEqual(rrm.fmt_delta(3), "+3")
        self.assertEqual(rrm.fmt_delta(-3), "-3")
        self.assertEqual(rrm.shields_escape("a-b_c d"), "a--b__c_d")
        self.assertIn("img.shields.io/badge/", rrm.badge("Job", "passed (5s)", "brightgreen", "https://x"))
        self.assertEqual(rrm.conclusion_style("success")[0], "passed")
        self.assertEqual(rrm.conclusion_style("failure")[1], "red")
        self.assertEqual(rrm.conclusion_style(None)[0], "skipped")
        self.assertEqual(rrm.job_duration_seconds({"started_at": "2026-12-03T05:43:58Z", "completed_at": "2026-12-03T05:49:08Z"}), 310)
        self.assertIsNone(rrm.job_duration_seconds({"started_at": None, "completed_at": None}))

    def test_collect_jobs_excludes_in_progress_self_job(self):
        names = [j["name"] for j in rrm.collect_jobs(JOBS)]
        self.assertEqual(names, ["Hermetic Unit Tests", "Build, Validate & Publish Mapping DB"])
        self.assertEqual(rrm.collect_jobs(None), [])

    def test_inject_replaces_only_marked_block_and_is_idempotent(self):
        original = f"# Title\n\n{rrm.START_MARKER}\nstale\n{rrm.END_MARKER}\n\n## 1. Rest\n"
        rc, updated = self._run(original)
        self.assertEqual(rc, 0)
        self.assertNotIn("stale", updated)
        self.assertTrue(updated.startswith("# Title\n"))
        self.assertTrue(updated.rstrip().endswith("## 1. Rest"))
        self.assertIn("`#123`", updated)
        self.assertIn("`5s`", updated)
        self.assertIn("`5m 10s`", updated)
        self.assertIn("validate_mappings.py", updated)
        # Second pass over already-rendered README changes nothing
        rc2, updated2 = self._run(updated)
        self.assertEqual(rc2, 0)
        self.assertEqual(updated, updated2)

    def test_metrics_deltas_and_friendly_end_user_text(self):
        _, updated = self._run(f"{rrm.START_MARKER}\n{rrm.END_MARKER}\n")
        self.assertIn("**2 new titles added**", updated)
        self.assertIn("English titles `+7`", updated)
        self.assertNotIn("mal_title `", updated.split("For Curious Developers")[0])
        self.assertIn("| `arm` | `37,331` | `37,371` | `+40` |", updated)
        self.assertIn("| `wikidata` | `38,648` | `38,775` | `+127` |", updated)
        self.assertIn("| `newsvc` | n/a | `5` | n/a |", updated)
        self.assertIn("| `total_rows` (Total rows) | `32,318` | `32,320` | `+2` |", updated)
        self.assertIn("Nothing was removed or downgraded", updated)

    def test_regression_is_flagged_not_hidden(self):
        readme = os.path.join(self.tmp, "README.md")
        with open(readme, "w", encoding="utf-8") as fh:
            fh.write(f"{rrm.START_MARKER}\n{rrm.END_MARKER}\n")
        rc = rrm.main([
            "--readme", readme,
            "--current-manifest", self._write("c.json", _manifest(100, {"mal_id": 100, "title_english": 5})),
            "--current-report", self._write("cr.json", _report()),
            "--previous-manifest", self._write("p.json", _manifest(110, {"mal_id": 110, "title_english": 9})),
            "--previous-tag", "v-prev",
        ])
        self.assertEqual(rc, 0)
        with open(readme, "r", encoding="utf-8") as fh:
            text = fh.read()
        self.assertIn("10 titles removed", text)
        self.assertIn("Coverage decreases", text)
        self.assertNotIn("Nothing was removed or downgraded", text)

    def test_first_run_without_previous_snapshot_or_jobs(self):
        _, updated = self._run(f"{rrm.START_MARKER}\n{rrm.END_MARKER}\n", prev=False, jobs=False)
        self.assertIn("previous snapshot was not available", updated)
        self.assertIn("Job details unavailable", updated)
        self.assertIn("n/a", updated)

    def test_missing_markers_or_manifest_fail_loudly(self):
        with self.assertRaises(ValueError):
            rrm.inject("# no markers here", "block")
        readme = os.path.join(self.tmp, "README.md")
        with open(readme, "w", encoding="utf-8") as fh:
            fh.write("# no markers\n")
        self.assertEqual(
            rrm.main(["--readme", readme, "--current-manifest", os.path.join(self.tmp, "missing.json"),
                      "--current-report", os.path.join(self.tmp, "missing2.json")]),
            2,
        )
        with self.assertRaises(ValueError):
            rrm.main(["--readme", readme, "--current-manifest", self._write("m.json", _manifest(1)),
                      "--current-report", self._write("r.json", _report())])


if __name__ == "__main__":
    unittest.main()
