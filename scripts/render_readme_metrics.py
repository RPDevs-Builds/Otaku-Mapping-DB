#!/usr/bin/env python3
"""Render live CI status badges and pipeline metrics into README.md.

Everything between the ``<!-- PIPELINE-METRICS:START -->`` and
``<!-- PIPELINE-METRICS:END -->`` markers is regenerated from the published
``manifest.json`` / ``correlation_report.json`` of the current and previous dated
releases plus the GitHub Actions job list of the run. Nothing in that block is
meant to be edited by hand.
"""

import argparse
import json
import os
import re
import sys
import urllib.parse
from datetime import datetime

START_MARKER = "<!-- PIPELINE-METRICS:START -->"
END_MARKER = "<!-- PIPELINE-METRICS:END -->"

DEFAULT_REPO = "RPDevs-Builds/Otaku-Mapping-DB"
WORKFLOW_FILE = "update-mappings.yml"
SELF_JOB_NAME = "Update README Metrics"

SUMMARY_KEYS = (
    ("total_rows", "Total rows"),
    ("alias_count", "Aliases"),
    ("franchise_link_count", "Franchise links"),
    ("schedule_id_count", "Schedule IDs"),
    ("rule_count", "TVDB / cour rules"),
    ("filler_range_count", "Filler ranges"),
)

FRIENDLY_COVERAGE = {
    "mal_id": "MAL titles",
    "mal_dub_id": "English-dub IDs",
    "anilist_id": "AniList IDs",
    "kitsu_id": "Kitsu IDs",
    "anidb_id": "AniDB IDs",
    "simkl_id": "Simkl IDs",
    "thetvdb_id": "TVDB IDs",
    "themoviedb_id": "TMDB IDs",
    "imdb_id": "IMDb IDs",
    "trakt_id": "Trakt IDs",
    "mal_picture": "posters",
    "thetvdb_season": "TVDB season mappings",
    "thetvdb_part": "TVDB part mappings",
    "duration": "runtimes",
    "score": "scores",
    "status": "airing statuses",
    "year": "release years",
    "anime_season": "seasons",
    "episodes": "episode counts",
    "title_english": "English titles",
    "genres": "genre lists",
    "studios": "studio lists",
    "start_date": "start dates",
    "trakt_slug": "Trakt slugs",
}


def load_json(path):
    if not path or not os.path.isfile(path):
        return None
    with open(path, "r", encoding="utf-8") as fh:
        data = json.load(fh)
    return data if isinstance(data, dict) else None


def fmt_int(value):
    return f"{int(value):,}"


def fmt_delta(delta):
    return f"{delta:+,}" if delta else "0"


def fmt_duration(seconds):
    seconds = max(0, int(round(seconds)))
    minutes, secs = divmod(seconds, 60)
    return f"{minutes}m {secs}s" if minutes else f"{secs}s"


def _parse_ts(value):
    if not value:
        return None
    return datetime.strptime(value, "%Y-%m-%dT%H:%M:%SZ")


def job_duration_seconds(job):
    start = _parse_ts(job.get("started_at"))
    end = _parse_ts(job.get("completed_at"))
    if not start or not end:
        return None
    return (end - start).total_seconds()


def shields_escape(text):
    """Escape a badge label/message for the shields.io static-badge path."""
    text = str(text).replace("-", "--").replace("_", "__").replace(" ", "_")
    return urllib.parse.quote(text, safe="_-")


def badge(label, message, color, link, logo=None):
    url = (
        f"https://img.shields.io/badge/{shields_escape(label)}-{shields_escape(message)}-{color}"
    )
    if logo:
        url += f"?logo={logo}"
    return f"[![{label}]({url})]({link})"


def conclusion_style(conclusion):
    if conclusion == "success":
        return "passed", "brightgreen", "✅ passed"
    if conclusion in (None, "", "skipped"):
        return "skipped", "lightgrey", "⏭️ skipped"
    return str(conclusion), "red", f"❌ {conclusion}"


def collect_jobs(jobs_payload):
    """Return completed jobs (excluding this renderer's own job)."""
    if isinstance(jobs_payload, dict):
        jobs = jobs_payload.get("jobs") or []
    else:
        jobs = []
    return [
        j for j in jobs
        if j.get("name") != SELF_JOB_NAME and j.get("status") == "completed"
    ]


def validate_step(jobs):
    for job in jobs:
        for step in job.get("steps") or []:
            if str(step.get("name", "")).startswith("Validate Database Integrity"):
                return step
    return None


def coverage_deltas(current, previous):
    cur = (current or {}).get("coverage") or {}
    prev = (previous or {}).get("coverage") or {}
    rows = []
    for key, value in cur.items():
        if key.startswith("recent_"):
            continue
        delta = int(value) - int(prev.get(key, 0))
        rows.append((key, int(value), delta))
    return rows


def build_badges(repo, run_url, jobs):
    links = []
    wf_url = f"https://github.com/{repo}/actions/workflows/{WORKFLOW_FILE}"
    links.append(
        f"[![Update & Publish Otaku Mappings DB]({wf_url}/badge.svg?branch=main)]({wf_url})"
    )
    links.append(
        f"[![Latest Release](https://img.shields.io/github/v/release/{repo}?label=latest%20release&sort=date)]"
        f"(https://github.com/{repo}/releases/latest)"
    )
    for job in jobs:
        _, color, _ = conclusion_style(job.get("conclusion"))
        message = conclusion_style(job.get("conclusion"))[0]
        dur = job_duration_seconds(job)
        if dur is not None:
            message = f"{message} ({fmt_duration(dur)})"
        links.append(badge(job.get("name", "job"), message, color, run_url))
    step = validate_step(jobs)
    if step:
        message, color, _ = conclusion_style(step.get("conclusion"))
        links.append(badge("validate_mappings.py", message, color, run_url))
    links.append(
        "[![Dependabot](https://img.shields.io/badge/Dependabot-GitHub%20Actions%20weekly-blue?logo=dependabot)]"
        "(.github/dependabot.yml)"
    )
    return "\n".join(links)


def build_job_table(jobs, run_url, run_id):
    if not jobs:
        return "_Job details unavailable for this run._"
    lines = [
        f"| Job | Result | Duration |",
        "| :--- | :---: | :---: |",
    ]
    for job in jobs:
        _, _, text = conclusion_style(job.get("conclusion"))
        dur = job_duration_seconds(job)
        lines.append(
            f"| {job.get('name', 'job')} | {text} | {'`' + fmt_duration(dur) + '`' if dur is not None else 'n/a'} |"
        )
        if str(job.get("name", "")).startswith("Build"):
            step = validate_step([job])
            if step:
                _, _, step_text = conclusion_style(step.get("conclusion"))
                lines.append(
                    f"| `validate_mappings.py` (integrity, indexes, hygiene, baseline & archives) | {step_text} | included above |"
                )
    return "\n".join(lines)


def build_end_user(cur_manifest, prev_manifest, tag, prev_tag):
    if not prev_manifest:
        return (
            f"- Current release `{tag}` contains **{fmt_int(cur_manifest.get('total_rows', 0))}** anime titles.\n"
            "- A previous snapshot was not available to compare against."
        )
    lines = []
    total_delta = int(cur_manifest.get("total_rows", 0)) - int(prev_manifest.get("total_rows", 0))
    if total_delta > 0:
        lines.append(
            f"- **{total_delta:,} new title{'s' if total_delta != 1 else ''} added** "
            f"(`{fmt_int(prev_manifest.get('total_rows', 0))}` → `{fmt_int(cur_manifest.get('total_rows', 0))}`)."
        )
    elif total_delta < 0:
        lines.append(f"- ⚠️ **{abs(total_delta):,} titles removed** versus `{prev_tag}`.")
    else:
        lines.append(f"- Title count unchanged at **{fmt_int(cur_manifest.get('total_rows', 0))}**.")

    gains = []
    losses = []
    for key, _value, delta in sorted(coverage_deltas(cur_manifest, prev_manifest), key=lambda r: -r[2]):
        if key == "mal_id" or delta == 0 or key not in FRIENDLY_COVERAGE:
            continue
        name = FRIENDLY_COVERAGE[key]
        (gains if delta > 0 else losses).append(f"{name} `{delta:+,}`")
    if gains:
        lines.append("- **More complete lookups** (cross-site links, titles, studios, genres): " + ", ".join(gains) + ".")
    if losses:
        lines.append("- ⚠️ **Coverage decreases:** " + ", ".join(losses) + ".")

    extras = []
    for key, label in (
        ("alias_count", "title aliases"),
        ("franchise_link_count", "prequel/sequel links"),
        ("schedule_id_count", "schedule IDs"),
    ):
        delta = int(cur_manifest.get(key, 0)) - int(prev_manifest.get(key, 0))
        if delta:
            extras.append(f"{label} `{delta:+,}`")
    if extras:
        lines.append("- **Search and navigation:** " + ", ".join(extras) + ".")
    if not losses and total_delta >= 0:
        lines.append("- Nothing was removed or downgraded versus the previous snapshot.")
    return "\n".join(lines)


def build_dev_tables(cur_manifest, prev_manifest, cur_report, prev_report):
    out = []
    cur_services = (cur_report or {}).get("service_database_row_counts") or {}
    prev_services = (prev_report or {}).get("service_database_row_counts") or {}
    if cur_services:
        out.append("**Upstream collection (per-service Tier 1 databases):**\n")
        out.append("| Service DB | Previous | Current | Delta |")
        out.append("| :--- | ---: | ---: | ---: |")
        for key, value in sorted(cur_services.items(), key=lambda kv: kv[0]):
            if key in prev_services:
                prev = int(prev_services[key])
                out.append(f"| `{key}` | `{fmt_int(prev)}` | `{fmt_int(value)}` | `{fmt_delta(int(value) - prev)}` |")
            else:
                out.append(f"| `{key}` | n/a | `{fmt_int(value)}` | n/a |")
        out.append("")

    out.append("**Combined output (`anime_mappings.db` + `anime_metadata.db`):**\n")
    out.append("| Metric | Previous | Current | Delta |")
    out.append("| :--- | ---: | ---: | ---: |")
    for key, label in SUMMARY_KEYS:
        if key not in cur_manifest:
            continue
        cur = int(cur_manifest[key])
        if prev_manifest and key in prev_manifest:
            prev = int(prev_manifest[key])
            out.append(f"| `{key}` ({label}) | `{fmt_int(prev)}` | `{fmt_int(cur)}` | `{fmt_delta(cur - prev)}` |")
        else:
            out.append(f"| `{key}` ({label}) | n/a | `{fmt_int(cur)}` | n/a |")
    out.append("")

    changed = [
        (k, v, d) for k, v, d in coverage_deltas(cur_manifest, prev_manifest) if d != 0
    ]
    if prev_manifest:
        if changed:
            changed.sort(key=lambda r: (-r[2], r[0]))
            out.append(
                "**Coverage changes:** " + ", ".join(f"`{k}` `{d:+,}`" for k, _v, d in changed) + "."
            )
        else:
            out.append("**Coverage changes:** none.")
    out.append("")
    out.append(
        "Full per-build numbers are published with every release in `manifest.json` and `correlation_report.json`."
    )
    return "\n".join(out)


def render_block(args):
    cur_manifest = load_json(args.current_manifest) or {}
    cur_report = load_json(args.current_report) or {}
    prev_manifest = load_json(args.previous_manifest)
    prev_report = load_json(args.previous_report)
    jobs_payload = load_json(args.jobs_json)
    jobs = collect_jobs(jobs_payload)

    repo = args.repo
    run_url = args.run_url or f"https://github.com/{repo}/actions/workflows/{WORKFLOW_FILE}"
    tag = args.tag or "latest"
    prev_tag = args.previous_tag or "previous snapshot"
    generated = cur_manifest.get("generated_at_utc", "unknown")

    run_ref = f"run [`#{args.run_id}`]({run_url})" if args.run_id else "the latest run"
    parts = [
        START_MARKER,
        "<!-- Generated by scripts/render_readme_metrics.py in the 'Update README Metrics' job. Do not edit by hand. -->",
        "",
        build_badges(repo, run_url, jobs),
        "",
        "---",
        "",
        "## Pipeline Status & Metrics",
        "",
        f"**CI pipeline: `Update & Publish Otaku Mappings DB`, {run_ref}, release `{tag}` (built `{generated}`).**",
        "",
        build_job_table(jobs, run_url, args.run_id),
        "",
        f"### For End Users: what changed in `{tag}` (vs `{prev_tag}`)",
        "",
        build_end_user(cur_manifest, prev_manifest, tag, prev_tag),
        "",
        f"### For Curious Developers: pipeline metrics (`{prev_tag}` → `{tag}`)",
        "",
        build_dev_tables(cur_manifest, prev_manifest, cur_report, prev_report),
        END_MARKER,
    ]
    return "\n".join(parts)


def inject(readme_text, block):
    pattern = re.compile(re.escape(START_MARKER) + r".*?" + re.escape(END_MARKER), re.DOTALL)
    if not pattern.search(readme_text):
        raise ValueError(
            f"README is missing the {START_MARKER} / {END_MARKER} markers; refusing to guess where to insert."
        )
    return pattern.sub(lambda _m: block, readme_text, count=1)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--readme", default="README.md")
    parser.add_argument("--current-manifest", required=True)
    parser.add_argument("--current-report", required=True)
    parser.add_argument("--previous-manifest")
    parser.add_argument("--previous-report")
    parser.add_argument("--jobs-json", help="Output of `gh api repos/<repo>/actions/runs/<id>/jobs`")
    parser.add_argument("--run-id")
    parser.add_argument("--run-url")
    parser.add_argument("--tag")
    parser.add_argument("--previous-tag")
    parser.add_argument("--repo", default=DEFAULT_REPO)
    args = parser.parse_args(argv)

    if not load_json(args.current_manifest):
        print(f"[ERROR] Cannot read current manifest: {args.current_manifest}", file=sys.stderr)
        return 2

    with open(args.readme, "r", encoding="utf-8") as fh:
        original = fh.read()
    updated = inject(original, render_block(args))
    if updated == original:
        print("[OK] README metrics already up to date.")
        return 0
    with open(args.readme, "w", encoding="utf-8", newline="\n") as fh:
        fh.write(updated)
    print("[OK] README metrics block regenerated.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
