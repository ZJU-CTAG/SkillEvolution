#!/usr/bin/env python3

from __future__ import annotations

import argparse
import csv
import gzip
import json
import math
from collections import Counter, defaultdict
from datetime import UTC, datetime
from pathlib import Path
from statistics import mean, median
from typing import Any


DATA_ROOT = Path(__file__).resolve().parents[2] / "data/collection"
DEFAULT_SKILLS_INPUT = DATA_ROOT / "filter-valid-skill-dirs" / "08_final_valid_skill_dirs.jsonl"
DEFAULT_COMMITS_INPUT = DATA_ROOT / "filter-valid-skill-dirs" / "07_valid_commit_evidence.jsonl"
DEFAULT_OUTPUT_DIR = Path(__file__).resolve().parents[2] / "results/rq12"

EVENT_BUCKETS: list[tuple[str, int, int | None]] = [
    ("<=5", 0, 5),
    ("6-10", 6, 10),
    ("11-20", 11, 20),
    ("21-50", 21, 50),
    ("51+", 51, None),
]

INTERVAL_BUCKETS: list[tuple[str, float, float | None]] = [
    ("<1 day", 0.0, 1.0),
    ("1-7 days", 1.0, 7.0),
    ("1-4 weeks", 7.0, 30.0),
    ("1-3 months", 30.0, 90.0),
    ("3+ months", 90.0, None),
]


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Plot evolution event-count and inter-event interval distributions for RQ1.2."
    )
    parser.add_argument("--skills-input", type=Path, default=DEFAULT_SKILLS_INPUT)
    parser.add_argument("--commits-input", type=Path, default=DEFAULT_COMMITS_INPUT)
    parser.add_argument("--output-dir", type=Path, default=DEFAULT_OUTPUT_DIR)
    parser.add_argument("--stats-output", type=Path)
    parser.add_argument("--from-stats", type=Path, help="Replot existing event and interval statistics")
    parser.add_argument("--event-csv-output", type=Path)
    parser.add_argument("--interval-csv-output", type=Path)
    parser.add_argument("--event-plot-stem", default="rq12_evolution_events_per_skill")
    parser.add_argument("--interval-plot-stem", default="rq12_inter_event_intervals")
    parser.add_argument("--combined-plot-stem", default="rq12_evolution_overview")
    parser.add_argument("--formats", default="png,pdf", help="Comma-separated plot formats. Default: png,pdf.")
    parser.add_argument("--dpi", type=int, default=300)
    parser.add_argument("--limit-skills", type=int, help="Optional skill row limit for debugging.")
    parser.add_argument("--no-progress", action="store_true")
    args = parser.parse_args()
    if args.skills_input == DEFAULT_SKILLS_INPUT and not args.skills_input.exists() and args.commits_input == DEFAULT_COMMITS_INPUT and not args.commits_input.exists():
        compressed_skills = DEFAULT_SKILLS_INPUT.with_suffix(".jsonl.gz")
        compressed_commits = DEFAULT_COMMITS_INPUT.with_suffix(".jsonl.gz")
        if compressed_skills.exists() and compressed_commits.exists():
            args.skills_input = compressed_skills
            args.commits_input = compressed_commits
    if args.stats_output is None:
        args.stats_output = args.output_dir / "rq12_skill_evolution_stats.json"
    if args.event_csv_output is None:
        args.event_csv_output = args.output_dir / "rq12_evolution_events_per_skill.csv"
    if args.interval_csv_output is None:
        args.interval_csv_output = args.output_dir / "rq12_inter_event_intervals.csv"
    return args


def read_jsonl(path: Path):
    if not path.exists():
        raise SystemExit(f"Input does not exist: {path}")
    opener = gzip.open if path.suffix == ".gz" else open
    with opener(path, "rt", encoding="utf-8") as handle:
        for line_number, line in enumerate(handle, start=1):
            line = line.strip()
            if not line:
                continue
            try:
                row = json.loads(line)
            except json.JSONDecodeError as exc:
                raise SystemExit(f"{path}:{line_number}: invalid JSON: {exc}") from exc
            if not isinstance(row, dict):
                raise SystemExit(f"{path}:{line_number}: expected JSON object")
            yield row


def skill_key(row: dict[str, Any]) -> tuple[str, str, str]:
    return (
        str(row.get("repo_name") or row.get("github_full_name") or ""),
        str(row.get("default_branch") or ""),
        str(row.get("skill_dir_path") or ""),
    )


def int_or_none(value: Any) -> int | None:
    try:
        parsed = int(value)
    except (TypeError, ValueError):
        return None
    return parsed if parsed >= 0 else None


def parse_time(value: Any) -> datetime | None:
    if not value:
        return None
    text = str(value)
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=UTC)
    return parsed.astimezone(UTC)


def bucket_count(value: int, buckets: list[tuple[str, int, int | None]]) -> str:
    for label, lower, upper in buckets:
        if value < lower:
            continue
        if upper is not None and value > upper:
            continue
        return label
    return buckets[-1][0]


def bucket_interval(days: float) -> str:
    for label, lower, upper in INTERVAL_BUCKETS:
        if days < lower:
            continue
        if upper is not None and days >= upper:
            continue
        return label
    return INTERVAL_BUCKETS[-1][0]


def percentile(sorted_values: list[float], q: float) -> float:
    if not sorted_values:
        return 0.0
    if len(sorted_values) == 1:
        return float(sorted_values[0])
    position = (len(sorted_values) - 1) * q
    lower = math.floor(position)
    upper = math.ceil(position)
    if lower == upper:
        return float(sorted_values[lower])
    weight = position - lower
    return float(sorted_values[lower] * (1 - weight) + sorted_values[upper] * weight)


def numeric_stats(values: list[float]) -> dict[str, Any]:
    sorted_values = sorted(values)
    if not sorted_values:
        return {
            "count": 0,
            "sum": 0,
            "min": 0,
            "p25": 0.0,
            "median": 0.0,
            "average": 0.0,
            "p75": 0.0,
            "p90": 0.0,
            "p95": 0.0,
            "p99": 0.0,
            "max": 0,
        }
    return {
        "count": len(sorted_values),
        "sum": float(sum(sorted_values)),
        "min": float(sorted_values[0]),
        "p25": percentile(sorted_values, 0.25),
        "median": float(median(sorted_values)),
        "average": float(mean(sorted_values)),
        "p75": percentile(sorted_values, 0.75),
        "p90": percentile(sorted_values, 0.90),
        "p95": percentile(sorted_values, 0.95),
        "p99": percentile(sorted_values, 0.99),
        "max": float(sorted_values[-1]),
    }


def ordered_bucket_rows(
    counts: Counter[str],
    *,
    total: int,
    bucket_labels: list[str],
) -> list[dict[str, Any]]:
    rows = []
    for label in bucket_labels:
        count = int(counts.get(label, 0))
        rows.append(
            {
                "bucket": label,
                "count": count,
                "share": count / total if total else 0.0,
                "percentage": count * 100.0 / total if total else 0.0,
            }
        )
    return rows


def load_skill_event_counts(
    path: Path,
    *,
    limit: int | None,
    no_progress: bool,
) -> tuple[dict[tuple[str, str, str], int], list[int]]:
    counts_by_skill: dict[tuple[str, str, str], int] = {}
    event_counts: list[int] = []
    for index, row in enumerate(read_jsonl(path), start=1):
        if limit is not None and index > limit:
            break
        count = int_or_none(row.get("valid_commit_count"))
        if count is None:
            continue
        key = skill_key(row)
        if not key[0]:
            continue
        counts_by_skill[key] = count
        event_counts.append(count)
        if not no_progress and index % 20_000 == 0:
            print(f"Loaded {index:,} skill rows", flush=True)
    return counts_by_skill, event_counts


def load_intervals(
    path: Path,
    *,
    target_skills: set[tuple[str, str, str]],
    no_progress: bool,
) -> tuple[list[float], dict[str, Any]]:
    events_by_skill: dict[tuple[str, str, str], dict[str, datetime]] = defaultdict(dict)
    scanned_rows = 0
    matched_rows = 0
    missing_time_rows = 0
    for row in read_jsonl(path):
        scanned_rows += 1
        key = skill_key(row)
        if key not in target_skills:
            continue
        matched_rows += 1
        committed_at = parse_time(row.get("committed_at"))
        if committed_at is None:
            missing_time_rows += 1
            continue
        commit_sha = str(row.get("commit_sha") or f"row-{matched_rows}")
        events_by_skill[key][commit_sha] = committed_at
        if not no_progress and scanned_rows % 100_000 == 0:
            print(f"Scanned {scanned_rows:,} commit rows; matched {matched_rows:,}", flush=True)

    intervals: list[float] = []
    skills_with_intervals = 0
    duplicate_or_unsorted_zero_intervals = 0
    for commits in events_by_skill.values():
        times = sorted(commits.values())
        if len(times) < 2:
            continue
        skills_with_intervals += 1
        for before, after in zip(times, times[1:]):
            delta_days = max(0.0, (after - before).total_seconds() / 86_400.0)
            if delta_days == 0:
                duplicate_or_unsorted_zero_intervals += 1
            intervals.append(delta_days)

    metadata = {
        "scanned_commit_rows": scanned_rows,
        "matched_commit_rows": matched_rows,
        "missing_time_rows": missing_time_rows,
        "skills_with_commit_times": len(events_by_skill),
        "skills_with_intervals": skills_with_intervals,
        "zero_day_intervals": duplicate_or_unsorted_zero_intervals,
    }
    return intervals, metadata


def write_json(path: Path, payload: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8") as handle:
        json.dump(payload, handle, ensure_ascii=False, indent=2, sort_keys=True)
        handle.write("\n")


def write_csv(path: Path, rows: list[dict[str, Any]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=["bucket", "count", "share", "percentage"])
        writer.writeheader()
        writer.writerows(rows)


def load_matplotlib():
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    from matplotlib.ticker import PercentFormatter

    return plt, PercentFormatter


EVENT_BAR_COLOR = "#4E79A7"
INTERVAL_BAR_COLOR = "#59A14F"
BAR_COLOR = EVENT_BAR_COLOR


def format_percentage_value(percentage: float) -> str:
    if 0 < percentage < 0.1:
        return "<0.1%"
    return f"{percentage:.1f}%"


def write_vertical_bar_plot(
    rows: list[dict[str, Any]],
    *,
    path: Path,
    ylabel: str,
    figsize: tuple[float, float],
    dpi: int,
    bar_width: float = 0.46,
    fixed_slots: int | None = None,
) -> None:
    plt, PercentFormatter = load_matplotlib()
    labels = [str(row["bucket"]) for row in rows]
    percentages = [float(row["percentage"]) for row in rows]
    slot_count = max(fixed_slots or len(labels), len(labels))
    offset = (slot_count - len(labels)) / 2.0
    x_positions = [offset + index for index in range(len(labels))]
    fig, ax = plt.subplots(figsize=figsize)
    bars = ax.bar(x_positions, percentages, color=BAR_COLOR, width=bar_width, edgecolor="white", linewidth=0.8)
    y_max = max(percentages) if percentages else 0.0
    ax.set_ylim(0, min(100.0, y_max * 1.22 + 2.0))
    ax.set_xlim(-0.5, slot_count - 0.5)
    ax.set_ylabel(ylabel, fontsize=8.5)
    ax.yaxis.set_major_formatter(PercentFormatter(xmax=100, decimals=0))
    ax.grid(axis="y", linestyle="--", linewidth=0.45, color="#D0D0D0", alpha=0.8)
    ax.set_axisbelow(True)
    ax.set_xticks(x_positions)
    ax.set_xticklabels(labels)
    ax.tick_params(axis="x", labelsize=7.2, rotation=28)
    ax.tick_params(axis="y", labelsize=7.2)
    for tick in ax.get_xticklabels():
        tick.set_horizontalalignment("right")
    for bar, percentage in zip(bars, percentages):
        label_y = percentage + max(y_max * 0.018, 0.45)
        ax.text(
            bar.get_x() + bar.get_width() / 2.0,
            label_y,
            format_percentage_value(percentage),
            ha="center",
            va="bottom",
            fontsize=6.6,
        )
    for spine in ("top", "right"):
        ax.spines[spine].set_visible(False)
    ax.spines["left"].set_color("#999999")
    ax.spines["bottom"].set_color("#999999")
    fig.tight_layout()
    path.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(path, dpi=dpi, bbox_inches="tight")
    plt.close(fig)


def write_combined_vertical_plot(
    *,
    event_rows: list[dict[str, Any]],
    interval_rows: list[dict[str, Any]],
    path: Path,
    dpi: int,
) -> None:
    plt, PercentFormatter = load_matplotlib()
    event_labels = [str(row["bucket"]) for row in event_rows]
    interval_labels = [str(row["bucket"]) for row in interval_rows]
    event_percentages = [float(row["percentage"]) for row in event_rows]
    interval_percentages = [float(row["percentage"]) for row in interval_rows]
    gap = 0.45
    event_x = list(range(len(event_labels)))
    interval_start = len(event_labels) + gap
    interval_x = [interval_start + index for index in range(len(interval_labels))]
    fig, ax = plt.subplots(figsize=(3.6, 2.75))
    event_bars = ax.bar(
        event_x,
        event_percentages,
        color=EVENT_BAR_COLOR,
        width=0.48,
        edgecolor="white",
        linewidth=0.8,
        label="Evolution events per skill",
    )
    interval_bars = ax.bar(
        interval_x,
        interval_percentages,
        color=INTERVAL_BAR_COLOR,
        width=0.48,
        edgecolor="white",
        linewidth=0.8,
        label="Inter-event intervals",
    )
    all_percentages = event_percentages + interval_percentages
    y_max = max(all_percentages) if all_percentages else 0.0
    ax.set_ylim(0, min(100.0, y_max * 1.2 + 2.0))
    ax.set_xlim(-0.65, interval_x[-1] + 0.65 if interval_x else len(event_x))
    ax.set_ylabel("Percentage (%)", fontsize=7.4)
    ax.yaxis.set_major_formatter(PercentFormatter(xmax=100, decimals=0))
    ax.grid(axis="y", linestyle="--", linewidth=0.45, color="#D0D0D0", alpha=0.8)
    ax.set_axisbelow(True)
    ax.set_xticks(event_x + interval_x)
    ax.set_xticklabels(event_labels + interval_labels)
    ax.tick_params(axis="x", labelsize=5.9, rotation=32)
    ax.tick_params(axis="y", labelsize=6.4)
    for tick in ax.get_xticklabels():
        tick.set_horizontalalignment("right")
    for bars, percentages in ((event_bars, event_percentages), (interval_bars, interval_percentages)):
        for bar, percentage in zip(bars, percentages):
            ax.text(
                bar.get_x() + bar.get_width() / 2.0,
                percentage + max(y_max * 0.018, 0.45),
                format_percentage_value(percentage),
                ha="center",
                va="bottom",
                fontsize=5.6,
            )
    group_y = -0.24
    ax.text(
        sum(event_x) / len(event_x),
        group_y,
        "(a) Event number",
        ha="center",
        va="top",
        fontsize=6.6,
        transform=ax.get_xaxis_transform(),
    )
    ax.text(
        sum(interval_x) / len(interval_x),
        group_y,
        "(b) Interval",
        ha="center",
        va="top",
        fontsize=6.6,
        transform=ax.get_xaxis_transform(),
    )
    ax.axvline(len(event_labels) - 0.5 + gap / 2.0, color="#D6D6D6", linewidth=0.8)
    ax.legend(
        loc="upper right",
        bbox_to_anchor=(1.0, 1.0),
        borderaxespad=0.0,
        frameon=False,
        fontsize=5.9,
        ncol=1,
        handlelength=1.2,
    )
    for spine in ("top", "right"):
        ax.spines[spine].set_visible(False)
    ax.spines["left"].set_color("#999999")
    ax.spines["bottom"].set_color("#999999")
    fig.subplots_adjust(left=0.15, right=0.98, bottom=0.30, top=0.97)
    path.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(path, dpi=dpi, bbox_inches="tight")
    plt.close(fig)


def write_plots(args: argparse.Namespace, stats: dict[str, Any]) -> list[str]:
    formats = [fmt.strip().lstrip(".") for fmt in args.formats.split(",") if fmt.strip()]
    outputs: list[str] = []
    for fmt in formats:
        event_path = args.output_dir / f"{args.event_plot_stem}.{fmt}"
        write_vertical_bar_plot(
            stats["event_count_distribution"],
            path=event_path,
            ylabel="Skills (%)",
            figsize=(4.5, 3.0),
            dpi=args.dpi,
            bar_width=0.42,
        )
        outputs.append(str(event_path))

        interval_path = args.output_dir / f"{args.interval_plot_stem}.{fmt}"
        write_vertical_bar_plot(
            stats["inter_event_interval_distribution"],
            path=interval_path,
            ylabel="Intervals (%)",
            figsize=(4.5, 3.0),
            dpi=args.dpi,
            bar_width=0.42,
        )
        outputs.append(str(interval_path))

        combined_path = args.output_dir / f"{args.combined_plot_stem}.{fmt}"
        write_combined_vertical_plot(
            event_rows=stats["event_count_distribution"],
            interval_rows=stats["inter_event_interval_distribution"],
            path=combined_path,
            dpi=args.dpi,
        )
        outputs.append(str(combined_path))
    return outputs


def main() -> None:
    args = parse_args()
    args.output_dir.mkdir(parents=True, exist_ok=True)
    summary = args.from_stats
    if not summary and not args.skills_input.exists() and not args.commits_input.exists():
        candidate = DATA_ROOT / "rq12_summary.json"
        if candidate.is_file():
            summary = candidate
    if not summary:
        missing = [str(p) for p in (args.skills_input, args.commits_input) if not p.is_file()]
        if missing:
            raise SystemExit("Missing " + ", ".join(missing) + ". Run filter_valid_skill_dirs.py or supply --from-stats.")
    if summary:
        print(write_plots(args, json.loads(summary.read_text(encoding="utf-8"))))
        return
    counts_by_skill, event_counts = load_skill_event_counts(
        args.skills_input,
        limit=args.limit_skills,
        no_progress=args.no_progress,
    )
    intervals, interval_metadata = load_intervals(
        args.commits_input,
        target_skills=set(counts_by_skill),
        no_progress=args.no_progress,
    )

    event_bucket_counts = Counter(bucket_count(value, EVENT_BUCKETS) for value in event_counts)
    interval_bucket_counts = Counter(bucket_interval(value) for value in intervals)
    stats = {
        "skills_input": str(args.skills_input),
        "commits_input": str(args.commits_input),
        "total_skills": len(event_counts),
        "total_evolution_events": sum(event_counts),
        "event_count_stats": numeric_stats([float(value) for value in event_counts]),
        "event_count_distribution": ordered_bucket_rows(
            event_bucket_counts,
            total=len(event_counts),
            bucket_labels=[label for label, _, _ in EVENT_BUCKETS],
        ),
        "interval_metadata": interval_metadata,
        "inter_event_interval_count": len(intervals),
        "inter_event_interval_days_stats": numeric_stats(intervals),
        "inter_event_interval_distribution": ordered_bucket_rows(
            interval_bucket_counts,
            total=len(intervals),
            bucket_labels=[label for label, _, _ in INTERVAL_BUCKETS],
        ),
    }
    write_json(args.stats_output, stats)
    write_csv(args.event_csv_output, stats["event_count_distribution"])
    write_csv(args.interval_csv_output, stats["inter_event_interval_distribution"])
    plot_outputs = write_plots(args, stats)
    print(
        json.dumps(
            {
                "stats_output": str(args.stats_output),
                "event_csv_output": str(args.event_csv_output),
                "interval_csv_output": str(args.interval_csv_output),
                "plot_outputs": plot_outputs,
                "total_skills": stats["total_skills"],
                "total_evolution_events": stats["total_evolution_events"],
                "event_count_stats": stats["event_count_stats"],
                "interval_metadata": stats["interval_metadata"],
                "inter_event_interval_count": stats["inter_event_interval_count"],
                "inter_event_interval_days_stats": stats["inter_event_interval_days_stats"],
            },
            ensure_ascii=False,
            indent=2,
        )
    )


if __name__ == "__main__":
    main()
