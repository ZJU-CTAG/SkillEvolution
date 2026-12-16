#!/usr/bin/env python3

from __future__ import annotations

import argparse
import csv
import json
import math
from collections import Counter, defaultdict
from datetime import UTC, datetime
from itertools import combinations
from pathlib import Path
from typing import Any


ROOT = Path(__file__).resolve().parents[2]
DATA_ROOT = ROOT / "data"
DEFAULT_ANNOTATIONS_INPUT = DATA_ROOT / "rqs/final_pattern_motivation_label_results.jsonl"
DEFAULT_OUTPUT_DIR = ROOT / "results/rq234"

EXCLUDED_MAIN_STATUS_PAIRS = {
    ("not_found", "not_found"),
    ("no_parent", "ok"),
    ("no_parent", "not_found"),
}

WHY_TO_TOP_LEVEL = {
    "Corrective Maintenance": "Corrective",
    "Functionality Completion": "Corrective",
    "Functionality Correction": "Corrective",
    "Reliability Enhancement": "Corrective",
    "Ambiguity Clarification": "Corrective",
    "Controllability Enhancement": "Corrective",
    "Validation Enhancement": "Corrective",
    "Adaptive Maintenance": "Adaptive",
    "Tooling Alignment": "Adaptive",
    "Environment Alignment": "Adaptive",
    "Target Alignment": "Adaptive",
    "Perfective Maintenance": "Perfective",
    "Capability Improvement": "Perfective",
    "Workflow Improvement": "Perfective",
    "Performance Optimization": "Perfective",
    "Completeness Improvement": "Perfective",
    "Knowledge Improvement": "Perfective",
    "Resource Refinement": "Perfective",
    "Continuity Improvement": "Perfective",
    "Usability Improvement": "Perfective",
    "Conciseness Improvement": "Perfective",
    "Readability Improvement": "Perfective",
    "Retrieval Improvement": "Perfective",
    "Preventive Maintenance": "Preventive",
    "Risk Reduction": "Preventive",
    "Security Enhancement": "Preventive",
    "Robustness Enhancement": "Preventive",
    "Maintainability Improvement": "Preventive",
    "Traceability Enhancement": "Preventive",
    "Artifact Simplification": "Preventive",
    "Evaluation Enhancement": "Preventive",
}
TOP_LEVEL_ORDER = ["Corrective", "Adaptive", "Perfective", "Preventive", "Other"]


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description='Summarize and plot RQ2/RQ3/RQ4 skill evolution annotations.')
    parser.add_argument("--annotations-input", type=Path, default=DEFAULT_ANNOTATIONS_INPUT)
    parser.add_argument("--target-skills-input", type=Path)
    parser.add_argument("--all-skills-input", type=Path)
    parser.add_argument("--versions-input", type=Path)
    parser.add_argument("--output-dir", type=Path, default=DEFAULT_OUTPUT_DIR)
    parser.add_argument("--stats-output", type=Path)
    parser.add_argument("--formats", default="png,pdf")
    parser.add_argument("--dpi", type=int, default=300)
    parser.add_argument("--top-n", type=int, default=20)
    parser.add_argument(
        "--skip-version-population-scan",
        action="store_true",
        help="Skip exact target candidate row counting from versions input.",
    )
    args = parser.parse_args()
    if args.stats_output is None:
        args.stats_output = args.output_dir / "rq234_annotation_stats.json"
    return args


def iso_now() -> str:
    return datetime.now(UTC).isoformat().replace("+00:00", "Z")


def read_jsonl(path: Path):
    if not path.exists():
        raise SystemExit(f"Input does not exist: {path}")
    with path.open("r", encoding="utf-8") as handle:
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


def write_json(path: Path, payload: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8") as handle:
        json.dump(payload, handle, ensure_ascii=False, indent=2, sort_keys=True)
        handle.write("\n")


def write_csv(path: Path, rows: list[dict[str, Any]], fieldnames: list[str] | None = None) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    if fieldnames is None:
        keys: list[str] = []
        for row in rows:
            for key in row:
                if key not in keys:
                    keys.append(key)
        fieldnames = keys
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)


def skill_key(row: dict[str, Any]) -> tuple[str, str, str]:
    return (
        str(row.get("repo_name") or row.get("github_full_name") or ""),
        str(row.get("default_branch") or ""),
        str(row.get("skill_dir_path") or ""),
    )


def branchless_skill_key(row: dict[str, Any]) -> tuple[str, str]:
    return (
        str(row.get("repo_name") or row.get("github_full_name") or ""),
        str(row.get("skill_dir_path") or ""),
    )


def event_key(row: dict[str, Any]) -> tuple[str, str, str, str]:
    return (*skill_key(row), str(row.get("commit_sha") or ""))


def load_target_filter(path: Path | None) -> dict[str, Any] | None:
    if path is None:
        return None
    exact_keys: set[tuple[str, str, str]] = set()
    branchless_keys: set[tuple[str, str]] = set()
    for row in read_jsonl(path):
        repo_name = str(row.get("repo_name") or row.get("github_full_name") or "")
        if not repo_name:
            continue
        default_branch = str(row.get("default_branch") or "")
        skill_dir_path = str(row.get("skill_dir_path") or "")
        if default_branch:
            exact_keys.add((repo_name, default_branch, skill_dir_path))
        branchless_keys.add((repo_name, skill_dir_path))
    return {
        "exact_keys": exact_keys,
        "branchless_keys": branchless_keys,
        "target_skill_dirs": len(branchless_keys),
    }


def matches_target_filter(row: dict[str, Any], target_filter: dict[str, Any] | None) -> bool:
    if target_filter is None:
        return True
    key = skill_key(row)
    if key in target_filter["exact_keys"]:
        return True
    return (key[0], key[2]) in target_filter["branchless_keys"]


def skill_file_status_pair(file_version: dict[str, Any]) -> tuple[str | None, str | None]:
    before = file_version.get("before") if isinstance(file_version.get("before"), dict) else {}
    after = file_version.get("after") if isinstance(file_version.get("after"), dict) else {}
    return before.get("status"), after.get("status")


def input_row_is_candidate(row: dict[str, Any]) -> tuple[bool, int]:
    file_versions = [
        file_version
        for file_version in row.get("skill_file_versions") or []
        if isinstance(file_version, dict)
    ]
    if not file_versions:
        return True, 0
    included = [
        file_version
        for file_version in file_versions
        if skill_file_status_pair(file_version) not in EXCLUDED_MAIN_STATUS_PAIRS
    ]
    return bool(included), len(file_versions) - len(included)


def list_labels(value: Any) -> list[str]:
    if isinstance(value, list):
        labels = [str(item).strip() for item in value if str(item).strip()]
    elif value:
        labels = [str(value).strip()]
    else:
        labels = []
    return labels or ["unknown"]


def component_labels(change: dict[str, Any]) -> tuple[str, str | None, str]:
    component = str(change.get("component") or "unknown").strip().lower() or "unknown"
    raw_subcomponent = change.get("subcomponent")
    subcomponent = str(raw_subcomponent).strip().lower() if raw_subcomponent else None
    if "." in component and not subcomponent:
        component, subcomponent = component.split(".", 1)
    detailed = f"{component}.{subcomponent}" if subcomponent else component
    return component, subcomponent, detailed


def top_level_why(label: str) -> str:
    return WHY_TO_TOP_LEVEL.get(label, "Other")


def counter_rows(counter: Counter[str], total: int | None = None, key_name: str = "label") -> list[dict[str, Any]]:
    denominator = total if total is not None else sum(counter.values())
    return [
        {
            key_name: key,
            "count": int(count),
            "share": count / denominator if denominator else 0.0,
            "percentage": count * 100.0 / denominator if denominator else 0.0,
        }
        for key, count in sorted(counter.items(), key=lambda item: (-item[1], item[0]))
    ]


def compact_rows(counter: Counter[str], *, top_n: int, key_name: str = "label") -> list[dict[str, Any]]:
    total = sum(counter.values())
    items = sorted(counter.items(), key=lambda item: (-item[1], item[0]))
    rows = [
        {
            key_name: key,
            "count": int(count),
            "share": count / total if total else 0.0,
            "percentage": count * 100.0 / total if total else 0.0,
        }
        for key, count in items[:top_n]
    ]
    other_count = sum(count for _, count in items[top_n:])
    if other_count:
        rows.append(
            {
                key_name: "Other",
                "count": int(other_count),
                "share": other_count / total if total else 0.0,
                "percentage": other_count * 100.0 / total if total else 0.0,
            }
        )
    return rows


def load_population_stats(
    *,
    target_skills_input: Path,
    all_skills_input: Path,
    versions_input: Path,
    scan_versions: bool,
) -> dict[str, Any]:
    target_rows = 0
    target_total_valid_commit_rows = 0
    target_total_commit_rows = 0
    for row in read_jsonl(target_skills_input):
        target_rows += 1
        target_total_valid_commit_rows += int(
            row.get("valid_commit_count_08")
            or row.get("total_valid_commit_rows")
            or row.get("valid_commit_count")
            or 0
        )
        target_total_commit_rows += int(row.get("commit_count_08") or row.get("commit_count") or 0)

    all_rows = 0
    all_total_events = 0
    for row in read_jsonl(all_skills_input):
        all_rows += 1
        all_total_events += int(row.get("valid_commit_count") or row.get("valid_commit_count_08") or 0)

    population: dict[str, Any] = {
        "target_skills_input": str(target_skills_input),
        "target_total_skill_dirs": target_rows,
        "target_total_valid_commit_rows_from_skill_file": target_total_valid_commit_rows,
        "target_total_commit_rows_from_skill_file": target_total_commit_rows,
        "all_skills_input": str(all_skills_input),
        "all_total_skill_dirs": all_rows,
        "all_total_evolution_units": all_total_events,
        "versions_input": str(versions_input),
    }

    if not scan_versions:
        return population

    target_filter = load_target_filter(target_skills_input)
    scanned_rows = 0
    target_matched_rows = 0
    candidate_rows = 0
    excluded_rows = 0
    excluded_skill_file_versions = 0
    candidate_skills: set[tuple[str, str, str]] = set()
    for row in read_jsonl(versions_input):
        scanned_rows += 1
        if not matches_target_filter(row, target_filter):
            continue
        target_matched_rows += 1
        is_candidate, excluded_versions = input_row_is_candidate(row)
        excluded_skill_file_versions += excluded_versions
        if not is_candidate:
            excluded_rows += 1
            continue
        candidate_rows += 1
        candidate_skills.add(skill_key(row))

    population.update(
        {
            "versions_scanned_rows": scanned_rows,
            "target_matched_version_rows": target_matched_rows,
            "target_candidate_evolution_units_from_versions": candidate_rows,
            "target_candidate_skill_dirs_from_versions": len(candidate_skills),
            "target_excluded_version_rows": excluded_rows,
            "target_excluded_skill_file_versions": excluded_skill_file_versions,
        }
    )
    return population


def load_annotation_stats(path: Path, *, top_n: int) -> dict[str, Any]:
    input_rows = 0
    json_event_keys: set[tuple[str, str, str, str]] = set()
    annotated_skills: set[tuple[str, str, str]] = set()
    skills_with_components: set[tuple[str, str, str]] = set()
    events_with_components: set[tuple[str, str, str, str]] = set()
    fully_labeled_events: set[tuple[str, str, str, str]] = set()

    what_status_counter: Counter[str] = Counter()
    how_why_status_counter: Counter[str] = Counter()
    component_counter: Counter[str] = Counter()
    detailed_component_counter: Counter[str] = Counter()
    component_event_counter: Counter[str] = Counter()
    detailed_component_event_counter: Counter[str] = Counter()
    how_counter: Counter[str] = Counter()
    why_counter: Counter[str] = Counter()
    why_top_counter: Counter[str] = Counter()
    component_how_counter: Counter[tuple[str, str]] = Counter()
    component_why_counter: Counter[tuple[str, str]] = Counter()
    component_top_why_counter: Counter[tuple[str, str]] = Counter()
    cochange_counter: Counter[tuple[str, str]] = Counter()
    detailed_cochange_counter: Counter[tuple[str, str]] = Counter()
    component_level_changes = 0
    fully_labeled_component_changes = 0
    components_missing_how = 0
    components_missing_why = 0
    component_count_by_event: Counter[int] = Counter()

    for row in read_jsonl(path):
        input_rows += 1
        key = event_key(row)
        skill = skill_key(row)
        json_event_keys.add(key)
        annotated_skills.add(skill)
        what_status_counter[str(row.get("what_status") or "missing")] += 1
        how_why_status_counter[str(row.get("how_why_status") or "missing")] += 1

        changes = [change for change in row.get("changed_components") or [] if isinstance(change, dict)]
        component_count_by_event[len(changes)] += 1
        if changes:
            events_with_components.add(key)
            skills_with_components.add(skill)

        event_components: set[str] = set()
        event_detailed_components: set[str] = set()
        event_fully_labeled = True
        for change in changes:
            component_level_changes += 1
            component, _subcomponent, detailed = component_labels(change)
            how_labels = list_labels(change.get("how") or change.get("base_how"))
            why_labels = list_labels(change.get("why") or change.get("base_why"))
            if how_labels == ["unknown"]:
                components_missing_how += 1
                event_fully_labeled = False
            if why_labels == ["unknown"]:
                components_missing_why += 1
                event_fully_labeled = False

            component_counter[component] += 1
            detailed_component_counter[detailed] += 1
            event_components.add(component)
            event_detailed_components.add(detailed)

            if how_labels == ["unknown"] or why_labels == ["unknown"]:
                continue
            for how in how_labels:
                how_counter[how] += 1
                component_how_counter[(component, how)] += 1
            for why in why_labels:
                why_counter[why] += 1
                top = top_level_why(why)
                why_top_counter[top] += 1
                component_why_counter[(component, why)] += 1
                component_top_why_counter[(component, top)] += 1

            if component != "unknown" and how_labels != ["unknown"] and why_labels != ["unknown"]:
                fully_labeled_component_changes += 1

        for component in event_components:
            component_event_counter[component] += 1
        for detailed_component in event_detailed_components:
            detailed_component_event_counter[detailed_component] += 1

        if changes and event_fully_labeled:
            fully_labeled_events.add(key)

        for left, right in combinations(sorted(event_components), 2):
            cochange_counter[(left, right)] += 1
        for left, right in combinations(sorted(event_detailed_components), 2):
            detailed_cochange_counter[(left, right)] += 1

    component_total = sum(component_counter.values())
    event_total = len(json_event_keys)
    multi_component_event_count = sum(
        count for component_count, count in component_count_by_event.items() if component_count >= 2
    )
    component_how_rows = []
    for (component, how), count in sorted(component_how_counter.items(), key=lambda item: (-item[1], item[0])):
        component_total_for_label = component_counter[component]
        component_how_rows.append(
            {
                "component": component,
                "how": how,
                "count": int(count),
                "component_total": int(component_total_for_label),
                "share_within_component": count / component_total_for_label if component_total_for_label else 0.0,
                "share_of_all_component_changes": count / component_total if component_total else 0.0,
            }
        )

    component_why_rows = []
    for (component, why), count in sorted(component_why_counter.items(), key=lambda item: (-item[1], item[0])):
        component_total_for_label = component_counter[component]
        component_why_rows.append(
            {
                "component": component,
                "why": why,
                "top_level": top_level_why(why),
                "count": int(count),
                "component_total": int(component_total_for_label),
                "share_within_component": count / component_total_for_label if component_total_for_label else 0.0,
                "share_of_all_component_changes": count / component_total if component_total else 0.0,
            }
        )

    top_cochange_rows = [
        {
            "left_component": left,
            "right_component": right,
            "count": int(count),
            "share_of_evolution_units": count / event_total if event_total else 0.0,
            "share_of_multi_component_units": count / multi_component_event_count
            if multi_component_event_count
            else 0.0,
        }
        for (left, right), count in sorted(cochange_counter.items(), key=lambda item: (-item[1], item[0]))
    ]
    detailed_cochange_rows = [
        {
            "left_component": left,
            "right_component": right,
            "count": int(count),
            "share_of_evolution_units": count / event_total if event_total else 0.0,
            "share_of_multi_component_units": count / multi_component_event_count
            if multi_component_event_count
            else 0.0,
        }
        for (left, right), count in sorted(
            detailed_cochange_counter.items(), key=lambda item: (-item[1], item[0])
        )
    ]

    return {
        "summary": {
            "annotation_input_rows": input_rows,
            "unique_annotated_skill_dirs": len(annotated_skills),
            "repositories": len({k[0] for k in annotated_skills}),
            "unique_annotated_evolution_units": len(json_event_keys),
            "skill_dirs_with_any_component_labels": len(skills_with_components),
            "evolution_units_with_any_component_labels": len(events_with_components),
            "fully_labeled_evolution_units": len(fully_labeled_events),
            "component_level_changes": component_level_changes,
            "fully_labeled_component_changes": fully_labeled_component_changes,
            "components_missing_how": components_missing_how,
            "components_missing_why": components_missing_why,
            "multi_component_evolution_units": multi_component_event_count,
            "multi_component_evolution_unit_share": multi_component_event_count / event_total
            if event_total
            else 0.0,
            "what_status_counts": dict(sorted(what_status_counter.items())),
            "how_why_status_counts": dict(sorted(how_why_status_counter.items())),
            "component_count_by_event": {
                str(key): int(value) for key, value in sorted(component_count_by_event.items())
            },
        },
        "component_distribution": counter_rows(component_counter, component_total, "component"),
        "detailed_component_distribution": counter_rows(
            detailed_component_counter, component_total, "component"
        ),
        "component_event_distribution": counter_rows(
            component_event_counter, event_total, "component"
        ),
        "detailed_component_event_distribution": counter_rows(
            detailed_component_event_counter, event_total, "component"
        ),
        "how_distribution": counter_rows(how_counter, sum(how_counter.values()), "how"),
        "why_distribution": counter_rows(why_counter, sum(why_counter.values()), "why"),
        "top_level_motivation_distribution": [
            {
                "top_level": label,
                "count": int(why_top_counter.get(label, 0)),
                "share": why_top_counter.get(label, 0) / sum(why_top_counter.values())
                if sum(why_top_counter.values())
                else 0.0,
                "percentage": why_top_counter.get(label, 0) * 100.0 / sum(why_top_counter.values())
                if sum(why_top_counter.values())
                else 0.0,
            }
            for label in TOP_LEVEL_ORDER
            if why_top_counter.get(label, 0)
        ],
        "component_how_distribution": component_how_rows,
        "component_why_distribution": component_why_rows,
        "component_cochange": top_cochange_rows,
        "detailed_component_cochange": detailed_cochange_rows,
        "plot_rows": {
            "modified_component_distribution": compact_rows(
                detailed_component_counter, top_n=top_n, key_name="component"
            ),
            "how_distribution": compact_rows(how_counter, top_n=top_n, key_name="how"),
            "fine_grained_motivation_distribution": compact_rows(
                why_counter, top_n=top_n, key_name="why"
            ),
        },
        "raw_counters": {
            "component": component_counter,
            "detailed_component": detailed_component_counter,
            "component_event": component_event_counter,
            "how": how_counter,
            "why": why_counter,
            "why_top": why_top_counter,
            "component_how": component_how_counter,
            "cochange": cochange_counter,
        },
    }


def load_matplotlib():
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    from matplotlib.ticker import PercentFormatter

    return plt, PercentFormatter


def save_figure(
    fig: Any,
    stem: Path,
    formats: list[str],
    *,
    dpi: int,
    pad_inches: float = 0.1,
) -> list[str]:
    outputs = []
    stem.parent.mkdir(parents=True, exist_ok=True)
    for fmt in formats:
        output = stem.with_suffix(f".{fmt}")
        fig.savefig(output, dpi=dpi, bbox_inches="tight", pad_inches=pad_inches)
        outputs.append(str(output))
    return outputs


def plot_horizontal_distribution(
    rows: list[dict[str, Any]],
    *,
    key_name: str,
    title: str,
    xlabel: str,
    stem: Path,
    formats: list[str],
    dpi: int,
    color: str,
) -> list[str]:
    plt, PercentFormatter = load_matplotlib()
    rows = list(reversed(rows))
    labels = [row[key_name] for row in rows]
    values = [row["share"] for row in rows]
    counts = [row["count"] for row in rows]
    fig_height = max(4.2, 0.36 * len(rows) + 1.4)
    fig, ax = plt.subplots(figsize=(8.8, fig_height))
    bars = ax.barh(labels, values, color=color, edgecolor="white", linewidth=0.8)
    ax.xaxis.set_major_formatter(PercentFormatter(1.0))
    ax.set_xlabel(xlabel)
    ax.set_title(title, pad=12, fontweight="bold")
    ax.grid(axis="x", color="#d0d0d0", linewidth=0.7, alpha=0.7)
    ax.set_axisbelow(True)
    for spine in ("top", "right"):
        ax.spines[spine].set_visible(False)
    ax.spines["left"].set_color("#999999")
    ax.spines["bottom"].set_color("#999999")
    xmax = max(values + [0.05]) * 1.24
    ax.set_xlim(0, min(1.0, xmax))
    for bar, value, count in zip(bars, values, counts):
        ax.text(
            bar.get_width() + ax.get_xlim()[1] * 0.01,
            bar.get_y() + bar.get_height() / 2,
            f"{value * 100:.1f}% ({count:,})",
            va="center",
            fontsize=8.5,
        )
    fig.tight_layout()
    outputs = save_figure(fig, stem, formats, dpi=dpi, pad_inches=0)
    plt.close(fig)
    return outputs


MAJOR_COMPONENT_COLORS = {
    "workflow": "#4E79A7",
    "knowledge": "#59A14F",
    "metadata": "#B07AA1",
    "resources": "#9C755F",
    "others": "#BAB0AC",
}


def compact_percentage(value: float) -> str:
    percentage = value * 100.0
    if 0 < percentage < 0.1:
        return "<0.1%"
    return f"{percentage:.1f}%"


def adjust_callout_positions(
    items: list[dict[str, Any]],
    *,
    min_gap: float = 0.14,
    lower: float = -0.95,
    upper: float = 0.95,
) -> None:
    if not items:
        return
    items.sort(key=lambda item: item["text_y"])
    for index in range(1, len(items)):
        previous = items[index - 1]
        current = items[index]
        if current["text_y"] - previous["text_y"] < min_gap:
            current["text_y"] = previous["text_y"] + min_gap
    overflow = items[-1]["text_y"] - upper
    if overflow > 0:
        for item in items:
            item["text_y"] -= overflow
    underflow = lower - items[0]["text_y"]
    if underflow > 0:
        for item in items:
            item["text_y"] += underflow


def major_component_of(component: str) -> str:
    return component.split(".", 1)[0] if "." in component else component


def detailed_component_label(component: str) -> str:
    return component.replace(".", ".\n", 1)


def plot_major_component_pie(
    rows: list[dict[str, Any]],
    *,
    stem: Path,
    formats: list[str],
    dpi: int,
) -> list[str]:
    plt, _PercentFormatter = load_matplotlib()
    labels = [str(row["component"]) for row in rows]
    values = [float(row["share"]) for row in rows]
    counts = [int(row["count"]) for row in rows]
    colors = [MAJOR_COMPONENT_COLORS.get(label, "#999999") for label in labels]
    fig, ax = plt.subplots(figsize=(6.6, 3.55))
    wedges, _texts = ax.pie(
        values,
        colors=colors,
        startangle=88,
        counterclock=False,
        radius=0.50,
        wedgeprops={"edgecolor": "white", "linewidth": 0.85},
    )

    for wedge, label, value in zip(wedges, labels, values):
        angle = (wedge.theta1 + wedge.theta2) / 2.0
        x = math.cos(math.radians(angle))
        y = math.sin(math.radians(angle))
        if value >= 0.035:
            ax.text(
                0.30 * x,
                0.30 * y,
                compact_percentage(value),
                ha="center",
                va="center",
                fontsize=7.5,
                color="white",
                fontweight="bold",
            )
            continue

    legend_labels = [
        f"{label}: {compact_percentage(value)} ({count:,})"
        for label, value, count in zip(labels, values, counts)
    ]
    ax.legend(
        wedges,
        legend_labels,
        loc="center left",
        bbox_to_anchor=(1.02, 0.5),
        frameon=False,
        fontsize=7.5,
        handlelength=0.9,
        handletextpad=0.45,
        labelspacing=0.48,
    )
    ax.set_aspect("equal", adjustable="box")
    ax.set_xlim(-0.98, 0.98)
    ax.set_ylim(-0.60, 0.60)
    fig.subplots_adjust(left=0.03, right=0.52, top=0.99, bottom=0.01)
    outputs = save_figure(fig, stem, formats, dpi=dpi, pad_inches=0)
    plt.close(fig)
    return outputs


def plot_detailed_component_bar(
    rows: list[dict[str, Any]],
    *,
    stem: Path,
    formats: list[str],
    dpi: int,
) -> list[str]:
    plt, PercentFormatter = load_matplotlib()
    labels = [str(row["component"]) for row in rows]
    values = [float(row["share"]) for row in rows]
    colors = [
        MAJOR_COMPONENT_COLORS.get(major_component_of(label), "#999999") for label in labels
    ]
    x_positions = list(range(len(labels)))
    fig, ax = plt.subplots(figsize=(7.4, 3.7))
    bars = ax.bar(
        x_positions,
        values,
        color=colors,
        width=0.58,
        edgecolor="white",
        linewidth=0.75,
    )
    ax.yaxis.set_major_formatter(PercentFormatter(1.0))
    ax.set_ylabel("Share of component-level changes", fontsize=11.0)
    ax.set_title("Fine-grained components", fontsize=12, fontweight="bold", pad=6)
    ax.grid(axis="y", color="#d0d0d0", linewidth=0.6, alpha=0.75)
    ax.set_axisbelow(True)
    ymax = max(values + [0.05]) * 1.25
    ax.set_ylim(0, min(1.0, ymax))
    ax.set_xticks(x_positions)
    ax.set_xticklabels(
        [detailed_component_label(label) for label in labels],
        rotation=42,
        ha="right",
        fontsize=9.2,
    )
    ax.tick_params(axis="y", labelsize=10.0)
    for spine in ("top", "right"):
        ax.spines[spine].set_visible(False)
    ax.spines["left"].set_color("#999999")
    ax.spines["bottom"].set_color("#999999")
    for bar, value in zip(bars, values):
        ax.text(
            bar.get_x() + bar.get_width() / 2.0,
            bar.get_height() + ax.get_ylim()[1] * 0.012,
            compact_percentage(value),
            ha="center",
            va="bottom",
            fontsize=8.8,
        )
    fig.tight_layout()
    outputs = save_figure(fig, stem, formats, dpi=dpi)
    plt.close(fig)
    return outputs


def plot_top_level_motivation(
    rows: list[dict[str, Any]],
    *,
    stem: Path,
    formats: list[str],
    dpi: int,
) -> list[str]:
    plt, PercentFormatter = load_matplotlib()
    labels = [row["top_level"] for row in rows]
    values = [row["share"] for row in rows]
    counts = [row["count"] for row in rows]
    colors = ["#D55E00", "#0072B2", "#009E73", "#CC79A7", "#7F7F7F"][: len(rows)]
    fig, ax = plt.subplots(figsize=(7.2, 4.4))
    bars = ax.bar(labels, values, color=colors, edgecolor="white", linewidth=0.8)
    ax.yaxis.set_major_formatter(PercentFormatter(1.0))
    ax.set_ylabel("Share of motivation labels")
    ax.set_title("Top-Level Evolution Motivations", pad=12, fontweight="bold")
    ax.grid(axis="y", color="#d0d0d0", linewidth=0.7, alpha=0.7)
    ax.set_axisbelow(True)
    for spine in ("top", "right"):
        ax.spines[spine].set_visible(False)
    ymax = max(values + [0.05]) * 1.24
    ax.set_ylim(0, min(1.0, ymax))
    for bar, value, count in zip(bars, values, counts):
        ax.text(
            bar.get_x() + bar.get_width() / 2,
            bar.get_height() + ax.get_ylim()[1] * 0.015,
            f"{value * 100:.1f}%\n{count:,}",
            ha="center",
            va="bottom",
            fontsize=8.5,
        )
    fig.tight_layout()
    outputs = save_figure(fig, stem, formats, dpi=dpi)
    plt.close(fig)
    return outputs


def plot_cochange_heatmap(
    *,
    component_event_distribution: list[dict[str, Any]],
    cochange_rows: list[dict[str, Any]],
    stem: Path,
    formats: list[str],
    dpi: int,
) -> list[str]:
    plt, _PercentFormatter = load_matplotlib()
    labels = [row["component"] for row in component_event_distribution]
    labels = labels[:8]
    index = {label: pos for pos, label in enumerate(labels)}
    matrix = [[0 for _ in labels] for _ in labels]
    component_event_counts = {
        row["component"]: int(row["count"]) for row in component_event_distribution if row["component"] in index
    }
    for label, count in component_event_counts.items():
        matrix[index[label]][index[label]] = count
    for row in cochange_rows:
        left = row["left_component"]
        right = row["right_component"]
        if left not in index or right not in index:
            continue
        i = index[left]
        j = index[right]
        matrix[i][j] = int(row["count"])
        matrix[j][i] = int(row["count"])

    fig, ax = plt.subplots(figsize=(6.8, 5.8))
    image = ax.imshow(matrix, cmap="YlGnBu")
    ax.set_xticks(range(len(labels)), labels=labels, rotation=35, ha="right")
    ax.set_yticks(range(len(labels)), labels=labels)
    ax.set_title("Component Co-Change Matrix", pad=12, fontweight="bold")
    for i, row in enumerate(matrix):
        for j, value in enumerate(row):
            if value:
                ax.text(j, i, f"{value:,}", ha="center", va="center", fontsize=8)
    fig.colorbar(image, ax=ax, fraction=0.046, pad=0.04, label="Evolution units")
    fig.tight_layout()
    outputs = save_figure(fig, stem, formats, dpi=dpi)
    plt.close(fig)
    return outputs


def plot_how_by_component(
    rows: list[dict[str, Any]],
    component_distribution: list[dict[str, Any]],
    how_distribution: list[dict[str, Any]],
    *,
    stem: Path,
    formats: list[str],
    dpi: int,
) -> list[str]:
    plt, PercentFormatter = load_matplotlib()
    components = [row["component"] for row in component_distribution[:8]]
    top_hows = [row["how"] for row in how_distribution[:7]]
    counts: dict[tuple[str, str], int] = defaultdict(int)
    component_totals: Counter[str] = Counter()
    for row in rows:
        component = row["component"]
        how = row["how"]
        count = int(row["count"])
        counts[(component, how)] += count
        component_totals[component] += count

    series = top_hows + ["Other"]
    colors = ["#4C78A8", "#F58518", "#54A24B", "#E45756", "#72B7B2", "#B279A2", "#FF9DA6", "#9D755D"]
    fig, ax = plt.subplots(figsize=(9.6, 5.0))
    bottoms = [0.0 for _ in components]
    for color, how in zip(colors, series):
        values = []
        for component in components:
            if how == "Other":
                value = sum(
                    count
                    for (comp, label), count in counts.items()
                    if comp == component and label not in top_hows
                )
            else:
                value = counts.get((component, how), 0)
            total = component_totals[component]
            values.append(value / total if total else 0.0)
        ax.bar(components, values, bottom=bottoms, label=how, color=color, edgecolor="white", linewidth=0.5)
        bottoms = [bottom + value for bottom, value in zip(bottoms, values)]

    ax.yaxis.set_major_formatter(PercentFormatter(1.0))
    ax.set_ylabel("Share within component")
    ax.set_title("Change Patterns by Modified Component", pad=12, fontweight="bold")
    ax.tick_params(axis="x", rotation=25)
    ax.grid(axis="y", color="#d0d0d0", linewidth=0.7, alpha=0.7)
    ax.set_axisbelow(True)
    for spine in ("top", "right"):
        ax.spines[spine].set_visible(False)
    ax.legend(loc="center left", bbox_to_anchor=(1.01, 0.5), frameon=False)
    fig.tight_layout()
    outputs = save_figure(fig, stem, formats, dpi=dpi)
    plt.close(fig)
    return outputs


def plot_component_label_heatmap(
    rows: list[dict[str, Any]],
    component_distribution: list[dict[str, Any]],
    label_distribution: list[dict[str, Any]],
    *,
    label_key: str,
    title: str,
    stem: Path,
    formats: list[str],
    dpi: int,
) -> list[str]:
    plt, PercentFormatter = load_matplotlib()
    components = [row["component"] for row in component_distribution]
    labels = [row[label_key] for row in label_distribution]
    component_index = {label: index for index, label in enumerate(components)}
    label_index = {label: index for index, label in enumerate(labels)}
    matrix = [[0.0 for _ in labels] for _ in components]
    counts = [[0 for _ in labels] for _ in components]
    for row in rows:
        component = row["component"]
        label = row[label_key]
        if component not in component_index or label not in label_index:
            continue
        i = component_index[component]
        j = label_index[label]
        matrix[i][j] = float(row.get("share_within_component") or 0.0)
        counts[i][j] = int(row.get("count") or 0)

    fig_width = max(12.0, min(24.0, 0.36 * len(labels) + 5.0))
    fig_height = max(4.4, 0.6 * len(components) + 2.0)
    fig, ax = plt.subplots(figsize=(fig_width, fig_height))
    image = ax.imshow(matrix, cmap="YlGnBu", aspect="auto", vmin=0.0)
    ax.set_xticks(range(len(labels)), labels=labels, rotation=70, ha="right", fontsize=8)
    ax.set_yticks(range(len(components)), labels=components)
    ax.set_title(title, pad=12, fontweight="bold")
    ax.set_xlabel(label_key)
    ax.set_ylabel("component")
    colorbar = fig.colorbar(image, ax=ax, fraction=0.025, pad=0.02)
    colorbar.ax.yaxis.set_major_formatter(PercentFormatter(1.0))
    colorbar.set_label("Share within component")

    for i, row in enumerate(matrix):
        for j, value in enumerate(row):
            if value < 0.08:
                continue
            ax.text(
                j,
                i,
                f"{value * 100:.0f}%\n{counts[i][j]:,}",
                ha="center",
                va="center",
                fontsize=6.5,
            )

    fig.tight_layout()
    outputs = save_figure(fig, stem, formats, dpi=dpi)
    plt.close(fig)
    return outputs


def add_coverage(stats: dict[str, Any]) -> None:
    population = stats["population"]
    annotation = stats["annotation_progress"]
    annotated_skills = annotation["unique_annotated_skill_dirs"]
    annotated_events = annotation["unique_annotated_evolution_units"]

    target_total_skills = population.get("target_total_skill_dirs") or 0
    target_candidate_events = population.get("target_candidate_evolution_units_from_versions") or 0
    target_file_events = population.get("target_total_valid_commit_rows_from_skill_file") or 0
    all_total_skills = population.get("all_total_skill_dirs") or 0
    all_total_events = population.get("all_total_evolution_units") or 0
    annotation["coverage"] = {
        "against_target_skill_dirs": annotated_skills / target_total_skills if target_total_skills else None,
        "against_target_candidate_evolution_units_from_versions": annotated_events / target_candidate_events
        if target_candidate_events
        else None,
        "against_target_valid_commit_rows_from_skill_file": annotated_events / target_file_events
        if target_file_events
        else None,
        "against_all_skill_dirs": annotated_skills / all_total_skills if all_total_skills else None,
        "against_all_evolution_units": annotated_events / all_total_events if all_total_events else None,
    }


def write_outputs(args: argparse.Namespace, annotation_stats: dict[str, Any], stats: dict[str, Any]) -> list[str]:
    formats = [fmt.strip().lstrip(".") for fmt in args.formats.split(",") if fmt.strip()]
    outputs: list[str] = []
    args.output_dir.mkdir(parents=True, exist_ok=True)

    csv_outputs = {
        "rq2_modified_component_distribution": annotation_stats["detailed_component_distribution"],
        "rq2_modified_major_component_distribution": annotation_stats["component_distribution"],
        "rq2_component_event_distribution": annotation_stats["component_event_distribution"],
        "rq2_component_cochange": annotation_stats["component_cochange"],
        "rq2_detailed_component_cochange": annotation_stats["detailed_component_cochange"],
        "table_iii": compact_rows(annotation_stats["raw_counters"]["how"], top_n=20, key_name="how"),
        "rq3_how_distribution": annotation_stats["how_distribution"],
        "rq3_how_by_component": annotation_stats["component_how_distribution"],
        "rq4_top_level_motivation": annotation_stats["top_level_motivation_distribution"],
        "rq4_fine_grained_motivation": annotation_stats["why_distribution"],
        "rq4_motivation_by_component": annotation_stats["component_why_distribution"],
    }
    for stem, rows in csv_outputs.items():
        output = args.output_dir / f"{stem}.csv"
        write_csv(output, rows)
        outputs.append(str(output))

    outputs.extend(
        plot_major_component_pie(
            annotation_stats["component_distribution"],
            stem=args.output_dir / "rq2_modified_major_component_distribution",
            formats=formats,
            dpi=args.dpi,
        )
    )
    outputs.extend(
        plot_detailed_component_bar(
            annotation_stats["detailed_component_distribution"],
            stem=args.output_dir / "rq2_modified_component_distribution",
            formats=formats,
            dpi=args.dpi,
        )
    )
    outputs.extend(
        plot_cochange_heatmap(
            component_event_distribution=annotation_stats["component_event_distribution"],
            cochange_rows=annotation_stats["component_cochange"],
            stem=args.output_dir / "rq2_component_cochange",
            formats=formats,
            dpi=args.dpi,
        )
    )
    outputs.extend(
        plot_horizontal_distribution(
            annotation_stats["plot_rows"]["how_distribution"],
            key_name="how",
            title="Change Pattern Distribution",
            xlabel="Share of how labels",
            stem=args.output_dir / "rq3_how_distribution",
            formats=formats,
            dpi=args.dpi,
            color="#F58518",
        )
    )
    outputs.extend(
        plot_horizontal_distribution(
            annotation_stats["how_distribution"],
            key_name="how",
            title="Complete Change Pattern Distribution",
            xlabel="Share of how labels",
            stem=args.output_dir / "rq3_how_distribution_full",
            formats=formats,
            dpi=args.dpi,
            color="#F58518",
        )
    )
    outputs.extend(
        plot_how_by_component(
            annotation_stats["component_how_distribution"],
            annotation_stats["component_distribution"],
            annotation_stats["how_distribution"],
            stem=args.output_dir / "rq3_how_by_component",
            formats=formats,
            dpi=args.dpi,
        )
    )
    outputs.extend(
        plot_component_label_heatmap(
            annotation_stats["component_how_distribution"],
            annotation_stats["component_distribution"],
            annotation_stats["how_distribution"],
            label_key="how",
            title="Complete Change Patterns by Modified Component",
            stem=args.output_dir / "rq3_how_by_component_full_heatmap",
            formats=formats,
            dpi=args.dpi,
        )
    )
    outputs.extend(
        plot_top_level_motivation(
            annotation_stats["top_level_motivation_distribution"],
            stem=args.output_dir / "rq4_top_level_motivation",
            formats=formats,
            dpi=args.dpi,
        )
    )
    outputs.extend(
        plot_horizontal_distribution(
            annotation_stats["plot_rows"]["fine_grained_motivation_distribution"],
            key_name="why",
            title="Fine-Grained Evolution Motivations",
            xlabel="Share of why labels",
            stem=args.output_dir / "rq4_fine_grained_motivation",
            formats=formats,
            dpi=args.dpi,
            color="#54A24B",
        )
    )
    outputs.extend(
        plot_horizontal_distribution(
            annotation_stats["why_distribution"],
            key_name="why",
            title="Complete Fine-Grained Evolution Motivations",
            xlabel="Share of why labels",
            stem=args.output_dir / "rq4_fine_grained_motivation_full",
            formats=formats,
            dpi=args.dpi,
            color="#54A24B",
        )
    )
    outputs.extend(
        plot_component_label_heatmap(
            annotation_stats["component_why_distribution"],
            annotation_stats["component_distribution"],
            annotation_stats["why_distribution"],
            label_key="why",
            title="Complete Evolution Motivations by Component",
            stem=args.output_dir / "rq4_motivation_by_component_full_heatmap",
            formats=formats,
            dpi=args.dpi,
        )
    )

    stats["outputs"] = outputs
    write_json(args.stats_output, stats)
    outputs.append(str(args.stats_output))
    return outputs


def serializable_annotation_stats(annotation_stats: dict[str, Any]) -> dict[str, Any]:
    cleaned = dict(annotation_stats)
    cleaned.pop("raw_counters", None)
    return cleaned


def main() -> None:
    args = parse_args()
    if bool(args.target_skills_input) != bool(args.all_skills_input):
        raise ValueError("Provide both target and all skill lists for coverage")
    population = load_population_stats(
        target_skills_input=args.target_skills_input,
        all_skills_input=args.all_skills_input,
        versions_input=args.versions_input,
        scan_versions=bool(args.versions_input) and not args.skip_version_population_scan,
    ) if args.target_skills_input else {}
    annotation_stats = load_annotation_stats(args.annotations_input, top_n=args.top_n)
    cleaned_annotation_stats = serializable_annotation_stats(annotation_stats)
    stats = {
        "generated_at": iso_now(),
        "annotations_input": str(args.annotations_input),
        "population": population,
        "annotation_progress": cleaned_annotation_stats["summary"],
        "rq2": {
            "component_distribution": cleaned_annotation_stats["component_distribution"],
            "detailed_component_distribution": cleaned_annotation_stats["detailed_component_distribution"],
            "component_event_distribution": cleaned_annotation_stats["component_event_distribution"],
            "component_cochange": cleaned_annotation_stats["component_cochange"],
            "detailed_component_cochange": cleaned_annotation_stats["detailed_component_cochange"],
        },
        "rq3": {
            "how_distribution": cleaned_annotation_stats["how_distribution"],
            "how_by_component": cleaned_annotation_stats["component_how_distribution"],
        },
        "rq4": {
            "top_level_motivation_distribution": cleaned_annotation_stats[
                "top_level_motivation_distribution"
            ],
            "fine_grained_motivation_distribution": cleaned_annotation_stats["why_distribution"],
            "motivation_by_component": cleaned_annotation_stats["component_why_distribution"],
        },
    }
    if population:
        add_coverage(stats)
    outputs = write_outputs(args, annotation_stats, stats)
    print(
        json.dumps(
            {
                "stats_output": str(args.stats_output),
                "output_dir": str(args.output_dir),
                "annotation_progress": stats["annotation_progress"],
                "population": stats["population"],
                "outputs": outputs,
            },
            ensure_ascii=False,
            indent=2,
        )
    )


if __name__ == "__main__":
    main()
