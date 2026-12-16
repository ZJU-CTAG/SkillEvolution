#!/usr/bin/env python3

from __future__ import annotations

import argparse
import concurrent.futures as futures
import json
import os
import sqlite3
import sys
from collections import defaultdict
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from rich.console import Console
from rich.progress import (
    BarColumn,
    MofNCompleteColumn,
    Progress,
    SpinnerColumn,
    TextColumn,
    TimeElapsedColumn,
    TimeRemainingColumn,
)

SCRIPT_DIR = Path(__file__).resolve().parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

from annotate_skill_commit_what import (
    COMPONENT_TAXONOMY,
    DEFAULT_BASE_URL,
    DEFAULT_MAX_BATCH_BLOCKS,
    DEFAULT_MAX_BLOCK_CHARS,
    DEFAULT_MAX_DOC_CHARS,
    DEFAULT_MODEL,
    SKILL_COMPONENTS,
    append_jsonl_many,
    classify_aux_file,
    count_jsonl_rows,
    default_api_key_for_base_url,
    iso_now,
    labels_for_content,
    merge_token_usage,
    new_token_usage,
    normalize_path,
    open_cache_db,
    parse_markdown_blocks,
    read_jsonl,
    snippet,
    write_json,
)


DATA_ROOT = Path(__file__).resolve().parents[2] / "data/collection"
DEFAULT_FINAL_SKILL_DIRS_INPUT = (
    DATA_ROOT / "filter-valid-skill-dirs" / "08_final_valid_skill_dirs.jsonl"
)
DEFAULT_LATEST_SKILL_FILES_INPUT = DATA_ROOT / "skill_file_latest_content.jsonl"
DEFAULT_COMPLETE_FILE_URLS_INPUT = (
    DATA_ROOT
    / "skill-complete-file-candidates"
    / "skill_complete_file_urls.jsonl"
)
DEFAULT_OUTPUT = (
    Path(__file__).resolve().parents[2] / "results/RQ1.1"
    / "latest_skill_component_distribution.jsonl"
)
DEFAULT_STATS_OUTPUT = DEFAULT_OUTPUT.with_suffix(".stats.json")
DEFAULT_CACHE_DB = DEFAULT_OUTPUT.with_name(
    "latest_skill_component_distribution_cache.sqlite"
)
DEFAULT_MAX_WORKERS = 4
DEFAULT_WRITE_BATCH_SIZE = 20


def default_run_stats_output_dir(stats_output: Path) -> Path:
    return stats_output.with_suffix("").with_name(f"{stats_output.with_suffix('').name}.runs")


def run_id_from_iso(value: str) -> str:
    return (
        value.replace("+00:00", "Z")
        .replace(":", "")
        .replace("-", "")
        .replace(".", "_")
    )


def run_stats_output_path(stats_output: Path, run_stats_output_dir: Path, run_id: str) -> Path:
    return run_stats_output_dir / f"{stats_output.stem}.{run_id}.json"


@dataclass(frozen=True)
class SkillKey:
    repo_name: str
    default_branch: str
    skill_dir_path: str
    skill_file_path: str


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Label every latest skill main file with Skill Components and "
            "summarize component distribution."
        )
    )
    parser.add_argument(
        "--final-skill-dirs-input",
        type=Path,
        default=DEFAULT_FINAL_SKILL_DIRS_INPUT,
        help=f"Filtered final skill-dir JSONL. Default: {DEFAULT_FINAL_SKILL_DIRS_INPUT}.",
    )
    parser.add_argument(
        "--latest-skill-files-input",
        type=Path,
        default=DEFAULT_LATEST_SKILL_FILES_INPUT,
        help=(
            "Optional latest skill-file content JSONL used only to backfill missing "
            f"content. Default: {DEFAULT_LATEST_SKILL_FILES_INPUT}."
        ),
    )
    parser.add_argument(
        "--complete-file-urls-input",
        type=Path,
        default=DEFAULT_COMPLETE_FILE_URLS_INPUT,
        help=(
            "Optional complete file list JSONL used to classify auxiliary files. "
            f"Default: {DEFAULT_COMPLETE_FILE_URLS_INPUT}."
        ),
    )
    parser.add_argument(
        "--skip-auxiliary",
        action="store_true",
        help="Skip auxiliary file role distribution.",
    )
    parser.add_argument(
        "--output",
        type=Path,
        default=DEFAULT_OUTPUT,
        help=f"Per-skill JSONL output. Default: {DEFAULT_OUTPUT}.",
    )
    parser.add_argument(
        "--stats-output",
        type=Path,
        default=DEFAULT_STATS_OUTPUT,
        help=f"Global stats JSON output. Default: {DEFAULT_STATS_OUTPUT}.",
    )
    parser.add_argument(
        "--run-stats-output-dir",
        type=Path,
        help=(
            "Directory for immutable per-run stats JSON files. "
            "Default: <stats-output stem>.runs beside --stats-output."
        ),
    )
    parser.add_argument(
        "--cache-db",
        type=Path,
        default=DEFAULT_CACHE_DB,
        help=f"SQLite cache for block labels. Default: {DEFAULT_CACHE_DB}.",
    )
    parser.add_argument(
        "--label-mode",
        choices=("model", "heuristic"),
        default="model",
        help="Use the model prompt or deterministic heuristic labels. Default: model.",
    )
    parser.add_argument(
        "--model",
        default=DEFAULT_MODEL,
        help=f"Model name for component labeling. Default: {DEFAULT_MODEL}.",
    )
    parser.add_argument(
        "--base-url",
        default=os.environ.get("OPENAI_BASE_URL", DEFAULT_BASE_URL),
        help=f"OpenAI-compatible base URL. Default: {DEFAULT_BASE_URL}.",
    )
    parser.add_argument(
        "--api-key",
        default=None,
        help=(
            "API key. Defaults to OPENAI_API_KEY, VLLM_API_KEY, DEEPSEEK_API_KEY, "
            "legacy script key, or EMPTY for local OpenAI-compatible servers."
        ),
    )
    parser.add_argument(
        "--max-doc-chars",
        type=int,
        default=DEFAULT_MAX_DOC_CHARS,
        help=f"Maximum full document chars included in each prompt. Default: {DEFAULT_MAX_DOC_CHARS}.",
    )
    parser.add_argument(
        "--max-block-chars",
        type=int,
        default=DEFAULT_MAX_BLOCK_CHARS,
        help="Maximum chars per block included in each prompt. Default: unlimited.",
    )
    parser.add_argument(
        "--max-batch-blocks",
        type=int,
        default=DEFAULT_MAX_BATCH_BLOCKS,
        help=f"Maximum target blocks per prompt. Default: {DEFAULT_MAX_BATCH_BLOCKS}.",
    )
    parser.add_argument(
        "--max-workers",
        type=int,
        default=DEFAULT_MAX_WORKERS,
        help=f"Concurrent skill workers. Default: {DEFAULT_MAX_WORKERS}.",
    )
    parser.add_argument(
        "--write-batch-size",
        type=int,
        default=DEFAULT_WRITE_BATCH_SIZE,
        help=f"Rows to append per output write. Default: {DEFAULT_WRITE_BATCH_SIZE}.",
    )
    parser.add_argument(
        "--sleep",
        type=float,
        default=0.0,
        help="Optional sleep seconds after model calls. Default: 0.",
    )
    parser.add_argument(
        "--request-timeout",
        type=float,
        default=120.0,
        help="Per-request model timeout in seconds. Default: 120.",
    )
    parser.add_argument(
        "--limit",
        type=int,
        help="Optional input row scan limit for quick tests.",
    )
    parser.add_argument(
        "--limit-skill-dirs",
        "--limit-skills",
        dest="limit_skill_dirs",
        type=int,
        help="Optional number of final skill rows to process in input order.",
    )
    parser.add_argument(
        "--max-sample-blocks-per-component",
        type=int,
        default=0,
        help="Include up to this many example blocks per component in each output row. Default: 0.",
    )
    parser.add_argument(
        "--include-block-labels",
        action="store_true",
        help="Include every parsed Markdown block, snippet, and component label in each output row.",
    )
    parser.add_argument(
        "--include-block-text",
        action="store_true",
        help=(
            "Include full text for every parsed Markdown block. "
            "This can make the output JSONL much larger."
        ),
    )
    parser.add_argument(
        "--max-sample-files-per-component",
        type=int,
        default=0,
        help="Include up to this many auxiliary file paths per component. Default: 0.",
    )
    parser.add_argument(
        "--force",
        action="store_true",
        help="Ignore existing output rows and reprocess selected skills.",
    )
    parser.add_argument(
        "--overwrite-output",
        action="store_true",
        help=(
            "Delete output and latest stats files before running. "
            "Per-run stats and the label cache DB are kept."
        ),
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Load inputs and report counts without labeling.",
    )
    parser.add_argument(
        "--no-progress",
        action="store_true",
        help="Disable rich progress bars.",
    )
    args = parser.parse_args()
    if args.api_key is None:
        args.api_key = default_api_key_for_base_url(args.base_url)
    if args.run_stats_output_dir is None:
        args.run_stats_output_dir = default_run_stats_output_dir(args.stats_output)
    return args


def make_progress(*, disabled: bool) -> Progress:
    return Progress(
        SpinnerColumn(),
        TextColumn("[progress.description]{task.description}"),
        BarColumn(),
        MofNCompleteColumn(),
        TimeElapsedColumn(),
        TimeRemainingColumn(),
        console=Console(stderr=True),
        disable=disabled,
    )


def skill_key(row: dict[str, Any]) -> SkillKey:
    return SkillKey(
        repo_name=str(row.get("repo_name") or row.get("github_full_name") or ""),
        default_branch=str(row.get("default_branch") or ""),
        skill_dir_path=normalize_path(row.get("skill_dir_path")),
        skill_file_path=normalize_path(
            row.get("skill_file_path")
            or row.get("path")
            or row.get("skill_path")
        ),
    )


def unit_key(row: dict[str, Any]) -> tuple[str, str, str]:
    return (
        str(row.get("repo_name") or row.get("github_full_name") or ""),
        str(row.get("default_branch") or ""),
        normalize_path(row.get("skill_dir_path")),
    )


def output_key(row: dict[str, Any]) -> str:
    key = skill_key(row)
    if not key.repo_name or not key.skill_file_path:
        return ""
    return "\t".join(
        (key.repo_name, key.default_branch, key.skill_dir_path, key.skill_file_path)
    )


def component_id(component: str, subcomponent: str | None) -> str:
    return f"{component}.{subcomponent}" if subcomponent else component


def split_component_id(value: str) -> tuple[str, str | None]:
    if "." not in value:
        return value, None
    component, subcomponent = value.split(".", 1)
    return component, subcomponent or None


def component_sort_key(item: dict[str, Any]) -> tuple[str, str]:
    return str(item.get("component") or ""), str(item.get("subcomponent") or "")


RETRYABLE_MAIN_FILE_STATUS_VALUES = {"error"}


def normalized_status(value: Any) -> str:
    text = str(value or "missing").strip().lower()
    return text or "missing"


def existing_row_needs_retry(row: dict[str, Any]) -> bool:
    return normalized_status(row.get("main_file_status")) in RETRYABLE_MAIN_FILE_STATUS_VALUES


def prepare_existing_output_for_resume(
    path: Path,
    *,
    dry_run: bool,
) -> tuple[set[str], dict[str, Any]]:
    stats = {
        "existing_output_rows": 0,
        "existing_completed_rows": 0,
        "existing_completed_keys": 0,
        "retryable_existing_rows": 0,
        "retryable_existing_keys": 0,
        "existing_rows_without_key": 0,
        "retryable_backup": None,
        "output_compacted_for_retry": False,
    }
    if not path.exists():
        return set(), stats

    skip_keys: set[str] = set()
    retryable_keys: set[str] = set()
    temp_path = path.with_suffix(path.suffix + ".retry-tmp")
    retryable_path = path.with_suffix(path.suffix + f".retryable.{run_id_from_iso(iso_now())}.jsonl")

    for row in read_jsonl(path):
        stats["existing_output_rows"] += 1
        key = output_key(row)
        if not key:
            stats["existing_rows_without_key"] += 1

        if existing_row_needs_retry(row):
            stats["retryable_existing_rows"] += 1
            if key:
                retryable_keys.add(key)
            continue

        stats["existing_completed_rows"] += 1
        if key:
            skip_keys.add(key)

    stats["existing_completed_keys"] = len(skip_keys)
    stats["retryable_existing_keys"] = len(retryable_keys)

    if stats["retryable_existing_rows"] and not dry_run:
        path.parent.mkdir(parents=True, exist_ok=True)
        with temp_path.open("w", encoding="utf-8") as handle:
            with retryable_path.open("w", encoding="utf-8") as retryable_handle:
                for row in read_jsonl(path):
                    target = retryable_handle if existing_row_needs_retry(row) else handle
                    target.write(json.dumps(row, ensure_ascii=False, sort_keys=True))
                    target.write("\n")
        temp_path.replace(path)
        stats["retryable_backup"] = str(retryable_path)
        stats["output_compacted_for_retry"] = True

    return skip_keys, stats


def selected_unit_main_paths(rows: list[dict[str, Any]]) -> dict[tuple[str, str, str], set[str]]:
    mapping: dict[tuple[str, str, str], set[str]] = defaultdict(set)
    for row in rows:
        paths = {
            normalize_path(path)
            for path in (row.get("skill_file_paths") or [])
            if isinstance(path, str)
        }
        key = skill_key(row)
        if key.skill_file_path:
            paths.add(key.skill_file_path)
        mapping[unit_key(row)].update(path for path in paths if path)
    return mapping


def load_targets(args: argparse.Namespace, console: Console) -> list[dict[str, Any]]:
    if not args.final_skill_dirs_input.exists():
        raise SystemExit(f"--final-skill-dirs-input does not exist: {args.final_skill_dirs_input}")

    input_total = count_jsonl_rows(args.final_skill_dirs_input, limit=args.limit)
    progress = make_progress(disabled=args.no_progress)
    rows: list[dict[str, Any]] = []
    skipped_invalid = 0
    with progress:
        task = progress.add_task("Load final skill rows", total=input_total)
        for index, row in enumerate(read_jsonl(args.final_skill_dirs_input), start=1):
            if args.limit is not None and index > args.limit:
                break
            key = skill_key(row)
            if not key.repo_name or not key.skill_file_path:
                skipped_invalid += 1
                progress.advance(task)
                continue
            rows.append(row)
            progress.advance(task)
            if args.limit_skill_dirs is not None and len(rows) >= args.limit_skill_dirs:
                break
    console.log(
        f"Loaded {len(rows):,} selected skill row(s); skipped invalid {skipped_invalid:,}"
    )
    return rows


def backfill_missing_content(
    rows: list[dict[str, Any]],
    args: argparse.Namespace,
    console: Console,
) -> tuple[int, int]:
    missing_keys = {
        skill_key(row)
        for row in rows
        if not isinstance(row.get("content"), str) or not row.get("content")
    }
    if not missing_keys:
        return 0, 0
    if not args.latest_skill_files_input.exists():
        console.log(
            "Latest skill-file content input is missing; rows without content will be skipped"
        )
        return len(missing_keys), 0

    by_key = {skill_key(row): row for row in rows}
    found = 0
    scanned = 0
    total = count_jsonl_rows(args.latest_skill_files_input)
    progress = make_progress(disabled=args.no_progress)
    with progress:
        task = progress.add_task("Backfill missing latest content", total=total)
        for latest_row in read_jsonl(args.latest_skill_files_input):
            scanned += 1
            key = skill_key(latest_row)
            if key in missing_keys and latest_row.get("status") == "ok":
                content = latest_row.get("content")
                if isinstance(content, str) and content:
                    by_key[key]["content"] = content
                    by_key[key]["content_sha256"] = latest_row.get("content_sha256")
                    found += 1
                    missing_keys.remove(key)
                    if not missing_keys:
                        progress.advance(task)
                        break
            progress.advance(task)
    console.log(
        f"Backfilled {found:,}/{found + len(missing_keys):,} missing content row(s); scanned {scanned:,}"
    )
    return len(missing_keys), found


def new_main_component_stats(component: str, subcomponent: str | None) -> dict[str, Any]:
    return {
        "component": component,
        "subcomponent": subcomponent,
        "component_id": component_id(component, subcomponent),
        "block_count": 0,
        "line_count": 0,
        "char_count": 0,
        "block_types": {},
    }


def increment_block_type(stats: dict[str, Any], block_type: str) -> None:
    block_types = stats.setdefault("block_types", {})
    block_types[block_type] = int(block_types.get(block_type) or 0) + 1


def add_component_share(
    items: list[dict[str, Any]],
    *,
    block_total: int,
    line_total: int,
    char_total: int,
) -> None:
    for item in items:
        item["block_share"] = (
            item["block_count"] / block_total if block_total > 0 else 0.0
        )
        item["line_share"] = item["line_count"] / line_total if line_total > 0 else 0.0
        item["char_share"] = item["char_count"] / char_total if char_total > 0 else 0.0


def annotate_main_file(
    *,
    row: dict[str, Any],
    args: argparse.Namespace,
    conn: sqlite3.Connection,
    token_usage: dict[str, Any],
) -> dict[str, Any]:
    content = row.get("content")
    if not isinstance(content, str) or not content:
        return {
            "status": "missing_content",
            "components": [],
            "totals": {
                "block_count": 0,
                "block_line_count": 0,
                "block_char_count": 0,
                "file_line_count": 0,
                "file_char_count": 0,
            },
            "blocks": [],
        }

    blocks = parse_markdown_blocks(content)
    labels = labels_for_content(
        conn=conn,
        args=args,
        content=content,
        blocks=blocks,
        token_usage=token_usage,
    )
    component_stats: dict[str, dict[str, Any]] = {}
    sample_limits: dict[str, int] = defaultdict(int)
    block_rows: list[dict[str, Any]] = []

    for block in blocks:
        label = labels.get(block.block_id)
        if label is None:
            continue
        cid = component_id(label.component, label.subcomponent)
        stats = component_stats.setdefault(
            cid, new_main_component_stats(label.component, label.subcomponent)
        )
        line_count = block.line_end - block.line_start + 1
        char_count = len(block.text)
        stats["block_count"] += 1
        stats["line_count"] += line_count
        stats["char_count"] += char_count
        increment_block_type(stats, block.block_type)
        if sample_limits[cid] < args.max_sample_blocks_per_component:
            stats.setdefault("sample_blocks", []).append(
                {
                    "block_id": block.block_id,
                    "block_type": block.block_type,
                    "line_start": block.line_start,
                    "line_end": block.line_end,
                    "heading_path": list(block.heading_path),
                    "snippet": snippet(block.text, 500),
                }
            )
            sample_limits[cid] += 1
        if args.include_block_labels:
            block_row = {
                "block_id": block.block_id,
                "block_type": block.block_type,
                "line_start": block.line_start,
                "line_end": block.line_end,
                "heading_path": list(block.heading_path),
                "component": label.component,
                "subcomponent": label.subcomponent,
                "component_id": cid,
                "confidence": label.confidence,
                "reason": label.reason,
                "snippet": snippet(block.text, 1000),
            }
            if args.include_block_text:
                block_row["text"] = block.text
            block_rows.append(block_row)

    components = sorted(component_stats.values(), key=component_sort_key)
    block_line_total = sum(item["line_count"] for item in components)
    block_char_total = sum(item["char_count"] for item in components)
    add_component_share(
        components,
        block_total=len(blocks),
        line_total=block_line_total,
        char_total=block_char_total,
    )
    return {
        "status": "ok",
        "components": components,
        "totals": {
            "block_count": len(blocks),
            "block_line_count": block_line_total,
            "block_char_count": block_char_total,
            "file_line_count": len(content.splitlines()),
            "file_char_count": len(content),
        },
        "blocks": block_rows,
    }


def new_aux_component_stats(component: str, subcomponent: str | None) -> dict[str, Any]:
    return {
        "component": component,
        "subcomponent": subcomponent,
        "component_id": component_id(component, subcomponent),
        "file_count": 0,
    }


def summarize_auxiliary_files(
    complete_row: dict[str, Any],
    *,
    main_paths: set[str],
    max_sample_files_per_component: int,
) -> dict[str, Any]:
    row_skill_paths = {
        normalize_path(path)
        for path in (complete_row.get("skill_file_paths") or [])
        if isinstance(path, str)
    }
    main_paths = set(main_paths) | row_skill_paths
    file_paths = [
        normalize_path(path)
        for path in (complete_row.get("file_paths") or [])
        if isinstance(path, str)
    ]
    component_stats: dict[str, dict[str, Any]] = {}
    sample_limits: dict[str, int] = defaultdict(int)
    auxiliary_file_count = 0
    for file_path in file_paths:
        if not file_path or file_path in main_paths:
            continue
        component, subcomponent = classify_aux_file(file_path)
        cid = component_id(component, subcomponent)
        stats = component_stats.setdefault(
            cid, new_aux_component_stats(component, subcomponent)
        )
        stats["file_count"] += 1
        auxiliary_file_count += 1
        if sample_limits[cid] < max_sample_files_per_component:
            stats.setdefault("sample_files", []).append(file_path)
            sample_limits[cid] += 1

    components = sorted(component_stats.values(), key=component_sort_key)
    for item in components:
        item["file_share"] = (
            item["file_count"] / auxiliary_file_count
            if auxiliary_file_count > 0
            else 0.0
        )
    return {
        "status": "ok",
        "components": components,
        "totals": {
            "file_count": len(file_paths),
            "main_skill_file_count": len(main_paths),
            "auxiliary_file_count": auxiliary_file_count,
        },
        "tree_truncated": bool(complete_row.get("tree_truncated")),
    }


def load_auxiliary_index(
    rows: list[dict[str, Any]],
    args: argparse.Namespace,
    console: Console,
) -> dict[tuple[str, str, str], dict[str, Any]]:
    if args.skip_auxiliary:
        return {}
    if not args.complete_file_urls_input.exists():
        console.log(
            f"Complete file URLs input missing; auxiliary distribution skipped: {args.complete_file_urls_input}"
        )
        return {}

    wanted_units = {unit_key(row) for row in rows}
    main_paths_by_unit = selected_unit_main_paths(rows)
    index: dict[tuple[str, str, str], dict[str, Any]] = {}
    total = count_jsonl_rows(args.complete_file_urls_input)
    scanned = 0
    matched = 0
    progress = make_progress(disabled=args.no_progress)
    with progress:
        task = progress.add_task("Load auxiliary file-role summaries", total=total)
        for row in read_jsonl(args.complete_file_urls_input):
            scanned += 1
            key = unit_key(row)
            if key in wanted_units:
                index[key] = summarize_auxiliary_files(
                    row,
                    main_paths=main_paths_by_unit.get(key, set()),
                    max_sample_files_per_component=args.max_sample_files_per_component,
                )
                matched += 1
                if matched >= len(wanted_units):
                    progress.advance(task)
                    break
            progress.advance(task)
    console.log(
        f"Loaded auxiliary summaries for {matched:,}/{len(wanted_units):,} unit(s); scanned {scanned:,}"
    )
    return index


def annotate_skill(row: dict[str, Any], args: argparse.Namespace) -> dict[str, Any]:
    conn = open_cache_db(args.cache_db)
    token_usage = new_token_usage()
    try:
        key = skill_key(row)
        main_result = annotate_main_file(
            row=row,
            args=args,
            conn=conn,
            token_usage=token_usage,
        )
        output = {
            "repo_name": key.repo_name,
            "github_full_name": row.get("github_full_name") or key.repo_name,
            "repo_id": row.get("repo_id"),
            "default_branch": key.default_branch,
            "skill_dir_path": key.skill_dir_path,
            "skill_file_path": key.skill_file_path,
            "skill_file_paths": row.get("skill_file_paths") or [key.skill_file_path],
            "skill_name": row.get("skill_name"),
            "skill_description": row.get("skill_description"),
            "latest_status": row.get("latest_status") or row.get("status"),
            "main_file_status": main_result["status"],
            "main_file_totals": main_result["totals"],
            "main_file_components": main_result["components"],
            "token_usage": token_usage,
            "annotated_at": iso_now(),
        }
        if args.include_block_labels:
            output["main_file_blocks"] = main_result["blocks"]
        return output
    finally:
        conn.close()


def error_output_row(
    row: dict[str, Any],
    exc: BaseException,
    *,
    stage: str = "main_file_annotation",
) -> dict[str, Any]:
    key = skill_key(row)
    error_type = type(exc).__name__
    error_message = str(exc)
    return {
        "repo_name": key.repo_name,
        "github_full_name": row.get("github_full_name") or key.repo_name,
        "repo_id": row.get("repo_id"),
        "default_branch": key.default_branch,
        "skill_dir_path": key.skill_dir_path,
        "skill_file_path": key.skill_file_path,
        "skill_file_paths": row.get("skill_file_paths") or [key.skill_file_path],
        "skill_name": row.get("skill_name"),
        "skill_description": row.get("skill_description"),
        "latest_status": row.get("latest_status") or row.get("status"),
        "main_file_status": "error",
        "main_file_error": {
            "type": error_type,
            "message": error_message[:2000],
            "stage": stage,
        },
        "error_type": error_type,
        "error_message": error_message[:2000],
        "error_stage": stage,
        "main_file_totals": {
            "block_count": 0,
            "block_line_count": 0,
            "block_char_count": 0,
            "file_line_count": 0,
            "file_char_count": 0,
        },
        "main_file_components": [],
        "token_usage": new_token_usage(),
        "annotated_at": iso_now(),
    }


def merge_main_component_stats(
    total: dict[str, dict[str, Any]],
    row: dict[str, Any],
) -> None:
    seen: set[str] = set()
    for item in row.get("main_file_components") or []:
        cid = str(item.get("component_id") or "")
        if not cid:
            continue
        component, subcomponent = split_component_id(cid)
        target = total.setdefault(cid, new_main_component_stats(component, subcomponent))
        for field in ("block_count", "line_count", "char_count"):
            target[field] += int(item.get(field) or 0)
        for block_type, count in (item.get("block_types") or {}).items():
            target["block_types"][block_type] = int(target["block_types"].get(block_type) or 0) + int(count or 0)
        if cid not in seen:
            target["skill_count"] = int(target.get("skill_count") or 0) + 1
            seen.add(cid)


def merge_aux_component_stats(
    total: dict[str, dict[str, Any]],
    row: dict[str, Any],
) -> None:
    seen: set[str] = set()
    aux = row.get("auxiliary_files") if isinstance(row.get("auxiliary_files"), dict) else {}
    for item in aux.get("components") or []:
        cid = str(item.get("component_id") or "")
        if not cid:
            continue
        component, subcomponent = split_component_id(cid)
        target = total.setdefault(cid, new_aux_component_stats(component, subcomponent))
        target["file_count"] += int(item.get("file_count") or 0)
        if cid not in seen:
            target["skill_count"] = int(target.get("skill_count") or 0) + 1
            seen.add(cid)


def add_global_shares(
    main_stats: list[dict[str, Any]],
    aux_stats: list[dict[str, Any]],
) -> None:
    main_block_total = sum(item["block_count"] for item in main_stats)
    main_line_total = sum(item["line_count"] for item in main_stats)
    main_char_total = sum(item["char_count"] for item in main_stats)
    add_component_share(
        main_stats,
        block_total=main_block_total,
        line_total=main_line_total,
        char_total=main_char_total,
    )
    aux_file_total = sum(item["file_count"] for item in aux_stats)
    for item in aux_stats:
        item["file_share"] = item["file_count"] / aux_file_total if aux_file_total else 0.0


def compute_stats(
    *,
    rows: list[dict[str, Any]],
    totals: dict[str, Any],
    token_usage: dict[str, Any],
    aux_index: dict[tuple[str, str, str], dict[str, Any]],
    args: argparse.Namespace,
) -> dict[str, Any]:
    main_component_totals: dict[str, dict[str, Any]] = {}
    aux_component_totals: dict[str, dict[str, Any]] = {}
    status_counts: dict[str, int] = defaultdict(int)
    main_totals = {
        "block_count": 0,
        "block_line_count": 0,
        "block_char_count": 0,
        "file_line_count": 0,
        "file_char_count": 0,
    }
    aux_totals = {
        "file_count": 0,
        "main_skill_file_count": 0,
        "auxiliary_file_count": 0,
        "matched_skill_units": 0,
    }

    for row in rows:
        status = str(row.get("main_file_status") or "unknown")
        status_counts[status] += 1
        for field in main_totals:
            main_totals[field] += int((row.get("main_file_totals") or {}).get(field) or 0)
        merge_main_component_stats(main_component_totals, row)
        aux = row.get("auxiliary_files")
        if isinstance(aux, dict):
            aux_totals["matched_skill_units"] += 1
            for field in ("file_count", "main_skill_file_count", "auxiliary_file_count"):
                aux_totals[field] += int((aux.get("totals") or {}).get(field) or 0)
            merge_aux_component_stats(aux_component_totals, row)

    main_stats = sorted(main_component_totals.values(), key=component_sort_key)
    aux_stats = sorted(aux_component_totals.values(), key=component_sort_key)
    add_global_shares(main_stats, aux_stats)
    return {
        "generated_at": iso_now(),
        "inputs": {
            "final_skill_dirs_input": str(args.final_skill_dirs_input),
            "latest_skill_files_input": str(args.latest_skill_files_input),
            "complete_file_urls_input": str(args.complete_file_urls_input),
        },
        "parameters": {
            "label_mode": args.label_mode,
            "model": args.model if args.label_mode == "model" else None,
            "base_url": args.base_url if args.label_mode == "model" else None,
            "max_doc_chars": args.max_doc_chars,
            "max_block_chars": args.max_block_chars,
            "max_batch_blocks": args.max_batch_blocks,
            "max_workers": args.max_workers,
            "limit": args.limit,
            "limit_skill_dirs": args.limit_skill_dirs,
            "skip_auxiliary": args.skip_auxiliary,
        },
        "totals": totals,
        "main_file_status_counts": dict(sorted(status_counts.items())),
        "main_file_totals": main_totals,
        "auxiliary_file_totals": aux_totals,
        "skill_components": SKILL_COMPONENTS,
        "component_taxonomy": COMPONENT_TAXONOMY,
        "main_file_component_distribution": main_stats,
        "auxiliary_component_distribution": aux_stats,
        "token_usage": token_usage,
        "auxiliary_index_size": len(aux_index),
    }


def attach_auxiliary_summaries(
    rows: list[dict[str, Any]],
    aux_index: dict[tuple[str, str, str], dict[str, Any]],
) -> None:
    if not aux_index:
        return
    for row in rows:
        aux = aux_index.get(unit_key(row))
        if aux is None:
            row["auxiliary_files"] = {
                "status": "missing_complete_file_unit",
                "components": [],
                "totals": {
                    "file_count": 0,
                    "main_skill_file_count": 0,
                    "auxiliary_file_count": 0,
                },
            }
        else:
            row["auxiliary_files"] = aux


def main() -> None:
    args = parse_args()
    run_started_at = iso_now()
    run_id = run_id_from_iso(run_started_at)
    per_run_stats_output = run_stats_output_path(
        args.stats_output,
        args.run_stats_output_dir,
        run_id,
    )
    console = Console(stderr=True)
    console.log(f"Final skill dirs input: {args.final_skill_dirs_input}")
    console.log(f"Output: {args.output}")
    console.log(f"Stats output: {args.stats_output}")
    console.log(f"Run stats output: {per_run_stats_output}")
    console.log(f"Cache DB: {args.cache_db}")
    console.log(f"Label mode: {args.label_mode}")
    if args.label_mode == "model":
        console.log(f"Model: {args.model} ({args.base_url})")

    if args.overwrite_output:
        for path in (args.output, args.stats_output):
            if path.exists():
                path.unlink()

    selected_rows = load_targets(args, console)
    missing_after_backfill, backfilled = backfill_missing_content(selected_rows, args, console)
    aux_index = load_auxiliary_index(selected_rows, args, console)

    existing_output_stats = {
        "existing_output_rows": 0,
        "existing_completed_rows": 0,
        "existing_completed_keys": 0,
        "retryable_existing_rows": 0,
        "retryable_existing_keys": 0,
        "existing_rows_without_key": 0,
        "retryable_backup": None,
        "output_compacted_for_retry": False,
    }
    if args.force:
        existing_keys = set()
    else:
        existing_keys, existing_output_stats = prepare_existing_output_for_resume(
            args.output,
            dry_run=args.dry_run,
        )
        if existing_output_stats["retryable_existing_rows"]:
            action = "would retry" if args.dry_run else "will retry"
            console.log(
                f"Existing output has {existing_output_stats['retryable_existing_rows']:,} "
                f"retryable error rows across {existing_output_stats['retryable_existing_keys']:,} keys; "
                f"{action} them instead of skipping."
            )
            if existing_output_stats["retryable_backup"]:
                console.log(f"Retryable old rows backed up to {existing_output_stats['retryable_backup']}")
    todo_rows = [
        row for row in selected_rows if output_key(row) and output_key(row) not in existing_keys
    ]
    skipped_existing = len(selected_rows) - len(todo_rows)

    totals = {
        "selected_skill_rows": len(selected_rows),
        "todo_skill_rows": len(todo_rows),
        "skipped_existing_rows": skipped_existing,
        "existing_output": existing_output_stats,
        "missing_content_after_backfill": missing_after_backfill,
        "backfilled_content_rows": backfilled,
        "processed_rows": 0,
        "error_rows": 0,
    }

    if args.dry_run:
        stats = compute_stats(
            rows=[],
            totals=totals,
            token_usage=new_token_usage(),
            aux_index=aux_index,
            args=args,
        )
        stats["run"] = {
            "run_id": run_id,
            "started_at": run_started_at,
            "finished_at": iso_now(),
            "per_run_stats_output": str(per_run_stats_output),
        }
        write_json(args.stats_output, stats)
        write_json(per_run_stats_output, stats)
        console.log("Dry run complete")
        return

    if args.label_mode == "model" and not args.api_key:
        raise SystemExit(
            "--api-key, OPENAI_API_KEY, VLLM_API_KEY, DEEPSEEK_API_KEY, or EMPTY is required for --label-mode model"
        )

    output_rows: list[dict[str, Any]] = []
    write_buffer: list[dict[str, Any]] = []
    token_usage = new_token_usage()
    errors: list[dict[str, Any]] = []

    progress = make_progress(disabled=args.no_progress)
    with progress:
        task = progress.add_task("Annotate latest skill components", total=len(todo_rows))
        with futures.ThreadPoolExecutor(max_workers=args.max_workers) as executor:
            future_to_row = {
                executor.submit(annotate_skill, row, args): row
                for row in todo_rows
            }
            for future in futures.as_completed(future_to_row):
                source_row = future_to_row[future]
                key = output_key(source_row)
                try:
                    row = future.result()
                    attach_auxiliary_summaries([row], aux_index)
                    output_rows.append(row)
                    write_buffer.append(row)
                    merge_token_usage(token_usage, row.get("token_usage"))
                    totals["processed_rows"] += 1
                    if len(write_buffer) >= args.write_batch_size:
                        append_jsonl_many(args.output, write_buffer)
                        write_buffer = []
                except Exception as exc:
                    row = error_output_row(source_row, exc)
                    attach_auxiliary_summaries([row], aux_index)
                    output_rows.append(row)
                    write_buffer.append(row)
                    totals["error_rows"] += 1
                    errors.append(
                        {
                            "key": key,
                            "error": f"{type(exc).__name__}: {exc}"[:1000],
                        }
                    )
                    if len(write_buffer) >= args.write_batch_size:
                        append_jsonl_many(args.output, write_buffer)
                        write_buffer = []
                progress.update(
                    task,
                    advance=1,
                    description=(
                        "Annotate latest skill components - "
                        f"ok {totals['processed_rows']:,}, err {totals['error_rows']:,}"
                    ),
                )
    if write_buffer:
        append_jsonl_many(args.output, write_buffer)

    stats_rows = list(read_jsonl(args.output)) if args.output.exists() else output_rows
    stats_token_usage = new_token_usage()
    for row in stats_rows:
        merge_token_usage(stats_token_usage, row.get("token_usage"))
    stats = compute_stats(
        rows=stats_rows,
        totals=totals,
        token_usage=stats_token_usage,
        aux_index=aux_index,
        args=args,
    )
    stats["totals"]["written_rows"] = totals["processed_rows"] + totals["error_rows"]
    stats["run"] = {
        "run_id": run_id,
        "started_at": run_started_at,
        "finished_at": iso_now(),
        "per_run_stats_output": str(per_run_stats_output),
    }
    if errors:
        stats["errors"] = errors[:100]
        stats["error_count"] = len(errors)
    write_json(args.stats_output, stats)
    write_json(per_run_stats_output, stats)
    console.log(
        f"Done. Wrote {totals['processed_rows'] + totals['error_rows']:,} new row(s), "
        f"ok {totals['processed_rows']:,}, "
        f"errors {totals['error_rows']:,}, stats: {args.stats_output}, "
        f"run stats: {per_run_stats_output}"
    )


if __name__ == "__main__":
    main()
