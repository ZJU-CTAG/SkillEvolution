#!/usr/bin/env python3

from __future__ import annotations

import argparse
import hashlib
import json
import re
from collections import Counter, defaultdict
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import UTC, datetime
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
from rich.table import Table


DATA_ROOT = Path(__file__).resolve().parents[2] / "data/collection"
DEFAULT_LATEST_CONTENT_INPUT = DATA_ROOT / "skill_file_latest_content.jsonl"
DEFAULT_DIR_SUMMARY_INPUT = DATA_ROOT / "skill_dir_commit_patch_summary.jsonl"
DEFAULT_DIR_PATCHES_INPUT = DATA_ROOT / "skill_dir_commit_patches.jsonl"
DEFAULT_OUTPUT_DIR = DATA_ROOT / "filter-valid-skill-dirs"
DEFAULT_MIN_BODY_BYTES = 100
DEFAULT_MIN_STARS = 3
DEFAULT_MIN_VALID_COMMITS = 3
JSONL_BATCH_SIZE = 10_000
FRONTMATTER_DELIMITER_RE = re.compile(r"^[ \t]*---[ \t]*\r?\n")
FRONTMATTER_END_RE = re.compile(r"\r?\n[ \t]*---[ \t]*(?:\r?\n|$)")
SIMPLE_KEY_VALUE_RE = re.compile(r"^([A-Za-z_][A-Za-z0-9_-]*)\s*:\s*(.*)$")
TRIVIAL_COMMIT_MESSAGE_RE = re.compile(
    r"\b(?:fix typo|typo|spelling|grammar|lint)\b",
    re.IGNORECASE,
)
TEXT_RE = re.compile(r"[A-Za-z0-9一-鿿]")
WHITESPACE_RE = re.compile(r"\s+")


@dataclass(frozen=True)
class SkillFileKey:
    repo_name: str
    default_branch: str
    path: str


@dataclass(frozen=True)
class SkillDirKey:
    repo_name: str
    default_branch: str
    skill_dir_path: str

    @property
    def identity(self) -> str:
        return "\t".join((self.repo_name, self.default_branch, self.skill_dir_path))


@dataclass(frozen=True)
class FrontmatterParseResult:
    ok: bool
    router: dict[str, Any]
    body: str
    reason: str | None


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Filter valid skill directories using latest skill file content, "
            "directory commit summaries, and directory commit patches."
        )
    )
    parser.add_argument(
        "--latest-content-input",
        type=Path,
        default=DEFAULT_LATEST_CONTENT_INPUT,
        help=f"Latest skill file content JSONL. Default: {DEFAULT_LATEST_CONTENT_INPUT}.",
    )
    parser.add_argument(
        "--dir-summary-input",
        type=Path,
        default=DEFAULT_DIR_SUMMARY_INPUT,
        help=f"Directory commit summary JSONL. Default: {DEFAULT_DIR_SUMMARY_INPUT}.",
    )
    parser.add_argument(
        "--dir-patches-input",
        type=Path,
        default=DEFAULT_DIR_PATCHES_INPUT,
        help=f"Directory commit patches JSONL. Default: {DEFAULT_DIR_PATCHES_INPUT}.",
    )
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=DEFAULT_OUTPUT_DIR,
        help=f"Output directory. Default: {DEFAULT_OUTPUT_DIR}.",
    )
    parser.add_argument(
        "--min-body-bytes",
        type=int,
        default=DEFAULT_MIN_BODY_BYTES,
        help=f"Minimum body bytes after frontmatter removal. Default: {DEFAULT_MIN_BODY_BYTES}.",
    )
    parser.add_argument(
        "--min-stars",
        type=int,
        default=DEFAULT_MIN_STARS,
        help=f"Require repo stargazers_count > this value. Default: {DEFAULT_MIN_STARS}.",
    )
    parser.add_argument(
        "--min-valid-commits",
        type=int,
        default=DEFAULT_MIN_VALID_COMMITS,
        help=f"Minimum valid non-trivial commits per skill dir. Default: {DEFAULT_MIN_VALID_COMMITS}.",
    )
    parser.add_argument(
        "--limit-latest",
        type=int,
        help="Optional latest-content row limit, useful for tests.",
    )
    parser.add_argument(
        "--limit-patches",
        type=int,
        help="Optional dir-patches row limit, useful for tests.",
    )
    parser.add_argument(
        "--force",
        action="store_true",
        help="Overwrite output files if they already exist.",
    )
    return parser.parse_args()


def iso_now() -> str:
    return datetime.now(UTC).isoformat().replace("+00:00", "Z")


def normalize_path(value: Any) -> str:
    return str(value or "").strip("/")


def filename_stem(path: str) -> str:
    basename = normalize_path(path).rsplit("/", 1)[-1]
    if "." not in basename:
        return basename
    return basename.rsplit(".", 1)[0]


def text_value(value: Any) -> str:
    if value is None:
        return ""
    return str(value)


def int_value(value: Any, *, default: int = 0) -> int:
    try:
        return int(value)
    except (TypeError, ValueError):
        return default


def read_jsonl(path: Path) -> Iterable[dict[str, Any]]:
    if not path.exists():
        raise SystemExit(f"JSONL input not found: {path}")
    with path.open("r", encoding="utf-8") as handle:
        for line_number, line in enumerate(handle, start=1):
            line = line.strip()
            if not line:
                continue
            try:
                payload = json.loads(line)
            except json.JSONDecodeError as exc:
                raise SystemExit(f"{path}:{line_number}: invalid JSON: {exc}") from exc
            if not isinstance(payload, dict):
                raise SystemExit(f"{path}:{line_number}: expected JSON object")
            yield payload


def count_jsonl_rows(path: Path) -> int:
    if not path.exists():
        return 0
    with path.open("rb") as handle:
        return sum(1 for _ in handle)


def skill_file_key(row: dict[str, Any]) -> SkillFileKey:
    return SkillFileKey(
        repo_name=text_value(row.get("repo_name") or row.get("github_full_name")),
        default_branch=text_value(row.get("default_branch")),
        path=normalize_path(row.get("path") or row.get("skill_file_path")),
    )


def dir_key_from_row(row: dict[str, Any]) -> SkillDirKey:
    return SkillDirKey(
        repo_name=text_value(row.get("repo_name") or row.get("github_full_name")),
        default_branch=text_value(row.get("default_branch")),
        skill_dir_path=normalize_path(row.get("skill_dir_path")),
    )


def is_non_empty_text(value: Any) -> bool:
    return isinstance(value, str) and bool(value.strip())


def unquote_scalar(value: str) -> str:
    value = value.strip()
    if len(value) >= 2 and value[0] == value[-1] and value[0] in {'"', "'"}:
        return value[1:-1].strip()
    return value.strip()


def parse_scalar(value: str) -> Any:
    value = unquote_scalar(value)
    lowered = value.lower()
    if lowered in {"true", "false"}:
        return lowered == "true"
    if lowered in {"null", "none", "~"}:
        return None
    return value


def parse_frontmatter_fields(frontmatter: str) -> dict[str, Any]:
    fields: dict[str, Any] = {}
    current_parent: str | None = None
    for raw_line in frontmatter.splitlines():
        if not raw_line.strip() or raw_line.lstrip().startswith("#"):
            continue
        if raw_line.startswith((" ", "\t")):
            match = SIMPLE_KEY_VALUE_RE.match(raw_line.strip())
            if match and current_parent is not None:
                parent = fields.setdefault(current_parent, {})
                if isinstance(parent, dict):
                    parent[match.group(1)] = parse_scalar(match.group(2))
                continue
            if match:
                fields[match.group(1)] = parse_scalar(match.group(2))
                current_parent = None
            continue
        match = SIMPLE_KEY_VALUE_RE.match(raw_line)
        if not match:
            continue
        key, value = match.group(1), match.group(2)
        if value.strip() == "":
            fields[key] = {}
            current_parent = key
        else:
            fields[key] = parse_scalar(value)
            current_parent = None
    return fields


def parse_skill_frontmatter(content: str) -> FrontmatterParseResult:
    start_match = FRONTMATTER_DELIMITER_RE.match(content)
    if not start_match:
        return FrontmatterParseResult(False, {}, "", "missing_frontmatter_start")
    match = FRONTMATTER_END_RE.search(content, pos=start_match.end())
    if not match:
        return FrontmatterParseResult(False, {}, "", "missing_frontmatter_end")
    frontmatter = content[start_match.end() : match.start()]
    body = content[match.end() :]
    router = parse_frontmatter_fields(frontmatter)
    if not router:
        return FrontmatterParseResult(False, {}, body, "empty_or_unparseable_router")
    return FrontmatterParseResult(True, router, body, None)


def has_valid_router(router: dict[str, Any]) -> tuple[bool, str | None, str, str]:
    description = router.get("description")
    name = router.get("name")
    if not is_non_empty_text(name):
        return False, "missing_name", text_value(description), ""
    if not is_non_empty_text(description):
        return False, "missing_description", "", text_value(name)
    return True, None, text_value(description).strip(), text_value(name).strip()


def open_outputs(output_dir: Path, *, force: bool) -> dict[str, Any]:
    output_dir.mkdir(parents=True, exist_ok=True)
    paths = {
        "01_candidate_skill_dirs": output_dir / "01_candidate_skill_dirs.jsonl",
        "02_summary_status_ok": output_dir / "02_summary_status_ok.jsonl",
        "03_router_valid": output_dir / "03_router_valid.jsonl",
        "04_body_valid": output_dir / "04_body_valid.jsonl",
        "05_star_filtered": output_dir / "05_star_filtered.jsonl",
        "06_body_hash_deduplicated_skill_dirs": (
            output_dir / "06_body_hash_deduplicated_skill_dirs.jsonl"
        ),
        "07_valid_commit_evidence": output_dir / "07_valid_commit_evidence.jsonl",
        "08_final_valid_skill_dirs": output_dir / "08_final_valid_skill_dirs.jsonl",
        "rejections": output_dir / "rejections.jsonl",
    }
    stats_path = output_dir / "stats.json"
    temp_evidence_path = output_dir / "valid_commit_evidence.tmp.jsonl"
    if not force:
        existing = [str(path) for path in paths.values() if path.exists()]
        if stats_path.exists():
            existing.append(str(stats_path))
        if temp_evidence_path.exists():
            existing.append(str(temp_evidence_path))
        if existing:
            raise SystemExit(
                "Output files already exist; pass --force to overwrite:\n"
                + "\n".join(existing[:20])
            )
    handles = {name: path.open("w", encoding="utf-8") for name, path in paths.items()}
    handles["paths"] = paths
    handles["temp_evidence_path"] = temp_evidence_path
    handles["temp_evidence"] = temp_evidence_path.open("w", encoding="utf-8")
    return handles


def close_outputs(handles: dict[str, Any]) -> None:
    for name, handle in handles.items():
        if name in {"paths", "temp_evidence_path"}:
            continue
        handle.close()


def write_jsonl(handle: Any, row: dict[str, Any]) -> None:
    handle.write(json.dumps(row, ensure_ascii=False, sort_keys=True))
    handle.write("\n")


def reject(
    handles: dict[str, Any],
    stats: Counter[str],
    row: dict[str, Any],
    *,
    stage: str,
    reason: str,
) -> None:
    stats[f"rejected_{stage}"] += 1
    stats[f"reject_reason:{stage}:{reason}"] += 1
    payload = compact_skill_dir_row(row)
    payload["rejected_stage"] = stage
    payload["rejected_reason"] = reason
    write_jsonl(handles["rejections"], payload)


def compact_summary(row: dict[str, Any]) -> dict[str, Any]:
    return {
        "repo_id": row.get("repo_id"),
        "repo_name": row.get("repo_name") or row.get("github_full_name"),
        "github_full_name": row.get("github_full_name") or row.get("repo_name"),
        "default_branch": row.get("default_branch"),
        "stargazers_count": row.get("stargazers_count"),
        "skill_dir_path": normalize_path(row.get("skill_dir_path")),
        "skill_dir_url": row.get("skill_dir_url"),
        "skill_file_paths": row.get("skill_file_paths") or [],
        "skill_file_urls": row.get("skill_file_urls") or [],
        "skill_file_count": row.get("skill_file_count"),
        "complete_file_count": row.get("complete_file_count"),
        "status": row.get("status"),
        "commit_count": int_value(row.get("commit_count")),
        "patch_count": int_value(row.get("patch_count")),
        "missing_patch_count": int_value(row.get("missing_patch_count")),
        "first_commit_at": row.get("first_commit_at"),
        "last_commit_at": row.get("last_commit_at"),
        "history_source": row.get("history_source"),
    }


def base_candidate_row(latest: dict[str, Any], summary: dict[str, Any]) -> dict[str, Any]:
    latest_key = skill_file_key(latest)
    summary_payload = compact_summary(summary)
    return {
        **summary_payload,
        "skill_file_path": latest_key.path,
        "skill_blob_sha": latest.get("skill_blob_sha") or latest.get("sha"),
        "skill_file_html_url": latest.get("skill_file_html_url"),
        "skill_file_api_url": latest.get("skill_file_api_url"),
        "latest_status": latest.get("status"),
        "content_bytes": int_value(latest.get("content_bytes")),
        "content_sha256": latest.get("content_sha256"),
        "git_blob_sha_verified": latest.get("git_blob_sha_verified"),
        "candidate_joined_at": iso_now(),
    }


def compact_skill_dir_row(row: dict[str, Any]) -> dict[str, Any]:
    omitted = {"content", "body"}
    return {key: value for key, value in row.items() if key not in omitted}


def build_summary_indexes(
    summary_input: Path,
    *,
    progress: Progress,
    stats: Counter[str],
) -> tuple[dict[SkillFileKey, list[dict[str, Any]]], set[SkillDirKey]]:
    total_rows = count_jsonl_rows(summary_input)
    task = progress.add_task("Read skill dir summaries", total=total_rows)
    summaries_by_file: dict[SkillFileKey, list[dict[str, Any]]] = defaultdict(list)
    summary_dir_keys: set[SkillDirKey] = set()

    for row in read_jsonl(summary_input):
        stats["summary_rows"] += 1
        dir_key = dir_key_from_row(row)
        if not dir_key.repo_name:
            stats["summary_missing_repo"] += 1
            progress.advance(task)
            continue
        summary_dir_keys.add(dir_key)
        skill_paths = row.get("skill_file_paths")
        if not isinstance(skill_paths, list):
            stats["summary_missing_skill_file_paths"] += 1
            progress.advance(task)
            continue
        normalized_skill_paths = sorted(
            {
                normalize_path(path)
                for path in skill_paths
                if isinstance(path, str) and normalize_path(path)
            }
        )
        if not normalized_skill_paths:
            stats["summary_empty_skill_file_paths"] += 1
            progress.advance(task)
            continue
        if len(normalized_skill_paths) > 1:
            stats["summary_multi_skill_file_rows"] += 1
        for normalized_path in normalized_skill_paths:
            file_key = SkillFileKey(
                repo_name=dir_key.repo_name,
                default_branch=dir_key.default_branch,
                path=normalized_path,
            )
            if summaries_by_file[file_key]:
                stats["summary_file_key_multi_summary_rows"] += 1
            summaries_by_file[file_key].append(row)
        progress.advance(task)

    progress.remove_task(task)
    stats["summary_skill_file_keys"] = len(summaries_by_file)
    stats["summary_skill_dir_keys"] = len(summary_dir_keys)
    return summaries_by_file, summary_dir_keys


def body_hash(body: str) -> str:
    return hashlib.sha256(body.strip().encode("utf-8")).hexdigest()


def dedupe_score(row: dict[str, Any]) -> tuple[int, int, int]:
    return (
        int_value(row.get("commit_count")),
        int_value(row.get("stargazers_count")),
        int_value(row.get("content_bytes")),
    )


def build_candidates(
    latest_input: Path,
    summaries_by_file: dict[SkillFileKey, list[dict[str, Any]]],
    handles: dict[str, Any],
    stats: Counter[str],
    *,
    min_body_bytes: int,
    min_stars: int,
    limit_latest: int | None,
    progress: Progress,
) -> dict[SkillDirKey, dict[str, Any]]:
    total_rows = limit_latest if limit_latest is not None else count_jsonl_rows(latest_input)
    task = progress.add_task("Filter skill dir candidates", total=total_rows)
    by_body_hash: dict[str, dict[str, Any]] = {}
    processed = 0

    for latest in read_jsonl(latest_input):
        if limit_latest is not None and processed >= limit_latest:
            break
        processed += 1
        stats["latest_rows"] += 1
        key = skill_file_key(latest)
        summaries = summaries_by_file.get(key)
        if not summaries:
            stats["latest_without_matching_dir_summary"] += 1
            progress.advance(task)
            continue

        for summary in summaries:
            candidate = base_candidate_row(latest, summary)
            write_jsonl(handles["01_candidate_skill_dirs"], compact_skill_dir_row(candidate))
            stats["candidate_skill_file_dir_pairs"] += 1

            if str(summary.get("status") or "").casefold() != "ok":
                reject(handles, stats, candidate, stage="summary_status", reason="not_ok")
                continue
            write_jsonl(handles["02_summary_status_ok"], compact_skill_dir_row(candidate))
            stats["summary_status_ok_rows"] += 1

            if latest.get("status") != "ok" or not isinstance(latest.get("content"), str):
                reason = f"latest_status_{latest.get('status') or 'missing'}"
                reject(handles, stats, candidate, stage="latest_content", reason=reason)
                continue

            content = latest["content"]
            parsed = parse_skill_frontmatter(content)
            parsed_row = dict(candidate)
            parsed_row["frontmatter_parse_ok"] = parsed.ok
            parsed_row["frontmatter_parse_reason"] = parsed.reason
            parsed_row["router"] = parsed.router
            if not parsed.ok:
                reject(
                    handles,
                    stats,
                    parsed_row,
                    stage="frontmatter",
                    reason=parsed.reason or "frontmatter_parse_failed",
                )
                continue

            router_ok, router_reason, description, skill_name = has_valid_router(parsed.router)
            if not skill_name:
                skill_name = filename_stem(key.path)
            router_row = dict(parsed_row)
            router_row["skill_name"] = skill_name
            router_row["skill_description"] = description
            if not router_ok:
                reject(
                    handles,
                    stats,
                    router_row,
                    stage="router",
                    reason=router_reason or "invalid_router",
                )
                continue
            write_jsonl(handles["03_router_valid"], compact_skill_dir_row(router_row))
            stats["router_valid_rows"] += 1

            body = parsed.body.strip()
            body_bytes = len(body.encode("utf-8"))
            body_row = dict(router_row)
            body_row["body_bytes"] = body_bytes
            body_row["body_preview"] = body[:500]
            if body_bytes <= min_body_bytes:
                reject(handles, stats, body_row, stage="body", reason="body_too_small")
                continue
            if not TEXT_RE.search(body):
                reject(handles, stats, body_row, stage="body", reason="body_has_no_text")
                continue
            write_jsonl(handles["04_body_valid"], compact_skill_dir_row(body_row))
            stats["body_valid_rows"] += 1

            if int_value(summary.get("stargazers_count")) <= min_stars:
                reject(handles, stats, body_row, stage="repo_stars", reason="below_or_equal_min")
                continue
            star_row = dict(body_row)
            star_row["body_hash"] = body_hash(body)
            star_row["content"] = content
            star_row["body"] = parsed.body
            write_jsonl(handles["05_star_filtered"], compact_skill_dir_row(star_row))
            stats["star_filtered_rows"] += 1

            existing = by_body_hash.get(star_row["body_hash"])
            if existing is None or dedupe_score(star_row) > dedupe_score(existing):
                if existing is not None:
                    stats["body_hash_dedupe_replaced_rows"] += 1
                by_body_hash[star_row["body_hash"]] = star_row
            else:
                stats["body_hash_dedupe_discarded_rows"] += 1

        if processed % JSONL_BATCH_SIZE == 0:
            progress.update(
                task,
                description=(
                    "Filter skill dir candidates - "
                    f"processed {processed:,}, kept {len(by_body_hash):,} deduped"
                ),
            )
        progress.advance(task)

    deduped: dict[SkillDirKey, dict[str, Any]] = {}
    for row in by_body_hash.values():
        dir_key = dir_key_from_row(row)
        existing = deduped.get(dir_key)
        if existing is None or dedupe_score(row) > dedupe_score(existing):
            deduped[dir_key] = row
    for row in deduped.values():
        write_jsonl(handles["06_body_hash_deduplicated_skill_dirs"], compact_skill_dir_row(row))

    stats["body_hash_deduplicated_rows"] = len(by_body_hash)
    stats["deduplicated_skill_dir_rows"] = len(deduped)
    progress.remove_task(task)
    return deduped


def normalize_diff_line(value: str) -> str:
    return WHITESPACE_RE.sub("", value)


def patch_has_non_whitespace_change(patch: str) -> bool:
    removed: list[str] = []
    added: list[str] = []
    in_hunk = False
    for line in patch.splitlines():
        if line.startswith("@@"):
            in_hunk = True
            continue
        if not in_hunk:
            continue
        if line.startswith("\\ No newline"):
            continue
        if line.startswith("+") and not line.startswith("+++"):
            normalized = normalize_diff_line(line[1:])
            if normalized:
                added.append(normalized)
        elif line.startswith("-") and not line.startswith("---"):
            normalized = normalize_diff_line(line[1:])
            if normalized:
                removed.append(normalized)
    return bool(added or removed) and added != removed


def row_has_non_whitespace_change(row: dict[str, Any]) -> bool:
    patch = row.get("patch")
    if isinstance(patch, str) and patch_has_non_whitespace_change(patch):
        return True
    changed_files = row.get("changed_files")
    if not isinstance(changed_files, list):
        return False
    for file_record in changed_files:
        if not isinstance(file_record, dict):
            continue
        file_patch = file_record.get("patch")
        if isinstance(file_patch, str) and patch_has_non_whitespace_change(file_patch):
            return True
    return False


def row_has_any_patch_text(row: dict[str, Any]) -> bool:
    if isinstance(row.get("patch"), str) and row["patch"]:
        return True
    changed_files = row.get("changed_files")
    if not isinstance(changed_files, list):
        return False
    return any(
        isinstance(file_record, dict)
        and isinstance(file_record.get("patch"), str)
        and bool(file_record["patch"])
        for file_record in changed_files
    )


def changed_file_summary(row: dict[str, Any]) -> list[dict[str, Any]]:
    changed_files = row.get("changed_files")
    if not isinstance(changed_files, list):
        return []
    results = []
    for file_record in changed_files:
        if not isinstance(file_record, dict):
            continue
        results.append(
            {
                "filename": file_record.get("filename"),
                "previous_filename": file_record.get("previous_filename"),
                "status": file_record.get("status"),
                "additions": file_record.get("additions"),
                "deletions": file_record.get("deletions"),
                "changes": file_record.get("changes"),
                "patch_present": bool(file_record.get("patch_present"))
                or isinstance(file_record.get("patch"), str),
                "patch_missing_reason": file_record.get("patch_missing_reason"),
            }
        )
    return results


def compact_commit_evidence(row: dict[str, Any]) -> dict[str, Any]:
    return {
        "repo_name": row.get("repo_name") or row.get("github_full_name"),
        "github_full_name": row.get("github_full_name") or row.get("repo_name"),
        "default_branch": row.get("default_branch"),
        "skill_dir_path": normalize_path(row.get("skill_dir_path")),
        "skill_file_paths": row.get("skill_file_paths") or [],
        "commit_sha": row.get("commit_sha"),
        "commit_html_url": row.get("commit_html_url"),
        "committed_at": row.get("committed_at"),
        "message": row.get("message"),
        "changed_file_count": row.get("changed_file_count"),
        "changed_files": changed_file_summary(row),
        "patch_source": row.get("patch_source"),
        "patch_format": row.get("patch_format"),
        "valid_commit_checked_at": iso_now(),
    }


def commit_reject_reason(row: dict[str, Any]) -> str | None:
    message = text_value(row.get("message"))
    if TRIVIAL_COMMIT_MESSAGE_RE.search(message):
        return "trivial_message_keyword"
    if not row_has_any_patch_text(row):
        return "missing_patch_text"
    if not row_has_non_whitespace_change(row):
        return "no_non_whitespace_diff"
    return None


def scan_valid_commits(
    patches_input: Path,
    candidate_rows: dict[SkillDirKey, dict[str, Any]],
    handles: dict[str, Any],
    stats: Counter[str],
    *,
    limit_patches: int | None,
    progress: Progress,
) -> dict[SkillDirKey, int]:
    candidate_keys = set(candidate_rows)
    valid_commit_counts: Counter[SkillDirKey] = Counter()
    total_rows = limit_patches
    task = progress.add_task("Scan dir commit patches", total=total_rows)

    for index, row in enumerate(read_jsonl(patches_input), start=1):
        if limit_patches is not None and index > limit_patches:
            break
        stats["commit_patch_rows_scanned"] += 1
        dir_key = dir_key_from_row(row)
        if dir_key not in candidate_keys:
            progress.advance(task)
            continue
        stats["candidate_commit_patch_rows"] += 1
        reason = commit_reject_reason(row)
        if reason is not None:
            stats[f"commit_rejected:{reason}"] += 1
            progress.advance(task)
            continue
        valid_commit_counts[dir_key] += 1
        evidence = compact_commit_evidence(row)
        write_jsonl(handles["temp_evidence"], evidence)
        stats["valid_commit_evidence_rows"] += 1
        if index % JSONL_BATCH_SIZE == 0:
            progress.update(
                task,
                description=(
                    "Scan dir commit patches - "
                    f"scanned {index:,}, valid evidence {stats['valid_commit_evidence_rows']:,}"
                ),
            )
        progress.advance(task)

    progress.remove_task(task)
    return dict(valid_commit_counts)


def emit_final_outputs(
    candidate_rows: dict[SkillDirKey, dict[str, Any]],
    valid_commit_counts: dict[SkillDirKey, int],
    handles: dict[str, Any],
    stats: Counter[str],
    *,
    min_valid_commits: int,
) -> None:
    final_keys = {
        key for key, count in valid_commit_counts.items() if count >= min_valid_commits
    }
    for key, row in candidate_rows.items():
        count = int(valid_commit_counts.get(key, 0))
        if key not in final_keys:
            rejection = dict(row)
            rejection["valid_commit_count"] = count
            reject(
                handles,
                stats,
                rejection,
                stage="valid_commit_count",
                reason="below_min_valid_commits",
            )
            continue
        final_row = dict(row)
        final_row["valid_commit_count"] = count
        final_row["validated_at"] = iso_now()
        write_jsonl(handles["08_final_valid_skill_dirs"], final_row)
        stats["final_valid_skill_dirs"] += 1

    handles["temp_evidence"].close()
    with handles["temp_evidence_path"].open("r", encoding="utf-8") as evidence_handle:
        for line in evidence_handle:
            row = json.loads(line)
            key = dir_key_from_row(row)
            if key in final_keys:
                write_jsonl(handles["07_valid_commit_evidence"], row)
                stats["final_valid_commit_evidence_rows"] += 1
    handles["temp_evidence_path"].unlink(missing_ok=True)


def write_stats(output_dir: Path, stats: Counter[str], args: argparse.Namespace) -> None:
    payload = {
        "generated_at": iso_now(),
        "latest_content_input": str(args.latest_content_input),
        "dir_summary_input": str(args.dir_summary_input),
        "dir_patches_input": str(args.dir_patches_input),
        "output_dir": str(output_dir),
        "criteria": {
            "candidate_intersection": [
                "skill_file_latest_content.repo_name/default_branch/path",
                "skill_dir_commit_patch_summary.skill_file_paths",
            ],
            "requires_dir_summary_status_ok": True,
            "requires_latest_status_ok": True,
            "requires_frontmatter_router": True,
            "requires_description": True,
            "requires_name": True,
            "min_body_bytes_after_frontmatter": args.min_body_bytes,
            "min_repo_stars_exclusive": args.min_stars,
            "dedupe_key": ["body_hash"],
            "excluded_commit_message_regex": TRIVIAL_COMMIT_MESSAGE_RE.pattern,
            "diff_validation": "stored patch must contain a non-whitespace change after ignoring blank lines",
            "min_valid_commits": args.min_valid_commits,
        },
        "counts": dict(sorted(stats.items())),
        "outputs": {
            "candidate_skill_dirs": str(output_dir / "01_candidate_skill_dirs.jsonl"),
            "summary_status_ok": str(output_dir / "02_summary_status_ok.jsonl"),
            "router_valid": str(output_dir / "03_router_valid.jsonl"),
            "body_valid": str(output_dir / "04_body_valid.jsonl"),
            "star_filtered": str(output_dir / "05_star_filtered.jsonl"),
            "body_hash_deduplicated_skill_dirs": str(
                output_dir / "06_body_hash_deduplicated_skill_dirs.jsonl"
            ),
            "valid_commit_evidence": str(output_dir / "07_valid_commit_evidence.jsonl"),
            "final_valid_skill_dirs": str(output_dir / "08_final_valid_skill_dirs.jsonl"),
            "rejections": str(output_dir / "rejections.jsonl"),
            "stats": str(output_dir / "stats.json"),
        },
    }
    path = output_dir / "stats.json"
    with path.open("w", encoding="utf-8") as handle:
        json.dump(payload, handle, ensure_ascii=False, indent=2, sort_keys=True)
        handle.write("\n")


def print_stats_table(console: Console, stats: Counter[str]) -> None:
    rows = [
        ("candidate_skill_file_dir_pairs", "Candidate latest-content and dir-summary intersections"),
        ("summary_status_ok_rows", "After directory summary status == ok"),
        ("router_valid_rows", "After frontmatter router validation"),
        ("body_valid_rows", "After body validation"),
        ("star_filtered_rows", "After repo stars filter"),
        ("deduplicated_skill_dir_rows", "After body-hash and skill-dir dedupe"),
        ("final_valid_skill_dirs", "After valid commit count filter"),
    ]
    table = Table(title="Valid skill-dir filter stage counts")
    table.add_column("Counter", style="cyan")
    table.add_column("Count", justify="right", style="green")
    table.add_column("Description")
    for key, description in rows:
        table.add_row(key, f"{int(stats.get(key, 0)):,}", description)
    console.print(table)

    rejection_rows = [
        (key.removeprefix("reject_reason:"), value)
        for key, value in stats.items()
        if key.startswith("reject_reason:")
    ]
    commit_rejection_rows = [
        (key.removeprefix("commit_rejected:"), value)
        for key, value in stats.items()
        if key.startswith("commit_rejected:")
    ]
    if rejection_rows or commit_rejection_rows:
        reject_table = Table(title="Rejection reasons")
        reject_table.add_column("Reason", style="cyan")
        reject_table.add_column("Count", justify="right", style="red")
        for reason, count in sorted(
            rejection_rows + commit_rejection_rows,
            key=lambda item: (-item[1], item[0]),
        ):
            reject_table.add_row(reason, f"{count:,}")
        console.print(reject_table)


def validate_args(args: argparse.Namespace) -> None:
    for path_arg in ("latest_content_input", "dir_summary_input", "dir_patches_input"):
        path = getattr(args, path_arg)
        if not path.exists():
            raise SystemExit(f"--{path_arg.replace('_', '-')} does not exist: {path}")
    if args.min_body_bytes < 0:
        raise SystemExit("--min-body-bytes cannot be negative.")
    if args.min_stars < 0:
        raise SystemExit("--min-stars cannot be negative.")
    if args.min_valid_commits < 1:
        raise SystemExit("--min-valid-commits must be at least 1.")
    if args.limit_latest is not None and args.limit_latest < 1:
        raise SystemExit("--limit-latest must be at least 1.")
    if args.limit_patches is not None and args.limit_patches < 1:
        raise SystemExit("--limit-patches must be at least 1.")


def main() -> None:
    args = parse_args()
    validate_args(args)
    console = Console()
    console.log(f"Latest content input: {args.latest_content_input}")
    console.log(f"Directory summary input: {args.dir_summary_input}")
    console.log(f"Directory patches input: {args.dir_patches_input}")
    console.log(f"Output dir: {args.output_dir}")

    stats: Counter[str] = Counter()
    handles = open_outputs(args.output_dir, force=args.force)
    progress = Progress(
        SpinnerColumn(),
        TextColumn("[progress.description]{task.description}"),
        BarColumn(),
        MofNCompleteColumn(),
        TimeElapsedColumn(),
        TimeRemainingColumn(),
        console=console,
    )
    try:
        with progress:
            summaries_by_file, _ = build_summary_indexes(
                args.dir_summary_input,
                progress=progress,
                stats=stats,
            )
            candidate_rows = build_candidates(
                args.latest_content_input,
                summaries_by_file,
                handles,
                stats,
                min_body_bytes=args.min_body_bytes,
                min_stars=args.min_stars,
                limit_latest=args.limit_latest,
                progress=progress,
            )
            valid_commit_counts = scan_valid_commits(
                args.dir_patches_input,
                candidate_rows,
                handles,
                stats,
                limit_patches=args.limit_patches,
                progress=progress,
            )
            emit_final_outputs(
                candidate_rows,
                valid_commit_counts,
                handles,
                stats,
                min_valid_commits=args.min_valid_commits,
            )
    finally:
        close_outputs(handles)
    write_stats(args.output_dir, stats, args)
    print_stats_table(console, stats)
    console.print(
        (
            f"Wrote {stats['final_valid_skill_dirs']:,} final valid skill dirs "
            f"to {args.output_dir / '08_final_valid_skill_dirs.jsonl'}"
        ),
        style="bold green",
    )


if __name__ == "__main__":
    main()
