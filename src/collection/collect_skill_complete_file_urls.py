#!/usr/bin/env python3

from __future__ import annotations

import argparse
import concurrent.futures as futures
import json
import shutil
import sqlite3
import time
from collections.abc import Iterable
from pathlib import Path
from typing import Any
from urllib.parse import quote, urlparse

import requests
from rich.console import Console
from rich.progress import (
    BarColumn,
    MofNCompleteColumn,
    Progress,
    SpinnerColumn,
    TaskID,
    TextColumn,
    TimeElapsedColumn,
    TimeRemainingColumn,
)

from collect_skill_repos import (
    DEFAULT_GITHUB_TOKEN_FILE,
    MIN_CACHE_FREE_BYTES,
    PROGRESS_UPDATE_INTERVAL,
    REPO_NAME_RE,
    SQLITE_BATCH_SIZE,
    TokenPool,
    atomic_write_json,
    count_jsonl_rows,
    existing_disk_path,
    find_skill_files,
    format_bytes,
    github_error_record,
    github_get_json,
    github_headers,
    github_repo_url,
    iso_now,
    load_github_tokens,
    read_jsonl,
    skill_file_html_url,
)


DATA_ROOT = Path(__file__).resolve().parents[2] / "data/collection"
DEFAULT_SKILL_FILE_URLS_INPUT = DATA_ROOT / "skill_file_urls.jsonl"
DEFAULT_CACHE_DIR = DATA_ROOT / "skill-complete-file-candidates"
DEFAULT_SKILL_REPOS_OUTPUT = DATA_ROOT / "skill_repos.jsonl"
DEFAULT_SKILL_COMPLETE_FILE_URLS_OUTPUT = DATA_ROOT / "skill_complete_file_urls.jsonl"


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Scan repositories from skill_file_urls.jsonl and write repository "
            "summaries plus complete per-skill-folder file URL JSONL outputs."
        )
    )
    parser.add_argument(
        "--skill-file-urls-input",
        "--candidate-jsonl",
        "--input",
        dest="skill_file_urls_input",
        type=Path,
        default=DEFAULT_SKILL_FILE_URLS_INPUT,
        help=(
            "JSONL with one known skill file URL per row, produced by "
            f"collect_skill_repos.py. Default: {DEFAULT_SKILL_FILE_URLS_INPUT}."
        ),
    )
    parser.add_argument(
        "--cache-dir",
        type=Path,
        default=DEFAULT_CACHE_DIR,
        help=(
            "Directory for resumable SQLite cache and manifest. Relative paths are "
            f"resolved under {DATA_ROOT}. Default: {DEFAULT_CACHE_DIR}."
        ),
    )
    parser.add_argument(
        "--cache-db",
        type=Path,
        help=(
            "Optional explicit SQLite cache path. Relative paths are resolved under "
            f"{DATA_ROOT}. Default: --cache-dir/github_complete_skill_tree_cache.sqlite."
        ),
    )
    parser.add_argument(
        "--skill-repos-output",
        type=Path,
        default=DEFAULT_SKILL_REPOS_OUTPUT,
        help=(
            "JSONL output for repositories containing at least one skill unit. "
            f"Default: {DEFAULT_SKILL_REPOS_OUTPUT}."
        ),
    )
    parser.add_argument(
        "--skill-complete-file-urls-output",
        type=Path,
        default=DEFAULT_SKILL_COMPLETE_FILE_URLS_OUTPUT,
        help=(
            "JSONL output with one row per skill file directory, including every "
            "blob file path and URL under that directory. "
            f"Default: {DEFAULT_SKILL_COMPLETE_FILE_URLS_OUTPUT}."
        ),
    )
    parser.add_argument(
        "--github-token",
        help=(
            "Single GitHub token. When omitted, tokens are loaded from "
            "--github-token-file first, then GITHUB_TOKEN."
        ),
    )
    parser.add_argument(
        "--github-token-file",
        type=Path,
        default=DEFAULT_GITHUB_TOKEN_FILE,
        help=(
            "Optional file with one GitHub token per line, used when --github-token "
            f"is not set. Default: {DEFAULT_GITHUB_TOKEN_FILE}."
        ),
    )
    parser.add_argument(
        "--github-api-url",
        default="https://api.github.com",
        help="GitHub API base URL. Default: https://api.github.com.",
    )
    parser.add_argument(
        "--github-timeout",
        type=int,
        default=30,
        help="HTTP timeout in seconds for GitHub API requests. Default: 30.",
    )
    parser.add_argument(
        "--github-retries",
        type=int,
        default=3,
        help="Retry count for transient GitHub API errors. Default: 3.",
    )
    parser.add_argument(
        "--github-request-delay",
        type=float,
        default=0.0,
        help="Optional sleep in seconds after each GitHub API request. Default: 0.",
    )
    parser.add_argument(
        "--max-workers",
        type=int,
        default=4,
        help="Maximum concurrent GitHub API workers. Default: 4.",
    )
    parser.add_argument(
        "--limit-repos",
        type=int,
        help="Optional limit on uncached repositories to scan, useful for tests.",
    )
    parser.add_argument(
        "--force-github",
        "--force-cache",
        dest="force_github",
        action="store_true",
        help="Clear the GitHub tree cache and rescan repositories.",
    )
    return parser.parse_args(argv)


def resolve_data_path(path: Path) -> Path:
    if path.is_absolute():
        return path
    if path.parts and path.parts[0] == "data":
        return DATA_ROOT / Path(*path.parts[1:])
    return DATA_ROOT / path


def cache_dir_path(args: argparse.Namespace) -> Path:
    return resolve_data_path(args.cache_dir)


def cache_db_path(args: argparse.Namespace) -> Path:
    if args.cache_db is not None:
        return resolve_data_path(args.cache_db)
    return cache_dir_path(args) / "github_complete_skill_tree_cache.sqlite"


def existing_candidate_repo_name(candidate: dict[str, Any]) -> str:
    for key in ("repo_name", "github_full_name", "full_name"):
        value = candidate.get(key)
        if isinstance(value, str) and REPO_NAME_RE.match(value):
            return value

    html_url = candidate.get("html_url")
    if isinstance(html_url, str):
        parts = urlparse(html_url).path.strip("/").split("/")
        if len(parts) >= 2:
            repo_name = f"{parts[0]}/{parts[1]}"
            if REPO_NAME_RE.match(repo_name):
                return repo_name

    return ""


def directory_html_url(repo_html_url: str, default_branch: str, dir_path: str) -> str:
    encoded_branch = quote(default_branch, safe="")
    base = f"{repo_html_url.rstrip('/')}/tree/{encoded_branch}"
    if not dir_path:
        return base
    return f"{base}/{quote(dir_path, safe='/')}"


def skill_dir_path(path: str) -> str:
    normalized = path.strip("/")
    if "/" not in normalized:
        return ""
    return normalized.rsplit("/", 1)[0]


def path_is_under_dir(path: str, dir_path: str) -> bool:
    normalized_path = path.strip("/")
    normalized_dir = dir_path.strip("/")
    if not normalized_dir:
        return True
    return normalized_path.startswith(f"{normalized_dir}/")


def iter_blob_files(
    tree_payload: dict[str, Any],
    *,
    repo_html_url: str,
    default_branch: str,
) -> Iterable[dict[str, Any]]:
    tree = tree_payload.get("tree")
    if not isinstance(tree, list):
        return

    for entry in tree:
        if not isinstance(entry, dict) or entry.get("type") != "blob":
            continue
        path = entry.get("path")
        if not isinstance(path, str) or not path:
            continue
        yield {
            "path": path,
            "html_url": skill_file_html_url(repo_html_url, default_branch, path),
            "api_url": entry.get("url"),
            "sha": entry.get("sha"),
            "size": entry.get("size"),
        }


def build_skill_units(
    tree_payload: dict[str, Any],
    skill_files: list[dict[str, Any]],
    *,
    repo_html_url: str,
    default_branch: str,
) -> list[dict[str, Any]]:
    blob_files = sorted(
        iter_blob_files(
            tree_payload,
            repo_html_url=repo_html_url,
            default_branch=default_branch,
        ),
        key=lambda item: str(item.get("path") or ""),
    )
    units_by_dir: dict[str, dict[str, Any]] = {}

    for skill_file in skill_files:
        path = skill_file.get("path")
        if not isinstance(path, str) or not path:
            continue
        dir_path = skill_dir_path(path)
        unit = units_by_dir.setdefault(
            dir_path,
            {
                "skill_dir_path": dir_path,
                "skill_dir_url": directory_html_url(repo_html_url, default_branch, dir_path),
                "skill_files": [],
            },
        )
        unit["skill_files"].append(skill_file)

    skill_units: list[dict[str, Any]] = []
    for dir_path, unit in sorted(units_by_dir.items()):
        unit_skill_files = sorted(
            unit["skill_files"],
            key=lambda item: str(item.get("path") or ""),
        )
        unit_files = [
            file_record
            for file_record in blob_files
            if path_is_under_dir(str(file_record.get("path") or ""), dir_path)
        ]
        unit.update(
            {
                "skill_file_count": len(unit_skill_files),
                "skill_files": unit_skill_files,
                "skill_file_paths": [
                    item.get("path")
                    for item in unit_skill_files
                    if isinstance(item.get("path"), str)
                ],
                "skill_file_urls": [
                    item.get("html_url")
                    for item in unit_skill_files
                    if isinstance(item.get("html_url"), str)
                ],
                "complete_file_count": len(unit_files),
                "file_paths": [
                    item.get("path")
                    for item in unit_files
                    if isinstance(item.get("path"), str)
                ],
                "file_urls": [
                    item.get("html_url")
                    for item in unit_files
                    if isinstance(item.get("html_url"), str)
                ],
                "files": unit_files,
            }
        )
        skill_units.append(unit)

    return skill_units


def fetch_repo_complete_skill_scan(
    candidate: dict[str, Any],
    *,
    token_pool: TokenPool,
    api_url: str,
    timeout: int,
    retries: int,
    request_delay: float,
) -> dict[str, Any]:
    repo_name = existing_candidate_repo_name(candidate)
    if not REPO_NAME_RE.match(repo_name):
        return github_error_record(
            repo_name,
            "invalid_repo_name",
            error="repo_name must be owner/repo",
        )

    repo_url = github_repo_url(api_url, repo_name)
    repo_payload, error_record = github_get_json(
        repo_url,
        repo_name=repo_name,
        token_pool=token_pool,
        timeout=timeout,
        retries=retries,
        request_delay=request_delay,
        not_found_status="not_found",
    )
    if error_record is not None:
        return error_record
    assert repo_payload is not None

    default_branch = repo_payload.get("default_branch")
    repo_html_url = repo_payload.get("html_url")
    if not isinstance(default_branch, str) or not default_branch:
        return github_error_record(
            repo_name,
            "tree_unavailable",
            error="repository default_branch is missing",
            repo_payload=repo_payload,
        )
    if not isinstance(repo_html_url, str) or not repo_html_url:
        repo_html_url = f"https://github.com/{repo_name}"

    tree_url = (
        f"{repo_url}/git/trees/{quote(default_branch, safe='')}"
        "?recursive=1"
    )
    tree_payload, error_record = github_get_json(
        tree_url,
        repo_name=repo_name,
        token_pool=token_pool,
        timeout=timeout,
        retries=retries,
        request_delay=request_delay,
        not_found_status="tree_not_found",
    )
    if error_record is not None:
        error_record["github_id"] = repo_payload.get("id")
        error_record["full_name"] = repo_payload.get("full_name") or repo_name
        error_record["html_url"] = repo_html_url
        error_record["default_branch"] = default_branch
        error_record["stargazers_count"] = repo_payload.get("stargazers_count")
        return error_record
    assert tree_payload is not None

    skill_files = find_skill_files(
        tree_payload,
        repo_html_url=repo_html_url,
        default_branch=default_branch,
    )
    skill_units = build_skill_units(
        tree_payload,
        skill_files,
        repo_html_url=repo_html_url,
        default_branch=default_branch,
    )
    complete_file_count = sum(
        int(unit.get("complete_file_count") or 0)
        for unit in skill_units
    )

    return {
        "repo_name": repo_name,
        "status": "ok" if skill_units else "no_skill",
        "github_id": repo_payload.get("id"),
        "full_name": repo_payload.get("full_name") or repo_name,
        "html_url": repo_html_url,
        "default_branch": default_branch,
        "stargazers_count": repo_payload.get("stargazers_count"),
        "tree_sha": tree_payload.get("sha"),
        "tree_truncated": bool(tree_payload.get("truncated")),
        "skill_file_count": len(skill_files),
        "skill_unit_count": len(skill_units),
        "complete_file_count": complete_file_count,
        "skill_files": skill_files,
        "skill_units": skill_units,
        "checked_at": iso_now(),
    }


def ensure_cache_disk_space(path: Path) -> None:
    usage = shutil.disk_usage(existing_disk_path(path.parent))
    if usage.free >= MIN_CACHE_FREE_BYTES:
        return
    raise SystemExit(
        f"Cache SQLite path {path} is on a filesystem with only "
        f"{format_bytes(usage.free)} free. Use --cache-dir {DEFAULT_CACHE_DIR} "
        f"or --cache-db {DEFAULT_CACHE_DIR / 'github_complete_skill_tree_cache.sqlite'}."
    )


def reset_cache_db(path: Path) -> None:
    for suffix in ("", "-wal", "-shm"):
        current_path = Path(str(path) + suffix)
        if current_path.exists():
            current_path.unlink()


def open_cache_db(path: Path) -> sqlite3.Connection:
    ensure_cache_disk_space(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(path)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode = WAL")
    conn.execute("PRAGMA synchronous = NORMAL")
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS repo_complete_skill_scan (
            repo_name TEXT PRIMARY KEY,
            status TEXT NOT NULL,
            skill_file_count INTEGER NOT NULL,
            skill_unit_count INTEGER NOT NULL,
            complete_file_count INTEGER NOT NULL,
            record_json TEXT NOT NULL,
            candidate_json TEXT NOT NULL,
            checked_at TEXT NOT NULL
        )
        """
    )
    conn.execute(
        """
        CREATE INDEX IF NOT EXISTS idx_repo_complete_skill_scan_status
        ON repo_complete_skill_scan(status)
        """
    )
    conn.execute(
        """
        CREATE INDEX IF NOT EXISTS idx_repo_complete_skill_scan_unit_count
        ON repo_complete_skill_scan(skill_unit_count)
        """
    )
    conn.commit()
    return conn


def load_cached_repo_names(path: Path) -> set[str]:
    if not path.exists():
        return set()
    conn = sqlite3.connect(f"file:{path}?mode=ro", uri=True)
    try:
        return {
            str(row[0])
            for row in conn.execute("SELECT repo_name FROM repo_complete_skill_scan")
        }
    finally:
        conn.close()


def cache_scan_record(
    conn: sqlite3.Connection,
    record: dict[str, Any],
    candidate: dict[str, Any],
) -> None:
    repo_name = str(
        record.get("repo_name")
        or existing_candidate_repo_name(candidate)
        or ""
    )
    if not repo_name:
        return
    try:
        skill_file_count = int(record.get("skill_file_count") or 0)
    except (TypeError, ValueError):
        skill_file_count = 0
    try:
        skill_unit_count = int(record.get("skill_unit_count") or 0)
    except (TypeError, ValueError):
        skill_unit_count = 0
    try:
        complete_file_count = int(record.get("complete_file_count") or 0)
    except (TypeError, ValueError):
        complete_file_count = 0
    checked_at = str(record.get("checked_at") or iso_now())
    conn.execute(
        """
        INSERT INTO repo_complete_skill_scan (
            repo_name,
            status,
            skill_file_count,
            skill_unit_count,
            complete_file_count,
            record_json,
            candidate_json,
            checked_at
        )
        VALUES (?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(repo_name) DO UPDATE SET
            status = excluded.status,
            skill_file_count = excluded.skill_file_count,
            skill_unit_count = excluded.skill_unit_count,
            complete_file_count = excluded.complete_file_count,
            record_json = excluded.record_json,
            candidate_json = excluded.candidate_json,
            checked_at = excluded.checked_at
        """,
        (
            repo_name,
            str(record.get("status") or "error"),
            skill_file_count,
            skill_unit_count,
            complete_file_count,
            json.dumps(record, sort_keys=True),
            json.dumps(candidate, sort_keys=True),
            checked_at,
        ),
    )


def cache_counts(conn: sqlite3.Connection) -> tuple[int, int, int, int]:
    row = conn.execute(
        """
        SELECT
            COUNT(1),
            SUM(CASE WHEN skill_unit_count > 0 THEN 1 ELSE 0 END),
            SUM(skill_unit_count),
            SUM(complete_file_count)
        FROM repo_complete_skill_scan
        """
    ).fetchone()
    return (
        int(row[0] or 0),
        int(row[1] or 0),
        int(row[2] or 0),
        int(row[3] or 0),
    )


def iter_candidate_rows(
    path: Path,
    cached_repo_names: set[str],
    *,
    limit: int | None,
) -> Iterable[dict[str, Any]]:
    yielded = 0
    seen: set[str] = set()
    for candidate in read_jsonl(path):
        repo_name = existing_candidate_repo_name(candidate)
        if not repo_name:
            continue
        if repo_name in seen or repo_name in cached_repo_names:
            continue
        seen.add(repo_name)
        candidate = dict(candidate)
        candidate["repo_name"] = repo_name
        yield candidate
        yielded += 1
        if limit is not None and yielded >= limit:
            break


def count_pending_candidates(
    path: Path,
    cached_repo_names: set[str],
    *,
    limit: int | None,
) -> int:
    return sum(1 for _ in iter_candidate_rows(path, cached_repo_names, limit=limit))


def format_wait_seconds(seconds: int) -> str:
    if seconds <= 0:
        return "now"
    minutes, seconds = divmod(seconds, 60)
    if minutes == 0:
        return f"{seconds}s"
    hours, minutes = divmod(minutes, 60)
    if hours == 0:
        return f"{minutes}m{seconds:02d}s"
    return f"{hours}h{minutes:02d}m"


def token_pool_rate_limit_summary(token_pool: TokenPool) -> str:
    now = time.time()
    with token_pool.lock:
        remaining = list(token_pool.remaining)
        resets = list(token_pool.reset)
        limited_until = list(token_pool.limited_until)
        token_count = len(token_pool.tokens)

    limited_count = sum(1 for limited_at in limited_until if limited_at > now)
    active_count = max(0, token_count - limited_count)
    known_remaining = [
        (index, value)
        for index, value in enumerate(remaining)
        if value >= 0
    ]
    active_text = f"active={active_count}/{token_count}"
    if not known_remaining:
        return f"rate min=unknown {active_text}"

    min_index, min_remaining = min(known_remaining, key=lambda item: item[1])
    reset_at = resets[min_index] if min_index < len(resets) else 0
    reset_text = "unknown"
    if reset_at > 0:
        reset_text = format_wait_seconds(max(0, int(reset_at - now)))
    return f"rate min={min_remaining:,} reset={reset_text} {active_text}"


def seed_token_pool_rate_limits(
    token_pool: TokenPool,
    rate_limits: dict[str, tuple[int, int]] | None,
) -> None:
    if not rate_limits:
        return
    with token_pool.lock:
        for index, token in enumerate(token_pool.tokens):
            remaining, reset = rate_limits.get(token, (-1, 0))
            token_pool.remaining[index] = remaining
            token_pool.reset[index] = reset


def scan_progress_description(
    completed: int,
    pending_count: int,
    token_pool: TokenPool,
) -> str:
    return (
        f"Scan GitHub trees - {completed:,}/{pending_count:,} repos; "
        f"{token_pool_rate_limit_summary(token_pool)}"
    )


def scan_repositories(
    args: argparse.Namespace,
    *,
    tokens: list[str],
    token_rate_limits: dict[str, tuple[int, int]] | None,
    progress: Progress,
    phase_task: TaskID,
) -> tuple[Path, int, int, int, int]:
    db_path = cache_db_path(args)
    if args.force_github:
        reset_cache_db(db_path)

    conn = open_cache_db(db_path)
    cached_repo_names = load_cached_repo_names(db_path)
    pending_count = count_pending_candidates(
        args.skill_file_urls_input,
        cached_repo_names,
        limit=args.limit_repos,
    )
    total_cached, skill_repo_count, skill_unit_count, complete_file_count = cache_counts(conn)
    update_phase(
        progress,
        phase_task,
        (
            "scanning GitHub trees "
            f"({total_cached:,} cached, {pending_count:,} pending)"
        ),
    )

    if pending_count == 0:
        conn.close()
        return (
            db_path,
            total_cached,
            skill_repo_count,
            skill_unit_count,
            complete_file_count,
        )

    token_pool = TokenPool(tokens)
    seed_token_pool_rate_limits(token_pool, token_rate_limits)
    worker_count = min(args.max_workers, pending_count)
    max_pending = max(16, worker_count * 4)
    candidate_iter = iter(
        iter_candidate_rows(
            args.skill_file_urls_input,
            cached_repo_names,
            limit=args.limit_repos,
        )
    )
    pending: dict[futures.Future[dict[str, Any]], dict[str, Any]] = {}
    submitted = 0
    completed = 0
    scan_task = progress.add_task(
        scan_progress_description(0, pending_count, token_pool),
        total=pending_count,
    )

    def submit_until_full(executor: futures.ThreadPoolExecutor) -> None:
        nonlocal submitted
        while len(pending) < max_pending:
            try:
                candidate = next(candidate_iter)
            except StopIteration:
                return
            future = executor.submit(
                fetch_repo_complete_skill_scan,
                candidate,
                token_pool=token_pool,
                api_url=args.github_api_url,
                timeout=args.github_timeout,
                retries=args.github_retries,
                request_delay=args.github_request_delay,
            )
            pending[future] = candidate
            submitted += 1

    try:
        with futures.ThreadPoolExecutor(max_workers=worker_count) as executor:
            submit_until_full(executor)
            while pending:
                done, _ = futures.wait(
                    pending,
                    timeout=0.5,
                    return_when=futures.FIRST_COMPLETED,
                )
                if not done:
                    continue
                for future in done:
                    candidate = pending.pop(future)
                    repo_name = existing_candidate_repo_name(candidate)
                    try:
                        record = future.result()
                    except Exception as exc:
                        record = github_error_record(
                            repo_name,
                            "error",
                            error=f"worker exception: {type(exc).__name__}: {exc}",
                        )
                    cache_scan_record(conn, record, candidate)
                    completed += 1
                    if completed % PROGRESS_UPDATE_INTERVAL == 0:
                        conn.commit()
                    progress.update(
                        scan_task,
                        description=scan_progress_description(
                            completed,
                            pending_count,
                            token_pool,
                        ),
                    )
                    progress.advance(scan_task)
                submit_until_full(executor)
    finally:
        conn.commit()
        total_cached, skill_repo_count, skill_unit_count, complete_file_count = cache_counts(conn)
        conn.close()
        progress.remove_task(scan_task)

    return (
        db_path,
        total_cached,
        skill_repo_count,
        skill_unit_count,
        complete_file_count,
    )


def iter_skill_records(
    conn: sqlite3.Connection,
) -> Iterable[tuple[dict[str, Any], dict[str, Any]]]:
    cursor = conn.execute(
        """
        SELECT record_json, candidate_json
        FROM repo_complete_skill_scan
        WHERE skill_unit_count > 0
        ORDER BY repo_name
        """
    )
    while True:
        rows = cursor.fetchmany(SQLITE_BATCH_SIZE)
        if not rows:
            break
        for row in rows:
            try:
                record = json.loads(row["record_json"])
                candidate = json.loads(row["candidate_json"])
            except json.JSONDecodeError:
                continue
            if isinstance(record, dict) and isinstance(candidate, dict):
                yield record, candidate


def write_outputs(
    db_path: Path,
    skill_repos_output: Path,
    skill_complete_file_urls_output: Path,
    *,
    progress: Progress,
    phase_task: TaskID,
) -> tuple[int, int, int]:
    update_phase(progress, phase_task, "writing skill repository and complete file URL outputs")
    skill_repos_output.parent.mkdir(parents=True, exist_ok=True)
    skill_complete_file_urls_output.parent.mkdir(parents=True, exist_ok=True)
    repo_temp_path = skill_repos_output.with_suffix(skill_repos_output.suffix + ".tmp")
    unit_temp_path = skill_complete_file_urls_output.with_suffix(
        skill_complete_file_urls_output.suffix + ".tmp"
    )
    conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)
    conn.row_factory = sqlite3.Row
    repo_count = 0
    skill_unit_count = 0
    complete_file_count = 0
    output_task = progress.add_task("Write skill outputs", total=None)

    try:
        with (
            repo_temp_path.open("w", encoding="utf-8") as repo_handle,
            unit_temp_path.open("w", encoding="utf-8") as unit_handle,
        ):
            for record, candidate in iter_skill_records(conn):
                skill_units = record.get("skill_units")
                if not isinstance(skill_units, list) or not skill_units:
                    continue
                repo_name = str(
                    candidate.get("repo_name")
                    or record.get("repo_name")
                    or ""
                )
                skill_paths = sorted(
                    {
                        str(path)
                        for unit in skill_units
                        if isinstance(unit, dict)
                        for path in unit.get("skill_file_paths", [])
                        if isinstance(path, str)
                    }
                )
                skill_urls = sorted(
                    {
                        str(url)
                        for unit in skill_units
                        if isinstance(unit, dict)
                        for url in unit.get("skill_file_urls", [])
                        if isinstance(url, str)
                    }
                )
                skill_dir_paths = [
                    unit.get("skill_dir_path")
                    for unit in skill_units
                    if isinstance(unit, dict)
                ]
                skill_dir_urls = [
                    unit.get("skill_dir_url")
                    for unit in skill_units
                    if isinstance(unit, dict)
                ]
                repo_complete_file_count = sum(
                    int(unit.get("complete_file_count") or 0)
                    for unit in skill_units
                    if isinstance(unit, dict)
                )
                repo_payload = {
                    "repo_id": candidate.get("repo_id") or record.get("github_id"),
                    "repo_name": repo_name,
                    "github_full_name": record.get("full_name") or repo_name,
                    "html_url": record.get("html_url"),
                    "default_branch": record.get("default_branch"),
                    "stargazers_count": record.get("stargazers_count"),
                    "star_count": record.get("stargazers_count"),
                    "skill_file_count": len(skill_paths),
                    "skill_unit_count": len(skill_units),
                    "complete_file_count": repo_complete_file_count,
                    "skill_paths": skill_paths,
                    "skill_file_urls": skill_urls,
                    "skill_dir_paths": skill_dir_paths,
                    "skill_dir_urls": skill_dir_urls,
                    "watch_event_count": candidate.get("watch_event_count"),
                    "push_event_count": candidate.get("push_event_count"),
                    "first_watch_at": candidate.get("first_watch_at"),
                    "last_watch_at": candidate.get("last_watch_at"),
                    "first_push_at": candidate.get("first_push_at"),
                    "last_push_at": candidate.get("last_push_at"),
                    "tree_truncated": bool(record.get("tree_truncated")),
                    "checked_at": record.get("checked_at"),
                }
                repo_handle.write(json.dumps(repo_payload, sort_keys=True))
                repo_handle.write("\n")
                repo_count += 1

                for unit in skill_units:
                    if not isinstance(unit, dict):
                        continue
                    unit_file_count = int(unit.get("complete_file_count") or 0)
                    unit_payload = {
                        "repo_id": candidate.get("repo_id") or record.get("github_id"),
                        "repo_name": repo_name,
                        "github_full_name": record.get("full_name") or repo_name,
                        "repo_html_url": record.get("html_url"),
                        "default_branch": record.get("default_branch"),
                        "stargazers_count": record.get("stargazers_count"),
                        "skill_dir_path": unit.get("skill_dir_path"),
                        "skill_dir_url": unit.get("skill_dir_url"),
                        "skill_file_count": unit.get("skill_file_count"),
                        "skill_file_paths": unit.get("skill_file_paths") or [],
                        "skill_file_urls": unit.get("skill_file_urls") or [],
                        "complete_file_count": unit_file_count,
                        "file_paths": unit.get("file_paths") or [],
                        "file_urls": unit.get("file_urls") or [],
                        "files": unit.get("files") or [],
                        "tree_truncated": bool(record.get("tree_truncated")),
                        "checked_at": record.get("checked_at"),
                    }
                    unit_handle.write(json.dumps(unit_payload, sort_keys=True))
                    unit_handle.write("\n")
                    skill_unit_count += 1
                    complete_file_count += unit_file_count

                if repo_count % 1_000 == 0:
                    progress.update(
                        output_task,
                        description=(
                            "Write skill outputs - "
                            f"{repo_count:,} repos, {skill_unit_count:,} units, "
                            f"{complete_file_count:,} files"
                        ),
                    )
    finally:
        conn.close()
        progress.remove_task(output_task)

    repo_temp_path.replace(skill_repos_output)
    unit_temp_path.replace(skill_complete_file_urls_output)
    return repo_count, skill_unit_count, complete_file_count


def update_phase(progress: Progress, phase_task: TaskID, description: str) -> None:
    progress.update(phase_task, description=f"Current step - {description}")


def write_manifest(
    args: argparse.Namespace,
    *,
    db_path: Path,
    cached_repo_count: int,
    skill_repo_count: int,
    skill_unit_count: int,
    complete_file_count: int,
) -> None:
    manifest_path = cache_dir_path(args) / "manifest.json"
    atomic_write_json(
        manifest_path,
        {
            "generated_at": iso_now(),
            "input_path": str(args.skill_file_urls_input),
            "cache_dir": str(cache_dir_path(args)),
            "cache_db_path": str(db_path),
            "cached_repo_count": cached_repo_count,
            "skill_repo_count": skill_repo_count,
            "skill_unit_count": skill_unit_count,
            "complete_file_count": complete_file_count,
            "skill_repos_output": str(args.skill_repos_output),
            "skill_complete_file_urls_output": str(
                args.skill_complete_file_urls_output
            ),
            "unit_logic": [
                "one skill unit is one directory containing at least one matched skill file",
                "unit files include every recursive blob path under that directory",
                "a root-level skill file makes the repository root the skill unit",
            ],
            "match_logic": [
                "case-insensitive file basename skill.md anywhere in the repository",
                "markdown files directly under .claude/skills or .codex/skills",
                "markdown files containing 'skill' in the name under .claude/skills or .codex/skills",
            ],
        },
    )


def validate_args(args: argparse.Namespace) -> None:
    if args.github_timeout < 1:
        raise SystemExit("--github-timeout must be at least 1.")
    if args.github_retries < 1:
        raise SystemExit("--github-retries must be at least 1.")
    if args.github_request_delay < 0:
        raise SystemExit("--github-request-delay cannot be negative.")
    if args.max_workers < 1:
        raise SystemExit("--max-workers must be at least 1.")
    if args.limit_repos is not None and args.limit_repos < 1:
        raise SystemExit("--limit-repos must be at least 1.")
    if not args.skill_file_urls_input.exists():
        raise SystemExit(
            f"--skill-file-urls-input does not exist: {args.skill_file_urls_input}"
        )


def github_token_check_url(api_url: str) -> str:
    return f"{api_url.rstrip('/')}/rate_limit"


def github_response_message(response: requests.Response) -> str:
    try:
        payload = response.json()
    except ValueError:
        return response.text[:500]
    if isinstance(payload, dict):
        return str(payload.get("message") or payload)[:500]
    return str(payload)[:500]


def is_unusable_token_response(response: requests.Response) -> bool:
    if response.status_code == 401:
        return True

    message = github_response_message(response).lower()
    unusable_markers = (
        "bad credentials",
        "suspended",
        "disabled",
        "revoked",
        "expired",
        "invalid token",
        "token is invalid",
        "oauth access token not found",
    )
    return any(marker in message for marker in unusable_markers)


def response_rate_limit_headers(response: requests.Response) -> tuple[int, int]:
    remaining = -1
    reset = 0
    try:
        remaining_header = response.headers.get("x-ratelimit-remaining")
        reset_header = response.headers.get("x-ratelimit-reset")
        if remaining_header is not None:
            remaining = int(remaining_header)
        if reset_header is not None:
            reset = int(reset_header)
    except ValueError:
        return -1, 0
    return remaining, reset


def validate_github_tokens(
    tokens: list[str],
    *,
    api_url: str,
    timeout: int,
    request_delay: float,
    console: Console,
) -> tuple[list[str], dict[str, tuple[int, int]]]:
    valid_tokens: list[str] = []
    rate_limits: dict[str, tuple[int, int]] = {}
    check_url = github_token_check_url(api_url)
    for index, token in enumerate(tokens, start=1):
        try:
            response = requests.get(
                check_url,
                headers=github_headers(token),
                timeout=timeout,
            )
            if request_delay > 0:
                time.sleep(request_delay)
        except requests.RequestException as exc:
            console.log(
                f"Skipping GitHub token {index}/{len(tokens)}: validation request failed: {exc}"
            )
            continue

        if response.status_code == 200:
            valid_tokens.append(token)
            rate_limits[token] = response_rate_limit_headers(response)
            continue

        if is_unusable_token_response(response):
            console.log(
                "Skipping GitHub token "
                f"{index}/{len(tokens)}: {response.status_code} "
                f"{github_response_message(response)}"
            )
            continue

        valid_tokens.append(token)
        rate_limits[token] = response_rate_limit_headers(response)
        console.log(
            "Keeping GitHub token "
            f"{index}/{len(tokens)} after validation status {response.status_code}; "
            "runtime rate-limit handling will manage it."
        )

    if not valid_tokens:
        raise SystemExit("No usable GitHub tokens remain after validation.")

    skipped_count = len(tokens) - len(valid_tokens)
    if skipped_count:
        console.log(
            f"Using {len(valid_tokens):,} GitHub token(s); skipped {skipped_count:,} unusable token(s)."
        )
    return valid_tokens, rate_limits


def main() -> None:
    args = parse_args()
    validate_args(args)
    tokens = load_github_tokens(args)
    console = Console()
    tokens, token_rate_limits = validate_github_tokens(
        tokens,
        api_url=args.github_api_url,
        timeout=args.github_timeout,
        request_delay=args.github_request_delay,
        console=console,
    )
    input_rows = count_jsonl_rows(args.skill_file_urls_input)
    console.log(
        f"Input: {args.skill_file_urls_input} ({input_rows:,} rows); "
        f"using {len(tokens):,} GitHub token(s)"
    )
    console.log(f"Cache DB: {cache_db_path(args)}")

    progress = Progress(
        SpinnerColumn(),
        TextColumn("[progress.description]{task.description}"),
        BarColumn(),
        MofNCompleteColumn(),
        TimeElapsedColumn(),
        TimeRemainingColumn(),
        console=console,
    )

    with progress:
        phase_task = progress.add_task("Current step - preparing", total=None)
        db_path, cached_repo_count, _, _, _ = scan_repositories(
            args,
            tokens=tokens,
            token_rate_limits=token_rate_limits,
            progress=progress,
            phase_task=phase_task,
        )
        skill_repo_count, skill_unit_count, complete_file_count = write_outputs(
            db_path,
            args.skill_repos_output,
            args.skill_complete_file_urls_output,
            progress=progress,
            phase_task=phase_task,
        )
        write_manifest(
            args,
            db_path=db_path,
            cached_repo_count=cached_repo_count,
            skill_repo_count=skill_repo_count,
            skill_unit_count=skill_unit_count,
            complete_file_count=complete_file_count,
        )
        progress.update(phase_task, description="Current step - done")

    console.print(
        (
            f"Wrote {skill_repo_count:,} repositories with skills to "
            f"{args.skill_repos_output}; wrote {skill_unit_count:,} skill units "
            f"covering {complete_file_count:,} file URLs to "
            f"{args.skill_complete_file_urls_output}"
        ),
        style="bold green",
    )


if __name__ == "__main__":
    main()
