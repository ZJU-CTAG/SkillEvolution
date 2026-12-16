#!/usr/bin/env python3

from __future__ import annotations

import argparse
import base64
import concurrent.futures as futures
import hashlib
import json
import re
import shutil
import sqlite3
import threading
from collections.abc import Iterable
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from urllib.parse import quote

from rich.console import Console
from rich.progress import (
    BarColumn,
    MofNCompleteColumn,
    Progress,
    ProgressColumn,
    SpinnerColumn,
    TaskID,
    Task,
    TextColumn,
    TimeElapsedColumn,
    TimeRemainingColumn,
)
from rich.text import Text

from collect_skill_commit_history import (
    DEFAULT_GITHUB_TOKEN_FILE,
    GITHUB_API_VERSION,
    MIN_CACHE_FREE_BYTES,
    PROGRESS_UPDATE_INTERVAL,
    REPO_NAME_RE,
    SQLITE_BATCH_SIZE,
    LocalGitFallback,
    TokenPool,
    atomic_write_json,
    count_jsonl_rows,
    existing_disk_path,
    format_bytes,
    github_get_json,
    github_get_token_user,
    github_repo_url,
    iso_now,
    load_github_tokens,
    read_jsonl,
)


DATA_ROOT = Path(__file__).resolve().parents[2] / "data/collection"
DEFAULT_FINAL_SKILL_DIRS_INPUT = (
    DATA_ROOT / "filter-valid-skill-dirs" / "08_final_valid_skill_dirs.jsonl"
)
DEFAULT_COMMIT_EVIDENCE_INPUT = (
    DATA_ROOT / "filter-valid-skill-dirs" / "07_valid_commit_evidence.jsonl"
)
DEFAULT_CACHE_DIR = DATA_ROOT / "filtered-skill-commit-file-versions"
DEFAULT_REPO_CACHE_DIR = DATA_ROOT / "skill-commit-history" / "repo-cache"
DEFAULT_OUTPUT = DEFAULT_CACHE_DIR / "filtered_skill_dir_commit_file_versions.jsonl"
DEFAULT_SUSPENDED_TOKENS_OUTPUT = (
    DEFAULT_CACHE_DIR / "filtered_skill_dir_commit_file_versions_suspended_tokens.jsonl"
)
OK_STATUS = "ok"
NO_PARENT_STATUS = "no_parent"


class OptionalBarColumn(BarColumn):
    def render(self, task: Task) -> Text:
        if task.fields.get("no_progress_bar"):
            return Text("")
        return super().render(task)


class OptionalMofNColumn(MofNCompleteColumn):
    def render(self, task: Task) -> Text:
        if task.fields.get("no_progress_bar"):
            return Text("")
        return super().render(task)


class OptionalPercentageColumn(ProgressColumn):
    def render(self, task: Task) -> Text:
        if task.fields.get("no_progress_bar") or task.total is None:
            return Text("")
        return Text(f"{task.percentage:>3.0f}%", style="progress.percentage")


class OptionalTimeRemainingColumn(TimeRemainingColumn):
    def render(self, task: Task) -> Text:
        if task.fields.get("no_progress_bar"):
            return Text("")
        return super().render(task)


@dataclass(frozen=True)
class SkillDirKey:
    repo_name: str
    default_branch: str
    skill_dir_path: str


@dataclass(frozen=True)
class FileVersionKey:
    repo_name: str
    ref_sha: str
    path: str


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Fetch parent/current skill-file contents for commits in filtered "
            "valid skill dirs. Uses 08_final_valid_skill_dirs.jsonl and "
            "07_valid_commit_evidence.jsonl; does not scan raw commit patches."
        )
    )
    parser.add_argument(
        "--final-skill-dirs-input",
        type=Path,
        default=DEFAULT_FINAL_SKILL_DIRS_INPUT,
        help=f"Filtered skill-dir JSONL. Default: {DEFAULT_FINAL_SKILL_DIRS_INPUT}.",
    )
    parser.add_argument(
        "--commit-evidence-input",
        type=Path,
        default=DEFAULT_COMMIT_EVIDENCE_INPUT,
        help=f"Filtered commit evidence JSONL. Default: {DEFAULT_COMMIT_EVIDENCE_INPUT}.",
    )
    parser.add_argument(
        "--cache-dir",
        type=Path,
        default=DEFAULT_CACHE_DIR,
        help=f"Directory for SQLite cache and manifest. Default: {DEFAULT_CACHE_DIR}.",
    )
    parser.add_argument(
        "--cache-db",
        type=Path,
        help=(
            "Optional explicit SQLite cache path. Default: "
            "--cache-dir/filtered_skill_commit_file_versions_cache.sqlite."
        ),
    )
    parser.add_argument(
        "--output",
        type=Path,
        default=DEFAULT_OUTPUT,
        help=f"Commit-level JSONL output. Default: {DEFAULT_OUTPUT}.",
    )
    parser.add_argument(
        "--repo-cache-dir",
        type=Path,
        default=DEFAULT_REPO_CACHE_DIR,
        help=(
            "Existing local git repo cache to try before GitHub API. "
            f"Default: {DEFAULT_REPO_CACHE_DIR}."
        ),
    )
    parser.add_argument(
        "--allow-local-clone",
        action="store_true",
        help=(
            "If a repo is missing from --repo-cache-dir, allow creating a new "
            "partial local clone. By default missing repos fall back to GitHub API."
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
        help=f"File with one GitHub token per line. Default: {DEFAULT_GITHUB_TOKEN_FILE}.",
    )
    parser.add_argument(
        "--github-api-url",
        default="https://api.github.com",
        help="GitHub API base URL. Default: https://api.github.com.",
    )
    parser.add_argument(
        "--git-clone-base-url",
        default="https://github.com",
        help="Base URL for optional local git clone/fetch. Default: https://github.com.",
    )
    parser.add_argument(
        "--github-timeout",
        type=int,
        default=30,
        help="HTTP timeout in seconds. Default: 30.",
    )
    parser.add_argument(
        "--github-retries",
        type=int,
        default=3,
        help="GitHub retry count. Default: 3.",
    )
    parser.add_argument(
        "--github-request-delay",
        type=float,
        default=0.0,
        help="Optional sleep after each GitHub request. Default: 0.",
    )
    parser.add_argument(
        "--git-timeout",
        type=int,
        default=600,
        help="Timeout in seconds for each git command. Default: 600.",
    )
    parser.add_argument(
        "--max-workers",
        type=int,
        default=24,
        help="Maximum concurrent commit workers. Default: 24.",
    )
    parser.add_argument(
        "--limit-skill-dirs",
        type=int,
        help="Optional limit on filtered skill-dir rows to load, useful for tests.",
    )
    parser.add_argument(
        "--limit-commits",
        type=int,
        help="Optional limit on matching commit evidence rows to cache/process.",
    )
    parser.add_argument(
        "--retry-failed",
        action="store_true",
        help="Retry cached commit/file rows whose status is not ok.",
    )
    parser.add_argument(
        "--force-cache",
        "--force",
        dest="force_cache",
        action="store_true",
        help="Delete the SQLite cache before running.",
    )
    parser.add_argument(
        "--write-cached-only",
        action="store_true",
        help="Skip fetching and only write JSONL from the existing SQLite cache.",
    )
    parser.add_argument(
        "--skip-token-precheck",
        action="store_true",
        help="Skip startup /user checks for GitHub tokens.",
    )
    parser.add_argument(
        "--suspended-tokens-output",
        type=Path,
        default=DEFAULT_SUSPENDED_TOKENS_OUTPUT,
        help=f"Suspended token diagnostics JSONL. Default: {DEFAULT_SUSPENDED_TOKENS_OUTPUT}.",
    )
    parser.add_argument(
        "--include-suspended-token-values",
        action="store_true",
        help="Write raw suspended token values to --suspended-tokens-output.",
    )
    parser.add_argument(
        "--no-progress",
        action="store_true",
        help="Disable rich progress rendering.",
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
    return cache_dir_path(args) / "filtered_skill_commit_file_versions_cache.sqlite"


def normalize_path(value: Any) -> str:
    path = str(value or "").strip().strip("/")
    return "" if path == "." else path


def skill_dir_key_from_row(row: dict[str, Any]) -> SkillDirKey:
    return SkillDirKey(
        repo_name=str(row.get("repo_name") or row.get("github_full_name") or ""),
        default_branch=str(row.get("default_branch") or ""),
        skill_dir_path=normalize_path(row.get("skill_dir_path")),
    )


def skill_file_paths_from_row(row: dict[str, Any]) -> list[str]:
    values = row.get("skill_file_paths")
    paths: list[str] = []
    if isinstance(values, list):
        paths.extend(normalize_path(value) for value in values if isinstance(value, str))
    single = normalize_path(row.get("skill_file_path"))
    if single:
        paths.append(single)
    return sorted({path for path in paths if path})


def basename(path: str) -> str:
    return normalize_path(path).rsplit("/", 1)[-1]


def is_skill_file_path(path: str, skill_paths: set[str]) -> bool:
    normalized = normalize_path(path)
    return bool(normalized) and (
        normalized in skill_paths or basename(normalized).casefold() == "skill.md"
    )


def file_version_key(row: dict[str, Any]) -> FileVersionKey:
    return FileVersionKey(
        repo_name=str(row.get("repo_name") or ""),
        ref_sha=str(row.get("ref_sha") or ""),
        path=normalize_path(row.get("path")),
    )


def skill_path_versions(
    skill_path: str,
    changed_files: list[dict[str, Any]],
) -> tuple[str, str]:
    before_path = skill_path
    after_path = skill_path
    for file_record in changed_files:
        if not isinstance(file_record, dict):
            continue
        filename = normalize_path(file_record.get("filename"))
        previous = normalize_path(file_record.get("previous_filename"))
        if filename == skill_path and previous:
            before_path = previous
            after_path = filename
        elif previous == skill_path and filename:
            before_path = previous
            after_path = filename
    return before_path, after_path


def ensure_cache_disk_space(path: Path) -> None:
    usage = Path(path).parent
    disk = existing_disk_path(usage)
    disk_usage = shutil.disk_usage(disk)
    if disk_usage.free >= MIN_CACHE_FREE_BYTES:
        return
    raise SystemExit(
        f"Cache SQLite path {path} has only {format_bytes(disk_usage.free)} free. "
        f"Use --cache-dir {DEFAULT_CACHE_DIR} or a filesystem with more free space."
    )


def reset_cache_db(path: Path) -> None:
    for suffix in ("", "-wal", "-shm"):
        current = Path(str(path) + suffix)
        if current.exists():
            current.unlink()


def open_cache_db(path: Path) -> sqlite3.Connection:
    ensure_cache_disk_space(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(path)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode = WAL")
    conn.execute("PRAGMA synchronous = NORMAL")
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS target_skill_dirs (
            repo_name TEXT NOT NULL,
            default_branch TEXT NOT NULL,
            skill_dir_path TEXT NOT NULL,
            skill_file_paths_json TEXT NOT NULL,
            row_json TEXT NOT NULL,
            loaded_at TEXT NOT NULL,
            PRIMARY KEY (repo_name, default_branch, skill_dir_path)
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS commit_requests (
            repo_name TEXT NOT NULL,
            default_branch TEXT NOT NULL,
            skill_dir_path TEXT NOT NULL,
            commit_sha TEXT NOT NULL,
            committed_at TEXT,
            message TEXT,
            skill_file_paths_json TEXT NOT NULL,
            changed_files_json TEXT NOT NULL,
            row_json TEXT NOT NULL,
            parents_json TEXT,
            parent_sha TEXT,
            parent_source TEXT,
            status TEXT NOT NULL DEFAULT 'pending',
            error TEXT,
            loaded_at TEXT NOT NULL,
            processed_at TEXT,
            PRIMARY KEY (repo_name, default_branch, skill_dir_path, commit_sha)
        )
        """
    )
    conn.execute(
        """
        CREATE INDEX IF NOT EXISTS idx_commit_requests_status
        ON commit_requests(status)
        """
    )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS file_versions (
            repo_name TEXT NOT NULL,
            ref_sha TEXT NOT NULL,
            path TEXT NOT NULL,
            status TEXT NOT NULL,
            source TEXT,
            content TEXT,
            content_bytes INTEGER,
            content_sha256 TEXT,
            github_blob_sha TEXT,
            github_url TEXT,
            http_status INTEGER,
            error TEXT,
            fetched_at TEXT NOT NULL,
            row_json TEXT NOT NULL,
            PRIMARY KEY (repo_name, ref_sha, path)
        )
        """
    )
    conn.execute(
        """
        CREATE INDEX IF NOT EXISTS idx_file_versions_status
        ON file_versions(status)
        """
    )
    conn.commit()
    return conn


def decode_base64_content(raw_content: str) -> bytes:
    compact = re.sub(r"\s+", "", raw_content)
    return base64.b64decode(compact.encode("ascii"), validate=False)


def content_row(
    *,
    repo_name: str,
    ref_sha: str,
    path: str,
    status: str,
    source: str | None,
    content: str | None = None,
    content_bytes: bytes | None = None,
    github_blob_sha: str | None = None,
    github_url: str | None = None,
    http_status: int | None = None,
    error: str | None = None,
) -> dict[str, Any]:
    byte_count: int | None = None
    digest: str | None = None
    if content_bytes is not None:
        byte_count = len(content_bytes)
        digest = hashlib.sha256(content_bytes).hexdigest()
    elif content is not None:
        encoded = content.encode("utf-8")
        byte_count = len(encoded)
        digest = hashlib.sha256(encoded).hexdigest()
    return {
        "repo_name": repo_name,
        "ref_sha": ref_sha,
        "path": path,
        "status": status,
        "source": source,
        "content": content,
        "content_bytes": byte_count,
        "content_sha256": digest,
        "github_blob_sha": github_blob_sha,
        "github_url": github_url,
        "http_status": http_status,
        "error": error,
        "fetched_at": iso_now(),
    }


def cache_file_version_row(conn: sqlite3.Connection, row: dict[str, Any]) -> None:
    conn.execute(
        """
        INSERT INTO file_versions (
            repo_name, ref_sha, path, status, source, content, content_bytes,
            content_sha256, github_blob_sha, github_url, http_status, error,
            fetched_at, row_json
        )
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(repo_name, ref_sha, path) DO UPDATE SET
            status = excluded.status,
            source = excluded.source,
            content = excluded.content,
            content_bytes = excluded.content_bytes,
            content_sha256 = excluded.content_sha256,
            github_blob_sha = excluded.github_blob_sha,
            github_url = excluded.github_url,
            http_status = excluded.http_status,
            error = excluded.error,
            fetched_at = excluded.fetched_at,
            row_json = excluded.row_json
        """,
        (
            row["repo_name"],
            row["ref_sha"],
            row["path"],
            row["status"],
            row.get("source"),
            row.get("content"),
            row.get("content_bytes"),
            row.get("content_sha256"),
            row.get("github_blob_sha"),
            row.get("github_url"),
            row.get("http_status"),
            row.get("error"),
            row.get("fetched_at") or iso_now(),
            json.dumps(row, ensure_ascii=False, sort_keys=True),
        ),
    )


def precheck_suspended_tokens(
    args: argparse.Namespace,
    token_pool: TokenPool,
    *,
    progress: Progress,
    phase_task: TaskID,
) -> int:
    if args.skip_token_precheck:
        return 0
    progress.update(phase_task, description="Current step - checking GitHub tokens")
    token_task = progress.add_task("Check GitHub tokens", total=len(token_pool.tokens))
    valid_count = 0
    suspended_count = 0
    other_count = 0
    for index, token in enumerate(token_pool.tokens):
        result = github_get_token_user(
            args.github_api_url,
            token,
            timeout=args.github_timeout,
            request_delay=args.github_request_delay,
        )
        if result.get("status") == OK_STATUS:
            valid_count += 1
        elif result.get("suspended"):
            token_pool.mark_suspended(
                index,
                response_text=str(result.get("error") or ""),
                user_result=result,
            )
            suspended_count += 1
        else:
            other_count += 1
        progress.update(
            token_task,
            advance=1,
            description=(
                "Check GitHub tokens - "
                f"checked {index + 1:,}/{len(token_pool.tokens):,}, "
                f"valid {valid_count:,}, suspended {suspended_count:,}, "
                f"other {other_count:,}"
            ),
        )
    progress.remove_task(token_task)
    progress.console.log(
        "GitHub token check: "
        f"valid {valid_count:,}/{len(token_pool.tokens):,}, "
        f"suspended {suspended_count:,}, other {other_count:,}"
    )
    return suspended_count


def load_target_skill_dirs(
    conn: sqlite3.Connection,
    args: argparse.Namespace,
    *,
    progress: Progress,
    phase_task: TaskID,
) -> dict[SkillDirKey, list[str]]:
    progress.update(
        phase_task,
        description=f"Current step - loading filtered skill dirs from {args.final_skill_dirs_input}",
    )
    targets: dict[SkillDirKey, list[str]] = {}
    input_total = args.limit_skill_dirs
    if input_total is None:
        input_total = count_jsonl_rows(args.final_skill_dirs_input)
    task = progress.add_task("Load filtered skill dirs - 0 rows", total=input_total)
    loaded = 0
    for row in read_jsonl(args.final_skill_dirs_input):
        if args.limit_skill_dirs is not None and loaded >= args.limit_skill_dirs:
            break
        key = skill_dir_key_from_row(row)
        paths = skill_file_paths_from_row(row)
        if not key.repo_name or not paths:
            progress.advance(task)
            continue
        existing = set(targets.get(key, []))
        existing.update(paths)
        merged_paths = sorted(existing)
        targets[key] = merged_paths
        conn.execute(
            """
            INSERT INTO target_skill_dirs (
                repo_name, default_branch, skill_dir_path, skill_file_paths_json,
                row_json, loaded_at
            )
            VALUES (?, ?, ?, ?, ?, ?)
            ON CONFLICT(repo_name, default_branch, skill_dir_path) DO UPDATE SET
                skill_file_paths_json = excluded.skill_file_paths_json,
                row_json = excluded.row_json,
                loaded_at = excluded.loaded_at
            """,
            (
                key.repo_name,
                key.default_branch,
                key.skill_dir_path,
                json.dumps(merged_paths, ensure_ascii=False),
                json.dumps(row, ensure_ascii=False, sort_keys=True),
                iso_now(),
            ),
        )
        loaded += 1
        if loaded % SQLITE_BATCH_SIZE == 0:
            conn.commit()
        if loaded % PROGRESS_UPDATE_INTERVAL == 0:
            progress.update(
                task,
                completed=loaded,
                description=f"Load filtered skill dirs - {loaded:,}/{input_total:,} skill dirs",
            )
        else:
            progress.advance(task)
    conn.commit()
    progress.update(
        task,
        completed=loaded,
        description=f"Load filtered skill dirs - {loaded:,}/{input_total:,} skill dirs, done",
    )
    progress.remove_task(task)
    return targets


def load_targets_from_cache(conn: sqlite3.Connection) -> dict[SkillDirKey, list[str]]:
    targets: dict[SkillDirKey, list[str]] = {}
    cursor = conn.execute(
        """
        SELECT repo_name, default_branch, skill_dir_path, skill_file_paths_json
        FROM target_skill_dirs
        """
    )
    for row in cursor:
        try:
            paths = json.loads(row["skill_file_paths_json"])
        except json.JSONDecodeError:
            paths = []
        if isinstance(paths, list):
            targets[
                SkillDirKey(row["repo_name"], row["default_branch"], row["skill_dir_path"])
            ] = [normalize_path(path) for path in paths if isinstance(path, str)]
    return targets


def populate_commit_requests(
    conn: sqlite3.Connection,
    args: argparse.Namespace,
    targets: dict[SkillDirKey, list[str]],
    *,
    progress: Progress,
    phase_task: TaskID,
) -> int:
    progress.update(
        phase_task,
        description=f"Current step - matching commit evidence from {args.commit_evidence_input}",
    )
    task = progress.add_task("Match commit evidence - 0 matched", total=args.limit_commits)
    matched = 0
    scanned = 0
    target_keys = set(targets)
    matched_skill_dirs: set[SkillDirKey] = set()
    for row in read_jsonl(args.commit_evidence_input):
        scanned += 1
        key = skill_dir_key_from_row(row)
        if key not in target_keys:
            if scanned % PROGRESS_UPDATE_INTERVAL == 0:
                progress.update(
                    task,
                    description=(
                        "Match commit evidence - "
                        f"scanned {scanned:,}, matched {matched:,}, "
                        f"skills {len(matched_skill_dirs):,}/{len(target_keys):,}"
                    ),
                )
            continue
        if args.limit_commits is not None and matched >= args.limit_commits:
            break
        commit_sha = str(row.get("commit_sha") or "")
        if not commit_sha:
            continue
        matched_skill_dirs.add(key)
        skill_paths = skill_file_paths_from_row(row) or targets[key]
        changed_files = row.get("changed_files") if isinstance(row.get("changed_files"), list) else []
        conn.execute(
            """
            INSERT INTO commit_requests (
                repo_name, default_branch, skill_dir_path, commit_sha,
                committed_at, message, skill_file_paths_json, changed_files_json,
                row_json, loaded_at
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(repo_name, default_branch, skill_dir_path, commit_sha) DO UPDATE SET
                committed_at = excluded.committed_at,
                message = excluded.message,
                skill_file_paths_json = excluded.skill_file_paths_json,
                changed_files_json = excluded.changed_files_json,
                row_json = excluded.row_json,
                loaded_at = excluded.loaded_at
            """,
            (
                key.repo_name,
                key.default_branch,
                key.skill_dir_path,
                commit_sha,
                row.get("committed_at"),
                row.get("message"),
                json.dumps(skill_paths, ensure_ascii=False),
                json.dumps(changed_files, ensure_ascii=False, sort_keys=True),
                json.dumps(row, ensure_ascii=False, sort_keys=True),
                iso_now(),
            ),
        )
        matched += 1
        if matched % SQLITE_BATCH_SIZE == 0:
            conn.commit()
        if matched % PROGRESS_UPDATE_INTERVAL == 0:
            progress.update(
                task,
                completed=matched if args.limit_commits is not None else None,
                description=(
                    "Match commit evidence - "
                    f"scanned {scanned:,}, matched {matched:,}, "
                    f"skills {len(matched_skill_dirs):,}/{len(target_keys):,}"
                ),
            )
        else:
            progress.advance(task)
    conn.commit()
    progress.update(
        task,
        completed=matched if args.limit_commits is not None else None,
        description=(
            "Match commit evidence - "
            f"scanned {scanned:,}, matched {matched:,}, "
            f"skills {len(matched_skill_dirs):,}/{len(target_keys):,}, done"
        ),
    )
    progress.remove_task(task)
    return matched


def load_cached_file_keys(conn: sqlite3.Connection, *, retry_failed: bool) -> set[FileVersionKey]:
    if retry_failed:
        cursor = conn.execute(
            """
            SELECT repo_name, ref_sha, path
            FROM file_versions
            WHERE status = ?
            """,
            (OK_STATUS,),
        )
    else:
        cursor = conn.execute("SELECT repo_name, ref_sha, path FROM file_versions")
    return {
        FileVersionKey(row["repo_name"], row["ref_sha"], row["path"])
        for row in cursor
    }


def pending_commit_count(conn: sqlite3.Connection, *, retry_failed: bool) -> int:
    if retry_failed:
        return int(conn.execute("SELECT COUNT(*) FROM commit_requests").fetchone()[0])
    return int(
        conn.execute(
            """
            SELECT COUNT(*)
            FROM commit_requests
            WHERE status = 'pending'
            """
        ).fetchone()[0]
    )


def target_skill_dir_count(conn: sqlite3.Connection) -> int:
    return int(conn.execute("SELECT COUNT(*) FROM target_skill_dirs").fetchone()[0])


def request_skill_dir_count(conn: sqlite3.Connection) -> int:
    return int(
        conn.execute(
            """
            SELECT COUNT(*)
            FROM (
                SELECT 1
                FROM commit_requests
                GROUP BY repo_name, default_branch, skill_dir_path
            )
            """
        ).fetchone()[0]
    )


def pending_commit_counts_by_skill(
    conn: sqlite3.Connection,
    *,
    retry_failed: bool,
) -> dict[tuple[str, str, str], int]:
    where_clause = "" if retry_failed else "WHERE status = 'pending'"
    cursor = conn.execute(
        f"""
        SELECT repo_name, default_branch, skill_dir_path, COUNT(*) AS c
        FROM commit_requests
        {where_clause}
        GROUP BY repo_name, default_branch, skill_dir_path
        """
    )
    return {
        (row["repo_name"], row["default_branch"], row["skill_dir_path"]): int(row["c"])
        for row in cursor
    }


def iter_pending_commit_rows(
    db_path: Path,
    *,
    retry_failed: bool,
) -> Iterable[dict[str, Any]]:
    conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)
    conn.row_factory = sqlite3.Row
    query = """
        SELECT *
        FROM commit_requests
        {where_clause}
        ORDER BY repo_name, default_branch, skill_dir_path, committed_at, commit_sha
    """.format(where_clause="" if retry_failed else "WHERE status = 'pending'")
    try:
        cursor = conn.execute(query)
        while True:
            rows = cursor.fetchmany(SQLITE_BATCH_SIZE)
            if not rows:
                break
            for row in rows:
                yield {key: row[key] for key in row.keys()}
    finally:
        conn.close()


class VersionFetcher:
    def __init__(
        self,
        *,
        args: argparse.Namespace,
        token_pool: TokenPool,
        local_git: LocalGitFallback,
        cached_file_keys: set[FileVersionKey],
    ) -> None:
        self.args = args
        self.token_pool = token_pool
        self.local_git = local_git
        self.cached_file_keys = cached_file_keys
        self.cached_file_keys_lock = threading.Lock()
        self.parent_cache: dict[tuple[str, str, str], tuple[list[str], str, str | None]] = {}
        self.parent_cache_lock = threading.Lock()

    def claim_file_key(self, key: FileVersionKey) -> bool:
        with self.cached_file_keys_lock:
            if key in self.cached_file_keys:
                return False
            self.cached_file_keys.add(key)
            return True

    def existing_repo_path(self, repo_name: str) -> tuple[Path | None, bool]:
        full_path = self.local_git.repo_path(repo_name, full_clone=True)
        if (full_path / ".git").exists():
            return full_path, True
        normal_path = self.local_git.repo_path(repo_name)
        if (normal_path / ".git").exists():
            return normal_path, False
        return None, False

    def repo_path_for_local_read(
        self,
        repo_name: str,
        default_branch: str,
        ref_sha: str,
    ) -> tuple[Path | None, bool, str | None]:
        repo_path, is_full = self.existing_repo_path(repo_name)
        if repo_path is None:
            if not self.args.allow_local_clone:
                return None, False, "local_repo_not_cached"
            lock = self.local_git.repo_lock(repo_name)
            with lock:
                repo_path = self.local_git.ensure_repo(repo_name)
                try:
                    self.local_git.ensure_commit(repo_path, ref_sha, default_branch)
                except Exception as exc:
                    return repo_path, False, f"{type(exc).__name__}: {exc}"[:500]
            return repo_path, False, None
        if is_full:
            if not self.local_git.commit_exists(repo_path, ref_sha):
                return repo_path, True, "local_full_repo_missing_commit"
            return repo_path, True, None
        lock = self.local_git.repo_lock(repo_name)
        with lock:
            try:
                self.local_git.ensure_commit(repo_path, ref_sha, default_branch)
            except Exception as exc:
                return repo_path, False, f"{type(exc).__name__}: {exc}"[:500]
        return repo_path, False, None

    def fetch_content_from_local_git(
        self,
        *,
        repo_name: str,
        default_branch: str,
        ref_sha: str,
        path: str,
    ) -> dict[str, Any] | None:
        repo_path, is_full, unavailable_reason = self.repo_path_for_local_read(
            repo_name,
            default_branch,
            ref_sha,
        )
        if repo_path is None or unavailable_reason:
            return None
        try:
            proc = self.local_git.run_git(
                ["-c", "core.quotepath=false", "show", f"{ref_sha}:{path}"],
                cwd=repo_path,
                with_token=not is_full,
            )
        except Exception as exc:
            message = f"{type(exc).__name__}: {exc}"[:1000]
            lowered = message.lower()
            if "exists on disk, but not in" in lowered or "path" in lowered and "does not exist" in lowered:
                return content_row(
                    repo_name=repo_name,
                    ref_sha=ref_sha,
                    path=path,
                    status="not_found",
                    source="local_git",
                    error=message,
                )
            return None
        content = proc.stdout
        return content_row(
            repo_name=repo_name,
            ref_sha=ref_sha,
            path=path,
            status=OK_STATUS,
            source="local_git",
            content=content,
            content_bytes=content.encode("utf-8"),
        )

    def fetch_blob_api(
        self,
        *,
        repo_name: str,
        blob_url: str,
        ref_sha: str,
        path: str,
    ) -> dict[str, Any]:
        result = github_get_json(
            blob_url,
            repo_name=repo_name,
            token_pool=self.token_pool,
            timeout=self.args.github_timeout,
            retries=self.args.github_retries,
            request_delay=self.args.github_request_delay,
            not_found_status="not_found",
        )
        if result["status"] != OK_STATUS:
            return content_row(
                repo_name=repo_name,
                ref_sha=ref_sha,
                path=path,
                status=str(result["status"]),
                source="github_blob_api",
                http_status=result.get("http_status"),
                error=result.get("error"),
            )
        payload = result.get("payload")
        if not isinstance(payload, dict):
            return content_row(
                repo_name=repo_name,
                ref_sha=ref_sha,
                path=path,
                status="error",
                source="github_blob_api",
                error="GitHub blob API returned non-object JSON",
            )
        raw_content = payload.get("content")
        encoding = payload.get("encoding")
        if not isinstance(raw_content, str) or encoding != "base64":
            return content_row(
                repo_name=repo_name,
                ref_sha=ref_sha,
                path=path,
                status="decode_error",
                source="github_blob_api",
                error=f"unsupported blob encoding: {encoding!r}",
            )
        try:
            content_bytes = decode_base64_content(raw_content)
            content = content_bytes.decode("utf-8")
        except Exception as exc:
            return content_row(
                repo_name=repo_name,
                ref_sha=ref_sha,
                path=path,
                status="decode_error",
                source="github_blob_api",
                error=f"{type(exc).__name__}: {exc}"[:1000],
            )
        return content_row(
            repo_name=repo_name,
            ref_sha=ref_sha,
            path=path,
            status=OK_STATUS,
            source="github_blob_api",
            content=content,
            content_bytes=content_bytes,
            github_blob_sha=payload.get("sha"),
            github_url=payload.get("url"),
            http_status=result.get("http_status"),
        )

    def fetch_content_from_github(
        self,
        *,
        repo_name: str,
        ref_sha: str,
        path: str,
    ) -> dict[str, Any]:
        encoded_path = quote(path, safe="/")
        url = f"{github_repo_url(self.args.github_api_url, repo_name)}/contents/{encoded_path}"
        result = github_get_json(
            url,
            repo_name=repo_name,
            token_pool=self.token_pool,
            timeout=self.args.github_timeout,
            retries=self.args.github_retries,
            request_delay=self.args.github_request_delay,
            not_found_status="not_found",
            params={"ref": ref_sha},
        )
        if result["status"] != OK_STATUS:
            return content_row(
                repo_name=repo_name,
                ref_sha=ref_sha,
                path=path,
                status=str(result["status"]),
                source="github_contents_api",
                http_status=result.get("http_status"),
                error=result.get("error"),
            )
        payload = result.get("payload")
        if not isinstance(payload, dict):
            return content_row(
                repo_name=repo_name,
                ref_sha=ref_sha,
                path=path,
                status="error",
                source="github_contents_api",
                error="GitHub contents API returned non-object JSON",
            )
        raw_content = payload.get("content")
        encoding = payload.get("encoding")
        if isinstance(raw_content, str) and encoding == "base64":
            try:
                content_bytes = decode_base64_content(raw_content)
                content = content_bytes.decode("utf-8")
            except Exception as exc:
                return content_row(
                    repo_name=repo_name,
                    ref_sha=ref_sha,
                    path=path,
                    status="decode_error",
                    source="github_contents_api",
                    http_status=result.get("http_status"),
                    error=f"{type(exc).__name__}: {exc}"[:1000],
                )
            return content_row(
                repo_name=repo_name,
                ref_sha=ref_sha,
                path=path,
                status=OK_STATUS,
                source="github_contents_api",
                content=content,
                content_bytes=content_bytes,
                github_blob_sha=payload.get("sha"),
                github_url=payload.get("url"),
                http_status=result.get("http_status"),
            )
        git_url = payload.get("git_url")
        if isinstance(git_url, str) and git_url:
            return self.fetch_blob_api(
                repo_name=repo_name,
                blob_url=git_url,
                ref_sha=ref_sha,
                path=path,
            )
        return content_row(
            repo_name=repo_name,
            ref_sha=ref_sha,
            path=path,
            status="decode_error",
            source="github_contents_api",
            http_status=result.get("http_status"),
            error=f"unsupported contents encoding: {encoding!r}",
        )

    def fetch_file_version(
        self,
        *,
        repo_name: str,
        default_branch: str,
        ref_sha: str,
        path: str,
    ) -> dict[str, Any] | None:
        if not ref_sha:
            return None
        key = FileVersionKey(repo_name, ref_sha, path)
        if not self.claim_file_key(key):
            return None
        local_row = self.fetch_content_from_local_git(
            repo_name=repo_name,
            default_branch=default_branch,
            ref_sha=ref_sha,
            path=path,
        )
        if local_row is not None and local_row.get("status") == OK_STATUS:
            return local_row
        github_row = self.fetch_content_from_github(
            repo_name=repo_name,
            ref_sha=ref_sha,
            path=path,
        )
        if github_row.get("status") == OK_STATUS:
            return github_row
        if local_row is not None and local_row.get("status") == "not_found":
            return local_row
        return github_row

    def resolve_parents_from_local_git(
        self,
        repo_name: str,
        default_branch: str,
        commit_sha: str,
    ) -> tuple[list[str], str, str | None] | None:
        repo_path, is_full, unavailable_reason = self.repo_path_for_local_read(
            repo_name,
            default_branch,
            commit_sha,
        )
        if repo_path is None or unavailable_reason:
            return None
        try:
            parents = self.local_git.commit_parents(repo_path, commit_sha)
        except Exception as exc:
            return None
        return parents, "local_git", None

    def resolve_parents_from_github(
        self,
        repo_name: str,
        commit_sha: str,
    ) -> tuple[list[str], str, str | None]:
        url = f"{github_repo_url(self.args.github_api_url, repo_name)}/commits/{commit_sha}"
        result = github_get_json(
            url,
            repo_name=repo_name,
            token_pool=self.token_pool,
            timeout=self.args.github_timeout,
            retries=self.args.github_retries,
            request_delay=self.args.github_request_delay,
            not_found_status="not_found",
        )
        if result["status"] != OK_STATUS:
            return [], "github_commit_api", str(result.get("error") or result["status"])
        payload = result.get("payload")
        if not isinstance(payload, dict):
            return [], "github_commit_api", "GitHub commit API returned non-object JSON"
        parents_payload = payload.get("parents")
        parents = [
            str(parent.get("sha"))
            for parent in parents_payload
            if isinstance(parent, dict) and parent.get("sha")
        ] if isinstance(parents_payload, list) else []
        return parents, "github_commit_api", None

    def resolve_parents(
        self,
        repo_name: str,
        default_branch: str,
        commit_sha: str,
    ) -> tuple[list[str], str, str | None]:
        cache_key = (repo_name, default_branch, commit_sha)
        with self.parent_cache_lock:
            cached = self.parent_cache.get(cache_key)
        if cached is not None:
            return cached
        local_result = self.resolve_parents_from_local_git(repo_name, default_branch, commit_sha)
        if local_result is not None:
            result = local_result
        else:
            result = self.resolve_parents_from_github(repo_name, commit_sha)
        with self.parent_cache_lock:
            self.parent_cache[cache_key] = result
        return result

    def process_commit(self, row: dict[str, Any]) -> dict[str, Any]:
        repo_name = str(row["repo_name"])
        default_branch = str(row["default_branch"])
        commit_sha = str(row["commit_sha"])
        try:
            skill_paths = json.loads(row["skill_file_paths_json"])
        except json.JSONDecodeError:
            skill_paths = []
        try:
            changed_files = json.loads(row["changed_files_json"])
        except json.JSONDecodeError:
            changed_files = []
        if not isinstance(skill_paths, list):
            skill_paths = []
        if not isinstance(changed_files, list):
            changed_files = []

        if not REPO_NAME_RE.match(repo_name):
            return {
                "commit_key": row,
                "parents": [],
                "parent_sha": None,
                "parent_source": None,
                "status": "invalid_input",
                "error": "repo_name must be owner/repo",
                "file_rows": [],
            }

        parents, parent_source, parent_error = self.resolve_parents(
            repo_name,
            default_branch,
            commit_sha,
        )
        parent_sha = parents[0] if parents else None
        file_rows: list[dict[str, Any]] = []
        for value in skill_paths:
            if not isinstance(value, str):
                continue
            skill_path = normalize_path(value)
            if not skill_path:
                continue
            before_path, after_path = skill_path_versions(skill_path, changed_files)
            after_row = self.fetch_file_version(
                repo_name=repo_name,
                default_branch=default_branch,
                ref_sha=commit_sha,
                path=after_path,
            )
            if after_row is not None:
                file_rows.append(after_row)
            if parent_sha:
                before_row = self.fetch_file_version(
                    repo_name=repo_name,
                    default_branch=default_branch,
                    ref_sha=parent_sha,
                    path=before_path,
                )
                if before_row is not None:
                    file_rows.append(before_row)

        status = OK_STATUS if parent_error is None else "parent_error"
        return {
            "commit_key": row,
            "parents": parents,
            "parent_sha": parent_sha,
            "parent_source": parent_source,
            "status": status,
            "error": parent_error,
            "file_rows": file_rows,
        }


def update_commit_request(conn: sqlite3.Connection, result: dict[str, Any]) -> None:
    row = result["commit_key"]
    conn.execute(
        """
        UPDATE commit_requests
        SET parents_json = ?,
            parent_sha = ?,
            parent_source = ?,
            status = ?,
            error = ?,
            processed_at = ?
        WHERE repo_name = ?
          AND default_branch = ?
          AND skill_dir_path = ?
          AND commit_sha = ?
        """,
        (
            json.dumps(result.get("parents") or [], ensure_ascii=False),
            result.get("parent_sha"),
            result.get("parent_source"),
            result.get("status") or "error",
            result.get("error"),
            iso_now(),
            row["repo_name"],
            row["default_branch"],
            row["skill_dir_path"],
            row["commit_sha"],
        ),
    )


def process_commits(
    conn: sqlite3.Connection,
    db_path: Path,
    args: argparse.Namespace,
    *,
    token_pool: TokenPool,
    progress: Progress,
    phase_task: TaskID,
) -> tuple[int, int]:
    pending_count = pending_commit_count(conn, retry_failed=args.retry_failed)
    progress.update(
        phase_task,
        description=f"Current step - fetching parents and skill file versions ({pending_count:,} commits)",
    )
    if pending_count == 0:
        return 0, 0
    cached_file_keys = load_cached_file_keys(conn, retry_failed=args.retry_failed)
    local_git = LocalGitFallback(
        repo_cache_dir=args.repo_cache_dir,
        clone_base_url=args.git_clone_base_url,
        timeout=args.git_timeout,
        token_pool=token_pool,
    )
    fetcher = VersionFetcher(
        args=args,
        token_pool=token_pool,
        local_git=local_git,
        cached_file_keys=cached_file_keys,
    )
    completed = 0
    ok_commits = 0
    file_rows_written = 0
    total_skill_dirs = request_skill_dir_count(conn) or target_skill_dir_count(conn)
    pending_by_skill = pending_commit_counts_by_skill(conn, retry_failed=args.retry_failed)
    completed_skill_dirs = max(total_skill_dirs - len(pending_by_skill), 0)
    commit_task = progress.add_task("Fetch commits", total=pending_count)
    skill_task = progress.add_task(
        "Fetch skills",
        total=total_skill_dirs,
        completed=completed_skill_dirs,
    )
    stats_task = progress.add_task(
        "Fetch stats - ok commits 0, file rows 0, token status pending",
        total=None,
        no_progress_bar=True,
    )
    iterator = iter(iter_pending_commit_rows(db_path, retry_failed=args.retry_failed))
    active: dict[futures.Future[dict[str, Any]], dict[str, Any]] = {}

    def submit_next(executor: futures.ThreadPoolExecutor) -> bool:
        try:
            commit_row = next(iterator)
        except StopIteration:
            return False
        future = executor.submit(fetcher.process_commit, commit_row)
        active[future] = commit_row
        return True

    try:
        with futures.ThreadPoolExecutor(max_workers=args.max_workers) as executor:
            for _ in range(min(args.max_workers, pending_count)):
                if not submit_next(executor):
                    break
            while active:
                done, _ = futures.wait(active, return_when=futures.FIRST_COMPLETED)
                for future in done:
                    commit_row = active.pop(future)
                    try:
                        result = future.result()
                    except Exception as exc:
                        result = {
                            "commit_key": commit_row,
                            "parents": [],
                            "parent_sha": None,
                            "parent_source": None,
                            "status": "error",
                            "error": f"{type(exc).__name__}: {exc}"[:1000],
                            "file_rows": [],
                        }
                    for file_row in result.get("file_rows") or []:
                        cache_file_version_row(conn, file_row)
                        file_rows_written += 1
                    update_commit_request(conn, result)
                    skill_key = (
                        str(commit_row.get("repo_name") or ""),
                        str(commit_row.get("default_branch") or ""),
                        str(commit_row.get("skill_dir_path") or ""),
                    )
                    remaining_for_skill = pending_by_skill.get(skill_key)
                    if remaining_for_skill is not None:
                        remaining_for_skill -= 1
                        if remaining_for_skill <= 0:
                            pending_by_skill.pop(skill_key, None)
                            completed_skill_dirs += 1
                        else:
                            pending_by_skill[skill_key] = remaining_for_skill
                    completed += 1
                    if result.get("status") == OK_STATUS:
                        ok_commits += 1
                    if completed % SQLITE_BATCH_SIZE == 0:
                        conn.commit()
                    if completed % 100 == 0 or completed == pending_count:
                        progress.update(
                            commit_task,
                            completed=completed,
                            description="Fetch commits",
                        )
                        progress.update(
                            skill_task,
                            completed=completed_skill_dirs,
                            description="Fetch skills",
                        )
                        progress.update(
                            stats_task,
                            description=(
                                "Fetch stats - "
                                f"ok commits {ok_commits:,}, "
                                f"file rows {file_rows_written:,}, "
                                f"{token_pool.status_summary()}"
                            ),
                        )
                    else:
                        progress.advance(commit_task)
                        progress.update(skill_task, completed=completed_skill_dirs)
                    submit_next(executor)
    finally:
        conn.commit()
        progress.remove_task(stats_task)
        progress.remove_task(skill_task)
        progress.remove_task(commit_task)
    return completed, file_rows_written


def load_file_version(conn: sqlite3.Connection, key: FileVersionKey) -> dict[str, Any] | None:
    row = conn.execute(
        """
        SELECT row_json
        FROM file_versions
        WHERE repo_name = ? AND ref_sha = ? AND path = ?
        """,
        (key.repo_name, key.ref_sha, key.path),
    ).fetchone()
    if row is None:
        return None
    try:
        payload = json.loads(row["row_json"])
    except json.JSONDecodeError:
        return None
    return payload if isinstance(payload, dict) else None


def compact_file_version(row: dict[str, Any] | None, *, fallback: dict[str, Any]) -> dict[str, Any]:
    if row is None:
        return fallback
    return {
        "ref_sha": row.get("ref_sha"),
        "path": row.get("path"),
        "status": row.get("status"),
        "source": row.get("source"),
        "content": row.get("content"),
        "content_bytes": row.get("content_bytes"),
        "content_sha256": row.get("content_sha256"),
        "github_blob_sha": row.get("github_blob_sha"),
        "http_status": row.get("http_status"),
        "error": row.get("error"),
        "fetched_at": row.get("fetched_at"),
    }


def changed_aux_files(changed_files: list[dict[str, Any]], skill_paths: list[str]) -> list[dict[str, Any]]:
    skill_path_set = {normalize_path(path) for path in skill_paths}
    results: list[dict[str, Any]] = []
    for file_record in changed_files:
        if not isinstance(file_record, dict):
            continue
        filename = normalize_path(file_record.get("filename"))
        previous = normalize_path(file_record.get("previous_filename"))
        is_aux = (
            filename and not is_skill_file_path(filename, skill_path_set)
        ) or (
            previous and not is_skill_file_path(previous, skill_path_set)
        )
        if not is_aux:
            continue
        results.append(
            {
                "filename": filename,
                "previous_filename": previous or None,
                "status": file_record.get("status"),
                "additions": file_record.get("additions"),
                "deletions": file_record.get("deletions"),
                "changes": file_record.get("changes"),
                "patch_present": bool(file_record.get("patch_present")),
                "patch_missing_reason": file_record.get("patch_missing_reason"),
            }
        )
    return results


def write_output(
    db_path: Path,
    output: Path,
    *,
    progress: Progress,
    phase_task: TaskID,
) -> int:
    progress.update(phase_task, description="Current step - writing commit-level JSONL output")
    output.parent.mkdir(parents=True, exist_ok=True)
    temp_path = output.with_suffix(output.suffix + ".tmp")
    conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)
    conn.row_factory = sqlite3.Row
    written = 0
    task = progress.add_task("Write commit file versions - 0 rows", total=None)
    try:
        cursor = conn.execute(
            """
            SELECT *
            FROM commit_requests
            ORDER BY repo_name, default_branch, skill_dir_path, committed_at, commit_sha
            """
        )
        with temp_path.open("w", encoding="utf-8") as handle:
            while True:
                rows = cursor.fetchmany(SQLITE_BATCH_SIZE)
                if not rows:
                    break
                for row in rows:
                    try:
                        skill_paths = json.loads(row["skill_file_paths_json"])
                    except json.JSONDecodeError:
                        skill_paths = []
                    try:
                        changed_files = json.loads(row["changed_files_json"])
                    except json.JSONDecodeError:
                        changed_files = []
                    try:
                        parents = json.loads(row["parents_json"] or "[]")
                    except json.JSONDecodeError:
                        parents = []
                    if not isinstance(skill_paths, list):
                        skill_paths = []
                    if not isinstance(changed_files, list):
                        changed_files = []
                    if not isinstance(parents, list):
                        parents = []
                    parent_sha = row["parent_sha"]
                    skill_versions = []
                    for value in skill_paths:
                        if not isinstance(value, str):
                            continue
                        skill_path = normalize_path(value)
                        before_path, after_path = skill_path_versions(skill_path, changed_files)
                        after_key = FileVersionKey(row["repo_name"], row["commit_sha"], after_path)
                        after = compact_file_version(
                            load_file_version(conn, after_key),
                            fallback={
                                "ref_sha": row["commit_sha"],
                                "path": after_path,
                                "status": "missing_cache",
                                "source": None,
                                "content": None,
                            },
                        )
                        if parent_sha:
                            before_key = FileVersionKey(row["repo_name"], parent_sha, before_path)
                            before = compact_file_version(
                                load_file_version(conn, before_key),
                                fallback={
                                    "ref_sha": parent_sha,
                                    "path": before_path,
                                    "status": "missing_cache",
                                    "source": None,
                                    "content": None,
                                },
                            )
                        else:
                            before = {
                                "ref_sha": None,
                                "path": before_path,
                                "status": NO_PARENT_STATUS,
                                "source": None,
                                "content": None,
                            }
                        skill_versions.append(
                            {
                                "skill_file_path": skill_path,
                                "before": before,
                                "after": after,
                            }
                        )
                    payload = {
                        "repo_name": row["repo_name"],
                        "default_branch": row["default_branch"],
                        "skill_dir_path": row["skill_dir_path"],
                        "commit_sha": row["commit_sha"],
                        "committed_at": row["committed_at"],
                        "message": row["message"],
                        "parents": parents,
                        "parent_sha": parent_sha,
                        "parent_source": row["parent_source"],
                        "status": row["status"],
                        "error": row["error"],
                        "skill_file_versions": skill_versions,
                        "changed_aux_files": changed_aux_files(changed_files, skill_paths),
                    }
                    handle.write(json.dumps(payload, ensure_ascii=False, sort_keys=True))
                    handle.write("\n")
                    written += 1
                    if written % PROGRESS_UPDATE_INTERVAL == 0:
                        progress.update(
                            task,
                            description=f"Write commit file versions - {written:,} rows",
                        )
    finally:
        conn.close()
        progress.remove_task(task)
    temp_path.replace(output)
    return written


def write_suspended_tokens_output(
    args: argparse.Namespace,
    token_pool: TokenPool,
) -> int:
    records = token_pool.suspended_token_records(
        include_tokens=args.include_suspended_token_values
    )
    args.suspended_tokens_output.parent.mkdir(parents=True, exist_ok=True)
    temp_path = args.suspended_tokens_output.with_suffix(
        args.suspended_tokens_output.suffix + ".tmp"
    )
    with temp_path.open("w", encoding="utf-8") as handle:
        for record in records:
            token = record.get("token")
            if args.include_suspended_token_values and isinstance(token, str):
                record["final_user_check"] = github_get_token_user(
                    args.github_api_url,
                    token,
                    timeout=args.github_timeout,
                    request_delay=args.github_request_delay,
                )
            handle.write(json.dumps(record, ensure_ascii=False, sort_keys=True))
            handle.write("\n")
    temp_path.replace(args.suspended_tokens_output)
    return len(records)


def write_manifest(
    args: argparse.Namespace,
    *,
    db_path: Path,
    matched_commits: int,
    processed_commits: int,
    file_rows_written: int,
    output_rows: int,
    suspended_token_count: int,
) -> None:
    manifest_path = cache_dir_path(args) / "manifest.json"
    atomic_write_json(
        manifest_path,
        {
            "generated_at": iso_now(),
            "final_skill_dirs_input": str(args.final_skill_dirs_input),
            "commit_evidence_input": str(args.commit_evidence_input),
            "cache_dir": str(cache_dir_path(args)),
            "cache_db_path": str(db_path),
            "repo_cache_dir": str(args.repo_cache_dir),
            "output": str(args.output),
            "matched_commits": matched_commits,
            "processed_commits": processed_commits,
            "file_rows_written": file_rows_written,
            "output_rows": output_rows,
            "suspended_tokens_output": str(args.suspended_tokens_output),
            "suspended_token_count": suspended_token_count,
            "github_api_url": args.github_api_url,
            "github_api_version": GITHUB_API_VERSION,
            "github_timeout": args.github_timeout,
            "github_retries": args.github_retries,
            "github_request_delay": args.github_request_delay,
            "git_timeout": args.git_timeout,
            "max_workers": args.max_workers,
            "limit_skill_dirs": args.limit_skill_dirs,
            "limit_commits": args.limit_commits,
            "retry_failed": args.retry_failed,
            "allow_local_clone": args.allow_local_clone,
            "write_cached_only": args.write_cached_only,
            "skip_token_precheck": args.skip_token_precheck,
        },
    )


def validate_args(args: argparse.Namespace) -> None:
    args.final_skill_dirs_input = resolve_data_path(args.final_skill_dirs_input)
    args.commit_evidence_input = resolve_data_path(args.commit_evidence_input)
    args.cache_dir = resolve_data_path(args.cache_dir)
    if args.cache_db is not None:
        args.cache_db = resolve_data_path(args.cache_db)
    args.output = resolve_data_path(args.output)
    args.repo_cache_dir = resolve_data_path(args.repo_cache_dir)
    args.suspended_tokens_output = resolve_data_path(args.suspended_tokens_output)
    if not args.final_skill_dirs_input.exists():
        raise SystemExit(f"--final-skill-dirs-input does not exist: {args.final_skill_dirs_input}")
    if not args.commit_evidence_input.exists():
        raise SystemExit(f"--commit-evidence-input does not exist: {args.commit_evidence_input}")
    if args.github_timeout < 1:
        raise SystemExit("--github-timeout must be at least 1.")
    if args.github_retries < 1:
        raise SystemExit("--github-retries must be at least 1.")
    if args.github_request_delay < 0:
        raise SystemExit("--github-request-delay cannot be negative.")
    if args.git_timeout < 1:
        raise SystemExit("--git-timeout must be at least 1.")
    if args.max_workers < 1:
        raise SystemExit("--max-workers must be at least 1.")
    if args.limit_skill_dirs is not None and args.limit_skill_dirs < 1:
        raise SystemExit("--limit-skill-dirs must be at least 1.")
    if args.limit_commits is not None and args.limit_commits < 1:
        raise SystemExit("--limit-commits must be at least 1.")


def main() -> None:
    args = parse_args()
    validate_args(args)
    tokens = load_github_tokens(args)
    console = Console()
    db_path = cache_db_path(args)
    console.log(f"Filtered skill dirs input: {args.final_skill_dirs_input}")
    console.log(f"Commit evidence input: {args.commit_evidence_input}")
    console.log(f"Cache DB: {db_path}")
    console.log(f"Repo cache dir: {args.repo_cache_dir}")
    console.log(f"Output: {args.output}")
    console.log(f"Using {len(tokens):,} GitHub token(s)")

    if args.force_cache:
        reset_cache_db(db_path)
    conn = open_cache_db(db_path)
    token_pool = TokenPool(tokens)

    progress = Progress(
        SpinnerColumn(),
        TextColumn("[progress.description]{task.description}"),
        OptionalPercentageColumn(),
        OptionalMofNColumn(),
        TimeElapsedColumn(),
        OptionalTimeRemainingColumn(),
        OptionalBarColumn(),
        console=console,
        disable=args.no_progress,
    )

    matched_commits = 0
    processed_commits = 0
    file_rows_written = 0
    try:
        with progress:
            phase_task = progress.add_task("Current step - preparing", total=None)
            precheck_suspended_tokens(
                args,
                token_pool,
                progress=progress,
                phase_task=phase_task,
            )
            if not args.write_cached_only:
                targets = load_target_skill_dirs(
                    conn,
                    args,
                    progress=progress,
                    phase_task=phase_task,
                )
                if not targets:
                    targets = load_targets_from_cache(conn)
                matched_commits = populate_commit_requests(
                    conn,
                    args,
                    targets,
                    progress=progress,
                    phase_task=phase_task,
                )
                processed_commits, file_rows_written = process_commits(
                    conn,
                    db_path,
                    args,
                    token_pool=token_pool,
                    progress=progress,
                    phase_task=phase_task,
                )
            output_rows = write_output(
                db_path,
                args.output,
                progress=progress,
                phase_task=phase_task,
            )
            suspended_token_count = write_suspended_tokens_output(args, token_pool)
            write_manifest(
                args,
                db_path=db_path,
                matched_commits=matched_commits,
                processed_commits=processed_commits,
                file_rows_written=file_rows_written,
                output_rows=output_rows,
                suspended_token_count=suspended_token_count,
            )
            progress.update(phase_task, description="Current step - done")
    finally:
        conn.close()

    console.print(
        (
            f"Wrote {output_rows:,} commit file-version rows to {args.output}; "
            f"processed commits {processed_commits:,}; "
            f"new file-version cache rows {file_rows_written:,}"
        ),
        style="bold green",
    )


if __name__ == "__main__":
    main()
