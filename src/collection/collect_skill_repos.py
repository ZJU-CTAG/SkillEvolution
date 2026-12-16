#!/usr/bin/env python3

from __future__ import annotations

import argparse
import concurrent.futures as futures
import json
import os
import re
import shutil
import sqlite3
import threading
import time
from collections.abc import Iterable
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from urllib.parse import quote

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


DATA_ROOT = Path(__file__).resolve().parents[2] / "data/collection"
DEFAULT_STAR_PUSH_INPUT = DATA_ROOT / "star_push_repos_bigquery.jsonl"
DEFAULT_CACHE_DIR = DATA_ROOT / "skill-repo-candidates"
DEFAULT_SKILL_REPOS_OUTPUT = DATA_ROOT / "skill_repos.jsonl"
DEFAULT_SKILL_FILE_URLS_OUTPUT = DATA_ROOT / "skill_file_urls.jsonl"
DEFAULT_GITHUB_TOKEN_FILE = Path("scripts/github_tokens.txt")
GITHUB_API_VERSION = "2022-11-28"
SQLITE_BATCH_SIZE = 10_000
PROGRESS_UPDATE_INTERVAL = 100
MIN_CACHE_FREE_BYTES = 1 * 1024**3
REPO_NAME_RE = re.compile(r"^[^/\s]+/[^/\s]+$")


class TokenPool:
    def __init__(self, tokens: list[str]) -> None:
        if not tokens:
            raise ValueError("at least one GitHub token is required")
        self.tokens = tokens
        self.lock = threading.Lock()
        self.next_index = 0
        self.limited_until = [0.0] * len(tokens)
        self.remaining = [-1] * len(tokens)
        self.reset = [0] * len(tokens)

    def acquire(self) -> tuple[int, str]:
        while True:
            now = time.time()
            wait_seconds = 60.0
            with self.lock:
                start = self.next_index % len(self.tokens)
                for offset in range(len(self.tokens)):
                    index = (start + offset) % len(self.tokens)
                    limited_until = self.limited_until[index]
                    if limited_until <= now:
                        self.next_index = (index + 1) % len(self.tokens)
                        return index, self.tokens[index]
                    wait_seconds = min(wait_seconds, max(1.0, limited_until - now))
            time.sleep(min(wait_seconds, 60.0))

    def update_from_response(self, index: int, response: requests.Response) -> None:
        remaining_header = response.headers.get("x-ratelimit-remaining")
        reset_header = response.headers.get("x-ratelimit-reset")
        remaining: int | None = None
        reset: int | None = None
        try:
            if remaining_header is not None:
                remaining = int(remaining_header)
            if reset_header is not None:
                reset = int(reset_header)
        except ValueError:
            remaining = None
            reset = None

        with self.lock:
            self.remaining[index] = remaining if remaining is not None else -1
            self.reset[index] = reset if reset is not None else 0
            if remaining == 0 and reset is not None:
                self.limited_until[index] = float(reset + 5)
            else:
                self.limited_until[index] = 0.0

    def mark_limited(self, index: int, wait_seconds: int) -> None:
        with self.lock:
            self.limited_until[index] = time.time() + max(1, wait_seconds)


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Scan GitHub repositories from star_push_repos_bigquery.jsonl and "
            "write agent skill repository and skill file URL JSONL outputs."
        )
    )
    parser.add_argument(
        "--star-push-input",
        "--candidate-jsonl",
        dest="star_push_input",
        type=Path,
        default=DEFAULT_STAR_PUSH_INPUT,
        help=(
            "JSONL candidate repository list produced by "
            "collect_star_push_repos_bigquery.py. "
            f"Default: {DEFAULT_STAR_PUSH_INPUT}."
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
            f"{DATA_ROOT}. Default: --cache-dir/github_skill_tree_cache.sqlite."
        ),
    )
    parser.add_argument(
        "--skill-repos-output",
        type=Path,
        default=DEFAULT_SKILL_REPOS_OUTPUT,
        help=(
            "JSONL output for repositories containing at least one skill file. "
            f"Default: {DEFAULT_SKILL_REPOS_OUTPUT}."
        ),
    )
    parser.add_argument(
        "--skill-file-urls-output",
        type=Path,
        default=DEFAULT_SKILL_FILE_URLS_OUTPUT,
        help=(
            "JSONL output with one row per discovered skill file URL. "
            f"Default: {DEFAULT_SKILL_FILE_URLS_OUTPUT}."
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


def iso_now() -> str:
    return datetime.now(UTC).isoformat().replace("+00:00", "Z")


def atomic_write_json(path: Path, payload: object) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temp_path = path.with_suffix(path.suffix + ".tmp")
    with temp_path.open("w", encoding="utf-8") as handle:
        json.dump(payload, handle, indent=2, sort_keys=True)
        handle.write("\n")
    temp_path.replace(path)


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
                raise RuntimeError(f"Invalid JSON in {path}:{line_number}: {exc}") from exc
            if not isinstance(payload, dict):
                raise RuntimeError(f"Expected JSON object in {path}:{line_number}")
            yield payload


def count_jsonl_rows(path: Path) -> int:
    if not path.exists():
        return 0
    with path.open("r", encoding="utf-8") as handle:
        return sum(1 for _ in handle)


def load_github_tokens(args: argparse.Namespace) -> list[str]:
    if args.github_token:
        return [str(args.github_token).strip()]

    if args.github_token_file and args.github_token_file.exists():
        tokens: list[str] = []
        with args.github_token_file.open("r", encoding="utf-8") as handle:
            for line in handle:
                line = line.strip()
                if not line or line.startswith("#"):
                    continue
                tokens.append(line)
        if tokens:
            return tokens

    env_token = os.environ.get("GITHUB_TOKEN")
    if env_token:
        return [env_token.strip()]

    raise SystemExit(
        "GitHub token is required. Pass --github-token, provide --github-token-file, "
        "or set GITHUB_TOKEN."
    )


def github_headers(token: str) -> dict[str, str]:
    return {
        "Accept": "application/vnd.github+json",
        "Authorization": f"Bearer {token}",
        "X-GitHub-Api-Version": GITHUB_API_VERSION,
        "User-Agent": "skillemp-skill-repo-collector/0.2",
    }


def github_repo_url(api_url: str, repo_name: str) -> str:
    owner, repo = repo_name.split("/", 1)
    return f"{api_url.rstrip('/')}/repos/{owner}/{repo}"


def parse_rate_limit_sleep(response: requests.Response) -> int | None:
    retry_after = response.headers.get("retry-after")
    if retry_after:
        try:
            return max(1, int(retry_after))
        except ValueError:
            return 60

    remaining = response.headers.get("x-ratelimit-remaining")
    reset = response.headers.get("x-ratelimit-reset")
    if remaining == "0" and reset:
        try:
            return max(1, int(reset) - int(time.time()) + 5)
        except ValueError:
            return 60

    message = ""
    try:
        payload = response.json()
        if isinstance(payload, dict):
            message = str(payload.get("message", ""))
    except ValueError:
        message = response.text
    if "secondary rate limit" in message.lower() or "rate limit" in message.lower():
        return 60
    return None


def thread_session() -> requests.Session:
    local = thread_session.local
    session = getattr(local, "session", None)
    if session is None:
        session = requests.Session()
        local.session = session
    return session


thread_session.local = threading.local()


def github_error_record(
    repo_name: str,
    status: str,
    *,
    http_status: int | None = None,
    error: str | None = None,
    repo_payload: dict[str, Any] | None = None,
) -> dict[str, Any]:
    record: dict[str, Any] = {
        "repo_name": repo_name,
        "status": status,
        "skill_file_count": 0,
        "skill_files": [],
        "checked_at": iso_now(),
    }
    if http_status is not None:
        record["http_status"] = http_status
    if error:
        record["error"] = error
    if repo_payload:
        record["github_id"] = repo_payload.get("id")
        record["full_name"] = repo_payload.get("full_name") or repo_name
        record["html_url"] = repo_payload.get("html_url")
        record["default_branch"] = repo_payload.get("default_branch")
    return record


def github_get_json(
    url: str,
    *,
    repo_name: str,
    token_pool: TokenPool,
    timeout: int,
    retries: int,
    request_delay: float,
    not_found_status: str,
) -> tuple[dict[str, Any] | None, dict[str, Any] | None]:
    attempt = 0
    while True:
        attempt += 1
        token_index, token = token_pool.acquire()
        try:
            response = thread_session().get(
                url,
                headers=github_headers(token),
                timeout=timeout,
            )
            if request_delay > 0:
                time.sleep(request_delay)
        except requests.RequestException as exc:
            if attempt >= retries:
                return None, github_error_record(repo_name, "error", error=str(exc))
            time.sleep(min(2**attempt, 60))
            continue

        if response.status_code == 200:
            token_pool.update_from_response(token_index, response)
            try:
                payload = response.json()
            except ValueError as exc:
                return None, github_error_record(repo_name, "error", error=f"invalid JSON: {exc}")
            if not isinstance(payload, dict):
                return None, github_error_record(
                    repo_name,
                    "error",
                    error="GitHub returned non-object JSON",
                )
            return payload, None

        if response.status_code == 404:
            token_pool.update_from_response(token_index, response)
            return None, github_error_record(repo_name, not_found_status, http_status=404)

        if response.status_code == 401:
            token_pool.mark_limited(token_index, 24 * 60 * 60)
            continue

        if response.status_code == 403:
            sleep_for = parse_rate_limit_sleep(response)
            if sleep_for is not None:
                token_pool.mark_limited(token_index, sleep_for)
                continue
            token_pool.update_from_response(token_index, response)
            return None, github_error_record(
                repo_name,
                "forbidden",
                http_status=403,
                error=response.text[:500],
            )

        if response.status_code == 429:
            token_pool.mark_limited(token_index, parse_rate_limit_sleep(response) or 60)
            continue

        if response.status_code == 410:
            token_pool.update_from_response(token_index, response)
            return None, github_error_record(repo_name, "gone", http_status=410)

        if response.status_code == 409:
            token_pool.update_from_response(token_index, response)
            return None, github_error_record(
                repo_name,
                "empty",
                http_status=409,
                error=response.text[:500],
            )

        if response.status_code >= 500 and attempt < retries:
            time.sleep(min(2**attempt, 60))
            continue

        token_pool.update_from_response(token_index, response)
        status = "error" if response.status_code >= 500 else "http_error"
        return None, github_error_record(
            repo_name,
            status,
            http_status=response.status_code,
            error=response.text[:500],
        )


def normalized_tree_path(path: str) -> str:
    return path.strip("/")


def skill_path_match_reasons(path: str) -> list[str]:
    normalized = normalized_tree_path(path)
    lower_path = normalized.lower()
    parts = lower_path.split("/")
    if not parts:
        return []

    basename = parts[-1]
    reasons: list[str] = []
    if basename == "skill.md":
        reasons.append("filename_skill_md")

    under_claude_skills = len(parts) >= 3 and parts[0] == ".claude" and parts[1] == "skills"
    under_codex_skills = len(parts) >= 3 and parts[0] == ".codex" and parts[1] == "skills"
    under_agent_skills = under_claude_skills or under_codex_skills
    if under_claude_skills:
        reasons.append("claude_skills_dir")
    if under_codex_skills:
        reasons.append("codex_skills_dir")

    direct_agent_skill_markdown = under_agent_skills and len(parts) == 3 and basename.endswith(".md")
    named_agent_skill_markdown = (
        under_agent_skills
        and basename.endswith(".md")
        and "skill" in basename
    )

    if basename == "skill.md" or direct_agent_skill_markdown or named_agent_skill_markdown:
        return reasons or ["agent_skill_markdown"]
    if "skills" in parts[:-1] and basename.endswith((".md", ".markdown")):
        return reasons or ["skills_dir_markdown"]
    return []


def skill_file_html_url(repo_html_url: str, default_branch: str, path: str) -> str:
    encoded_branch = quote(default_branch, safe="")
    encoded_path = quote(path, safe="/")
    return f"{repo_html_url.rstrip('/')}/blob/{encoded_branch}/{encoded_path}"


def find_skill_files(
    tree_payload: dict[str, Any],
    *,
    repo_html_url: str,
    default_branch: str,
) -> list[dict[str, Any]]:
    tree = tree_payload.get("tree")
    if not isinstance(tree, list):
        return []

    skill_files: list[dict[str, Any]] = []
    for entry in tree:
        if not isinstance(entry, dict) or entry.get("type") != "blob":
            continue
        path = entry.get("path")
        if not isinstance(path, str) or not path:
            continue
        match_reasons = skill_path_match_reasons(path)
        if not match_reasons:
            continue
        skill_files.append(
            {
                "path": path,
                "html_url": skill_file_html_url(repo_html_url, default_branch, path),
                "api_url": entry.get("url"),
                "sha": entry.get("sha"),
                "size": entry.get("size"),
                "match_reasons": match_reasons,
            }
        )
    return skill_files


def fetch_repo_skill_scan(
    candidate: dict[str, Any],
    *,
    token_pool: TokenPool,
    api_url: str,
    timeout: int,
    retries: int,
    request_delay: float,
) -> dict[str, Any]:
    repo_name = str(candidate.get("repo_name") or "")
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
        return error_record
    assert tree_payload is not None

    skill_files = find_skill_files(
        tree_payload,
        repo_html_url=repo_html_url,
        default_branch=default_branch,
    )
    return {
        "repo_name": repo_name,
        "status": "ok" if skill_files else "no_skill",
        "github_id": repo_payload.get("id"),
        "full_name": repo_payload.get("full_name") or repo_name,
        "html_url": repo_html_url,
        "default_branch": default_branch,
        "tree_sha": tree_payload.get("sha"),
        "tree_truncated": bool(tree_payload.get("truncated")),
        "skill_file_count": len(skill_files),
        "skill_files": skill_files,
        "checked_at": iso_now(),
    }


def resolve_cache_path(path: Path) -> Path:
    if path.is_absolute():
        return path
    if path.parts and path.parts[0] == "data":
        return DATA_ROOT / Path(*path.parts[1:])
    return DATA_ROOT / path


def cache_dir_path(args: argparse.Namespace) -> Path:
    return resolve_cache_path(args.cache_dir)


def cache_db_path(args: argparse.Namespace) -> Path:
    if args.cache_db is not None:
        return resolve_cache_path(args.cache_db)
    return cache_dir_path(args) / "github_skill_tree_cache.sqlite"


def format_bytes(size: int) -> str:
    value = float(size)
    for unit in ("B", "KiB", "MiB", "GiB", "TiB"):
        if value < 1024 or unit == "TiB":
            return f"{value:.1f} {unit}"
        value /= 1024
    return f"{value:.1f} TiB"


def existing_disk_path(path: Path) -> Path:
    current = path
    while not current.exists() and current != current.parent:
        current = current.parent
    return current


def ensure_cache_disk_space(path: Path) -> None:
    usage = shutil.disk_usage(existing_disk_path(path.parent))
    if usage.free >= MIN_CACHE_FREE_BYTES:
        return
    raise SystemExit(
        f"Cache SQLite path {path} is on a filesystem with only "
        f"{format_bytes(usage.free)} free. Use --cache-dir {DEFAULT_CACHE_DIR} "
        f"or --cache-db {DEFAULT_CACHE_DIR / 'github_skill_tree_cache.sqlite'}."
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
        CREATE TABLE IF NOT EXISTS repo_skill_scan (
            repo_name TEXT PRIMARY KEY,
            status TEXT NOT NULL,
            skill_file_count INTEGER NOT NULL,
            record_json TEXT NOT NULL,
            candidate_json TEXT NOT NULL,
            checked_at TEXT NOT NULL
        )
        """
    )
    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_repo_skill_scan_status ON repo_skill_scan(status)"
    )
    conn.execute(
        """
        CREATE INDEX IF NOT EXISTS idx_repo_skill_scan_skill_file_count
        ON repo_skill_scan(skill_file_count)
        """
    )
    conn.commit()
    return conn


def load_cached_repo_names(path: Path) -> set[str]:
    if not path.exists():
        return set()
    conn = sqlite3.connect(f"file:{path}?mode=ro", uri=True)
    try:
        return {str(row[0]) for row in conn.execute("SELECT repo_name FROM repo_skill_scan")}
    finally:
        conn.close()


def cache_scan_record(
    conn: sqlite3.Connection,
    record: dict[str, Any],
    candidate: dict[str, Any],
) -> None:
    repo_name = str(record.get("repo_name") or candidate.get("repo_name") or "")
    if not repo_name:
        return
    try:
        skill_file_count = int(record.get("skill_file_count") or 0)
    except (TypeError, ValueError):
        skill_file_count = 0
    checked_at = str(record.get("checked_at") or iso_now())
    conn.execute(
        """
        INSERT INTO repo_skill_scan (
            repo_name,
            status,
            skill_file_count,
            record_json,
            candidate_json,
            checked_at
        )
        VALUES (?, ?, ?, ?, ?, ?)
        ON CONFLICT(repo_name) DO UPDATE SET
            status = excluded.status,
            skill_file_count = excluded.skill_file_count,
            record_json = excluded.record_json,
            candidate_json = excluded.candidate_json,
            checked_at = excluded.checked_at
        """,
        (
            repo_name,
            str(record.get("status") or "error"),
            skill_file_count,
            json.dumps(record, sort_keys=True),
            json.dumps(candidate, sort_keys=True),
            checked_at,
        ),
    )


def cache_counts(conn: sqlite3.Connection) -> tuple[int, int, int]:
    row = conn.execute(
        """
        SELECT
            COUNT(1),
            SUM(CASE WHEN skill_file_count > 0 THEN 1 ELSE 0 END),
            SUM(skill_file_count)
        FROM repo_skill_scan
        """
    ).fetchone()
    return int(row[0] or 0), int(row[1] or 0), int(row[2] or 0)


def iter_candidate_rows(
    path: Path,
    cached_repo_names: set[str],
    *,
    limit: int | None,
) -> Iterable[dict[str, Any]]:
    yielded = 0
    seen: set[str] = set()
    for candidate in read_jsonl(path):
        repo_name = candidate.get("repo_name")
        if not isinstance(repo_name, str) or not repo_name:
            continue
        if repo_name in seen or repo_name in cached_repo_names:
            continue
        seen.add(repo_name)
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


def scan_repositories(
    args: argparse.Namespace,
    *,
    tokens: list[str],
    progress: Progress,
    phase_task: TaskID,
) -> tuple[Path, int, int, int]:
    db_path = cache_db_path(args)
    if args.force_github:
        reset_cache_db(db_path)

    conn = open_cache_db(db_path)
    cached_repo_names = load_cached_repo_names(db_path)
    pending_count = count_pending_candidates(
        args.star_push_input,
        cached_repo_names,
        limit=args.limit_repos,
    )
    total_cached, skill_repo_count, skill_file_count = cache_counts(conn)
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
        return db_path, total_cached, skill_repo_count, skill_file_count

    token_pool = TokenPool(tokens)
    worker_count = min(args.max_workers, pending_count)
    max_pending = max(16, worker_count * 4)
    candidate_iter = iter(
        iter_candidate_rows(
            args.star_push_input,
            cached_repo_names,
            limit=args.limit_repos,
        )
    )
    pending: dict[futures.Future[dict[str, Any]], dict[str, Any]] = {}
    submitted = 0
    completed = 0
    scan_task = progress.add_task(
        f"Scan GitHub trees - 0/{pending_count:,} repos",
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
                fetch_repo_skill_scan,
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
                    repo_name = str(candidate.get("repo_name") or "")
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
                            description=(
                                "Scan GitHub trees - "
                                f"{completed:,}/{pending_count:,} repos"
                            ),
                        )
                    progress.advance(scan_task)
                submit_until_full(executor)
    finally:
        conn.commit()
        total_cached, skill_repo_count, skill_file_count = cache_counts(conn)
        conn.close()
        progress.remove_task(scan_task)

    return db_path, total_cached, skill_repo_count, skill_file_count


def iter_skill_records(
    conn: sqlite3.Connection,
) -> Iterable[tuple[dict[str, Any], dict[str, Any]]]:
    cursor = conn.execute(
        """
        SELECT record_json, candidate_json
        FROM repo_skill_scan
        WHERE skill_file_count > 0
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
    skill_file_urls_output: Path,
    *,
    progress: Progress,
    phase_task: TaskID,
) -> tuple[int, int]:
    update_phase(progress, phase_task, "writing skill repository and URL JSONL outputs")
    skill_repos_output.parent.mkdir(parents=True, exist_ok=True)
    skill_file_urls_output.parent.mkdir(parents=True, exist_ok=True)
    repo_temp_path = skill_repos_output.with_suffix(skill_repos_output.suffix + ".tmp")
    url_temp_path = skill_file_urls_output.with_suffix(skill_file_urls_output.suffix + ".tmp")
    conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)
    conn.row_factory = sqlite3.Row
    repo_count = 0
    skill_file_count = 0
    output_task = progress.add_task("Write skill outputs", total=None)

    try:
        with (
            repo_temp_path.open("w", encoding="utf-8") as repo_handle,
            url_temp_path.open("w", encoding="utf-8") as url_handle,
        ):
            for record, candidate in iter_skill_records(conn):
                skill_files = record.get("skill_files")
                if not isinstance(skill_files, list) or not skill_files:
                    continue
                repo_name = str(candidate.get("repo_name") or record.get("repo_name") or "")
                skill_paths = [
                    item.get("path")
                    for item in skill_files
                    if isinstance(item, dict) and item.get("path")
                ]
                skill_urls = [
                    item.get("html_url")
                    for item in skill_files
                    if isinstance(item, dict) and item.get("html_url")
                ]
                repo_payload = {
                    "repo_id": candidate.get("repo_id"),
                    "repo_name": repo_name,
                    "github_full_name": record.get("full_name") or repo_name,
                    "html_url": record.get("html_url"),
                    "default_branch": record.get("default_branch"),
                    "skill_file_count": len(skill_files),
                    "skill_paths": skill_paths,
                    "skill_file_urls": skill_urls,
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

                for skill_file in skill_files:
                    if not isinstance(skill_file, dict):
                        continue
                    url_payload = {
                        "repo_id": candidate.get("repo_id"),
                        "repo_name": repo_name,
                        "github_full_name": record.get("full_name") or repo_name,
                        "default_branch": record.get("default_branch"),
                        "path": skill_file.get("path"),
                        "html_url": skill_file.get("html_url"),
                        "api_url": skill_file.get("api_url"),
                        "sha": skill_file.get("sha"),
                        "size": skill_file.get("size"),
                        "match_reasons": skill_file.get("match_reasons") or [],
                    }
                    url_handle.write(json.dumps(url_payload, sort_keys=True))
                    url_handle.write("\n")
                    skill_file_count += 1

                if repo_count % 1_000 == 0:
                    progress.update(
                        output_task,
                        description=(
                            "Write skill outputs - "
                            f"{repo_count:,} repos, {skill_file_count:,} files"
                        ),
                    )
    finally:
        conn.close()
        progress.remove_task(output_task)

    repo_temp_path.replace(skill_repos_output)
    url_temp_path.replace(skill_file_urls_output)
    return repo_count, skill_file_count


def update_phase(progress: Progress, phase_task: TaskID, description: str) -> None:
    progress.update(phase_task, description=f"Current step - {description}")


def write_manifest(
    args: argparse.Namespace,
    *,
    db_path: Path,
    cached_repo_count: int,
    skill_repo_count: int,
    skill_file_count: int,
) -> None:
    manifest_path = cache_dir_path(args) / "manifest.json"
    atomic_write_json(
        manifest_path,
        {
            "generated_at": iso_now(),
            "input_path": str(args.star_push_input),
            "cache_dir": str(cache_dir_path(args)),
            "cache_db_path": str(db_path),
            "cached_repo_count": cached_repo_count,
            "skill_repo_count": skill_repo_count,
            "skill_file_count": skill_file_count,
            "skill_repos_output": str(args.skill_repos_output),
            "skill_file_urls_output": str(args.skill_file_urls_output),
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
    if not args.star_push_input.exists():
        raise SystemExit(f"--star-push-input does not exist: {args.star_push_input}")


def main() -> None:
    args = parse_args()
    validate_args(args)
    tokens = load_github_tokens(args)
    console = Console()
    input_rows = count_jsonl_rows(args.star_push_input)
    console.log(
        f"Input: {args.star_push_input} ({input_rows:,} rows); "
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
        db_path, cached_repo_count, _, _ = scan_repositories(
            args,
            tokens=tokens,
            progress=progress,
            phase_task=phase_task,
        )
        skill_repo_count, skill_file_count = write_outputs(
            db_path,
            args.skill_repos_output,
            args.skill_file_urls_output,
            progress=progress,
            phase_task=phase_task,
        )
        write_manifest(
            args,
            db_path=db_path,
            cached_repo_count=cached_repo_count,
            skill_repo_count=skill_repo_count,
            skill_file_count=skill_file_count,
        )
        progress.update(phase_task, description="Current step - done")

    console.print(
        (
            f"Wrote {skill_repo_count:,} repositories with skills to "
            f"{args.skill_repos_output}; wrote {skill_file_count:,} skill file URLs "
            f"to {args.skill_file_urls_output}"
        ),
        style="bold green",
    )


if __name__ == "__main__":
    main()
