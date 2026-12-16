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
from collections.abc import Iterable
from pathlib import Path
from typing import Any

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

from collect_skill_commit_history import (
    SQLITE_BATCH_SIZE,
    TokenPool,
    atomic_write_json,
    count_jsonl_rows,
    github_get_json,
    github_get_token_user,
    github_repo_url,
    iso_now,
    load_github_tokens,
    read_jsonl,
    skill_file_key,
)


DATA_ROOT = Path(__file__).resolve().parents[2] / "data/collection"
DEFAULT_SKILL_FILE_URLS_INPUT = DATA_ROOT / "skill_file_urls.jsonl"
DEFAULT_CACHE_DIR = DATA_ROOT / "skill-latest-files"
DEFAULT_CONTENT_OUTPUT = DATA_ROOT / "skill_file_latest_content.jsonl"
DEFAULT_SUSPENDED_TOKENS_OUTPUT = DATA_ROOT / "skill_file_latest_content_suspended_tokens.jsonl"
DEFAULT_GITHUB_TOKEN_FILE = Path("scripts/github_tokens.txt")
MIN_CACHE_FREE_BYTES = 1 * 1024**3
REPO_NAME_RE = re.compile(r"^[^/\s]+/[^/\s]+$")
OK_STATUS = "ok"


class BlobDecodeError(RuntimeError):
    pass


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Fetch latest full GitHub blob contents for every skill file listed "
            "in skill_file_urls.jsonl."
        )
    )
    parser.add_argument(
        "--skill-file-urls-input",
        type=Path,
        default=DEFAULT_SKILL_FILE_URLS_INPUT,
        help=f"Input JSONL from collect_skill_repos.py. Default: {DEFAULT_SKILL_FILE_URLS_INPUT}.",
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
            f"{DATA_ROOT}. Default: --cache-dir/skill_latest_content_cache.sqlite."
        ),
    )
    parser.add_argument(
        "--output",
        type=Path,
        default=DEFAULT_CONTENT_OUTPUT,
        help=f"JSONL output with one row per latest skill file content. Default: {DEFAULT_CONTENT_OUTPUT}.",
    )
    parser.add_argument(
        "--suspended-tokens-output",
        type=Path,
        default=DEFAULT_SUSPENDED_TOKENS_OUTPUT,
        help=(
            "JSONL output with isolated suspended token diagnostics and /user lookup results. "
            f"Default: {DEFAULT_SUSPENDED_TOKENS_OUTPUT}."
        ),
    )
    parser.add_argument(
        "--include-suspended-token-values",
        action="store_true",
        help="Write raw suspended token values to --suspended-tokens-output. Defaults to masked token metadata only.",
    )
    parser.add_argument(
        "--skip-token-precheck",
        action="store_true",
        help="Skip the startup /user check that isolates already-suspended GitHub tokens.",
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
        default=8,
        help="Maximum concurrent GitHub API workers. Default: 8.",
    )
    parser.add_argument(
        "--limit-files",
        type=int,
        help="Optional limit on uncached unique skill files to fetch, useful for tests.",
    )
    parser.add_argument(
        "--retry-failed",
        action="store_true",
        help="Retry cached rows whose status is not ok.",
    )
    parser.add_argument(
        "--force-github",
        "--force-cache",
        dest="force_github",
        action="store_true",
        help="Clear the latest content cache and refetch skill files.",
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
    return cache_dir_path(args) / "skill_latest_content_cache.sqlite"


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
        f"or --cache-db {DEFAULT_CACHE_DIR / 'skill_latest_content_cache.sqlite'}."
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
        CREATE TABLE IF NOT EXISTS latest_skill_file_content (
            repo_name TEXT NOT NULL,
            default_branch TEXT NOT NULL,
            path TEXT NOT NULL,
            skill_blob_sha TEXT NOT NULL,
            repo_id INTEGER,
            github_full_name TEXT,
            status TEXT NOT NULL,
            content_bytes INTEGER,
            row_json TEXT NOT NULL,
            skill_file_json TEXT NOT NULL,
            fetched_at TEXT NOT NULL,
            PRIMARY KEY (repo_name, default_branch, path, skill_blob_sha)
        )
        """
    )
    conn.execute(
        """
        CREATE INDEX IF NOT EXISTS idx_latest_skill_file_content_status
        ON latest_skill_file_content(status)
        """
    )
    conn.commit()
    return conn


def latest_file_key(skill_file: dict[str, Any]) -> tuple[str, str, str, str]:
    repo_name, default_branch, path = skill_file_key(skill_file)
    skill_blob_sha = str(skill_file.get("sha") or skill_file.get("skill_blob_sha") or "")
    return repo_name, default_branch, path, skill_blob_sha


def load_cached_keys(conn: sqlite3.Connection, *, retry_failed: bool) -> set[tuple[str, str, str, str]]:
    if retry_failed:
        cursor = conn.execute(
            """
            SELECT repo_name, default_branch, path, skill_blob_sha
            FROM latest_skill_file_content
            WHERE status = ?
            """,
            (OK_STATUS,),
        )
    else:
        cursor = conn.execute(
            """
            SELECT repo_name, default_branch, path, skill_blob_sha
            FROM latest_skill_file_content
            """
        )
    return {
        (row["repo_name"], row["default_branch"], row["path"], row["skill_blob_sha"])
        for row in cursor
    }


def iter_skill_file_rows(
    path: Path,
    cached_keys: set[tuple[str, str, str, str]],
    *,
    limit: int | None,
) -> Iterable[dict[str, Any]]:
    yielded = 0
    seen: set[tuple[str, str, str, str]] = set()
    for skill_file in read_jsonl(path):
        key = latest_file_key(skill_file)
        repo_name, _, skill_path, skill_blob_sha = key
        if not repo_name or not skill_path or not skill_blob_sha:
            continue
        if key in seen or key in cached_keys:
            continue
        seen.add(key)
        yield skill_file
        yielded += 1
        if limit is not None and yielded >= limit:
            break


def count_pending_skill_files(
    path: Path,
    cached_keys: set[tuple[str, str, str, str]],
    *,
    limit: int | None,
) -> int:
    return sum(1 for _ in iter_skill_file_rows(path, cached_keys, limit=limit))


def make_base_row(
    skill_file: dict[str, Any],
    *,
    status: str,
    http_status: int | None = None,
    error: str | None = None,
) -> dict[str, Any]:
    repo_name, default_branch, path = skill_file_key(skill_file)
    skill_blob_sha = str(skill_file.get("sha") or skill_file.get("skill_blob_sha") or "")
    return {
        "repo_id": skill_file.get("repo_id"),
        "repo_name": repo_name,
        "github_full_name": skill_file.get("github_full_name") or repo_name,
        "default_branch": default_branch,
        "path": path,
        "skill_file_html_url": skill_file.get("html_url") or skill_file.get("skill_file_html_url"),
        "skill_file_api_url": skill_file.get("api_url"),
        "skill_blob_sha": skill_blob_sha,
        "declared_size": skill_file.get("size"),
        "match_reasons": skill_file.get("match_reasons"),
        "status": status,
        "http_status": http_status,
        "error": error,
        "content": None,
        "content_encoding": None,
        "content_bytes": None,
        "content_sha256": None,
        "github_blob_sha": None,
        "github_blob_url": None,
        "computed_git_blob_sha": None,
        "git_blob_sha_verified": None,
        "fetched_at": iso_now(),
    }


def git_blob_sha(content_bytes: bytes) -> str:
    header = f"blob {len(content_bytes)}\0".encode("utf-8")
    return hashlib.sha1(header + content_bytes).hexdigest()


def decode_blob_payload(payload: dict[str, Any]) -> tuple[str, bytes, str]:
    raw_content = payload.get("content")
    encoding = payload.get("encoding")
    if not isinstance(raw_content, str):
        raise BlobDecodeError("GitHub blob payload does not contain string content")

    if encoding == "base64":
        try:
            content_bytes = base64.b64decode(raw_content.encode("ascii"), validate=False)
        except Exception as exc:
            raise BlobDecodeError(f"invalid base64 blob content: {exc}") from exc
    elif encoding in {"utf-8", "utf8"}:
        content_bytes = raw_content.encode("utf-8")
    else:
        raise BlobDecodeError(f"unsupported GitHub blob encoding: {encoding!r}")

    try:
        content = content_bytes.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise BlobDecodeError(f"blob content is not UTF-8: {exc}") from exc
    return content, content_bytes, str(encoding)


def blob_api_url(skill_file: dict[str, Any], *, api_url: str) -> str:
    url = str(skill_file.get("api_url") or "")
    if url:
        return url
    repo_name, _, _ = skill_file_key(skill_file)
    skill_blob_sha = str(skill_file.get("sha") or skill_file.get("skill_blob_sha") or "")
    if not repo_name or not skill_blob_sha:
        return ""
    return f"{github_repo_url(api_url, repo_name)}/git/blobs/{skill_blob_sha}"


def fetch_latest_skill_file(
    skill_file: dict[str, Any],
    *,
    token_pool: TokenPool,
    api_url: str,
    timeout: int,
    retries: int,
    request_delay: float,
) -> dict[str, Any]:
    repo_name, _, path = skill_file_key(skill_file)
    skill_blob_sha = str(skill_file.get("sha") or skill_file.get("skill_blob_sha") or "")
    if not REPO_NAME_RE.match(repo_name):
        return make_base_row(skill_file, status="invalid_input", error="repo_name must be owner/repo")
    if not path:
        return make_base_row(skill_file, status="invalid_input", error="path is required")
    if not skill_blob_sha:
        return make_base_row(skill_file, status="invalid_input", error="sha is required")

    url = blob_api_url(skill_file, api_url=api_url)
    if not url:
        return make_base_row(skill_file, status="invalid_input", error="api_url or sha is required")

    result = github_get_json(
        url,
        repo_name=repo_name,
        token_pool=token_pool,
        timeout=timeout,
        retries=retries,
        request_delay=request_delay,
        not_found_status="not_found",
    )
    if result["status"] != OK_STATUS:
        return make_base_row(
            skill_file,
            status=str(result["status"]),
            http_status=result.get("http_status"),
            error=result.get("error"),
        )

    payload = result.get("payload")
    if not isinstance(payload, dict):
        return make_base_row(
            skill_file,
            status="error",
            http_status=result.get("http_status"),
            error="GitHub blob API returned non-object JSON",
        )

    try:
        content, content_bytes, source_encoding = decode_blob_payload(payload)
    except BlobDecodeError as exc:
        return make_base_row(
            skill_file,
            status="decode_error",
            http_status=result.get("http_status"),
            error=str(exc)[:1000],
        )

    computed_sha = git_blob_sha(content_bytes)
    row = make_base_row(skill_file, status=OK_STATUS, http_status=result.get("http_status"))
    row.update(
        {
            "content": content,
            "content_encoding": "utf-8",
            "content_bytes": len(content_bytes),
            "content_sha256": hashlib.sha256(content_bytes).hexdigest(),
            "github_blob_sha": payload.get("sha"),
            "github_blob_url": payload.get("url"),
            "github_blob_encoding": source_encoding,
            "computed_git_blob_sha": computed_sha,
            "git_blob_sha_verified": computed_sha == skill_blob_sha,
            "fetched_at": iso_now(),
        }
    )
    return row


def cache_content_row(
    conn: sqlite3.Connection,
    skill_file: dict[str, Any],
    row: dict[str, Any],
) -> None:
    repo_name, default_branch, path, skill_blob_sha = latest_file_key(skill_file)
    conn.execute(
        """
        INSERT INTO latest_skill_file_content (
            repo_name,
            default_branch,
            path,
            skill_blob_sha,
            repo_id,
            github_full_name,
            status,
            content_bytes,
            row_json,
            skill_file_json,
            fetched_at
        )
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(repo_name, default_branch, path, skill_blob_sha) DO UPDATE SET
            repo_id = excluded.repo_id,
            github_full_name = excluded.github_full_name,
            status = excluded.status,
            content_bytes = excluded.content_bytes,
            row_json = excluded.row_json,
            skill_file_json = excluded.skill_file_json,
            fetched_at = excluded.fetched_at
        """,
        (
            repo_name,
            default_branch,
            path,
            skill_blob_sha,
            row.get("repo_id"),
            row.get("github_full_name"),
            str(row.get("status") or "error"),
            row.get("content_bytes"),
            json.dumps(row, ensure_ascii=False, sort_keys=True),
            json.dumps(skill_file, ensure_ascii=False, sort_keys=True),
            str(row.get("fetched_at") or iso_now()),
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
    suspended_count = 0
    for index, token in enumerate(token_pool.tokens):
        result = github_get_token_user(
            args.github_api_url,
            token,
            timeout=args.github_timeout,
            request_delay=args.github_request_delay,
        )
        if result.get("suspended"):
            token_pool.mark_suspended(
                index,
                response_text=str(result.get("error") or ""),
                user_result=result,
            )
            suspended_count += 1
        progress.update(
            token_task,
            advance=1,
            description=(
                "Check GitHub tokens - "
                f"suspended {suspended_count:,}/{index + 1:,}"
            ),
        )
    progress.remove_task(token_task)
    return suspended_count


def scan_skill_files(
    args: argparse.Namespace,
    *,
    tokens: list[str],
    progress: Progress,
    phase_task: TaskID,
) -> tuple[Path, int, int, TokenPool]:
    db_path = cache_db_path(args)
    if args.force_github:
        reset_cache_db(db_path)
    conn = open_cache_db(db_path)
    token_pool = TokenPool(tokens)
    precheck_suspended_tokens(
        args,
        token_pool,
        progress=progress,
        phase_task=phase_task,
    )
    cached_keys = load_cached_keys(conn, retry_failed=args.retry_failed)
    pending_count = count_pending_skill_files(
        args.skill_file_urls_input,
        cached_keys,
        limit=args.limit_files,
    )
    progress.update(phase_task, description="Current step - fetching latest skill file contents")
    fetch_task = progress.add_task("Fetch latest contents", total=pending_count)
    completed = 0
    ok_count = 0

    def submit_next(
        executor: futures.ThreadPoolExecutor,
        iterator: Iterable[dict[str, Any]],
        active: dict[futures.Future[dict[str, Any]], dict[str, Any]],
    ) -> bool:
        try:
            skill_file = next(iterator)
        except StopIteration:
            return False
        future = executor.submit(
            fetch_latest_skill_file,
            skill_file,
            token_pool=token_pool,
            api_url=args.github_api_url,
            timeout=args.github_timeout,
            retries=args.github_retries,
            request_delay=args.github_request_delay,
        )
        active[future] = skill_file
        return True

    iterator = iter(
        iter_skill_file_rows(
            args.skill_file_urls_input,
            cached_keys,
            limit=args.limit_files,
        )
    )
    active: dict[futures.Future[dict[str, Any]], dict[str, Any]] = {}

    try:
        with futures.ThreadPoolExecutor(max_workers=args.max_workers) as executor:
            for _ in range(args.max_workers):
                if not submit_next(executor, iterator, active):
                    break

            while active:
                done, _ = futures.wait(active, return_when=futures.FIRST_COMPLETED)
                for future in done:
                    skill_file = active.pop(future)
                    try:
                        row = future.result()
                    except Exception as exc:
                        row = make_base_row(
                            skill_file,
                            status="error",
                            error=f"{type(exc).__name__}: {exc}"[:1000],
                        )
                    cache_content_row(conn, skill_file, row)
                    completed += 1
                    if row.get("status") == OK_STATUS:
                        ok_count += 1
                    if completed % SQLITE_BATCH_SIZE == 0:
                        conn.commit()
                    if completed % 100 == 0 or completed == pending_count:
                        progress.update(
                            fetch_task,
                            completed=completed,
                            description=(
                                "Fetch latest contents - "
                                f"{completed:,}/{pending_count:,}, "
                                f"ok {ok_count:,}, {token_pool.status_summary()}"
                            ),
                        )
                    else:
                        progress.advance(fetch_task)
                    submit_next(executor, iterator, active)
    finally:
        conn.commit()
        total_cached, ok_cached = cache_counts(conn)
        conn.close()
        progress.remove_task(fetch_task)

    return db_path, total_cached, ok_cached, token_pool


def cache_counts(conn: sqlite3.Connection) -> tuple[int, int]:
    total = int(conn.execute("SELECT COUNT(*) FROM latest_skill_file_content").fetchone()[0])
    ok = int(
        conn.execute(
            "SELECT COUNT(*) FROM latest_skill_file_content WHERE status = ?",
            (OK_STATUS,),
        ).fetchone()[0]
    )
    return total, ok


def iter_cached_content_rows(conn: sqlite3.Connection) -> Iterable[dict[str, Any]]:
    cursor = conn.execute(
        """
        SELECT row_json
        FROM latest_skill_file_content
        ORDER BY repo_name, default_branch, path, skill_blob_sha
        """
    )
    while True:
        rows = cursor.fetchmany(SQLITE_BATCH_SIZE)
        if not rows:
            break
        for row in rows:
            try:
                payload = json.loads(row["row_json"])
            except json.JSONDecodeError:
                continue
            if isinstance(payload, dict):
                yield payload


def write_output(
    db_path: Path,
    output: Path,
    *,
    progress: Progress,
    phase_task: TaskID,
) -> int:
    progress.update(phase_task, description="Current step - writing latest content JSONL output")
    output.parent.mkdir(parents=True, exist_ok=True)
    temp_path = output.with_suffix(output.suffix + ".tmp")
    conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)
    conn.row_factory = sqlite3.Row
    written = 0
    output_task = progress.add_task("Write latest contents", total=None)
    try:
        with temp_path.open("w", encoding="utf-8") as handle:
            for content_row in iter_cached_content_rows(conn):
                handle.write(json.dumps(content_row, ensure_ascii=False, sort_keys=True))
                handle.write("\n")
                written += 1
                if written % 10_000 == 0:
                    progress.update(output_task, description=f"Write latest contents - {written:,} rows")
    finally:
        conn.close()
        progress.remove_task(output_task)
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
    cached_skill_file_count: int,
    ok_skill_file_count: int,
    rows_written: int,
    suspended_token_count: int,
) -> None:
    manifest_path = cache_dir_path(args) / "manifest.json"
    atomic_write_json(
        manifest_path,
        {
            "generated_at": iso_now(),
            "input_path": str(args.skill_file_urls_input),
            "cache_dir": str(cache_dir_path(args)),
            "cache_db_path": str(db_path),
            "cached_skill_file_count": cached_skill_file_count,
            "ok_skill_file_count": ok_skill_file_count,
            "rows_written": rows_written,
            "output": str(args.output),
            "suspended_tokens_output": str(args.suspended_tokens_output),
            "suspended_token_count": suspended_token_count,
            "github_api_url": args.github_api_url,
            "github_token_count": len(load_github_tokens(args)),
            "github_timeout": args.github_timeout,
            "github_retries": args.github_retries,
            "github_request_delay": args.github_request_delay,
            "max_workers": args.max_workers,
            "limit_files": args.limit_files,
            "retry_failed": args.retry_failed,
            "skip_token_precheck": args.skip_token_precheck,
        },
    )


def validate_args(args: argparse.Namespace) -> None:
    args.skill_file_urls_input = resolve_data_path(args.skill_file_urls_input)
    args.cache_dir = resolve_data_path(args.cache_dir)
    if args.cache_db is not None:
        args.cache_db = resolve_data_path(args.cache_db)
    args.output = resolve_data_path(args.output)
    args.suspended_tokens_output = resolve_data_path(args.suspended_tokens_output)

    if args.github_timeout < 1:
        raise SystemExit("--github-timeout must be at least 1.")
    if args.github_retries < 1:
        raise SystemExit("--github-retries must be at least 1.")
    if args.github_request_delay < 0:
        raise SystemExit("--github-request-delay cannot be negative.")
    if args.max_workers < 1:
        raise SystemExit("--max-workers must be at least 1.")
    if args.limit_files is not None and args.limit_files < 1:
        raise SystemExit("--limit-files must be at least 1.")
    if not args.skill_file_urls_input.exists():
        raise SystemExit(f"--skill-file-urls-input does not exist: {args.skill_file_urls_input}")


def main() -> None:
    args = parse_args()
    validate_args(args)
    tokens = load_github_tokens(args)
    console = Console()
    input_rows = count_jsonl_rows(args.skill_file_urls_input)
    console.log(
        f"Input: {args.skill_file_urls_input} ({input_rows:,} rows); "
        f"using {len(tokens):,} GitHub token(s)"
    )
    console.log(f"Cache DB: {cache_db_path(args)}")
    console.log(f"Output: {args.output}")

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
        db_path, cached_count, ok_count, token_pool = scan_skill_files(
            args,
            tokens=tokens,
            progress=progress,
            phase_task=phase_task,
        )
        rows_written = write_output(
            db_path,
            args.output,
            progress=progress,
            phase_task=phase_task,
        )
        suspended_token_count = write_suspended_tokens_output(args, token_pool)
        write_manifest(
            args,
            db_path=db_path,
            cached_skill_file_count=cached_count,
            ok_skill_file_count=ok_count,
            rows_written=rows_written,
            suspended_token_count=suspended_token_count,
        )
        progress.update(phase_task, description="Current step - done")

    console.print(
        f"Wrote {rows_written:,} latest skill content rows to {args.output}; "
        f"ok {ok_count:,}/{cached_count:,}; "
        f"suspended tokens {suspended_token_count:,} -> {args.suspended_tokens_output}",
        style="bold green",
    )


if __name__ == "__main__":
    main()
