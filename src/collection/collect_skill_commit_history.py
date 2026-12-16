#!/usr/bin/env python3

from __future__ import annotations

import argparse
import base64
import concurrent.futures as futures
import hashlib
import json
import os
import re
import select
import shutil
import sqlite3
import subprocess
import threading
import time
from collections.abc import Iterable
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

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
DEFAULT_SKILL_FILE_URLS_INPUT = DATA_ROOT / "skill_file_urls.jsonl"
DEFAULT_CACHE_DIR = DATA_ROOT / "skill-commit-history"
DEFAULT_REPO_CACHE_DIR = DEFAULT_CACHE_DIR / "repo-cache"
DEFAULT_PATCHES_OUTPUT = DATA_ROOT / "skill_file_commit_patches.jsonl"
DEFAULT_SUMMARY_OUTPUT = DATA_ROOT / "skill_file_commit_patch_summary.jsonl"
DEFAULT_GITHUB_TOKEN_FILE = Path("scripts/github_tokens.txt")
GITHUB_API_VERSION = "2022-11-28"
PER_PAGE = 100
SQLITE_BATCH_SIZE = 5_000
PROGRESS_UPDATE_INTERVAL = 25
MAX_VISIBLE_WORKERS = 20
WORKER_DESCRIPTION_MAX_LENGTH = 140
WORKER_PATH_MAX_LENGTH = 64
MAX_COMMIT_FILE_PAGES_BEFORE_FALLBACK = 30
DEFAULT_FULL_CLONE_SKILL_THRESHOLD = 1000
DEFAULT_FULL_CLONE_MAX_SIZE_MB = 200
MIN_CACHE_FREE_BYTES = 1 * 1024**3
REPO_NAME_RE = re.compile(r"^[^/\s]+/[^/\s]+$")
TERMINAL_STATUSES = {
    "ok",
    "no_commits",
    "not_found",
    "forbidden",
    "empty",
    "gone",
    "invalid_input",
    "unprocessable",
}
LOCAL_NO_COMMITS_HISTORY_SOURCES = {"local_git_full_clone", "local_git_path_history"}


def shorten_middle(text: str, max_length: int) -> str:
    if len(text) <= max_length:
        return text
    if max_length <= 3:
        return text[:max_length]
    keep = max_length - 3
    prefix_length = max(1, keep // 2)
    suffix_length = keep - prefix_length
    return f"{text[:prefix_length]}...{text[-suffix_length:]}"


def compact_worker_path(path: str, max_length: int = WORKER_PATH_MAX_LENGTH) -> str:
    if len(path) <= max_length:
        return path

    parts = [part for part in path.split("/") if part]
    if len(parts) >= 3:
        tail = "/".join(parts[-2:])
        candidates = [
            f"{parts[0]}/.../{tail}",
            f".../{tail}",
            f".../{parts[-1]}",
        ]
        for candidate in candidates:
            if len(candidate) <= max_length:
                return candidate

    return shorten_middle(path, max_length)


def compact_worker_description(description: str) -> str:
    description = re.sub(r"\s+", " ", description).strip()
    if not description:
        return "idle"

    repo_name, separator, rest = description.partition(" ")
    if separator and REPO_NAME_RE.match(repo_name) and " - " in rest:
        path, action = rest.rsplit(" - ", 1)
        if "/" in path:
            description = f"{repo_name} {compact_worker_path(path)} - {action}"

    return shorten_middle(description, WORKER_DESCRIPTION_MAX_LENGTH)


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
        self.suspended_indices: set[int] = set()
        self.suspend_tokens: dict[int, str] = {}
        self.suspended_token_details: dict[int, dict[str, Any]] = {}

    def acquire(self) -> tuple[int, str]:
        while True:
            now = time.time()
            wait_seconds = 60.0
            with self.lock:
                if len(self.suspended_indices) >= len(self.tokens):
                    raise RuntimeError("all GitHub tokens are suspended")
                start = self.next_index % len(self.tokens)
                for offset in range(len(self.tokens)):
                    index = (start + offset) % len(self.tokens)
                    if index in self.suspended_indices:
                        continue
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
            if index in self.suspended_indices:
                return
            self.remaining[index] = remaining if remaining is not None else -1
            self.reset[index] = reset if reset is not None else 0
            if remaining == 0 and reset is not None:
                self.limited_until[index] = float(reset + 5)
            else:
                self.limited_until[index] = 0.0

    def mark_limited(self, index: int, wait_seconds: int) -> None:
        with self.lock:
            if index not in self.suspended_indices:
                self.limited_until[index] = time.time() + max(1, wait_seconds)

    def mark_suspended(
        self,
        index: int,
        *,
        response_text: str,
        user_result: dict[str, Any],
    ) -> None:
        token = self.tokens[index]
        with self.lock:
            self.suspended_indices.add(index)
            self.suspend_tokens[index] = token
            self.limited_until[index] = float("inf")
            self.suspended_token_details[index] = {
                "token_index": index,
                "token_sha256": hashlib.sha256(token.encode("utf-8")).hexdigest(),
                "token_prefix": token[:8],
                "token_suffix": token[-6:],
                "detected_at": iso_now(),
                "response_text": response_text[:500],
                "user_check": user_result,
            }

    def suspended_token_records(self, *, include_tokens: bool = False) -> list[dict[str, Any]]:
        with self.lock:
            records = []
            for index in sorted(self.suspended_indices):
                record = dict(self.suspended_token_details.get(index) or {})
                record.setdefault("token_index", index)
                record.setdefault(
                    "token_sha256",
                    hashlib.sha256(self.tokens[index].encode("utf-8")).hexdigest(),
                )
                record.setdefault("token_prefix", self.tokens[index][:8])
                record.setdefault("token_suffix", self.tokens[index][-6:])
                if include_tokens:
                    record["token"] = self.tokens[index]
                records.append(record)
            return records

    def status_summary(self) -> str:
        now = time.time()
        with self.lock:
            suspended = len(self.suspended_indices)
            limited = sum(
                1
                for index, value in enumerate(self.limited_until)
                if index not in self.suspended_indices and value > now
            )
            available = len(self.tokens) - suspended - limited
            remaining_values = [value for value in self.remaining if value >= 0]
        if remaining_values:
            return (
                f"tokens available {available}/{len(self.tokens)}, "
                f"limited {limited}, suspended {suspended}, "
                f"min remaining {min(remaining_values)}"
            )
        return (
            f"tokens available {available}/{len(self.tokens)}, "
            f"limited {limited}, suspended {suspended}"
        )


class WorkerReporter:
    def __init__(self, worker_status: "WorkerStatus", slot: int) -> None:
        self.worker_status = worker_status
        self.slot = slot

    def set(self, description: str) -> None:
        self.worker_status.set(self.slot, description)

    def clear(self) -> None:
        self.worker_status.set(self.slot, "idle")


class WorkerStatus:
    def __init__(self, worker_count: int) -> None:
        self.worker_count = worker_count
        self.lock = threading.Lock()
        self.thread_slots: dict[int, int] = {}
        self.next_slot = 0
        self.descriptions = ["idle"] * worker_count

    def reporter(self) -> WorkerReporter:
        thread_id = threading.get_ident()
        with self.lock:
            slot = self.thread_slots.get(thread_id)
            if slot is None:
                slot = min(self.next_slot, self.worker_count - 1)
                self.thread_slots[thread_id] = slot
                self.next_slot += 1
        return WorkerReporter(self, slot)

    def set(self, slot: int, description: str) -> None:
        description = compact_worker_description(description)
        with self.lock:
            if 0 <= slot < self.worker_count:
                self.descriptions[slot] = description or "idle"

    def snapshot(self) -> list[str]:
        with self.lock:
            return list(self.descriptions)

    def active_hidden_count(self, visible_count: int) -> int:
        with self.lock:
            return sum(
                1
                for description in self.descriptions[visible_count:]
                if description != "idle"
            )


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Fetch GitHub commit history patches for every skill file listed in "
            "skill_file_urls.jsonl."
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
            f"{DATA_ROOT}. Default: --cache-dir/skill_commit_history_cache.sqlite."
        ),
    )
    parser.add_argument(
        "--patches-output",
        type=Path,
        default=DEFAULT_PATCHES_OUTPUT,
        help=f"JSONL output with one row per skill-file/commit patch. Default: {DEFAULT_PATCHES_OUTPUT}.",
    )
    parser.add_argument(
        "--summary-output",
        type=Path,
        default=DEFAULT_SUMMARY_OUTPUT,
        help=f"JSONL output with one row per skill file. Default: {DEFAULT_SUMMARY_OUTPUT}.",
    )
    parser.add_argument(
        "--repo-cache-dir",
        type=Path,
        default=DEFAULT_REPO_CACHE_DIR,
        help=(
            "Directory for local git repositories used when GitHub commit JSON "
            f"does not include a file patch. Default: {DEFAULT_REPO_CACHE_DIR}."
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
        "--git-clone-base-url",
        default="https://github.com",
        help="Base URL for local git fallback clones. Default: https://github.com.",
    )
    parser.add_argument(
        "--git-timeout",
        type=int,
        default=600,
        help="Timeout in seconds for each local git command. Default: 600.",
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
        help="Optional limit on uncached unique skill files to scan, useful for tests.",
    )
    parser.add_argument(
        "--retry-failed",
        action="store_true",
        help="Retry cached rows whose status is not terminal.",
    )
    parser.add_argument(
        "--retry-missing-patches",
        action="store_true",
        help="Retry cached skill files that have missing patches, useful after enabling local git fallback.",
    )
    parser.add_argument(
        "--disable-local-git-fallback",
        action="store_true",
        help="Do not clone/fetch repositories to recover patches missing from GitHub commit JSON.",
    )
    parser.add_argument(
        "--full-clone-skill-threshold",
        type=int,
        default=DEFAULT_FULL_CLONE_SKILL_THRESHOLD,
        help=(
            "When a repository has more than this many discovered skill files, "
            "try a full local clone instead of GitHub commit-detail patch lookup. "
            f"Default: {DEFAULT_FULL_CLONE_SKILL_THRESHOLD}. Set 0 to disable."
        ),
    )
    parser.add_argument(
        "--full-clone-max-size-mb",
        type=int,
        default=DEFAULT_FULL_CLONE_MAX_SIZE_MB,
        help=(
            "Only use full local clone for large-skill repositories whose GitHub "
            "repository metadata size is at most this many MiB. "
            f"Default: {DEFAULT_FULL_CLONE_MAX_SIZE_MB}."
        ),
    )
    parser.add_argument(
        "--force-github",
        "--force-cache",
        dest="force_github",
        action="store_true",
        help="Clear the commit patch cache and rescan skill files.",
    )
    return parser.parse_args(argv)


def iso_now() -> str:
    return datetime.now(UTC).isoformat().replace("+00:00", "Z")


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
    return cache_dir_path(args) / "skill_commit_history_cache.sqlite"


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
        f"or --cache-db {DEFAULT_CACHE_DIR / 'skill_commit_history_cache.sqlite'}."
    )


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
                raise SystemExit(f"{path}:{line_number}: invalid JSON: {exc}") from exc
            if not isinstance(payload, dict):
                raise SystemExit(f"{path}:{line_number}: expected JSON object")
            yield payload


def count_jsonl_rows(path: Path) -> int:
    if not path.exists():
        return 0
    with path.open("rb") as handle:
        return sum(1 for _ in handle)


def skill_file_key(skill_file: dict[str, Any]) -> tuple[str, str, str]:
    repo_name = str(skill_file.get("repo_name") or skill_file.get("github_full_name") or "")
    default_branch = str(skill_file.get("default_branch") or "")
    path = str(skill_file.get("path") or "")
    return repo_name, default_branch, path


def iter_skill_file_rows(
    path: Path,
    cached_keys: set[tuple[str, str, str]],
    *,
    limit: int | None,
) -> Iterable[dict[str, Any]]:
    yielded = 0
    seen: set[tuple[str, str, str]] = set()
    for skill_file in read_jsonl(path):
        key = skill_file_key(skill_file)
        if not key[0] or not key[2]:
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
    cached_keys: set[tuple[str, str, str]],
    *,
    limit: int | None,
) -> int:
    return sum(1 for _ in iter_skill_file_rows(path, cached_keys, limit=limit))


def build_repo_progress_state(
    path: Path,
    cached_keys: set[tuple[str, str, str]],
) -> tuple[dict[str, int], dict[str, int], dict[str, str], set[str]]:
    discovered_counts: dict[str, int] = {}
    scanned_counts: dict[str, int] = {}
    default_branches: dict[str, str] = {}
    seen: set[tuple[str, str, str]] = set()

    for skill_file in read_jsonl(path):
        key = skill_file_key(skill_file)
        repo_name, default_branch, skill_path = key
        if not repo_name or not skill_path or key in seen:
            continue
        seen.add(key)
        discovered_counts[repo_name] = discovered_counts.get(repo_name, 0) + 1
        if default_branch and repo_name not in default_branches:
            default_branches[repo_name] = default_branch
        if key in cached_keys:
            scanned_counts[repo_name] = scanned_counts.get(repo_name, 0) + 1

    completed_repos = {
        repo_name
        for repo_name, discovered_count in discovered_counts.items()
        if scanned_counts.get(repo_name, 0) >= discovered_count
    }
    return discovered_counts, scanned_counts, default_branches, completed_repos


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
        "User-Agent": "skillemp-skill-commit-history/0.1",
    }


def github_repo_url(api_url: str, repo_name: str) -> str:
    owner, repo = repo_name.split("/", 1)
    return f"{api_url.rstrip('/')}/repos/{owner}/{repo}"


def github_api_base_url(url: str) -> str:
    parsed = urlsplit(url)
    if parsed.scheme and parsed.netloc:
        return f"{parsed.scheme}://{parsed.netloc}"
    return "https://api.github.com"


def github_response_payload(response: requests.Response) -> Any:
    try:
        return response.json()
    except ValueError:
        return None


def github_response_message(response: requests.Response) -> str:
    payload = github_response_payload(response)
    if isinstance(payload, dict):
        return str(payload.get("message") or "")
    return response.text


def is_account_suspended_response(response: requests.Response) -> bool:
    return (
        response.status_code == 403
        and "account was suspended" in github_response_message(response).lower()
    )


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

    message = github_response_message(response)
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


def github_get_token_user(
    api_url: str,
    token: str,
    *,
    timeout: int,
    request_delay: float = 0.0,
) -> dict[str, Any]:
    url = f"{api_url.rstrip('/')}/user"
    try:
        response = thread_session().get(
            url,
            headers=github_headers(token),
            timeout=timeout,
        )
        if request_delay > 0:
            time.sleep(request_delay)
    except requests.RequestException as exc:
        return {
            "status": "error",
            "http_status": None,
            "error": str(exc),
            "user": None,
            "suspended": False,
            "checked_at": iso_now(),
        }

    payload = github_response_payload(response)
    suspended = is_account_suspended_response(response)
    if response.status_code == 200 and isinstance(payload, dict):
        user = {
            key: payload.get(key)
            for key in (
                "login",
                "id",
                "node_id",
                "html_url",
                "type",
                "site_admin",
                "name",
                "company",
                "blog",
                "location",
                "email",
                "created_at",
                "updated_at",
            )
        }
        return {
            "status": "ok",
            "http_status": 200,
            "error": None,
            "user": user,
            "suspended": False,
            "checked_at": iso_now(),
        }

    if suspended:
        status = "suspended"
    elif response.status_code == 401:
        status = "bad_credentials"
    elif response.status_code == 403:
        status = "forbidden"
    else:
        status = "error" if response.status_code >= 500 else "http_error"
    return {
        "status": status,
        "http_status": response.status_code,
        "error": response.text[:500],
        "user": None,
        "suspended": suspended,
        "checked_at": iso_now(),
    }


def github_get_json(
    url: str,
    *,
    repo_name: str,
    token_pool: TokenPool,
    timeout: int,
    retries: int,
    request_delay: float,
    not_found_status: str,
    params: dict[str, Any] | None = None,
) -> dict[str, Any]:
    attempt = 0
    while True:
        attempt += 1
        try:
            token_index, token = token_pool.acquire()
        except RuntimeError as exc:
            return {
                "payload": None,
                "links": {},
                "status": "token_pool_exhausted",
                "http_status": None,
                "error": str(exc),
            }
        try:
            response = thread_session().get(
                url,
                headers=github_headers(token),
                params=params,
                timeout=timeout,
            )
            if request_delay > 0:
                time.sleep(request_delay)
        except requests.RequestException as exc:
            if attempt >= retries:
                return {
                    "payload": None,
                    "links": {},
                    "status": "error",
                    "http_status": None,
                    "error": str(exc),
                }
            time.sleep(min(2**attempt, 60))
            continue

        links = dict(response.links)
        if response.status_code == 200:
            token_pool.update_from_response(token_index, response)
            try:
                payload = response.json()
            except ValueError as exc:
                return {
                    "payload": None,
                    "links": links,
                    "status": "error",
                    "http_status": 200,
                    "error": f"invalid JSON from {repo_name}: {exc}",
                }
            return {
                "payload": payload,
                "links": links,
                "status": "ok",
                "http_status": 200,
                "error": None,
            }

        if response.status_code == 404:
            token_pool.update_from_response(token_index, response)
            return {
                "payload": None,
                "links": links,
                "status": not_found_status,
                "http_status": 404,
                "error": None,
            }

        if response.status_code == 401:
            token_pool.mark_limited(token_index, 24 * 60 * 60)
            continue

        if response.status_code == 403:
            if is_account_suspended_response(response):
                user_result = github_get_token_user(
                    github_api_base_url(url),
                    token,
                    timeout=timeout,
                    request_delay=request_delay,
                )
                if user_result.get("suspended"):
                    token_pool.mark_suspended(
                        token_index,
                        response_text=response.text,
                        user_result=user_result,
                    )
                    continue
            sleep_for = parse_rate_limit_sleep(response)
            if sleep_for is not None:
                token_pool.mark_limited(token_index, sleep_for)
                continue
            token_pool.update_from_response(token_index, response)
            return {
                "payload": None,
                "links": links,
                "status": "forbidden",
                "http_status": 403,
                "error": response.text[:500],
            }

        if response.status_code == 409:
            token_pool.update_from_response(token_index, response)
            return {
                "payload": None,
                "links": links,
                "status": "empty",
                "http_status": 409,
                "error": response.text[:500],
            }

        if response.status_code == 410:
            token_pool.update_from_response(token_index, response)
            return {
                "payload": None,
                "links": links,
                "status": "gone",
                "http_status": 410,
                "error": response.text[:500],
            }

        if response.status_code == 422:
            token_pool.update_from_response(token_index, response)
            return {
                "payload": None,
                "links": links,
                "status": "unprocessable",
                "http_status": 422,
                "error": response.text[:500],
            }

        if response.status_code == 429:
            token_pool.mark_limited(token_index, parse_rate_limit_sleep(response) or 60)
            continue

        if response.status_code >= 500 and attempt < retries:
            time.sleep(min(2**attempt, 60))
            continue

        token_pool.update_from_response(token_index, response)
        return {
            "payload": None,
            "links": links,
            "status": "error" if response.status_code >= 500 else "http_error",
            "http_status": response.status_code,
            "error": response.text[:500],
        }


def is_git_clone_timeout(exc: BaseException) -> bool:
    if not isinstance(exc, subprocess.TimeoutExpired):
        return False
    cmd = exc.cmd
    if isinstance(cmd, (list, tuple)):
        return len(cmd) >= 2 and str(cmd[0]) == "git" and str(cmd[1]) == "clone"
    return str(cmd).startswith("git clone")


class LocalGitFallback:
    def __init__(
        self,
        *,
        repo_cache_dir: Path,
        clone_base_url: str,
        timeout: int,
        token_pool: TokenPool,
        full_clone_repos: dict[str, dict[str, Any]] | None = None,
    ) -> None:
        self.repo_cache_dir = repo_cache_dir
        self.clone_base_url = clone_base_url.rstrip("/")
        self.timeout = timeout
        self.token_pool = token_pool
        self.full_clone_repos = full_clone_repos or {}
        self.repo_cache_dir.mkdir(parents=True, exist_ok=True)
        self.locks_lock = threading.Lock()
        self.repo_locks: dict[str, threading.Lock] = {}

    def repo_lock(self, repo_name: str) -> threading.Lock:
        with self.locks_lock:
            lock = self.repo_locks.get(repo_name)
            if lock is None:
                lock = threading.Lock()
                self.repo_locks[repo_name] = lock
            return lock

    def repo_path(self, repo_name: str, *, full_clone: bool = False) -> Path:
        digest = hashlib.sha1(repo_name.encode("utf-8")).hexdigest()[:12]
        safe_name = re.sub(r"[^A-Za-z0-9_.-]+", "__", repo_name)
        suffix = "__full" if full_clone else ""
        return self.repo_cache_dir / f"{safe_name}__{digest}{suffix}"

    def uses_full_clone(self, repo_name: str) -> bool:
        return repo_name in self.full_clone_repos

    def disable_full_clone(self, repo_name: str) -> None:
        self.full_clone_repos.pop(repo_name, None)

    def clone_url(self, repo_name: str) -> str:
        return f"{self.clone_base_url}/{repo_name}.git"

    def git_env(self, token: str | None = None) -> dict[str, str]:
        env = os.environ.copy()
        env["GIT_TERMINAL_PROMPT"] = "0"
        env["GIT_LFS_SKIP_SMUDGE"] = "1"
        if token:
            basic = base64.b64encode(f"x-access-token:{token}".encode("utf-8")).decode("ascii")
            env["GIT_CONFIG_COUNT"] = "1"
            env["GIT_CONFIG_KEY_0"] = "http.https://github.com/.extraHeader"
            env["GIT_CONFIG_VALUE_0"] = f"Authorization: Basic {basic}"
        return env

    def git_error_is_limited(self, stderr: str) -> bool:
        lower = stderr.lower()
        return (
            "rate limit" in lower
            or "too many requests" in lower
            or "http 429" in lower
            or "the remote end hung up unexpectedly" in lower
            or "early eof" in lower
            or "rpc failed" in lower
            or "http/2 stream" in lower
        )

    def git_error_is_auth(self, stderr: str) -> bool:
        lower = stderr.lower()
        return (
            "authentication failed" in lower
            or "bad credentials" in lower
            or "could not read username" in lower
            or "http 401" in lower
            or "http 403" in lower
        )

    def run_git(
        self,
        args: list[str],
        *,
        cwd: Path | None = None,
        check: bool = True,
        with_token: bool = False,
        retries: int = 3,
    ) -> subprocess.CompletedProcess[str]:
        attempts = max(1, retries if with_token else 1)
        proc: subprocess.CompletedProcess[str] | None = None
        for attempt in range(1, attempts + 1):
            token_index: int | None = None
            token: str | None = None
            if with_token:
                token_index, token = self.token_pool.acquire()
            proc = subprocess.run(
                ["git", *args],
                cwd=str(cwd) if cwd is not None else None,
                text=True,
                encoding="utf-8",
                errors="replace",
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                timeout=self.timeout,
                check=False,
                env=self.git_env(token),
            )
            if proc.returncode == 0:
                return proc
            stderr = proc.stderr.strip() or proc.stdout.strip()
            if not with_token or attempt >= attempts:
                break
            if self.git_error_is_limited(stderr) and token_index is not None:
                self.token_pool.mark_limited(token_index, 60)
                continue
            if self.git_error_is_auth(stderr) and token_index is not None:
                self.token_pool.mark_limited(token_index, 24 * 60 * 60)
                continue
            break
        assert proc is not None
        if check and proc.returncode != 0:
            stderr = proc.stderr.strip() or proc.stdout.strip()
            raise RuntimeError(f"git {' '.join(args)} failed: {stderr[:500]}")
        return proc

    def git_progress_description(self, repo_name: str, line: str) -> tuple[str, int | None]:
        line = re.sub(r"\s+", " ", line).strip()
        if line.startswith("remote: "):
            line = line[len("remote: ") :].strip()
        if not line:
            return f"Git clone - {repo_name}", None
        match = re.search(
            r"(Counting objects|Compressing objects|Receiving objects|"
            r"Resolving deltas|Updating files|Filtering content):\s+(\d+)%",
            line,
        )
        if match:
            stage = match.group(1)
            percent = int(match.group(2))
            return f"Git clone - {repo_name} - {stage} {percent}%", percent
        if len(line) > 140:
            line = line[:137] + "..."
        return f"Git clone - {repo_name} - {line}", None

    def run_git_with_progress(
        self,
        args: list[str],
        *,
        cwd: Path | None = None,
        with_token: bool = False,
        retries: int = 3,
        progress: Progress,
        progress_task: TaskID,
        progress_repo_name: str,
    ) -> subprocess.CompletedProcess[str]:
        attempts = max(1, retries if with_token else 1)
        proc: subprocess.Popen[bytes] | None = None
        stderr_text = ""
        for attempt in range(1, attempts + 1):
            token_index: int | None = None
            token: str | None = None
            if with_token:
                token_index, token = self.token_pool.acquire()
            progress.update(
                progress_task,
                total=100,
                completed=0,
                description=f"Git clone - {progress_repo_name} - starting",
            )
            proc = subprocess.Popen(
                ["git", *args],
                cwd=str(cwd) if cwd is not None else None,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.PIPE,
                env=self.git_env(token),
            )
            assert proc.stderr is not None
            stderr_chunks: list[bytes] = []
            line_buffer = ""
            start = time.monotonic()
            timed_out = False
            while True:
                if time.monotonic() - start > self.timeout:
                    timed_out = True
                    proc.kill()
                ready, _, _ = select.select([proc.stderr], [], [], 0.2)
                if ready:
                    chunk = os.read(proc.stderr.fileno(), 4096)
                    if chunk:
                        stderr_chunks.append(chunk)
                        text = chunk.decode("utf-8", errors="replace")
                        parts = re.split(r"[\r\n]", line_buffer + text)
                        line_buffer = parts[-1]
                        for part in parts[:-1]:
                            description, percent = self.git_progress_description(
                                progress_repo_name,
                                part,
                            )
                            progress.update(progress_task, description=description)
                            if percent is not None:
                                progress.update(progress_task, completed=percent)
                returncode = proc.poll()
                if returncode is not None:
                    while True:
                        ready, _, _ = select.select([proc.stderr], [], [], 0)
                        if not ready:
                            break
                        chunk = os.read(proc.stderr.fileno(), 4096)
                        if not chunk:
                            break
                        stderr_chunks.append(chunk)
                    break
                if timed_out:
                    proc.wait()
                    stderr_text = b"".join(stderr_chunks).decode("utf-8", errors="replace")
                    progress.update(
                        progress_task,
                        description=(
                            f"Git clone - {progress_repo_name} - timed out after "
                            f"{self.timeout}s"
                        ),
                    )
                    raise subprocess.TimeoutExpired(
                        ["git", *args],
                        self.timeout,
                        output="",
                        stderr=stderr_text,
                    )

            stderr_text = b"".join(stderr_chunks).decode("utf-8", errors="replace")
            if timed_out:
                progress.update(
                    progress_task,
                    description=(
                        f"Git clone - {progress_repo_name} - timed out after "
                        f"{self.timeout}s"
                    ),
                )
                raise subprocess.TimeoutExpired(
                    ["git", *args],
                    self.timeout,
                    output="",
                    stderr=stderr_text,
                )
            if proc.returncode == 0:
                progress.update(
                    progress_task,
                    completed=100,
                    description=f"Git clone - {progress_repo_name} - done",
                )
                return subprocess.CompletedProcess(["git", *args], proc.returncode, "", stderr_text)

            if not with_token or attempt >= attempts:
                break
            stderr = stderr_text.strip()
            if self.git_error_is_limited(stderr) and token_index is not None:
                self.token_pool.mark_limited(token_index, 60)
                continue
            if self.git_error_is_auth(stderr) and token_index is not None:
                self.token_pool.mark_limited(token_index, 24 * 60 * 60)
                continue
            break

        assert proc is not None
        stderr = stderr_text.strip()
        raise RuntimeError(f"git {' '.join(args)} failed: {stderr[:500]}")

    def ensure_repo(self, repo_name: str) -> Path:
        repo_path = self.repo_path(repo_name)
        if (repo_path / ".git").exists():
            return repo_path
        if repo_path.exists():
            shutil.rmtree(repo_path)
        repo_path.parent.mkdir(parents=True, exist_ok=True)
        self.run_git(
            [
                "clone",
                "--filter=blob:none",
                "--no-checkout",
                "--no-tags",
                self.clone_url(repo_name),
                str(repo_path),
            ],
            with_token=True,
        )
        return repo_path

    def full_repo_ready(self, repo_path: Path, default_branch: str) -> bool:
        if not (repo_path / ".git").exists():
            return False
        proc = self.run_git(
            ["rev-parse", "--is-inside-work-tree"],
            cwd=repo_path,
            check=False,
        )
        if proc.returncode != 0:
            return False
        target = "HEAD"
        if default_branch:
            target = f"refs/remotes/origin/{default_branch}"
        proc = self.run_git(
            ["rev-parse", "--verify", "--quiet", f"{target}^{{commit}}"],
            cwd=repo_path,
            check=False,
        )
        return proc.returncode == 0

    def ensure_full_repo(
        self,
        repo_name: str,
        default_branch: str,
        *,
        progress: Progress | None = None,
        progress_task: TaskID | None = None,
    ) -> Path:
        repo_path = self.repo_path(repo_name, full_clone=True)
        if (repo_path / ".git").exists():
            if self.full_repo_ready(repo_path, default_branch):
                return repo_path
            shutil.rmtree(repo_path, ignore_errors=True)
        if repo_path.exists():
            shutil.rmtree(repo_path)
        repo_path.parent.mkdir(parents=True, exist_ok=True)
        args = ["clone", "--progress", "--no-checkout", "--no-tags"]
        if default_branch:
            args.extend(["--single-branch", "--branch", default_branch])
        args.extend([self.clone_url(repo_name), str(repo_path)])
        try:
            if progress is not None and progress_task is not None:
                self.run_git_with_progress(
                    args,
                    with_token=True,
                    progress=progress,
                    progress_task=progress_task,
                    progress_repo_name=repo_name,
                )
            else:
                self.run_git(args, with_token=True)
        except Exception:
            if repo_path.exists():
                shutil.rmtree(repo_path, ignore_errors=True)
            raise
        return repo_path

    def preclone_full_repos(
        self,
        repos: dict[str, dict[str, Any]],
        *,
        progress: Progress,
        phase_task: TaskID,
    ) -> None:
        if not repos:
            return
        progress.update(
            phase_task,
            description=f"Current step - full cloning {len(repos):,} large-skill repos",
        )
        clone_task = progress.add_task("Full clone large-skill repos", total=len(repos))
        clone_progress_task = progress.add_task("Git clone - waiting", total=100)
        failed: list[tuple[str, str]] = []
        try:
            for index, (repo_name, plan) in enumerate(sorted(repos.items()), start=1):
                size_kb = plan.get("size_kb")
                size_text = (
                    format_bytes(int(size_kb) * 1024)
                    if isinstance(size_kb, int)
                    else "unknown size"
                )
                progress.update(
                    clone_task,
                    description=(
                        "Full clone large-skill repos - "
                        f"{index:,}/{len(repos):,} {repo_name} ({size_text})"
                    ),
                )
                try:
                    repo_path = self.repo_path(repo_name, full_clone=True)
                    default_branch = str(plan.get("default_branch") or "")
                    if self.full_repo_ready(repo_path, default_branch):
                        progress.update(
                            clone_progress_task,
                            total=100,
                            completed=100,
                            description=f"Git clone - {repo_name} - cached",
                        )
                        progress.advance(clone_task)
                        continue
                    if repo_path.exists():
                        progress.update(
                            clone_progress_task,
                            total=100,
                            completed=0,
                            description=(
                                f"Git clone - {repo_name} - repairing incomplete cache"
                            ),
                        )
                    self.ensure_full_repo(
                        repo_name,
                        default_branch,
                        progress=progress,
                        progress_task=clone_progress_task,
                    )
                except Exception as exc:
                    if is_git_clone_timeout(exc):
                        raise
                    self.disable_full_clone(repo_name)
                    failed.append((repo_name, f"{type(exc).__name__}: {exc}"[:300]))
                progress.advance(clone_task)
        finally:
            progress.remove_task(clone_progress_task)
            progress.remove_task(clone_task)
        for repo_name, error in failed[:20]:
            progress.console.log(f"{repo_name}: full clone failed; using API/fallback path ({error})")
        if len(failed) > 20:
            progress.console.log(
                f"{len(failed) - 20:,} additional full clone failures omitted from log"
            )

    def commit_exists(self, repo_path: Path, commit_sha: str) -> bool:
        proc = self.run_git(
            ["cat-file", "-e", f"{commit_sha}^{{commit}}"],
            cwd=repo_path,
            check=False,
        )
        return proc.returncode == 0

    def ensure_commit(self, repo_path: Path, commit_sha: str, default_branch: str) -> None:
        if self.commit_exists(repo_path, commit_sha):
            return
        self.run_git(
            ["fetch", "--filter=blob:none", "--no-tags", "origin", commit_sha],
            cwd=repo_path,
            check=False,
            with_token=True,
        )
        if self.commit_exists(repo_path, commit_sha):
            return
        if default_branch:
            self.run_git(
                [
                    "fetch",
                    "--filter=blob:none",
                    "--no-tags",
                    "origin",
                    f"+refs/heads/{default_branch}:refs/remotes/origin/{default_branch}",
                ],
                cwd=repo_path,
                check=False,
                with_token=True,
            )
        if not self.commit_exists(repo_path, commit_sha):
            raise RuntimeError(f"commit not available in local clone: {commit_sha}")

    def commit_parents(self, repo_path: Path, commit_sha: str) -> list[str]:
        proc = self.run_git(["rev-list", "--parents", "-n", "1", commit_sha], cwd=repo_path)
        parts = proc.stdout.strip().split()
        return parts[1:]

    def diff_args_for_path(
        self,
        repo_path: Path,
        commit_sha: str,
        path: str,
        *,
        mode: str,
    ) -> list[str]:
        parents = self.commit_parents(repo_path, commit_sha)
        if parents:
            return [mode, "--find-renames", parents[0], commit_sha, "--", path]
        return ["show", "--format=", f"--{mode}", "--find-renames", "--root", commit_sha, "--", path]

    def git_diff_for_path(
        self,
        repo_path: Path,
        commit_sha: str,
        path: str,
        *,
        with_token: bool = True,
    ) -> str:
        parents = self.commit_parents(repo_path, commit_sha)
        parent_candidates = parents or [None]
        last_stdout = ""
        for parent in parent_candidates:
            if parent is None:
                args = [
                    "show",
                    "--format=",
                    "--patch",
                    "--find-renames",
                    "--binary",
                    "--root",
                    commit_sha,
                    "--",
                    path,
                ]
            else:
                args = [
                    "diff",
                    "--patch",
                    "--find-renames",
                    "--binary",
                    parent,
                    commit_sha,
                    "--",
                    path,
                ]
            proc = self.run_git(args, cwd=repo_path, with_token=with_token)
            last_stdout = proc.stdout
            if proc.stdout.strip():
                return proc.stdout
        return last_stdout

    def git_name_status(
        self,
        repo_path: Path,
        commit_sha: str,
        path: str,
        *,
        with_token: bool = True,
    ) -> dict[str, Any]:
        parents = self.commit_parents(repo_path, commit_sha)
        parent_candidates = parents or [None]
        for parent in parent_candidates:
            if parent is None:
                args = [
                    "show",
                    "--format=",
                    "--name-status",
                    "--find-renames",
                    "--root",
                    commit_sha,
                    "--",
                    path,
                ]
            else:
                args = [
                    "diff",
                    "--name-status",
                    "--find-renames",
                    parent,
                    commit_sha,
                    "--",
                    path,
                ]
            proc = self.run_git(args, cwd=repo_path, with_token=with_token)
            for line in proc.stdout.splitlines():
                metadata = self.name_status_metadata(line)
                if metadata:
                    return metadata
        return {}

    def name_status_metadata(self, line: str) -> dict[str, Any]:
        parts = line.split("\t")
        if len(parts) < 2:
            return {}

        status_code = parts[0]
        status_type = status_code[:1]
        status_map = {
            "A": "added",
            "M": "modified",
            "D": "removed",
            "R": "renamed",
            "C": "copied",
            "T": "changed",
        }
        file_status = status_map.get(status_type, status_code)
        if status_type in {"R", "C"} and len(parts) >= 3:
            return {
                "file_status": file_status,
                "previous_filename": parts[1],
                "matched_filename": parts[2],
                "path_at_commit": parts[2],
            }

        return {
            "file_status": file_status,
            "matched_filename": parts[1],
            "path_at_commit": parts[1],
        }

    def git_numstat(
        self,
        repo_path: Path,
        commit_sha: str,
        path: str,
        *,
        with_token: bool = True,
    ) -> dict[str, Any]:
        parents = self.commit_parents(repo_path, commit_sha)
        parent_candidates = parents or [None]
        for parent in parent_candidates:
            if parent is None:
                args = ["show", "--format=", "--numstat", "--root", commit_sha, "--", path]
            else:
                args = ["diff", "--numstat", parent, commit_sha, "--", path]
            proc = self.run_git(args, cwd=repo_path, with_token=with_token)
            for line in proc.stdout.splitlines():
                parts = line.split("\t")
                if len(parts) < 3:
                    continue
                try:
                    additions = int(parts[0])
                    deletions = int(parts[1])
                    changes: int | None = additions + deletions
                except ValueError:
                    additions = None
                    deletions = None
                    changes = None
                return {
                    "additions": additions,
                    "deletions": deletions,
                    "changes": changes,
                }
        return {}

    def history_rev(self, repo_path: Path, default_branch: str) -> str:
        if default_branch:
            remote_ref = f"refs/remotes/origin/{default_branch}"
            proc = self.run_git(
                ["rev-parse", "--verify", "--quiet", remote_ref],
                cwd=repo_path,
                check=False,
            )
            if proc.returncode == 0:
                return remote_ref
        return "HEAD"

    def git_commits_for_path(
        self,
        repo_path: Path,
        default_branch: str,
        path: str,
    ) -> list[dict[str, str]]:
        rev = self.history_rev(repo_path, default_branch)
        proc = self.run_git(
            [
                "-c",
                "core.quotepath=false",
                "log",
                "--follow",
                "--name-status",
                "--find-renames",
                "--format=%H%x00%cI%x00%s",
                rev,
                "--",
                path,
            ],
            cwd=repo_path,
        )
        commits: list[dict[str, str]] = []
        current: dict[str, str] | None = None
        for line in proc.stdout.splitlines():
            parts = line.split("\x00", 2)
            if len(parts) == 3 and re.fullmatch(r"[0-9a-fA-F]{40}", parts[0]):
                if current is not None:
                    commits.append(current)
                commit_sha, committed_at, message = parts
                current = {
                    "sha": commit_sha,
                    "committed_at": committed_at,
                    "message": message,
                    "path_at_commit": path,
                    "matched_filename": path,
                }
                continue

            if current is None:
                continue
            metadata = self.name_status_metadata(line)
            if metadata:
                current.update(
                    {
                        key: str(value)
                        for key, value in metadata.items()
                        if value is not None
                    }
                )

        if current is not None:
            commits.append(current)
        return commits

    def patch_candidate_paths(
        self,
        requested_path: str,
        patch_row: dict[str, Any],
    ) -> list[str]:
        candidates: list[str] = []
        for key in ("path_at_commit", "matched_filename", "previous_filename"):
            value = patch_row.get(key)
            if isinstance(value, str) and value:
                candidates.append(value)
        candidates.append(requested_path)

        unique_candidates: list[str] = []
        seen: set[str] = set()
        for candidate in candidates:
            if candidate in seen:
                continue
            seen.add(candidate)
            unique_candidates.append(candidate)
        return unique_candidates

    def git_diff_for_candidate_paths(
        self,
        repo_path: Path,
        commit_sha: str,
        paths: list[str],
        *,
        with_token: bool,
    ) -> tuple[str, str]:
        selected_path = paths[0] if paths else ""
        last_patch = ""
        for candidate in paths:
            selected_path = candidate
            last_patch = self.git_diff_for_path(
                repo_path,
                commit_sha,
                candidate,
                with_token=with_token,
            )
            if last_patch.strip():
                return candidate, last_patch
        return selected_path, last_patch

    def enrich_patch_row(
        self,
        skill_file: dict[str, Any],
        patch_row: dict[str, Any],
        *,
        reporter: WorkerReporter | None = None,
    ) -> dict[str, Any]:
        repo_name, default_branch, path = skill_file_key(skill_file)
        commit_sha = str(patch_row.get("commit_sha") or "")
        row = dict(patch_row)
        row["patch_source"] = "local_git"
        row["patch_format"] = "git_diff"
        if not commit_sha:
            row["patch_present"] = False
            row["patch_missing_reason"] = "local_git_missing_commit_sha"
            return row

        lock = self.repo_lock(repo_name)
        candidate_paths = self.patch_candidate_paths(path, row)
        selected_path = candidate_paths[0]
        try:
            if self.uses_full_clone(repo_name):
                repo_path = self.repo_path(repo_name, full_clone=True)
                if reporter is not None:
                    reporter.set(
                        f"{repo_name} {selected_path} - local full clone diff {commit_sha[:12]}"
                    )
                selected_path, patch = self.git_diff_for_candidate_paths(
                    repo_path,
                    commit_sha,
                    candidate_paths,
                    with_token=False,
                )
                if reporter is not None:
                    reporter.set(
                        f"{repo_name} {selected_path} - local full clone metadata {commit_sha[:12]}"
                    )
                metadata = self.git_name_status(
                    repo_path,
                    commit_sha,
                    selected_path,
                    with_token=False,
                )
                metadata.update(
                    self.git_numstat(
                        repo_path,
                        commit_sha,
                        selected_path,
                        with_token=False,
                    )
                )
            else:
                if reporter is not None:
                    reporter.set(f"{repo_name} {path} - waiting local git repo lock")
                with lock:
                    if reporter is not None:
                        reporter.set(f"{repo_name} {path} - local git ensure repo")
                    repo_path = self.ensure_repo(repo_name)
                    if reporter is not None:
                        reporter.set(f"{repo_name} {path} - local git fetch commit {commit_sha[:12]}")
                    self.ensure_commit(repo_path, commit_sha, default_branch)
                    if reporter is not None:
                        reporter.set(f"{repo_name} {selected_path} - local git diff {commit_sha[:12]}")
                    selected_path, patch = self.git_diff_for_candidate_paths(
                        repo_path,
                        commit_sha,
                        candidate_paths,
                        with_token=True,
                    )
                    if reporter is not None:
                        reporter.set(f"{repo_name} {selected_path} - local git metadata {commit_sha[:12]}")
                    metadata = self.git_name_status(repo_path, commit_sha, selected_path)
                    metadata.update(self.git_numstat(repo_path, commit_sha, selected_path))
        except Exception as exc:
            if is_git_clone_timeout(exc):
                raise
            row["patch_present"] = False
            row["patch_missing_reason"] = "local_git_error"
            row["local_git_error"] = f"{type(exc).__name__}: {exc}"[:1000]
            return row

        row["path_at_commit"] = selected_path
        if not patch.strip():
            row["patch_present"] = False
            row["patch_missing_reason"] = "local_git_no_path_diff"
            return row

        row.update({key: value for key, value in metadata.items() if value is not None})
        row["matched_filename"] = row.get("matched_filename") or selected_path
        row["patch"] = patch
        row["patch_present"] = True
        row["patch_missing_reason"] = None
        row["patch_source"] = "local_git"
        row["patch_format"] = "git_diff"
        row["fetched_at"] = iso_now()
        return row


def make_summary(
    skill_file: dict[str, Any],
    *,
    status: str,
    commit_count: int = 0,
    patch_count: int = 0,
    missing_patch_count: int = 0,
    first_commit_at: str | None = None,
    last_commit_at: str | None = None,
    commit_list_pages: int = 0,
    commit_detail_requests: int = 0,
    commit_file_pages: int = 0,
    http_status: int | None = None,
    error: str | None = None,
) -> dict[str, Any]:
    repo_name, default_branch, path = skill_file_key(skill_file)
    return {
        "repo_id": skill_file.get("repo_id"),
        "repo_name": repo_name,
        "github_full_name": skill_file.get("github_full_name") or repo_name,
        "default_branch": default_branch,
        "path": path,
        "skill_file_html_url": skill_file.get("html_url"),
        "skill_blob_sha": skill_file.get("sha"),
        "status": status,
        "commit_count": commit_count,
        "patch_count": patch_count,
        "missing_patch_count": missing_patch_count,
        "first_commit_at": first_commit_at,
        "last_commit_at": last_commit_at,
        "commit_list_pages": commit_list_pages,
        "commit_detail_requests": commit_detail_requests,
        "commit_file_pages": commit_file_pages,
        "http_status": http_status,
        "error": error,
        "checked_at": iso_now(),
    }


def commit_timestamp(commit_payload: dict[str, Any]) -> str | None:
    commit = commit_payload.get("commit")
    if not isinstance(commit, dict):
        return None
    committer = commit.get("committer")
    if isinstance(committer, dict) and isinstance(committer.get("date"), str):
        return str(committer["date"])
    author = commit.get("author")
    if isinstance(author, dict) and isinstance(author.get("date"), str):
        return str(author["date"])
    return None


def base_commit_fields(commit_payload: dict[str, Any]) -> dict[str, Any]:
    commit = commit_payload.get("commit")
    if not isinstance(commit, dict):
        commit = {}
    parents_payload = commit_payload.get("parents")
    parents: list[str] = []
    if isinstance(parents_payload, list):
        for parent in parents_payload:
            if isinstance(parent, dict) and parent.get("sha"):
                parents.append(str(parent["sha"]))
    return {
        "commit_sha": commit_payload.get("sha"),
        "commit_html_url": commit_payload.get("html_url"),
        "commit_api_url": commit_payload.get("url"),
        "parents": parents,
        "message": commit.get("message"),
    }


def patch_missing_reason(file_payload: dict[str, Any] | None, fallback: str) -> str | None:
    if file_payload is None:
        return fallback
    if isinstance(file_payload.get("patch"), str):
        return None
    if file_payload.get("status") == "removed":
        return "github_omitted_patch_for_removed_file"
    return "github_omitted_patch"


def make_patch_row(
    skill_file: dict[str, Any],
    commit_payload: dict[str, Any],
    *,
    file_payload: dict[str, Any] | None,
    commit_list_page: int,
    commit_file_page: int,
    missing_reason: str,
) -> dict[str, Any]:
    repo_name, default_branch, path = skill_file_key(skill_file)
    patch = file_payload.get("patch") if isinstance(file_payload, dict) else None
    patch_present = isinstance(patch, str)
    base = base_commit_fields(commit_payload)
    return {
        "repo_id": skill_file.get("repo_id"),
        "repo_name": repo_name,
        "github_full_name": skill_file.get("github_full_name") or repo_name,
        "default_branch": default_branch,
        "path": path,
        "matched_filename": file_payload.get("filename") if isinstance(file_payload, dict) else None,
        "previous_filename": (
            file_payload.get("previous_filename") if isinstance(file_payload, dict) else None
        ),
        "skill_file_html_url": skill_file.get("html_url"),
        "skill_blob_sha": skill_file.get("sha"),
        "commit_sha": base.get("commit_sha"),
        "commit_html_url": base.get("commit_html_url"),
        "commit_api_url": base.get("commit_api_url"),
        "parents": base.get("parents") or [],
        "message": base.get("message"),
        "file_status": file_payload.get("status") if isinstance(file_payload, dict) else None,
        "additions": file_payload.get("additions") if isinstance(file_payload, dict) else None,
        "deletions": file_payload.get("deletions") if isinstance(file_payload, dict) else None,
        "changes": file_payload.get("changes") if isinstance(file_payload, dict) else None,
        "patch": patch if patch_present else None,
        "patch_present": patch_present,
        "patch_missing_reason": patch_missing_reason(file_payload, missing_reason),
        "patch_source": "github_api" if patch_present else None,
        "patch_format": "github_file_patch" if patch_present else None,
        "file_raw_url": file_payload.get("raw_url") if isinstance(file_payload, dict) else None,
        "file_blob_url": file_payload.get("blob_url") if isinstance(file_payload, dict) else None,
        "commit_list_page": commit_list_page,
        "commit_file_page": commit_file_page,
        "fetched_at": iso_now(),
    }


def matching_commit_files(files_payload: Any, path: str) -> list[dict[str, Any]]:
    if not isinstance(files_payload, list):
        return []
    matches: list[dict[str, Any]] = []
    for file_payload in files_payload:
        if not isinstance(file_payload, dict):
            continue
        filename = file_payload.get("filename")
        previous_filename = file_payload.get("previous_filename")
        if filename == path or previous_filename == path:
            matches.append(file_payload)
    return matches


def best_matching_commit_file(files_payload: Any, path: str) -> dict[str, Any] | None:
    matches = matching_commit_files(files_payload, path)
    if not matches:
        return None
    matches.sort(
        key=lambda file_payload: (
            0 if file_payload.get("filename") == path else 1,
            0 if isinstance(file_payload.get("patch"), str) else 1,
            str(file_payload.get("filename") or ""),
        )
    )
    return matches[0]


def apply_local_git_fallback(
    local_git: LocalGitFallback | None,
    skill_file: dict[str, Any],
    patch_rows: list[dict[str, Any]],
    reporter: WorkerReporter | None,
) -> list[dict[str, Any]]:
    if local_git is None:
        return patch_rows
    return [
        local_git.enrich_patch_row(skill_file, patch_row, reporter=reporter)
        if not patch_row.get("patch_present")
        else patch_row
        for patch_row in patch_rows
    ]


def make_local_commit_payload(
    repo_name: str,
    *,
    api_url: str,
    commit_info: dict[str, str],
    parents: list[str],
) -> dict[str, Any]:
    commit_sha = commit_info["sha"]
    return {
        "sha": commit_sha,
        "html_url": f"https://github.com/{repo_name}/commit/{commit_sha}",
        "url": f"{github_repo_url(api_url, repo_name)}/commits/{commit_sha}",
        "parents": [{"sha": parent} for parent in parents],
        "commit": {
            "message": commit_info.get("message") or "",
            "committer": {"date": commit_info.get("committed_at") or None},
        },
    }


def build_local_git_history_result(
    skill_file: dict[str, Any],
    *,
    local_git: LocalGitFallback,
    api_url: str,
    repo_path: Path,
    commits: list[dict[str, str]],
    history_source: str,
    reporter: WorkerReporter | None,
    full_clone_repo: bool = False,
) -> dict[str, Any]:
    repo_name, _, path = skill_file_key(skill_file)
    if not commits:
        summary = make_summary(skill_file, status="no_commits")
        summary["history_source"] = history_source
        if full_clone_repo:
            summary["full_clone_repo"] = True
        return {"summary": summary, "patches": []}

    patches: list[dict[str, Any]] = []
    commit_dates: list[str] = []
    for index, commit_info in enumerate(commits, start=1):
        commit_sha = commit_info["sha"]
        committed_at = commit_info.get("committed_at")
        if committed_at:
            commit_dates.append(committed_at)
        if reporter is not None:
            reporter.set(
                f"{repo_name} {path} - local git patch "
                f"{index:,}/{len(commits):,} {commit_sha[:12]}"
            )
        parents = local_git.commit_parents(repo_path, commit_sha)
        payload = make_local_commit_payload(
            repo_name,
            api_url=api_url,
            commit_info=commit_info,
            parents=parents,
        )
        patch_row = make_patch_row(
            skill_file,
            payload,
            file_payload=None,
            commit_list_page=0,
            commit_file_page=0,
            missing_reason=history_source,
        )
        for key in ("file_status", "matched_filename", "previous_filename", "path_at_commit"):
            value = commit_info.get(key)
            if value:
                patch_row[key] = value
        patch_row = local_git.enrich_patch_row(skill_file, patch_row, reporter=reporter)
        patch_row["history_source"] = history_source
        patches.append(patch_row)

    patch_count = sum(1 for patch_row in patches if patch_row.get("patch_present"))
    missing_patch_count = len(patches) - patch_count
    summary = make_summary(
        skill_file,
        status="ok",
        commit_count=len(commits),
        patch_count=patch_count,
        missing_patch_count=missing_patch_count,
        first_commit_at=min(commit_dates) if commit_dates else None,
        last_commit_at=max(commit_dates) if commit_dates else None,
        commit_list_pages=0,
        commit_detail_requests=0,
        commit_file_pages=0,
    )
    summary["history_source"] = history_source
    if full_clone_repo:
        summary["full_clone_repo"] = True
    return {"summary": summary, "patches": patches}


def fetch_skill_file_history_from_local_git(
    skill_file: dict[str, Any],
    *,
    local_git: LocalGitFallback,
    api_url: str,
    reporter: WorkerReporter | None,
) -> dict[str, Any]:
    repo_name, default_branch, path = skill_file_key(skill_file)
    lock = local_git.repo_lock(repo_name)
    if reporter is not None:
        reporter.set(f"{repo_name} {path} - waiting local git repo lock")
    with lock:
        if reporter is not None:
            reporter.set(f"{repo_name} {path} - local git ensure repo")
        repo_path = local_git.ensure_repo(repo_name)
        if reporter is not None:
            reporter.set(f"{repo_name} {path} - local git list commits")
        commits = local_git.git_commits_for_path(repo_path, default_branch, path)

    return build_local_git_history_result(
        skill_file,
        local_git=local_git,
        api_url=api_url,
        repo_path=repo_path,
        commits=commits,
        history_source="local_git_path_history",
        reporter=reporter,
    )


def fetch_skill_file_history_from_full_clone(
    skill_file: dict[str, Any],
    *,
    local_git: LocalGitFallback,
    api_url: str,
    reporter: WorkerReporter | None,
) -> dict[str, Any]:
    repo_name, default_branch, path = skill_file_key(skill_file)
    repo_path = local_git.repo_path(repo_name, full_clone=True)
    if not local_git.full_repo_ready(repo_path, default_branch):
        lock = local_git.repo_lock(repo_name)
        if reporter is not None:
            reporter.set(f"{repo_name} {path} - waiting full clone repo lock")
        with lock:
            if reporter is not None:
                reporter.set(f"{repo_name} {path} - local full clone repair")
            repo_path = local_git.ensure_full_repo(repo_name, default_branch)

    if reporter is not None:
        reporter.set(f"{repo_name} {path} - local full clone list commits")
    commits = local_git.git_commits_for_path(repo_path, default_branch, path)
    return build_local_git_history_result(
        skill_file,
        local_git=local_git,
        api_url=api_url,
        repo_path=repo_path,
        commits=commits,
        history_source="local_git_full_clone",
        reporter=reporter,
        full_clone_repo=True,
    )


def link_page_number(links: dict[str, Any], rel: str) -> int | None:
    link = links.get(rel)
    if not isinstance(link, dict):
        return None
    url = str(link.get("url") or "")
    match = re.search(r"[?&]page=(\d+)", url)
    if not match:
        return None
    try:
        return int(match.group(1))
    except ValueError:
        return None


def commit_files_hit_github_cap(links: dict[str, Any]) -> bool:
    last_page = link_page_number(links, "last")
    return last_page is not None and last_page >= 30


def fetch_commit_patch_rows(
    skill_file: dict[str, Any],
    *,
    commit_item: dict[str, Any],
    commit_list_page: int,
    token_pool: TokenPool,
    api_url: str,
    timeout: int,
    retries: int,
    request_delay: float,
    local_git: LocalGitFallback | None,
    reporter: WorkerReporter | None,
) -> tuple[list[dict[str, Any]], int, int]:
    repo_name, _, path = skill_file_key(skill_file)
    commit_sha = str(commit_item.get("sha") or "")
    commit_url = f"{github_repo_url(api_url, repo_name)}/commits/{commit_sha}"
    page = 1
    requests_made = 0
    last_payload: dict[str, Any] | None = None
    last_page = 0

    while True:
        if reporter is not None:
            reporter.set(f"{repo_name} {path} - commit {commit_sha[:12]} detail page {page}")
        result = github_get_json(
            commit_url,
            repo_name=repo_name,
            token_pool=token_pool,
            timeout=timeout,
            retries=retries,
            request_delay=request_delay,
            not_found_status="commit_not_found",
            params={"per_page": PER_PAGE, "page": page},
        )
        requests_made += 1
        last_page = page
        if result["status"] != "ok":
            fallback_payload = dict(commit_item)
            rows = [
                make_patch_row(
                    skill_file,
                    fallback_payload,
                    file_payload=None,
                    commit_list_page=commit_list_page,
                    commit_file_page=page,
                    missing_reason=f"commit_detail_{result['status']}",
                )
            ]
            return (
                apply_local_git_fallback(local_git, skill_file, rows, reporter),
                requests_made,
                last_page,
            )

        payload = result["payload"]
        if not isinstance(payload, dict):
            fallback_payload = dict(commit_item)
            rows = [
                make_patch_row(
                    skill_file,
                    fallback_payload,
                    file_payload=None,
                    commit_list_page=commit_list_page,
                    commit_file_page=page,
                    missing_reason="invalid_commit_detail_json",
                )
            ]
            return (
                apply_local_git_fallback(local_git, skill_file, rows, reporter),
                requests_made,
                last_page,
            )

        last_payload = payload
        match = best_matching_commit_file(payload.get("files"), path)
        if match:
            rows = [
                make_patch_row(
                    skill_file,
                    payload,
                    file_payload=match,
                    commit_list_page=commit_list_page,
                    commit_file_page=page,
                    missing_reason="github_omitted_patch",
                )
            ]
            return (
                apply_local_git_fallback(local_git, skill_file, rows, reporter),
                requests_made,
                last_page,
            )

        if page == 1 and local_git is not None and commit_files_hit_github_cap(result["links"]):
            rows = [
                make_patch_row(
                    skill_file,
                    payload,
                    file_payload=None,
                    commit_list_page=commit_list_page,
                    commit_file_page=page,
                    missing_reason="github_commit_files_cap",
                )
            ]
            return (
                apply_local_git_fallback(local_git, skill_file, rows, reporter),
                requests_made,
                last_page,
            )

        if local_git is not None and page >= MAX_COMMIT_FILE_PAGES_BEFORE_FALLBACK:
            rows = [
                make_patch_row(
                    skill_file,
                    payload,
                    file_payload=None,
                    commit_list_page=commit_list_page,
                    commit_file_page=page,
                    missing_reason="commit_file_page_limit_before_fallback",
                )
            ]
            return (
                apply_local_git_fallback(local_git, skill_file, rows, reporter),
                requests_made,
                last_page,
            )

        if "next" not in result["links"]:
            break
        page += 1

    fallback_payload = last_payload if last_payload is not None else dict(commit_item)
    rows = [
        make_patch_row(
            skill_file,
            fallback_payload,
            file_payload=None,
            commit_list_page=commit_list_page,
            commit_file_page=last_page,
            missing_reason="file_not_found_in_commit_detail",
        )
    ]
    return (
        apply_local_git_fallback(local_git, skill_file, rows, reporter),
        requests_made,
        last_page,
    )


def fetch_skill_file_history(
    skill_file: dict[str, Any],
    *,
    token_pool: TokenPool,
    api_url: str,
    timeout: int,
    retries: int,
    request_delay: float,
    local_git: LocalGitFallback | None,
    worker_status: WorkerStatus | None,
) -> dict[str, Any]:
    reporter = worker_status.reporter() if worker_status is not None else None
    try:
        return fetch_skill_file_history_inner(
            skill_file,
            token_pool=token_pool,
            api_url=api_url,
            timeout=timeout,
            retries=retries,
            request_delay=request_delay,
            local_git=local_git,
            reporter=reporter,
        )
    finally:
        if reporter is not None:
            reporter.clear()


def fetch_skill_file_history_inner(
    skill_file: dict[str, Any],
    *,
    token_pool: TokenPool,
    api_url: str,
    timeout: int,
    retries: int,
    request_delay: float,
    local_git: LocalGitFallback | None,
    reporter: WorkerReporter | None,
) -> dict[str, Any]:
    repo_name, default_branch, path = skill_file_key(skill_file)
    if reporter is not None:
        reporter.set(f"{repo_name} {path} - starting")
    if not REPO_NAME_RE.match(repo_name):
        summary = make_summary(
            skill_file,
            status="invalid_input",
            error="repo_name must be owner/repo",
        )
        return {"summary": summary, "patches": []}
    if not path:
        summary = make_summary(skill_file, status="invalid_input", error="path is required")
        return {"summary": summary, "patches": []}

    if local_git is not None and local_git.uses_full_clone(repo_name):
        try:
            return fetch_skill_file_history_from_full_clone(
                skill_file,
                local_git=local_git,
                api_url=api_url,
                reporter=reporter,
            )
        except Exception as exc:
            if is_git_clone_timeout(exc):
                raise
            local_git.disable_full_clone(repo_name)
            if reporter is not None:
                reporter.set(
                    f"{repo_name} {path} - full clone failed ({type(exc).__name__}), "
                    "falling back to GitHub API"
                )

    commits_url = f"{github_repo_url(api_url, repo_name)}/commits"
    page = 1
    commit_count = 0
    patch_count = 0
    missing_patch_count = 0
    commit_detail_requests = 0
    commit_file_pages = 0
    commit_dates: list[str] = []
    seen_commits: set[str] = set()
    patches: list[dict[str, Any]] = []

    while True:
        params: dict[str, Any] = {
            "path": path,
            "per_page": PER_PAGE,
            "page": page,
        }
        if default_branch:
            params["sha"] = default_branch

        if reporter is not None:
            reporter.set(f"{repo_name} {path} - list commits page {page}")
        result = github_get_json(
            commits_url,
            repo_name=repo_name,
            token_pool=token_pool,
            timeout=timeout,
            retries=retries,
            request_delay=request_delay,
            not_found_status="not_found",
            params=params,
        )
        if result["status"] != "ok":
            summary = make_summary(
                skill_file,
                status=str(result["status"]),
                commit_count=commit_count,
                patch_count=patch_count,
                missing_patch_count=missing_patch_count,
                first_commit_at=min(commit_dates) if commit_dates else None,
                last_commit_at=max(commit_dates) if commit_dates else None,
                commit_list_pages=page - 1,
                commit_detail_requests=commit_detail_requests,
                commit_file_pages=commit_file_pages,
                http_status=result.get("http_status"),
                error=result.get("error"),
            )
            return {"summary": summary, "patches": patches}

        payload = result["payload"]
        if not isinstance(payload, list):
            summary = make_summary(
                skill_file,
                status="error",
                commit_count=commit_count,
                patch_count=patch_count,
                missing_patch_count=missing_patch_count,
                first_commit_at=min(commit_dates) if commit_dates else None,
                last_commit_at=max(commit_dates) if commit_dates else None,
                commit_list_pages=page,
                commit_detail_requests=commit_detail_requests,
                commit_file_pages=commit_file_pages,
                error="GitHub list commits returned non-list JSON",
            )
            return {"summary": summary, "patches": patches}

        if not payload and page == 1:
            if local_git is not None:
                try:
                    return fetch_skill_file_history_from_local_git(
                        skill_file,
                        local_git=local_git,
                        api_url=api_url,
                        reporter=reporter,
                    )
                except Exception as exc:
                    if is_git_clone_timeout(exc):
                        raise
                    summary = make_summary(
                        skill_file,
                        status="error",
                        error=(
                            "local git path history failed after GitHub returned "
                            f"no commits: {type(exc).__name__}: {exc}"
                        )[:1000],
                    )
                    summary["history_source"] = "local_git_path_history"
                    return {"summary": summary, "patches": []}
            summary = make_summary(skill_file, status="no_commits")
            summary["history_source"] = "github_commits_api"
            return {"summary": summary, "patches": []}

        for commit_item in payload:
            if not isinstance(commit_item, dict):
                continue
            commit_sha = str(commit_item.get("sha") or "")
            if not commit_sha or commit_sha in seen_commits:
                continue
            seen_commits.add(commit_sha)
            commit_count += 1
            timestamp = commit_timestamp(commit_item)
            if timestamp:
                commit_dates.append(timestamp)
            patch_rows, detail_requests, detail_file_pages = fetch_commit_patch_rows(
                skill_file,
                commit_item=commit_item,
                commit_list_page=page,
                token_pool=token_pool,
                api_url=api_url,
                timeout=timeout,
                retries=retries,
                request_delay=request_delay,
                local_git=local_git,
                reporter=reporter,
            )
            commit_detail_requests += detail_requests
            commit_file_pages += detail_file_pages
            patches.extend(patch_rows)
            for patch_row in patch_rows:
                if patch_row.get("patch_present"):
                    patch_count += 1
                else:
                    missing_patch_count += 1

        if "next" not in result["links"]:
            break
        page += 1

    summary = make_summary(
        skill_file,
        status="ok",
        commit_count=commit_count,
        patch_count=patch_count,
        missing_patch_count=missing_patch_count,
        first_commit_at=min(commit_dates) if commit_dates else None,
        last_commit_at=max(commit_dates) if commit_dates else None,
        commit_list_pages=page,
        commit_detail_requests=commit_detail_requests,
        commit_file_pages=commit_file_pages,
    )
    return {"summary": summary, "patches": patches}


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
        CREATE TABLE IF NOT EXISTS skill_file_scan (
            repo_name TEXT NOT NULL,
            default_branch TEXT NOT NULL,
            path TEXT NOT NULL,
            repo_id INTEGER,
            github_full_name TEXT,
            status TEXT NOT NULL,
            commit_count INTEGER NOT NULL,
            patch_count INTEGER NOT NULL,
            missing_patch_count INTEGER NOT NULL,
            commit_list_pages INTEGER NOT NULL,
            commit_detail_requests INTEGER NOT NULL,
            commit_file_pages INTEGER NOT NULL,
            summary_json TEXT NOT NULL,
            skill_file_json TEXT NOT NULL,
            checked_at TEXT NOT NULL,
            PRIMARY KEY (repo_name, default_branch, path)
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS skill_file_commit_patches (
            repo_name TEXT NOT NULL,
            default_branch TEXT NOT NULL,
            path TEXT NOT NULL,
            commit_sha TEXT NOT NULL,
            matched_filename_key TEXT NOT NULL,
            patch_present INTEGER NOT NULL,
            patch_json TEXT NOT NULL,
            fetched_at TEXT NOT NULL,
            PRIMARY KEY (
                repo_name,
                default_branch,
                path,
                commit_sha,
                matched_filename_key
            )
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS repo_metadata_cache (
            repo_name TEXT PRIMARY KEY,
            status TEXT NOT NULL,
            size_kb INTEGER,
            default_branch TEXT,
            metadata_json TEXT NOT NULL,
            fetched_at TEXT NOT NULL
        )
        """
    )
    conn.execute("CREATE INDEX IF NOT EXISTS idx_skill_file_scan_status ON skill_file_scan(status)")
    conn.execute(
        """
        CREATE INDEX IF NOT EXISTS idx_skill_file_commit_patches_repo_path
        ON skill_file_commit_patches(repo_name, default_branch, path)
        """
    )
    conn.execute(
        """
        CREATE INDEX IF NOT EXISTS idx_skill_file_commit_patches_patch_present
        ON skill_file_commit_patches(patch_present)
        """
    )
    conn.commit()
    return conn


def load_cached_repo_metadata(conn: sqlite3.Connection, repo_name: str) -> dict[str, Any] | None:
    row = conn.execute(
        """
        SELECT status, size_kb, default_branch, metadata_json, fetched_at
        FROM repo_metadata_cache
        WHERE repo_name = ?
        """,
        (repo_name,),
    ).fetchone()
    if row is None:
        return None
    try:
        metadata = json.loads(row["metadata_json"])
    except json.JSONDecodeError:
        metadata = {}
    if not isinstance(metadata, dict):
        metadata = {}
    metadata.setdefault("repo_name", repo_name)
    metadata.setdefault("status", row["status"])
    metadata.setdefault("size_kb", row["size_kb"])
    metadata.setdefault("default_branch", row["default_branch"])
    metadata.setdefault("fetched_at", row["fetched_at"])
    return metadata


def cache_repo_metadata(conn: sqlite3.Connection, metadata: dict[str, Any]) -> None:
    repo_name = str(metadata.get("repo_name") or "")
    if not repo_name:
        return
    conn.execute(
        """
        INSERT INTO repo_metadata_cache (
            repo_name,
            status,
            size_kb,
            default_branch,
            metadata_json,
            fetched_at
        )
        VALUES (?, ?, ?, ?, ?, ?)
        ON CONFLICT(repo_name) DO UPDATE SET
            status = excluded.status,
            size_kb = excluded.size_kb,
            default_branch = excluded.default_branch,
            metadata_json = excluded.metadata_json,
            fetched_at = excluded.fetched_at
        """,
        (
            repo_name,
            str(metadata.get("status") or "error"),
            metadata.get("size_kb"),
            metadata.get("default_branch"),
            json.dumps(metadata, sort_keys=True),
            str(metadata.get("fetched_at") or iso_now()),
        ),
    )


def fetch_repo_metadata(
    repo_name: str,
    *,
    conn: sqlite3.Connection,
    token_pool: TokenPool,
    api_url: str,
    timeout: int,
    retries: int,
    request_delay: float,
) -> dict[str, Any]:
    cached = load_cached_repo_metadata(conn, repo_name)
    if cached is not None:
        return cached

    metadata: dict[str, Any] = {
        "repo_name": repo_name,
        "status": "invalid_input",
        "size_kb": None,
        "default_branch": None,
        "fetched_at": iso_now(),
    }
    if REPO_NAME_RE.match(repo_name):
        result = github_get_json(
            github_repo_url(api_url, repo_name),
            repo_name=repo_name,
            token_pool=token_pool,
            timeout=timeout,
            retries=retries,
            request_delay=request_delay,
            not_found_status="not_found",
        )
        metadata["status"] = result["status"]
        metadata["http_status"] = result.get("http_status")
        metadata["error"] = result.get("error")
        payload = result.get("payload")
        if result["status"] == "ok" and isinstance(payload, dict):
            size = payload.get("size")
            try:
                size_kb = int(size) if size is not None else None
            except (TypeError, ValueError):
                size_kb = None
            metadata.update(
                {
                    "size_kb": size_kb,
                    "default_branch": payload.get("default_branch"),
                    "private": payload.get("private"),
                    "archived": payload.get("archived"),
                    "disabled": payload.get("disabled"),
                    "html_url": payload.get("html_url"),
                }
            )

    cache_repo_metadata(conn, metadata)
    return metadata


def select_full_clone_repos(
    args: argparse.Namespace,
    *,
    conn: sqlite3.Connection,
    token_pool: TokenPool,
    repo_discovered_counts: dict[str, int],
    repo_default_branches: dict[str, str],
    completed_repos: set[str],
    skip_full_clone_repos: set[str] | None = None,
    progress: Progress,
    phase_task: TaskID,
) -> dict[str, dict[str, Any]]:
    if args.disable_local_git_fallback or args.full_clone_skill_threshold <= 0:
        return {}

    skip_full_clone_repos = skip_full_clone_repos or set()
    size_limit_kb = args.full_clone_max_size_mb * 1024
    candidates = [
        repo_name
        for repo_name, skill_count in sorted(repo_discovered_counts.items())
        if skill_count > args.full_clone_skill_threshold
        and repo_name not in completed_repos
        and repo_name not in skip_full_clone_repos
        and REPO_NAME_RE.match(repo_name)
    ]
    if not candidates:
        return {}

    progress.update(
        phase_task,
        description=(
            "Current step - checking full-clone candidates "
            f"({len(candidates):,} repos, max {args.full_clone_max_size_mb:,} MiB)"
        ),
    )
    candidate_task = progress.add_task(
        "Check full-clone candidates",
        total=len(candidates),
    )
    selected: dict[str, dict[str, Any]] = {}
    try:
        for index, repo_name in enumerate(candidates, start=1):
            progress.update(
                candidate_task,
                description=(
                    "Check full-clone candidates - "
                    f"{index:,}/{len(candidates):,} {repo_name}"
                ),
            )
            metadata = fetch_repo_metadata(
                repo_name,
                conn=conn,
                token_pool=token_pool,
                api_url=args.github_api_url,
                timeout=args.github_timeout,
                retries=args.github_retries,
                request_delay=args.github_request_delay,
            )
            size_kb = metadata.get("size_kb")
            if (
                metadata.get("status") == "ok"
                and isinstance(size_kb, int)
                and size_kb <= size_limit_kb
            ):
                selected[repo_name] = {
                    "repo_name": repo_name,
                    "skill_count": repo_discovered_counts[repo_name],
                    "size_kb": size_kb,
                    "default_branch": (
                        repo_default_branches.get(repo_name)
                        or metadata.get("default_branch")
                        or ""
                    ),
                }
            progress.advance(candidate_task)
            if index % PROGRESS_UPDATE_INTERVAL == 0:
                conn.commit()
    finally:
        progress.remove_task(candidate_task)
    conn.commit()
    return selected


def load_cached_skill_keys(
    path: Path,
    *,
    retry_failed: bool,
    retry_missing_patches: bool,
) -> set[tuple[str, str, str]]:
    if not path.exists():
        return set()
    conn = sqlite3.connect(f"file:{path}?mode=ro", uri=True)
    try:
        query = """
        SELECT repo_name, default_branch, path, status, missing_patch_count, summary_json
        FROM skill_file_scan
        """
        cached: set[tuple[str, str, str]] = set()
        for row in conn.execute(query):
            status = str(row[3])
            if retry_failed and status not in TERMINAL_STATUSES:
                continue
            if retry_missing_patches and int(row[4] or 0) > 0:
                continue
            history_source = ""
            if status in {"no_commits", "error"}:
                try:
                    summary = json.loads(str(row[5] or "{}"))
                except json.JSONDecodeError:
                    summary = {}
                history_source = (
                    str(summary.get("history_source") or "")
                    if isinstance(summary, dict)
                    else ""
                )
            if status == "no_commits":
                if history_source not in LOCAL_NO_COMMITS_HISTORY_SOURCES:
                    continue
            if status == "error" and history_source == "local_git_path_history":
                continue
            cached.add((str(row[0]), str(row[1]), str(row[2])))
        return cached
    finally:
        conn.close()


def cache_counts(conn: sqlite3.Connection) -> tuple[int, int, int, int]:
    scan_row = conn.execute(
        """
        SELECT
            COUNT(1),
            SUM(CASE WHEN status = 'ok' THEN 1 ELSE 0 END),
            SUM(patch_count),
            SUM(missing_patch_count)
        FROM skill_file_scan
        """
    ).fetchone()
    return (
        int(scan_row[0] or 0),
        int(scan_row[1] or 0),
        int(scan_row[2] or 0),
        int(scan_row[3] or 0),
    )


def cache_history_result(
    conn: sqlite3.Connection,
    *,
    skill_file: dict[str, Any],
    result: dict[str, Any],
) -> None:
    summary = dict(result["summary"])
    patch_by_commit: dict[str, dict[str, Any]] = {}
    for patch_row in result["patches"]:
        commit_sha = str(patch_row.get("commit_sha") or "")
        if not commit_sha:
            continue
        existing = patch_by_commit.get(commit_sha)
        if existing is None or (
            not existing.get("patch_present") and patch_row.get("patch_present")
        ):
            patch_by_commit[commit_sha] = patch_row
    patches = list(patch_by_commit.values())
    summary["patch_count"] = sum(1 for patch_row in patches if patch_row.get("patch_present"))
    summary["missing_patch_count"] = sum(
        1 for patch_row in patches if not patch_row.get("patch_present")
    )
    repo_name, default_branch, path = skill_file_key(skill_file)
    conn.execute(
        """
        DELETE FROM skill_file_commit_patches
        WHERE repo_name = ? AND default_branch = ? AND path = ?
        """,
        (repo_name, default_branch, path),
    )
    for patch_row in patches:
        commit_sha = str(patch_row.get("commit_sha") or "")
        if not commit_sha:
            continue
        matched_filename = patch_row.get("matched_filename")
        matched_filename_key = str(matched_filename or "__missing__")
        conn.execute(
            """
            INSERT INTO skill_file_commit_patches (
                repo_name,
                default_branch,
                path,
                commit_sha,
                matched_filename_key,
                patch_present,
                patch_json,
                fetched_at
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(repo_name, default_branch, path, commit_sha, matched_filename_key)
            DO UPDATE SET
                patch_present = excluded.patch_present,
                patch_json = excluded.patch_json,
                fetched_at = excluded.fetched_at
            """,
            (
                repo_name,
                default_branch,
                path,
                commit_sha,
                matched_filename_key,
                1 if patch_row.get("patch_present") else 0,
                json.dumps(patch_row, sort_keys=True),
                str(patch_row.get("fetched_at") or iso_now()),
            ),
        )

    conn.execute(
        """
        INSERT INTO skill_file_scan (
            repo_name,
            default_branch,
            path,
            repo_id,
            github_full_name,
            status,
            commit_count,
            patch_count,
            missing_patch_count,
            commit_list_pages,
            commit_detail_requests,
            commit_file_pages,
            summary_json,
            skill_file_json,
            checked_at
        )
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(repo_name, default_branch, path) DO UPDATE SET
            repo_id = excluded.repo_id,
            github_full_name = excluded.github_full_name,
            status = excluded.status,
            commit_count = excluded.commit_count,
            patch_count = excluded.patch_count,
            missing_patch_count = excluded.missing_patch_count,
            commit_list_pages = excluded.commit_list_pages,
            commit_detail_requests = excluded.commit_detail_requests,
            commit_file_pages = excluded.commit_file_pages,
            summary_json = excluded.summary_json,
            skill_file_json = excluded.skill_file_json,
            checked_at = excluded.checked_at
        """,
        (
            repo_name,
            default_branch,
            path,
            summary.get("repo_id"),
            summary.get("github_full_name"),
            str(summary.get("status") or "error"),
            int(summary.get("commit_count") or 0),
            int(summary.get("patch_count") or 0),
            int(summary.get("missing_patch_count") or 0),
            int(summary.get("commit_list_pages") or 0),
            int(summary.get("commit_detail_requests") or 0),
            int(summary.get("commit_file_pages") or 0),
            json.dumps(summary, sort_keys=True),
            json.dumps(skill_file, sort_keys=True),
            str(summary.get("checked_at") or iso_now()),
        ),
    )


def scan_skill_files(
    args: argparse.Namespace,
    *,
    tokens: list[str],
    progress: Progress,
    phase_task: TaskID,
) -> tuple[Path, int, int, int, int]:
    db_path = cache_db_path(args)
    if args.force_github:
        reset_cache_db(db_path)

    conn = open_cache_db(db_path)
    cached_keys = load_cached_skill_keys(
        db_path,
        retry_failed=args.retry_failed,
        retry_missing_patches=args.retry_missing_patches,
    )
    skip_full_clone_repos: set[str] = set()
    if args.retry_missing_patches:
        completed_repo_cached_keys = load_cached_skill_keys(
            db_path,
            retry_failed=args.retry_failed,
            retry_missing_patches=False,
        )
        (
            _,
            _,
            _,
            cached_completed_repos,
        ) = build_repo_progress_state(
            args.skill_file_urls_input,
            completed_repo_cached_keys,
        )
        skip_full_clone_repos = cached_completed_repos
        if skip_full_clone_repos:
            progress.console.log(
                "Skipping full clone for already-complete cached repos: "
                f"{len(skip_full_clone_repos):,} repo(s)"
            )
    (
        repo_discovered_counts,
        repo_scanned_counts,
        repo_default_branches,
        completed_repos,
    ) = build_repo_progress_state(
        args.skill_file_urls_input,
        cached_keys,
    )
    total_repos = len(repo_discovered_counts)
    completed_repo_count = len(completed_repos)
    pending_count = count_pending_skill_files(
        args.skill_file_urls_input,
        cached_keys,
        limit=args.limit_files,
    )
    total_cached, ok_cached, patch_count_cached, missing_patch_count_cached = cache_counts(conn)
    progress.update(
        phase_task,
        description=(
            "Current step - fetching commit patches "
            f"({total_cached:,} cached skill files, {pending_count:,} pending skill files, "
            f"{completed_repo_count:,}/{total_repos:,} repos complete)"
        ),
    )

    if pending_count == 0:
        conn.close()
        return db_path, total_cached, ok_cached, patch_count_cached, missing_patch_count_cached

    token_pool = TokenPool(tokens)
    full_clone_repos = select_full_clone_repos(
        args,
        conn=conn,
        token_pool=token_pool,
        repo_discovered_counts=repo_discovered_counts,
        repo_default_branches=repo_default_branches,
        completed_repos=completed_repos,
        skip_full_clone_repos=skip_full_clone_repos,
        progress=progress,
        phase_task=phase_task,
    )
    if full_clone_repos:
        progress.console.log(
            "Full clone large-skill repos selected: "
            f"{len(full_clone_repos):,} repo(s), "
            f"threshold > {args.full_clone_skill_threshold:,} skills, "
            f"max {args.full_clone_max_size_mb:,} MiB"
        )
    local_git = None
    if not args.disable_local_git_fallback:
        local_git = LocalGitFallback(
            repo_cache_dir=args.repo_cache_dir,
            clone_base_url=args.git_clone_base_url,
            timeout=args.git_timeout,
            token_pool=token_pool,
            full_clone_repos=full_clone_repos,
        )
        local_git.preclone_full_repos(
            full_clone_repos,
            progress=progress,
            phase_task=phase_task,
        )
    worker_count = min(args.max_workers, pending_count)
    worker_status = WorkerStatus(worker_count)
    max_pending = max(8, worker_count * 2)
    skill_file_iter = iter(
        iter_skill_file_rows(
            args.skill_file_urls_input,
            cached_keys,
            limit=args.limit_files,
        )
    )
    pending: dict[futures.Future[dict[str, Any]], dict[str, Any]] = {}
    submitted = 0
    completed = 0
    patch_count = patch_count_cached
    missing_patch_count = missing_patch_count_cached
    repo_task = progress.add_task(
        f"Repositories - {completed_repo_count:,}/{total_repos:,} complete",
        total=total_repos,
    )
    progress.update(repo_task, completed=completed_repo_count)
    scan_task = progress.add_task(
        f"Fetch commit patches - 0/{pending_count:,} skill files",
        total=pending_count,
    )
    token_task = progress.add_task(
        f"Tokens - {token_pool.status_summary()}",
        total=None,
    )
    visible_worker_count = min(worker_count, MAX_VISIBLE_WORKERS)
    worker_tasks = [
        progress.add_task(f"Worker {index + 1} - idle", total=None)
        for index in range(visible_worker_count)
    ]
    hidden_worker_task = None
    if worker_count > visible_worker_count:
        hidden_worker_task = progress.add_task(
            f"Workers hidden - 0/{worker_count - visible_worker_count} active",
            total=None,
        )

    def update_worker_tasks() -> None:
        snapshot = worker_status.snapshot()
        for index, description in enumerate(snapshot[:visible_worker_count]):
            progress.update(
                worker_tasks[index],
                description=f"Worker {index + 1} - {description}",
            )
        if hidden_worker_task is not None:
            hidden_active = worker_status.active_hidden_count(visible_worker_count)
            progress.update(
                hidden_worker_task,
                description=(
                    "Workers hidden - "
                    f"{hidden_active}/{worker_count - visible_worker_count} active"
                ),
            )
        progress.update(token_task, description=f"Tokens - {token_pool.status_summary()}")

    def submit_until_full(executor: futures.ThreadPoolExecutor) -> None:
        nonlocal submitted
        while len(pending) < max_pending:
            try:
                skill_file = next(skill_file_iter)
            except StopIteration:
                return
            future = executor.submit(
                fetch_skill_file_history,
                skill_file,
                token_pool=token_pool,
                api_url=args.github_api_url,
                timeout=args.github_timeout,
                retries=args.github_retries,
                request_delay=args.github_request_delay,
                local_git=local_git,
                worker_status=worker_status,
            )
            pending[future] = skill_file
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
                    update_worker_tasks()
                    continue
                for future in done:
                    skill_file = pending.pop(future)
                    repo_name, _, path = skill_file_key(skill_file)
                    try:
                        result = future.result()
                    except Exception as exc:
                        if is_git_clone_timeout(exc):
                            for pending_future in pending:
                                pending_future.cancel()
                            raise
                        summary = make_summary(
                            skill_file,
                            status="error",
                            error=f"worker exception: {type(exc).__name__}: {exc}",
                        )
                        result = {"summary": summary, "patches": []}
                    cache_history_result(conn, skill_file=skill_file, result=result)
                    summary = result["summary"]
                    completed += 1
                    patch_count += int(summary.get("patch_count") or 0)
                    missing_patch_count += int(summary.get("missing_patch_count") or 0)
                    repo_total = repo_discovered_counts.get(repo_name, 0)
                    if repo_total:
                        repo_scanned_counts[repo_name] = repo_scanned_counts.get(repo_name, 0) + 1
                        if (
                            repo_scanned_counts[repo_name] >= repo_total
                            and repo_name not in completed_repos
                        ):
                            completed_repos.add(repo_name)
                            completed_repo_count += 1
                            progress.advance(repo_task)
                    progress.advance(scan_task)
                    if completed % PROGRESS_UPDATE_INTERVAL == 0:
                        conn.commit()
                        current_repo_scanned = repo_scanned_counts.get(repo_name, 0)
                        current_repo_total = repo_discovered_counts.get(repo_name, 0)
                        progress.update(
                            repo_task,
                            description=(
                                "Repositories - "
                                f"{completed_repo_count:,}/{total_repos:,} complete, "
                                f"latest {repo_name} "
                                f"{current_repo_scanned:,}/{current_repo_total:,} skills"
                            ),
                        )
                        progress.update(
                            scan_task,
                            description=(
                                "Fetch commit patches - "
                                f"{completed:,}/{pending_count:,} skill files, "
                                f"{patch_count:,} patches, "
                                f"{missing_patch_count:,} missing patches"
                            ),
                        )
                        update_worker_tasks()
                submit_until_full(executor)
                update_worker_tasks()
    finally:
        conn.commit()
        total_cached, ok_cached, patch_count_cached, missing_patch_count_cached = cache_counts(conn)
        conn.close()
        progress.remove_task(repo_task)
        progress.remove_task(scan_task)
        progress.remove_task(token_task)
        for worker_task in worker_tasks:
            progress.remove_task(worker_task)
        if hidden_worker_task is not None:
            progress.remove_task(hidden_worker_task)

    return db_path, total_cached, ok_cached, patch_count_cached, missing_patch_count_cached


def iter_cached_patch_rows(conn: sqlite3.Connection) -> Iterable[dict[str, Any]]:
    cursor = conn.execute(
        """
        SELECT patch_json
        FROM skill_file_commit_patches
        ORDER BY repo_name, default_branch, path, commit_sha, matched_filename_key
        """
    )
    while True:
        rows = cursor.fetchmany(SQLITE_BATCH_SIZE)
        if not rows:
            break
        for row in rows:
            try:
                payload = json.loads(row["patch_json"])
            except json.JSONDecodeError:
                continue
            if isinstance(payload, dict):
                yield payload


def iter_cached_summary_rows(conn: sqlite3.Connection) -> Iterable[dict[str, Any]]:
    cursor = conn.execute(
        """
        SELECT summary_json
        FROM skill_file_scan
        ORDER BY repo_name, default_branch, path
        """
    )
    while True:
        rows = cursor.fetchmany(SQLITE_BATCH_SIZE)
        if not rows:
            break
        for row in rows:
            try:
                payload = json.loads(row["summary_json"])
            except json.JSONDecodeError:
                continue
            if isinstance(payload, dict):
                yield payload


def write_outputs(
    db_path: Path,
    patches_output: Path,
    summary_output: Path,
    *,
    progress: Progress,
    phase_task: TaskID,
) -> tuple[int, int]:
    progress.update(
        phase_task,
        description="Current step - writing commit patch and summary JSONL outputs",
    )
    patches_output.parent.mkdir(parents=True, exist_ok=True)
    summary_output.parent.mkdir(parents=True, exist_ok=True)
    patches_temp_path = patches_output.with_suffix(patches_output.suffix + ".tmp")
    summary_temp_path = summary_output.with_suffix(summary_output.suffix + ".tmp")
    conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)
    conn.row_factory = sqlite3.Row
    patches_written = 0
    summaries_written = 0
    output_task = progress.add_task("Write outputs", total=None)

    try:
        with patches_temp_path.open("w", encoding="utf-8") as patches_handle:
            for patch_row in iter_cached_patch_rows(conn):
                patches_handle.write(json.dumps(patch_row, sort_keys=True))
                patches_handle.write("\n")
                patches_written += 1
                if patches_written % 10_000 == 0:
                    progress.update(
                        output_task,
                        description=f"Write outputs - {patches_written:,} patch rows",
                    )
        with summary_temp_path.open("w", encoding="utf-8") as summary_handle:
            for summary_row in iter_cached_summary_rows(conn):
                summary_handle.write(json.dumps(summary_row, sort_keys=True))
                summary_handle.write("\n")
                summaries_written += 1
                if summaries_written % 10_000 == 0:
                    progress.update(
                        output_task,
                        description=(
                            "Write outputs - "
                            f"{patches_written:,} patch rows, "
                            f"{summaries_written:,} summary rows"
                        ),
                    )
    finally:
        conn.close()
        progress.remove_task(output_task)

    patches_temp_path.replace(patches_output)
    summary_temp_path.replace(summary_output)
    return patches_written, summaries_written


def write_manifest(
    args: argparse.Namespace,
    *,
    db_path: Path,
    cached_skill_file_count: int,
    ok_skill_file_count: int,
    patch_row_count: int,
    missing_patch_count: int,
    patches_written: int,
    summaries_written: int,
) -> None:
    manifest_path = cache_dir_path(args) / "manifest.json"
    atomic_write_json(
        manifest_path,
        {
            "generated_at": iso_now(),
            "input_path": str(args.skill_file_urls_input),
            "cache_dir": str(cache_dir_path(args)),
            "cache_db_path": str(db_path),
            "repo_cache_dir": str(args.repo_cache_dir),
            "local_git_fallback_enabled": not args.disable_local_git_fallback,
            "full_clone_skill_threshold": args.full_clone_skill_threshold,
            "full_clone_max_size_mb": args.full_clone_max_size_mb,
            "cached_skill_file_count": cached_skill_file_count,
            "ok_skill_file_count": ok_skill_file_count,
            "patch_row_count": patch_row_count,
            "missing_patch_count": missing_patch_count,
            "patches_written": patches_written,
            "summaries_written": summaries_written,
            "patches_output": str(args.patches_output),
            "summary_output": str(args.summary_output),
            "granularity": "one row per skill file and matching commit file patch",
            "match_logic": [
                "list commits with path=<skill path> and sha=<default branch>",
                "fetch each commit detail",
                "match files where files[].filename equals path or files[].previous_filename equals path",
                "store files[].patch when GitHub includes it",
                "fallback to local git diff for only the matched skill path when GitHub omits the patch",
                "for repos with skill count above full-clone threshold and GitHub size within full-clone max size, clone once and read path history/diffs locally",
            ],
        },
    )


def validate_args(args: argparse.Namespace) -> None:
    args.cache_dir = resolve_data_path(args.cache_dir)
    if args.cache_db is not None:
        args.cache_db = resolve_data_path(args.cache_db)
    args.repo_cache_dir = resolve_data_path(args.repo_cache_dir)
    args.patches_output = resolve_data_path(args.patches_output)
    args.summary_output = resolve_data_path(args.summary_output)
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
    if args.full_clone_skill_threshold < 0:
        raise SystemExit("--full-clone-skill-threshold cannot be negative.")
    if args.full_clone_max_size_mb < 1:
        raise SystemExit("--full-clone-max-size-mb must be at least 1.")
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
    if args.disable_local_git_fallback:
        console.log("Local git fallback: disabled")
    else:
        console.log(f"Local git fallback repo cache: {args.repo_cache_dir}")
        if args.full_clone_skill_threshold > 0:
            console.log(
                "Full clone strategy: "
                f"repo skill_count > {args.full_clone_skill_threshold:,}, "
                f"repo metadata size <= {args.full_clone_max_size_mb:,} MiB"
            )
        else:
            console.log("Full clone strategy: disabled")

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
        db_path, cached_count, ok_count, patch_count, missing_patch_count = scan_skill_files(
            args,
            tokens=tokens,
            progress=progress,
            phase_task=phase_task,
        )
        patches_written, summaries_written = write_outputs(
            db_path,
            args.patches_output,
            args.summary_output,
            progress=progress,
            phase_task=phase_task,
        )
        write_manifest(
            args,
            db_path=db_path,
            cached_skill_file_count=cached_count,
            ok_skill_file_count=ok_count,
            patch_row_count=patch_count,
            missing_patch_count=missing_patch_count,
            patches_written=patches_written,
            summaries_written=summaries_written,
        )
        progress.update(phase_task, description="Current step - done")

    console.print(
        (
            f"Wrote {patches_written:,} commit patch rows to {args.patches_output}; "
            f"wrote {summaries_written:,} summaries to {args.summary_output}"
        ),
        style="bold green",
    )


if __name__ == "__main__":
    main()
