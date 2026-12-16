#!/usr/bin/env python3

from __future__ import annotations

import argparse
import concurrent.futures as futures
import json
import re
import shutil
import sqlite3
import subprocess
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
    DEFAULT_FULL_CLONE_MAX_SIZE_MB,
    DEFAULT_FULL_CLONE_SKILL_THRESHOLD,
    DEFAULT_GITHUB_TOKEN_FILE,
    MAX_COMMIT_FILE_PAGES_BEFORE_FALLBACK,
    MAX_VISIBLE_WORKERS,
    MIN_CACHE_FREE_BYTES,
    PER_PAGE,
    PROGRESS_UPDATE_INTERVAL,
    REPO_NAME_RE,
    SQLITE_BATCH_SIZE,
    TERMINAL_STATUSES,
    LocalGitFallback,
    TokenPool,
    WorkerReporter,
    WorkerStatus,
    atomic_write_json,
    base_commit_fields,
    commit_files_hit_github_cap,
    commit_timestamp,
    count_jsonl_rows,
    existing_disk_path,
    fetch_repo_metadata,
    format_bytes,
    github_get_json,
    github_get_token_user,
    github_repo_url,
    is_git_clone_timeout,
    iso_now,
    load_github_tokens,
    make_local_commit_payload,
    read_jsonl,
)


DATA_ROOT = Path(__file__).resolve().parents[2] / "data/collection"
DEFAULT_SKILL_COMPLETE_FILE_URLS_INPUT = DATA_ROOT / "skill_complete_file_urls.jsonl"
DEFAULT_CACHE_DIR = DATA_ROOT / "skill-dir-commit-history"
DEFAULT_REPO_CACHE_DIR = DEFAULT_CACHE_DIR / "repo-cache"
DEFAULT_PATCHES_OUTPUT = DATA_ROOT / "skill_dir_commit_patches.jsonl"
DEFAULT_SUMMARY_OUTPUT = DATA_ROOT / "skill_dir_commit_patch_summary.jsonl"
LOCAL_NO_COMMITS_HISTORY_SOURCES = {"local_git_dir_history", "local_git_full_clone"}
SQLITE_BIND_TEXT_INT_MAX_BYTES = 2_147_483_647
MAX_SQLITE_PATCH_JSON_BYTES = SQLITE_BIND_TEXT_INT_MAX_BYTES - 1_000_000
PATCH_CACHE_OMITTED_REASON = "patch_omitted_for_sqlite_text_limit"


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Fetch GitHub commit history patches for every skill directory listed "
            "in skill_complete_file_urls.jsonl."
        )
    )
    parser.add_argument(
        "--skill-complete-file-urls-input",
        "--input",
        dest="skill_complete_file_urls_input",
        type=Path,
        default=DEFAULT_SKILL_COMPLETE_FILE_URLS_INPUT,
        help=(
            "Input JSONL from collect_skill_complete_file_urls.py. "
            f"Default: {DEFAULT_SKILL_COMPLETE_FILE_URLS_INPUT}."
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
            f"{DATA_ROOT}. Default: --cache-dir/skill_dir_commit_history_cache.sqlite."
        ),
    )
    parser.add_argument(
        "--patches-output",
        type=Path,
        default=DEFAULT_PATCHES_OUTPUT,
        help=(
            "JSONL output with one row per skill-directory/commit. "
            f"Default: {DEFAULT_PATCHES_OUTPUT}."
        ),
    )
    parser.add_argument(
        "--summary-output",
        type=Path,
        default=DEFAULT_SUMMARY_OUTPUT,
        help=(
            "JSONL output with one row per skill directory. "
            f"Default: {DEFAULT_SUMMARY_OUTPUT}."
        ),
    )
    parser.add_argument(
        "--repo-cache-dir",
        type=Path,
        default=DEFAULT_REPO_CACHE_DIR,
        help=(
            "Directory for local git repositories used when GitHub commit JSON "
            f"does not include complete file patches. Default: {DEFAULT_REPO_CACHE_DIR}."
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
        "--limit-dirs",
        type=int,
        help="Optional limit on uncached unique skill directories to scan, useful for tests.",
    )
    parser.add_argument(
        "--retry-failed",
        action="store_true",
        help="Retry cached rows whose status is not terminal.",
    )
    parser.add_argument(
        "--retry-missing-patches",
        action="store_true",
        help="Retry cached skill directories that have missing patches.",
    )
    parser.add_argument(
        "--disable-local-git-fallback",
        action="store_true",
        help="Do not clone/fetch repositories to recover patches missing from GitHub commit JSON.",
    )
    parser.add_argument(
        "--full-clone-dir-threshold",
        "--full-clone-skill-threshold",
        dest="full_clone_dir_threshold",
        type=int,
        default=DEFAULT_FULL_CLONE_SKILL_THRESHOLD,
        help=(
            "When a repository has more than this many discovered skill directories, "
            "try a full local clone instead of GitHub commit-detail patch lookup. "
            f"Default: {DEFAULT_FULL_CLONE_SKILL_THRESHOLD}. Set 0 to disable."
        ),
    )
    parser.add_argument(
        "--full-clone-max-size-mb",
        type=int,
        default=DEFAULT_FULL_CLONE_MAX_SIZE_MB,
        help=(
            "Only use full local clone for large-skill-directory repositories whose "
            "GitHub repository metadata size is at most this many MiB. "
            f"Default: {DEFAULT_FULL_CLONE_MAX_SIZE_MB}."
        ),
    )
    parser.add_argument(
        "--force-github",
        "--force-cache",
        dest="force_github",
        action="store_true",
        help="Clear the commit patch cache and rescan skill directories.",
    )
    parser.add_argument(
        "--write-cached-only",
        "--cached-output-only",
        action="store_true",
        help=(
            "Skip GitHub and git scanning, and write outputs directly from the "
            "existing SQLite cache. Useful for exporting partial results while a "
            "long scan is still in progress or after an interrupted run."
        ),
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
    return cache_dir_path(args) / "skill_dir_commit_history_cache.sqlite"


def normalize_dir_path(value: Any) -> str:
    return str(value or "").strip("/")


def dir_label(skill_dir_path: str) -> str:
    return skill_dir_path or "."


def skill_dir_key(skill_dir: dict[str, Any]) -> tuple[str, str, str]:
    repo_name = str(skill_dir.get("repo_name") or skill_dir.get("github_full_name") or "")
    default_branch = str(skill_dir.get("default_branch") or "")
    skill_dir_path = normalize_dir_path(skill_dir.get("skill_dir_path"))
    return repo_name, default_branch, skill_dir_path


def path_matches_dir(path: Any, skill_dir_path: str) -> bool:
    if not isinstance(path, str) or not path:
        return False
    normalized_path = path.strip("/")
    normalized_dir = normalize_dir_path(skill_dir_path)
    if not normalized_dir:
        return True
    return normalized_path == normalized_dir or normalized_path.startswith(f"{normalized_dir}/")


def commit_file_matches_dir(file_payload: dict[str, Any], skill_dir_path: str) -> bool:
    return path_matches_dir(file_payload.get("filename"), skill_dir_path) or path_matches_dir(
        file_payload.get("previous_filename"),
        skill_dir_path,
    )


def pathspec_args(skill_dir_path: str) -> list[str]:
    if not skill_dir_path:
        return []
    return ["--", skill_dir_path]


class SkillDirLocalGitFallback(LocalGitFallback):
    def preclone_full_repos(
        self,
        repos: dict[str, dict[str, Any]],
        *,
        progress: Progress,
        phase_task: TaskID,
    ) -> None:
        if not repos:
            return

        total = len(repos)
        cached_initial = sum(
            1
            for repo_name, plan in repos.items()
            if self.full_repo_ready(
                self.repo_path(repo_name, full_clone=True),
                str(plan.get("default_branch") or ""),
            )
        )
        progress.update(
            phase_task,
            description=(
                "Current step - full cloning large-skill-dir repos "
                f"(total {total:,}, cached {cached_initial:,})"
            ),
        )
        clone_task = progress.add_task(
            (
                "Full clone repos - "
                f"0/{total:,} done, {cached_initial:,} cached, 0 cloned, 0 failed"
            ),
            total=total,
        )
        clone_progress_task = progress.add_task("Git clone - waiting", total=100)
        failed: list[tuple[str, str]] = []
        cached_count = 0
        cloned_count = 0

        def update_clone_task(index: int, repo_name: str, size_text: str) -> None:
            progress.update(
                clone_task,
                description=(
                    "Full clone repos - "
                    f"{index:,}/{total:,} checking {repo_name} ({size_text}); "
                    f"{cached_count:,} cached, {cloned_count:,} cloned, "
                    f"{len(failed):,} failed"
                ),
            )

        try:
            for index, (repo_name, plan) in enumerate(sorted(repos.items()), start=1):
                size_kb = plan.get("size_kb")
                size_text = (
                    format_bytes(int(size_kb) * 1024)
                    if isinstance(size_kb, int)
                    else "unknown size"
                )
                update_clone_task(index, repo_name, size_text)
                try:
                    repo_path = self.repo_path(repo_name, full_clone=True)
                    default_branch = str(plan.get("default_branch") or "")
                    if self.full_repo_ready(repo_path, default_branch):
                        cached_count += 1
                        progress.update(
                            clone_progress_task,
                            total=100,
                            completed=100,
                            description=(
                                f"Git clone - {repo_name} - cached "
                                f"({cached_count:,}/{total:,} cached)"
                            ),
                        )
                        progress.advance(clone_task)
                        update_clone_task(index, repo_name, size_text)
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
                    cloned_count += 1
                except Exception as exc:
                    if is_git_clone_timeout(exc):
                        raise
                    self.disable_full_clone(repo_name)
                    failed.append((repo_name, f"{type(exc).__name__}: {exc}"[:300]))
                progress.advance(clone_task)
                update_clone_task(index, repo_name, size_text)
        finally:
            progress.remove_task(clone_progress_task)
            progress.remove_task(clone_task)

        progress.console.log(
            "Full clone repo cache summary: "
            f"total {total:,}, cached {cached_count:,}, cloned {cloned_count:,}, "
            f"failed {len(failed):,}"
        )
        for repo_name, error in failed[:20]:
            progress.console.log(f"{repo_name}: full clone failed; using API/fallback path ({error})")
        if len(failed) > 20:
            progress.console.log(
                f"{len(failed) - 20:,} additional full clone failures omitted from log"
            )


def make_summary(
    skill_dir: dict[str, Any],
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
    repo_name, default_branch, skill_dir_path = skill_dir_key(skill_dir)
    return {
        "repo_id": skill_dir.get("repo_id"),
        "repo_name": repo_name,
        "github_full_name": skill_dir.get("github_full_name") or repo_name,
        "default_branch": default_branch,
        "stargazers_count": skill_dir.get("stargazers_count"),
        "skill_dir_path": skill_dir_path,
        "skill_dir_url": skill_dir.get("skill_dir_url"),
        "skill_file_count": skill_dir.get("skill_file_count"),
        "skill_file_paths": skill_dir.get("skill_file_paths") or [],
        "skill_file_urls": skill_dir.get("skill_file_urls") or [],
        "complete_file_count": skill_dir.get("complete_file_count"),
        "file_paths": skill_dir.get("file_paths") or [],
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


def file_patch_missing_reason(file_payload: dict[str, Any], fallback: str) -> str | None:
    if isinstance(file_payload.get("patch"), str):
        return None
    if file_payload.get("status") == "removed":
        return "github_omitted_patch_for_removed_file"
    return fallback


def github_changed_file_record(
    file_payload: dict[str, Any],
    *,
    missing_reason: str,
) -> dict[str, Any]:
    patch = file_payload.get("patch")
    patch_present = isinstance(patch, str)
    return {
        "filename": file_payload.get("filename"),
        "previous_filename": file_payload.get("previous_filename"),
        "status": file_payload.get("status"),
        "additions": file_payload.get("additions"),
        "deletions": file_payload.get("deletions"),
        "changes": file_payload.get("changes"),
        "patch": patch if patch_present else None,
        "patch_present": patch_present,
        "patch_missing_reason": file_patch_missing_reason(file_payload, missing_reason),
        "raw_url": file_payload.get("raw_url"),
        "blob_url": file_payload.get("blob_url"),
    }


def make_dir_patch_row(
    skill_dir: dict[str, Any],
    commit_payload: dict[str, Any],
    *,
    files_payload: list[dict[str, Any]],
    commit_list_page: int,
    commit_file_pages: int,
    missing_reason: str,
) -> dict[str, Any]:
    repo_name, default_branch, skill_dir_path = skill_dir_key(skill_dir)
    base = base_commit_fields(commit_payload)
    changed_files = [
        github_changed_file_record(file_payload, missing_reason=missing_reason)
        for file_payload in files_payload
    ]
    missing_file_patch_count = sum(
        1 for file_record in changed_files if not file_record.get("patch_present")
    )
    patch_present = any(file_record.get("patch_present") for file_record in changed_files)
    all_patches_present = bool(changed_files) and missing_file_patch_count == 0
    patch_missing_reason = None
    if not changed_files:
        patch_missing_reason = missing_reason
    elif not all_patches_present:
        patch_missing_reason = "some_github_file_patches_missing"

    return {
        "repo_id": skill_dir.get("repo_id"),
        "repo_name": repo_name,
        "github_full_name": skill_dir.get("github_full_name") or repo_name,
        "default_branch": default_branch,
        "stargazers_count": skill_dir.get("stargazers_count"),
        "skill_dir_path": skill_dir_path,
        "skill_dir_url": skill_dir.get("skill_dir_url"),
        "skill_file_paths": skill_dir.get("skill_file_paths") or [],
        "skill_file_urls": skill_dir.get("skill_file_urls") or [],
        "complete_file_count": skill_dir.get("complete_file_count"),
        "commit_sha": base.get("commit_sha"),
        "commit_html_url": base.get("commit_html_url"),
        "commit_api_url": base.get("commit_api_url"),
        "parents": base.get("parents") or [],
        "message": base.get("message"),
        "committed_at": commit_timestamp(commit_payload),
        "changed_file_count": len(changed_files),
        "changed_files": changed_files,
        "missing_file_patch_count": missing_file_patch_count,
        "patch": None,
        "patch_present": patch_present,
        "all_patches_present": all_patches_present,
        "patch_missing_reason": patch_missing_reason,
        "patch_source": "github_api" if patch_present else None,
        "patch_format": "github_file_patches" if patch_present else None,
        "commit_list_page": commit_list_page,
        "commit_file_pages": commit_file_pages,
        "fetched_at": iso_now(),
    }


def matching_commit_files(files_payload: Any, skill_dir_path: str) -> list[dict[str, Any]]:
    if not isinstance(files_payload, list):
        return []
    matches: list[dict[str, Any]] = []
    for file_payload in files_payload:
        if isinstance(file_payload, dict) and commit_file_matches_dir(file_payload, skill_dir_path):
            matches.append(file_payload)
    matches.sort(
        key=lambda item: (
            str(item.get("filename") or ""),
            str(item.get("previous_filename") or ""),
        )
    )
    return matches


def local_git_rev(local_git: LocalGitFallback, repo_path: Path, default_branch: str) -> str:
    return local_git.history_rev(repo_path, default_branch)


def local_git_commits_for_dir(
    local_git: LocalGitFallback,
    repo_path: Path,
    default_branch: str,
    skill_dir_path: str,
) -> list[dict[str, str]]:
    rev = local_git_rev(local_git, repo_path, default_branch)
    args = [
        "-c",
        "core.quotepath=false",
        "log",
        "--name-status",
        "--find-renames",
        "--format=%H%x00%cI%x00%s",
        rev,
        *pathspec_args(skill_dir_path),
    ]
    proc = local_git.run_git(args, cwd=repo_path)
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
            }
    if current is not None:
        commits.append(current)
    return commits


def git_args_for_commit_dir(
    local_git: LocalGitFallback,
    repo_path: Path,
    commit_sha: str,
    skill_dir_path: str,
    *,
    mode: str,
) -> list[str]:
    parents = local_git.commit_parents(repo_path, commit_sha)
    if parents:
        return [
            "diff",
            mode,
            "--find-renames",
            parents[0],
            commit_sha,
            *pathspec_args(skill_dir_path),
        ]
    return [
        "show",
        "--format=",
        mode,
        "--find-renames",
        "--root",
        commit_sha,
        *pathspec_args(skill_dir_path),
    ]


def local_name_status_record(
    local_git: LocalGitFallback,
    line: str,
    skill_dir_path: str,
) -> dict[str, Any] | None:
    metadata = local_git.name_status_metadata(line)
    if not metadata:
        return None
    filename = metadata.get("matched_filename") or metadata.get("path_at_commit")
    previous_filename = metadata.get("previous_filename")
    if not path_matches_dir(filename, skill_dir_path) and not path_matches_dir(
        previous_filename,
        skill_dir_path,
    ):
        return None
    return {
        "filename": filename,
        "previous_filename": previous_filename,
        "status": metadata.get("file_status"),
        "additions": None,
        "deletions": None,
        "changes": None,
        "patch": None,
        "patch_present": False,
        "patch_missing_reason": "local_git_row_patch_contains_combined_dir_diff",
    }


def parse_numstat_int(value: str) -> int | None:
    try:
        return int(value)
    except ValueError:
        return None


def local_numstat_by_path(
    local_git: LocalGitFallback,
    repo_path: Path,
    commit_sha: str,
    skill_dir_path: str,
    *,
    with_token: bool,
) -> dict[str, dict[str, int | None]]:
    args = git_args_for_commit_dir(
        local_git,
        repo_path,
        commit_sha,
        skill_dir_path,
        mode="--numstat",
    )
    proc = local_git.run_git(args, cwd=repo_path, with_token=with_token)
    stats: dict[str, dict[str, int | None]] = {}
    for line in proc.stdout.splitlines():
        parts = line.split("\t")
        if len(parts) < 3:
            continue
        additions = parse_numstat_int(parts[0])
        deletions = parse_numstat_int(parts[1])
        changes = additions + deletions if additions is not None and deletions is not None else None
        path = parts[-1]
        stats[path] = {
            "additions": additions,
            "deletions": deletions,
            "changes": changes,
        }
    return stats


def local_changed_files_for_dir(
    local_git: LocalGitFallback,
    repo_path: Path,
    commit_sha: str,
    skill_dir_path: str,
    *,
    with_token: bool,
) -> list[dict[str, Any]]:
    args = git_args_for_commit_dir(
        local_git,
        repo_path,
        commit_sha,
        skill_dir_path,
        mode="--name-status",
    )
    proc = local_git.run_git(args, cwd=repo_path, with_token=with_token)
    numstat = local_numstat_by_path(
        local_git,
        repo_path,
        commit_sha,
        skill_dir_path,
        with_token=with_token,
    )
    records: list[dict[str, Any]] = []
    seen: set[tuple[str, str | None]] = set()
    for line in proc.stdout.splitlines():
        record = local_name_status_record(local_git, line, skill_dir_path)
        if record is None:
            continue
        filename = str(record.get("filename") or "")
        previous_filename = record.get("previous_filename")
        key = (filename, str(previous_filename) if previous_filename else None)
        if key in seen:
            continue
        seen.add(key)
        stats = numstat.get(filename)
        if stats:
            record.update(stats)
        records.append(record)
    records.sort(key=lambda item: str(item.get("filename") or ""))
    return records


def local_patch_for_dir(
    local_git: LocalGitFallback,
    repo_path: Path,
    commit_sha: str,
    skill_dir_path: str,
    *,
    with_token: bool,
) -> str:
    args = git_args_for_commit_dir(
        local_git,
        repo_path,
        commit_sha,
        skill_dir_path,
        mode="--patch",
    )
    args.insert(2 if args[0] == "diff" else 3, "--binary")
    proc = local_git.run_git(args, cwd=repo_path, with_token=with_token)
    return proc.stdout


def enrich_dir_patch_row_with_local_git(
    local_git: LocalGitFallback | None,
    skill_dir: dict[str, Any],
    patch_row: dict[str, Any],
    reporter: WorkerReporter | None,
) -> dict[str, Any]:
    if local_git is None or patch_row.get("all_patches_present"):
        return patch_row

    repo_name, default_branch, skill_dir_path = skill_dir_key(skill_dir)
    commit_sha = str(patch_row.get("commit_sha") or "")
    row = dict(patch_row)
    row["patch_source"] = "local_git"
    row["patch_format"] = "git_dir_diff"
    if not commit_sha:
        row["patch_present"] = False
        row["all_patches_present"] = False
        row["patch_missing_reason"] = "local_git_missing_commit_sha"
        return row

    lock = local_git.repo_lock(repo_name)
    try:
        if local_git.uses_full_clone(repo_name):
            repo_path = local_git.repo_path(repo_name, full_clone=True)
            with_token = False
            if reporter is not None:
                reporter.set(
                    f"{repo_name} {dir_label(skill_dir_path)} - local full clone diff {commit_sha[:12]}"
                )
        else:
            if reporter is not None:
                reporter.set(
                    f"{repo_name} {dir_label(skill_dir_path)} - waiting local git repo lock"
                )
            with lock:
                if reporter is not None:
                    reporter.set(
                        f"{repo_name} {dir_label(skill_dir_path)} - local git ensure repo"
                    )
                repo_path = local_git.ensure_repo(repo_name)
                if reporter is not None:
                    reporter.set(
                        f"{repo_name} {dir_label(skill_dir_path)} - local git fetch commit {commit_sha[:12]}"
                    )
                local_git.ensure_commit(repo_path, commit_sha, default_branch)
                with_token = True

        if reporter is not None:
            reporter.set(
                f"{repo_name} {dir_label(skill_dir_path)} - local git changed files {commit_sha[:12]}"
            )
        changed_files = local_changed_files_for_dir(
            local_git,
            repo_path,
            commit_sha,
            skill_dir_path,
            with_token=with_token,
        )
        if reporter is not None:
            reporter.set(
                f"{repo_name} {dir_label(skill_dir_path)} - local git patch {commit_sha[:12]}"
            )
        patch = local_patch_for_dir(
            local_git,
            repo_path,
            commit_sha,
            skill_dir_path,
            with_token=with_token,
        )
    except Exception as exc:
        if is_git_clone_timeout(exc):
            raise
        row["patch_present"] = False
        row["all_patches_present"] = False
        row["patch_missing_reason"] = "local_git_error"
        row["local_git_error"] = f"{type(exc).__name__}: {exc}"[:1000]
        return row

    row["changed_files"] = changed_files
    row["changed_file_count"] = len(changed_files)
    row["missing_file_patch_count"] = 0 if patch.strip() else len(changed_files)
    row["patch"] = patch if patch.strip() else None
    row["patch_present"] = bool(patch.strip())
    row["all_patches_present"] = bool(patch.strip())
    row["patch_missing_reason"] = None if patch.strip() else "local_git_no_dir_diff"
    row["patch_source"] = "local_git"
    row["patch_format"] = "git_dir_diff"
    row["fetched_at"] = iso_now()
    return row


def build_local_git_history_result(
    skill_dir: dict[str, Any],
    *,
    local_git: LocalGitFallback,
    api_url: str,
    repo_path: Path,
    commits: list[dict[str, str]],
    history_source: str,
    reporter: WorkerReporter | None,
    full_clone_repo: bool = False,
) -> dict[str, Any]:
    repo_name, _, skill_dir_path = skill_dir_key(skill_dir)
    if not commits:
        summary = make_summary(skill_dir, status="no_commits")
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
                f"{repo_name} {dir_label(skill_dir_path)} - local git patch "
                f"{index:,}/{len(commits):,} {commit_sha[:12]}"
            )
        parents = local_git.commit_parents(repo_path, commit_sha)
        payload = make_local_commit_payload(
            repo_name,
            api_url=api_url,
            commit_info=commit_info,
            parents=parents,
        )
        patch_row = make_dir_patch_row(
            skill_dir,
            payload,
            files_payload=[],
            commit_list_page=0,
            commit_file_pages=0,
            missing_reason=history_source,
        )
        patch_row = enrich_dir_patch_row_with_local_git(
            local_git,
            skill_dir,
            patch_row,
            reporter,
        )
        patch_row["history_source"] = history_source
        patches.append(patch_row)

    patch_count = sum(1 for patch_row in patches if patch_row.get("patch_present"))
    missing_patch_count = sum(
        1 for patch_row in patches if not patch_row.get("all_patches_present")
    )
    summary = make_summary(
        skill_dir,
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


def fetch_skill_dir_history_from_local_git(
    skill_dir: dict[str, Any],
    *,
    local_git: LocalGitFallback,
    api_url: str,
    reporter: WorkerReporter | None,
) -> dict[str, Any]:
    repo_name, default_branch, skill_dir_path = skill_dir_key(skill_dir)
    lock = local_git.repo_lock(repo_name)
    if reporter is not None:
        reporter.set(f"{repo_name} {dir_label(skill_dir_path)} - waiting local git repo lock")
    with lock:
        if reporter is not None:
            reporter.set(f"{repo_name} {dir_label(skill_dir_path)} - local git ensure repo")
        repo_path = local_git.ensure_repo(repo_name)
        if reporter is not None:
            reporter.set(f"{repo_name} {dir_label(skill_dir_path)} - local git list commits")
        commits = local_git_commits_for_dir(local_git, repo_path, default_branch, skill_dir_path)

    return build_local_git_history_result(
        skill_dir,
        local_git=local_git,
        api_url=api_url,
        repo_path=repo_path,
        commits=commits,
        history_source="local_git_dir_history",
        reporter=reporter,
    )


def fetch_skill_dir_history_from_full_clone(
    skill_dir: dict[str, Any],
    *,
    local_git: LocalGitFallback,
    api_url: str,
    reporter: WorkerReporter | None,
) -> dict[str, Any]:
    repo_name, default_branch, skill_dir_path = skill_dir_key(skill_dir)
    repo_path = local_git.repo_path(repo_name, full_clone=True)
    if not local_git.full_repo_ready(repo_path, default_branch):
        lock = local_git.repo_lock(repo_name)
        if reporter is not None:
            reporter.set(f"{repo_name} {dir_label(skill_dir_path)} - waiting full clone repo lock")
        with lock:
            if reporter is not None:
                reporter.set(f"{repo_name} {dir_label(skill_dir_path)} - local full clone repair")
            repo_path = local_git.ensure_full_repo(repo_name, default_branch)

    if reporter is not None:
        reporter.set(f"{repo_name} {dir_label(skill_dir_path)} - local full clone list commits")
    commits = local_git_commits_for_dir(local_git, repo_path, default_branch, skill_dir_path)
    return build_local_git_history_result(
        skill_dir,
        local_git=local_git,
        api_url=api_url,
        repo_path=repo_path,
        commits=commits,
        history_source="local_git_full_clone",
        reporter=reporter,
        full_clone_repo=True,
    )


def fetch_commit_dir_patch_row(
    skill_dir: dict[str, Any],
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
) -> tuple[dict[str, Any], int, int]:
    repo_name, _, skill_dir_path = skill_dir_key(skill_dir)
    commit_sha = str(commit_item.get("sha") or "")
    commit_url = f"{github_repo_url(api_url, repo_name)}/commits/{commit_sha}"
    page = 1
    requests_made = 0
    last_payload: dict[str, Any] | None = None
    matched_files: list[dict[str, Any]] = []

    while True:
        if reporter is not None:
            reporter.set(
                f"{repo_name} {dir_label(skill_dir_path)} - commit {commit_sha[:12]} detail page {page}"
            )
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
        if result["status"] != "ok":
            row = make_dir_patch_row(
                skill_dir,
                dict(commit_item),
                files_payload=[],
                commit_list_page=commit_list_page,
                commit_file_pages=page,
                missing_reason=f"commit_detail_{result['status']}",
            )
            row = enrich_dir_patch_row_with_local_git(local_git, skill_dir, row, reporter)
            return row, requests_made, page

        payload = result["payload"]
        if not isinstance(payload, dict):
            row = make_dir_patch_row(
                skill_dir,
                dict(commit_item),
                files_payload=[],
                commit_list_page=commit_list_page,
                commit_file_pages=page,
                missing_reason="invalid_commit_detail_json",
            )
            row = enrich_dir_patch_row_with_local_git(local_git, skill_dir, row, reporter)
            return row, requests_made, page

        last_payload = payload
        matched_files.extend(matching_commit_files(payload.get("files"), skill_dir_path))

        if page == 1 and local_git is not None and commit_files_hit_github_cap(result["links"]):
            row = make_dir_patch_row(
                skill_dir,
                payload,
                files_payload=matched_files,
                commit_list_page=commit_list_page,
                commit_file_pages=page,
                missing_reason="github_commit_files_cap",
            )
            row = enrich_dir_patch_row_with_local_git(local_git, skill_dir, row, reporter)
            return row, requests_made, page

        if local_git is not None and page >= MAX_COMMIT_FILE_PAGES_BEFORE_FALLBACK:
            row = make_dir_patch_row(
                skill_dir,
                payload,
                files_payload=matched_files,
                commit_list_page=commit_list_page,
                commit_file_pages=page,
                missing_reason="commit_file_page_limit_before_fallback",
            )
            row = enrich_dir_patch_row_with_local_git(local_git, skill_dir, row, reporter)
            return row, requests_made, page

        if "next" not in result["links"]:
            break
        page += 1

    fallback_payload = last_payload if last_payload is not None else dict(commit_item)
    row = make_dir_patch_row(
        skill_dir,
        fallback_payload,
        files_payload=matched_files,
        commit_list_page=commit_list_page,
        commit_file_pages=page,
        missing_reason=(
            "file_not_found_in_commit_detail" if not matched_files else "github_omitted_patch"
        ),
    )
    row = enrich_dir_patch_row_with_local_git(local_git, skill_dir, row, reporter)
    return row, requests_made, page


def fetch_skill_dir_history(
    skill_dir: dict[str, Any],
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
        return fetch_skill_dir_history_inner(
            skill_dir,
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


def fetch_skill_dir_history_inner(
    skill_dir: dict[str, Any],
    *,
    token_pool: TokenPool,
    api_url: str,
    timeout: int,
    retries: int,
    request_delay: float,
    local_git: LocalGitFallback | None,
    reporter: WorkerReporter | None,
) -> dict[str, Any]:
    repo_name, default_branch, skill_dir_path = skill_dir_key(skill_dir)
    if reporter is not None:
        reporter.set(f"{repo_name} {dir_label(skill_dir_path)} - starting")
    if not REPO_NAME_RE.match(repo_name):
        summary = make_summary(
            skill_dir,
            status="invalid_input",
            error="repo_name must be owner/repo",
        )
        return {"summary": summary, "patches": []}

    if local_git is not None and local_git.uses_full_clone(repo_name):
        try:
            return fetch_skill_dir_history_from_full_clone(
                skill_dir,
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
                    f"{repo_name} {dir_label(skill_dir_path)} - full clone failed "
                    f"({type(exc).__name__}), falling back to GitHub API"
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
            "per_page": PER_PAGE,
            "page": page,
        }
        if skill_dir_path:
            params["path"] = skill_dir_path
        if default_branch:
            params["sha"] = default_branch

        if reporter is not None:
            reporter.set(f"{repo_name} {dir_label(skill_dir_path)} - list commits page {page}")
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
                skill_dir,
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
                skill_dir,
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
                    return fetch_skill_dir_history_from_local_git(
                        skill_dir,
                        local_git=local_git,
                        api_url=api_url,
                        reporter=reporter,
                    )
                except Exception as exc:
                    if is_git_clone_timeout(exc):
                        raise
                    summary = make_summary(
                        skill_dir,
                        status="error",
                        error=(
                            "local git dir history failed after GitHub returned "
                            f"no commits: {type(exc).__name__}: {exc}"
                        )[:1000],
                    )
                    summary["history_source"] = "local_git_dir_history"
                    return {"summary": summary, "patches": []}
            summary = make_summary(skill_dir, status="no_commits")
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
            patch_row, detail_requests, detail_file_pages = fetch_commit_dir_patch_row(
                skill_dir,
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
            patches.append(patch_row)
            if patch_row.get("patch_present"):
                patch_count += 1
            if not patch_row.get("all_patches_present"):
                missing_patch_count += 1

        if "next" not in result["links"]:
            break
        page += 1

    summary = make_summary(
        skill_dir,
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
    summary["history_source"] = "github_commits_api"
    return {"summary": summary, "patches": patches}


def reset_cache_db(path: Path) -> None:
    for suffix in ("", "-wal", "-shm"):
        current_path = Path(str(path) + suffix)
        if current_path.exists():
            current_path.unlink()


def ensure_cache_disk_space(path: Path) -> None:
    usage = shutil.disk_usage(existing_disk_path(path.parent))
    if usage.free >= MIN_CACHE_FREE_BYTES:
        return
    raise SystemExit(
        f"Cache SQLite path {path} is on a filesystem with only "
        f"{format_bytes(usage.free)} free. Use --cache-dir {DEFAULT_CACHE_DIR} "
        f"or --cache-db {DEFAULT_CACHE_DIR / 'skill_dir_commit_history_cache.sqlite'}."
    )


def open_cache_db(path: Path) -> sqlite3.Connection:
    ensure_cache_disk_space(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(path)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode = WAL")
    conn.execute("PRAGMA synchronous = NORMAL")
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS skill_dir_scan (
            repo_name TEXT NOT NULL,
            default_branch TEXT NOT NULL,
            skill_dir_path TEXT NOT NULL,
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
            skill_dir_json TEXT NOT NULL,
            checked_at TEXT NOT NULL,
            PRIMARY KEY (repo_name, default_branch, skill_dir_path)
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS skill_dir_commit_patches (
            repo_name TEXT NOT NULL,
            default_branch TEXT NOT NULL,
            skill_dir_path TEXT NOT NULL,
            commit_sha TEXT NOT NULL,
            patch_present INTEGER NOT NULL,
            patch_json TEXT NOT NULL,
            fetched_at TEXT NOT NULL,
            PRIMARY KEY (repo_name, default_branch, skill_dir_path, commit_sha)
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
    conn.execute("CREATE INDEX IF NOT EXISTS idx_skill_dir_scan_status ON skill_dir_scan(status)")
    conn.execute(
        """
        CREATE INDEX IF NOT EXISTS idx_skill_dir_commit_patches_repo_dir
        ON skill_dir_commit_patches(repo_name, default_branch, skill_dir_path)
        """
    )
    conn.execute(
        """
        CREATE INDEX IF NOT EXISTS idx_skill_dir_commit_patches_patch_present
        ON skill_dir_commit_patches(patch_present)
        """
    )
    conn.commit()
    return conn


def iter_skill_dir_rows(
    path: Path,
    cached_keys: set[tuple[str, str, str]],
    *,
    limit: int | None,
) -> Iterable[dict[str, Any]]:
    yielded = 0
    seen: set[tuple[str, str, str]] = set()
    for skill_dir in read_jsonl(path):
        key = skill_dir_key(skill_dir)
        repo_name, _, _ = key
        if not repo_name:
            continue
        if key in seen or key in cached_keys:
            continue
        seen.add(key)
        skill_dir = dict(skill_dir)
        skill_dir["skill_dir_path"] = key[2]
        yield skill_dir
        yielded += 1
        if limit is not None and yielded >= limit:
            break


def count_pending_skill_dirs(
    path: Path,
    cached_keys: set[tuple[str, str, str]],
    *,
    limit: int | None,
) -> int:
    return sum(1 for _ in iter_skill_dir_rows(path, cached_keys, limit=limit))


def build_repo_progress_state(
    path: Path,
    cached_keys: set[tuple[str, str, str]],
) -> tuple[dict[str, int], dict[str, int], dict[str, str], set[str]]:
    discovered_counts: dict[str, int] = {}
    scanned_counts: dict[str, int] = {}
    default_branches: dict[str, str] = {}
    seen: set[tuple[str, str, str]] = set()

    for skill_dir in read_jsonl(path):
        key = skill_dir_key(skill_dir)
        repo_name, default_branch, _ = key
        if not repo_name or key in seen:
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


def load_cached_dir_keys(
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
        SELECT repo_name, default_branch, skill_dir_path, status, missing_patch_count, summary_json
        FROM skill_dir_scan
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
            if status == "no_commits" and history_source not in LOCAL_NO_COMMITS_HISTORY_SOURCES:
                continue
            if status == "error" and history_source == "local_git_dir_history":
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
        FROM skill_dir_scan
        """
    ).fetchone()
    return (
        int(scan_row[0] or 0),
        int(scan_row[1] or 0),
        int(scan_row[2] or 0),
        int(scan_row[3] or 0),
    )


def cache_counts_from_db(path: Path) -> tuple[int, int, int, int]:
    if not path.exists():
        raise SystemExit(f"Cache DB does not exist: {path}")
    conn = sqlite3.connect(f"file:{path}?mode=ro", uri=True)
    try:
        return cache_counts(conn)
    finally:
        conn.close()


def utf8_json_size(value: str) -> int:
    return len(value.encode("utf-8"))


def patch_text_may_exceed_sqlite_json_limit(value: str) -> bool:
    return len(value) * 6 >= MAX_SQLITE_PATCH_JSON_BYTES


def patch_row_has_very_large_patch_text(patch_row: dict[str, Any]) -> bool:
    patch = patch_row.get("patch")
    if isinstance(patch, str) and patch_text_may_exceed_sqlite_json_limit(patch):
        return True
    changed_files = patch_row.get("changed_files")
    if not isinstance(changed_files, list):
        return False
    return any(
        isinstance(file_record, dict)
        and isinstance(file_record.get("patch"), str)
        and patch_text_may_exceed_sqlite_json_limit(file_record["patch"])
        for file_record in changed_files
    )


def omit_patch_texts_for_cache(patch_row: dict[str, Any]) -> dict[str, Any]:
    row = dict(patch_row)
    omitted = False

    if isinstance(row.get("patch"), str):
        row["patch"] = None
        omitted = True

    changed_files = row.get("changed_files")
    if isinstance(changed_files, list):
        cached_files: list[dict[str, Any]] = []
        for file_record in changed_files:
            if not isinstance(file_record, dict):
                continue
            cached_file = dict(file_record)
            if isinstance(cached_file.get("patch"), str):
                cached_file["patch"] = None
                cached_file["patch_present"] = False
                cached_file["patch_missing_reason"] = PATCH_CACHE_OMITTED_REASON
                omitted = True
            cached_files.append(cached_file)
        row["changed_files"] = cached_files
    else:
        cached_files = []

    if omitted:
        missing_file_patch_count = sum(
            1 for file_record in cached_files if not file_record.get("patch_present")
        )
        any_file_patch_present = any(
            file_record.get("patch_present") for file_record in cached_files
        )
        any_patch_present = isinstance(row.get("patch"), str) or any_file_patch_present
        if row.get("patch_format") == "git_dir_diff":
            all_patches_present = isinstance(row.get("patch"), str)
        else:
            all_patches_present = bool(cached_files) and missing_file_patch_count == 0

        row["patch_present"] = any_patch_present
        row["all_patches_present"] = all_patches_present
        row["missing_file_patch_count"] = missing_file_patch_count
        row["patch_missing_reason"] = None if all_patches_present else PATCH_CACHE_OMITTED_REASON
        row["patch_cache_omitted_reason"] = PATCH_CACHE_OMITTED_REASON

    return row


def minimal_patch_row_for_cache(patch_row: dict[str, Any]) -> dict[str, Any]:
    keep_keys = (
        "repo_id",
        "repo_name",
        "github_full_name",
        "default_branch",
        "stargazers_count",
        "skill_dir_path",
        "skill_dir_url",
        "skill_file_paths",
        "skill_file_urls",
        "complete_file_count",
        "commit_sha",
        "commit_html_url",
        "commit_api_url",
        "parents",
        "message",
        "committed_at",
        "changed_file_count",
        "patch_source",
        "patch_format",
        "commit_list_page",
        "commit_file_pages",
        "history_source",
        "fetched_at",
    )
    row = {key: patch_row.get(key) for key in keep_keys if key in patch_row}
    row.update(
        {
            "changed_files": [],
            "changed_files_omitted_reason": PATCH_CACHE_OMITTED_REASON,
            "missing_file_patch_count": int(patch_row.get("changed_file_count") or 0),
            "patch": None,
            "patch_present": False,
            "all_patches_present": False,
            "patch_missing_reason": PATCH_CACHE_OMITTED_REASON,
            "patch_cache_omitted_reason": PATCH_CACHE_OMITTED_REASON,
        }
    )
    return row


def patch_row_cache_json(patch_row: dict[str, Any]) -> tuple[dict[str, Any], str]:
    cached_row = (
        omit_patch_texts_for_cache(patch_row)
        if patch_row_has_very_large_patch_text(patch_row)
        else patch_row
    )
    patch_json = json.dumps(cached_row, sort_keys=True)
    if utf8_json_size(patch_json) <= MAX_SQLITE_PATCH_JSON_BYTES:
        return cached_row, patch_json

    cached_row = omit_patch_texts_for_cache(patch_row)
    patch_json = json.dumps(cached_row, sort_keys=True)
    if utf8_json_size(patch_json) <= MAX_SQLITE_PATCH_JSON_BYTES:
        return cached_row, patch_json

    cached_row = minimal_patch_row_for_cache(patch_row)
    patch_json = json.dumps(cached_row, sort_keys=True)
    if utf8_json_size(patch_json) > MAX_SQLITE_PATCH_JSON_BYTES:
        raise OverflowError("minimal patch cache row exceeds SQLite text limit")
    return cached_row, patch_json


def cache_history_result(
    conn: sqlite3.Connection,
    *,
    skill_dir: dict[str, Any],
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
            not existing.get("all_patches_present")
            and patch_row.get("all_patches_present")
        ):
            patch_by_commit[commit_sha] = patch_row
    patches_with_json: list[tuple[dict[str, Any], str]] = []
    for patch_row in patch_by_commit.values():
        cached_patch_row, patch_json = patch_row_cache_json(patch_row)
        patches_with_json.append((cached_patch_row, patch_json))
    patches = [cached_patch_row for cached_patch_row, _ in patches_with_json]
    summary["patch_count"] = sum(1 for patch_row in patches if patch_row.get("patch_present"))
    summary["missing_patch_count"] = sum(
        1 for patch_row in patches if not patch_row.get("all_patches_present")
    )
    repo_name, default_branch, skill_dir_path = skill_dir_key(skill_dir)
    conn.execute(
        """
        DELETE FROM skill_dir_commit_patches
        WHERE repo_name = ? AND default_branch = ? AND skill_dir_path = ?
        """,
        (repo_name, default_branch, skill_dir_path),
    )
    for patch_row, patch_json in patches_with_json:
        commit_sha = str(patch_row.get("commit_sha") or "")
        if not commit_sha:
            continue
        conn.execute(
            """
            INSERT INTO skill_dir_commit_patches (
                repo_name,
                default_branch,
                skill_dir_path,
                commit_sha,
                patch_present,
                patch_json,
                fetched_at
            )
            VALUES (?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(repo_name, default_branch, skill_dir_path, commit_sha)
            DO UPDATE SET
                patch_present = excluded.patch_present,
                patch_json = excluded.patch_json,
                fetched_at = excluded.fetched_at
            """,
            (
                repo_name,
                default_branch,
                skill_dir_path,
                commit_sha,
                1 if patch_row.get("patch_present") else 0,
                patch_json,
                str(patch_row.get("fetched_at") or iso_now()),
            ),
        )

    conn.execute(
        """
        INSERT INTO skill_dir_scan (
            repo_name,
            default_branch,
            skill_dir_path,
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
            skill_dir_json,
            checked_at
        )
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(repo_name, default_branch, skill_dir_path) DO UPDATE SET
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
            skill_dir_json = excluded.skill_dir_json,
            checked_at = excluded.checked_at
        """,
        (
            repo_name,
            default_branch,
            skill_dir_path,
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
            json.dumps(skill_dir, sort_keys=True),
            str(summary.get("checked_at") or iso_now()),
        ),
    )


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
    if args.disable_local_git_fallback or args.full_clone_dir_threshold <= 0:
        return {}

    skip_full_clone_repos = skip_full_clone_repos or set()
    size_limit_kb = args.full_clone_max_size_mb * 1024
    candidates = [
        repo_name
        for repo_name, dir_count in sorted(repo_discovered_counts.items())
        if dir_count > args.full_clone_dir_threshold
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


def scan_skill_dirs(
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
    cached_keys = load_cached_dir_keys(
        db_path,
        retry_failed=args.retry_failed,
        retry_missing_patches=args.retry_missing_patches,
    )
    skip_full_clone_repos: set[str] = set()
    if args.retry_missing_patches:
        completed_repo_cached_keys = load_cached_dir_keys(
            db_path,
            retry_failed=args.retry_failed,
            retry_missing_patches=False,
        )
        _, _, _, cached_completed_repos = build_repo_progress_state(
            args.skill_complete_file_urls_input,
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
    ) = build_repo_progress_state(args.skill_complete_file_urls_input, cached_keys)
    total_repos = len(repo_discovered_counts)
    completed_repo_count = len(completed_repos)
    pending_count = count_pending_skill_dirs(
        args.skill_complete_file_urls_input,
        cached_keys,
        limit=args.limit_dirs,
    )
    total_cached, ok_cached, patch_count_cached, missing_patch_count_cached = cache_counts(conn)
    progress.update(
        phase_task,
        description=(
            "Current step - fetching directory commit patches "
            f"({total_cached:,} cached skill dirs, {pending_count:,} pending skill dirs, "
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
            "Full clone large-skill-dir repos selected: "
            f"{len(full_clone_repos):,} repo(s), "
            f"threshold > {args.full_clone_dir_threshold:,} dirs, "
            f"max {args.full_clone_max_size_mb:,} MiB"
        )
    local_git = None
    if not args.disable_local_git_fallback:
        local_git = SkillDirLocalGitFallback(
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
    skill_dir_iter = iter(
        iter_skill_dir_rows(
            args.skill_complete_file_urls_input,
            cached_keys,
            limit=args.limit_dirs,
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
        f"Fetch dir commit patches - 0/{pending_count:,} skill dirs",
        total=pending_count,
    )
    token_task = progress.add_task(f"Tokens - {token_pool.status_summary()}", total=None)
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
            progress.update(worker_tasks[index], description=f"Worker {index + 1} - {description}")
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
                skill_dir = next(skill_dir_iter)
            except StopIteration:
                return
            future = executor.submit(
                fetch_skill_dir_history,
                skill_dir,
                token_pool=token_pool,
                api_url=args.github_api_url,
                timeout=args.github_timeout,
                retries=args.github_retries,
                request_delay=args.github_request_delay,
                local_git=local_git,
                worker_status=worker_status,
            )
            pending[future] = skill_dir
            submitted += 1

    try:
        with futures.ThreadPoolExecutor(max_workers=worker_count) as executor:
            submit_until_full(executor)
            while pending:
                done, _ = futures.wait(pending, timeout=0.5, return_when=futures.FIRST_COMPLETED)
                if not done:
                    update_worker_tasks()
                    continue
                for future in done:
                    skill_dir = pending.pop(future)
                    repo_name, _, skill_dir_path = skill_dir_key(skill_dir)
                    try:
                        result = future.result()
                    except Exception as exc:
                        if is_git_clone_timeout(exc):
                            for pending_future in pending:
                                pending_future.cancel()
                            raise
                        summary = make_summary(
                            skill_dir,
                            status="error",
                            error=f"worker exception: {type(exc).__name__}: {exc}",
                        )
                        result = {"summary": summary, "patches": []}
                    cache_history_result(conn, skill_dir=skill_dir, result=result)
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
                                f"{current_repo_scanned:,}/{current_repo_total:,} dirs"
                            ),
                        )
                        progress.update(
                            scan_task,
                            description=(
                                "Fetch dir commit patches - "
                                f"{completed:,}/{pending_count:,} skill dirs, "
                                f"{patch_count:,} commit rows with patches, "
                                f"{missing_patch_count:,} incomplete rows"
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
        FROM skill_dir_commit_patches
        ORDER BY repo_name, default_branch, skill_dir_path, commit_sha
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
        FROM skill_dir_scan
        ORDER BY repo_name, default_branch, skill_dir_path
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
        description="Current step - writing directory commit patch and summary JSONL outputs",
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
    cached_skill_dir_count: int,
    ok_skill_dir_count: int,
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
            "input_path": str(args.skill_complete_file_urls_input),
            "cache_dir": str(cache_dir_path(args)),
            "cache_db_path": str(db_path),
            "repo_cache_dir": str(args.repo_cache_dir),
            "local_git_fallback_enabled": not args.disable_local_git_fallback,
            "full_clone_dir_threshold": args.full_clone_dir_threshold,
            "full_clone_max_size_mb": args.full_clone_max_size_mb,
            "cached_skill_dir_count": cached_skill_dir_count,
            "ok_skill_dir_count": ok_skill_dir_count,
            "patch_row_count": patch_row_count,
            "missing_patch_count": missing_patch_count,
            "patches_written": patches_written,
            "summaries_written": summaries_written,
            "patches_output": str(args.patches_output),
            "summary_output": str(args.summary_output),
            "granularity": "one row per skill directory and matching commit",
            "match_logic": [
                "list commits with path=<skill_dir_path> and sha=<default_branch>",
                "for root skill_dir_path, omit path and list default-branch commits",
                "fetch each commit detail",
                "match files where files[].filename or files[].previous_filename is under skill_dir_path",
                "store files[].patch when GitHub includes it",
                "fallback to local git diff for the matched skill directory when GitHub omits patches or commit files are capped",
                "for repos with skill directory count above full-clone threshold and GitHub size within full-clone max size, clone once and read directory history/diffs locally",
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
    if args.full_clone_dir_threshold < 0:
        raise SystemExit("--full-clone-dir-threshold cannot be negative.")
    if args.full_clone_max_size_mb < 1:
        raise SystemExit("--full-clone-max-size-mb must be at least 1.")
    if args.limit_dirs is not None and args.limit_dirs < 1:
        raise SystemExit("--limit-dirs must be at least 1.")
    if not args.write_cached_only and not args.skill_complete_file_urls_input.exists():
        raise SystemExit(
            f"--skill-complete-file-urls-input does not exist: "
            f"{args.skill_complete_file_urls_input}"
        )


def token_label(token: str) -> str:
    if len(token) <= 14:
        return "<short-token>"
    return f"{token[:8]}...{token[-6:]}"


def validate_github_tokens(
    tokens: list[str],
    *,
    api_url: str,
    timeout: int,
    request_delay: float,
    console: Console,
) -> list[str]:
    valid_tokens: list[str] = []
    skipped_records: list[dict[str, Any]] = []
    console.log(f"Checking {len(tokens):,} GitHub token(s) before repository requests")

    for index, token in enumerate(tokens, start=1):
        result = github_get_token_user(
            api_url,
            token,
            timeout=timeout,
            request_delay=request_delay,
        )
        status = str(result.get("status") or "error")
        if status == "ok":
            valid_tokens.append(token)
            continue

        if status in {"suspended", "bad_credentials"}:
            skipped_records.append(
                {
                    "index": index,
                    "status": status,
                    "http_status": result.get("http_status"),
                    "token": token_label(token),
                    "error": str(result.get("error") or "")[:200],
                }
            )
            continue

        valid_tokens.append(token)
        console.log(
            "Keeping GitHub token "
            f"{index}/{len(tokens)} after validation status {status}; "
            "runtime request handling will manage it."
        )

    for record in skipped_records[:20]:
        console.log(
            "Skipping GitHub token "
            f"{record['index']}/{len(tokens)} ({record['token']}): "
            f"{record['status']} http={record['http_status']}"
        )
    if len(skipped_records) > 20:
        console.log(
            f"{len(skipped_records) - 20:,} additional unusable token(s) omitted from log"
        )

    if not valid_tokens:
        raise SystemExit("No usable GitHub tokens remain after validation.")

    if skipped_records:
        console.log(
            f"Using {len(valid_tokens):,} GitHub token(s); "
            f"isolated {len(skipped_records):,} suspended/bad token(s)."
        )
    return valid_tokens


def main() -> None:
    args = parse_args()
    validate_args(args)
    console = Console()

    tokens: list[str] = []
    if args.write_cached_only:
        console.log(
            "Cached output only: skipping GitHub token validation, scanning, and git fallback"
        )
        if args.force_github:
            console.log("--force-github ignored because --write-cached-only is set")
        input_rows = (
            count_jsonl_rows(args.skill_complete_file_urls_input)
            if args.skill_complete_file_urls_input.exists()
            else 0
        )
        console.log(
            f"Input: {args.skill_complete_file_urls_input} "
            f"({input_rows:,} rows if present)"
        )
    else:
        tokens = load_github_tokens(args)
        loaded_token_count = len(tokens)
        tokens = validate_github_tokens(
            tokens,
            api_url=args.github_api_url,
            timeout=args.github_timeout,
            request_delay=args.github_request_delay,
            console=console,
        )
        input_rows = count_jsonl_rows(args.skill_complete_file_urls_input)
        console.log(
            f"Input: {args.skill_complete_file_urls_input} ({input_rows:,} rows); "
            f"using {len(tokens):,}/{loaded_token_count:,} GitHub token(s)"
        )
    console.log(f"Cache DB: {cache_db_path(args)}")
    if not args.write_cached_only:
        if args.disable_local_git_fallback:
            console.log("Local git fallback: disabled")
        else:
            console.log(f"Local git fallback repo cache: {args.repo_cache_dir}")
            if args.full_clone_dir_threshold > 0:
                console.log(
                    "Full clone strategy: "
                    f"repo skill_dir_count > {args.full_clone_dir_threshold:,}, "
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
        if args.write_cached_only:
            db_path = cache_db_path(args)
            cached_count, ok_count, patch_count, missing_patch_count = cache_counts_from_db(
                db_path
            )
            progress.update(
                phase_task,
                description=(
                    "Current step - writing cached outputs "
                    f"({cached_count:,} cached skill dirs)"
                ),
            )
        else:
            db_path, cached_count, ok_count, patch_count, missing_patch_count = scan_skill_dirs(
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
            cached_skill_dir_count=cached_count,
            ok_skill_dir_count=ok_count,
            patch_row_count=patch_count,
            missing_patch_count=missing_patch_count,
            patches_written=patches_written,
            summaries_written=summaries_written,
        )
        progress.update(phase_task, description="Current step - done")

    console.print(
        (
            f"Wrote {patches_written:,} directory commit patch rows to {args.patches_output}; "
            f"wrote {summaries_written:,} summaries to {args.summary_output}"
        ),
        style="bold green",
    )


if __name__ == "__main__":
    main()
