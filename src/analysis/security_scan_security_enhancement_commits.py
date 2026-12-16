#!/usr/bin/env python3

from __future__ import annotations

import argparse
import csv
import fcntl
import hashlib
import json
import os
import re
import selectors
import shlex
import shutil
import sqlite3
import subprocess
import time
from collections import Counter, defaultdict
from contextlib import contextmanager
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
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

import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "collection"))
from collect_skill_commit_history import DEFAULT_GITHUB_TOKEN_FILE, load_github_tokens, read_jsonl


ROOT = Path(__file__).resolve().parents[2]
DATA_ROOT = ROOT / "results/cache"
DEFAULT_ANNOTATIONS_INPUT = ROOT / "data/rqs/final_pattern_motivation_label_results.jsonl"
DEFAULT_CACHE_DIR = DATA_ROOT / "security-enhancement-scan"
DEFAULT_CACHE_DB = DEFAULT_CACHE_DIR / "security_enhancement_scan_cache.sqlite"
DEFAULT_REPO_CACHE_DIR = DATA_ROOT / "skill-commit-history" / "repo-cache"
DEFAULT_EXTRA_REPO_CACHE_DIRS = [DEFAULT_CACHE_DIR / "repo-cache"]
DEFAULT_MATERIALIZED_DIR = DEFAULT_CACHE_DIR / "materialized"
DEFAULT_OUTPUT_DIR = ROOT / "results/security"

WHY_TARGET = "Security Enhancement"
EXCLUDED_COMMIT_KEYS = {
    "\t".join(
        (
            "department-of-veterans-affairs/vets-design-system-documentation",
            "main",
            ".claude/skills/doc-queue",
            "a6db4955e87ab2ede192ae9eae59449e4f9e5d74",
        )
    )
}
SEVERITY_WEIGHTS = {
    "critical": 10.0,
    "high": 5.0,
    "medium": 2.0,
    "warning": 2.0,
    "low": 1.0,
    "note": 0.25,
    "info": 0.25,
    "informational": 0.25,
    "none": 0.0,
}

DEFAULT_SCANNERS = {
    "cisco": "skill-scanner scan {target_dir} --format json --output-json {output_json} --lenient",
    "snyk": "snyk-agent-scan scan {target_dir} --skills --json --no-bootstrap > {output_json}",
    "openclaw": "openclaw skills verify {target_dir} --json --output {output_json}",
}


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description='Scan Security Enhancement skill commits before and after the commit.')
    parser.add_argument("--annotations-input", type=Path, default=DEFAULT_ANNOTATIONS_INPUT)
    parser.add_argument("--cache-db", type=Path, default=DEFAULT_CACHE_DB)
    parser.add_argument("--repo-cache-dir", type=Path, default=DEFAULT_REPO_CACHE_DIR)
    parser.add_argument("--materialized-dir", type=Path, default=DEFAULT_MATERIALIZED_DIR)
    parser.add_argument("--output-dir", type=Path, default=DEFAULT_OUTPUT_DIR)
    parser.add_argument(
        "--stage",
        choices=("all", "select", "materialize", "scan", "delta"),
        default="all",
        help="Pipeline stage to run. Default: all.",
    )
    parser.add_argument("--limit-commits", type=int)
    parser.add_argument(
        "--limit-skills",
        type=int,
        help="Keep all selected commits from the first N distinct skill dirs after filtering.",
    )
    parser.add_argument("--limit-repos", type=int)
    parser.add_argument("--github-token")
    parser.add_argument("--github-token-file", type=Path, default=DEFAULT_GITHUB_TOKEN_FILE)
    parser.add_argument("--git-clone-base-url", default="https://github.com")
    parser.add_argument("--git-timeout", type=int, default=900)
    parser.add_argument(
        "--existing-repo-root",
        action="append",
        type=Path,
        default=[],
        help=(
            "Optional root containing already cloned repos. Checked before --repo-cache-dir. "
            "Both owner/repo and owner__repo layouts are supported."
        ),
    )
    parser.add_argument(
        "--extra-repo-cache-dir",
        action="append",
        type=Path,
        default=None,
        help=(
            "Additional repo cache directory checked before cloning. "
            f"Default: {DEFAULT_EXTRA_REPO_CACHE_DIRS[0]}."
        ),
    )
    parser.add_argument("--no-clone-missing", action="store_true")
    parser.add_argument(
        "--only-clone",
        action="store_true",
        help="Only ensure selected repositories are available in the local repo cache, then exit.",
    )
    parser.add_argument("--retry-failed-materialization", action="store_true")
    parser.add_argument("--retry-failed-scans", action="store_true")
    parser.add_argument(
        "--disable-default-scanners",
        action="store_true",
        help="Do not use built-in Cisco/Snyk/OpenClaw command templates.",
    )
    parser.add_argument(
        "--scanner",
        action="append",
        default=[],
        help=(
            "Scanner command template as name=command. Variables: {target_dir}, "
            "{output_json}, {stdout_path}, {stderr_path}, {side}, {repo_name}, "
            "{skill_dir_path}, {commit_sha}. Values are shell-quoted."
        ),
    )
    parser.add_argument("--scanner-workers", type=int, default=8)
    parser.add_argument("--scanner-timeout", type=int, default=600)
    parser.add_argument("--scanner-retries", type=int, default=1)
    parser.add_argument(
        "--scanner-request-interval",
        type=float,
        default=0.0,
        help="Minimum seconds between starting scanner subprocesses. Useful for API-backed scanners.",
    )
    parser.add_argument("--no-progress", action="store_true")
    args = parser.parse_args()
    if args.limit_commits is not None and args.limit_commits < 1:
        raise SystemExit("--limit-commits must be >= 1")
    if args.limit_skills is not None and args.limit_skills < 1:
        raise SystemExit("--limit-skills must be >= 1")
    if args.limit_repos is not None and args.limit_repos < 1:
        raise SystemExit("--limit-repos must be >= 1")
    if args.scanner_workers < 1:
        raise SystemExit("--scanner-workers must be >= 1")
    if args.scanner_request_interval < 0:
        raise SystemExit("--scanner-request-interval must be >= 0")
    if args.extra_repo_cache_dir is None:
        args.extra_repo_cache_dir = list(DEFAULT_EXTRA_REPO_CACHE_DIRS)
    return args


def iso_now() -> str:
    return datetime.now(UTC).isoformat().replace("+00:00", "Z")


def sha1_text(value: str, length: int = 12) -> str:
    return hashlib.sha1(value.encode("utf-8")).hexdigest()[:length]


def safe_name(value: str, *, max_length: int = 120) -> str:
    cleaned = re.sub(r"[^A-Za-z0-9._-]+", "__", value.strip("/"))
    cleaned = cleaned.strip("._-") or "root"
    if len(cleaned) <= max_length:
        return cleaned
    return f"{cleaned[: max_length - 15]}__{sha1_text(value)}"


def commit_key(row: dict[str, Any]) -> str:
    return "\t".join(
        (
            str(row.get("repo_name") or ""),
            str(row.get("default_branch") or ""),
            str(row.get("skill_dir_path") or ""),
            str(row.get("commit_sha") or ""),
        )
    )


def skill_key(row: dict[str, Any]) -> tuple[str, str, str]:
    return (
        str(row.get("repo_name") or ""),
        str(row.get("default_branch") or ""),
        str(row.get("skill_dir_path") or ""),
    )


def scanner_command_hash(scanner: str, template: str) -> str:
    return hashlib.sha256(f"{scanner}\n{template}".encode("utf-8")).hexdigest()


def make_progress(disabled: bool) -> Progress:
    return Progress(
        SpinnerColumn(),
        TextColumn("[progress.description]{task.description}"),
        BarColumn(),
        MofNCompleteColumn(),
        TimeElapsedColumn(),
        TimeRemainingColumn(),
        disable=disabled,
        transient=False,
    )


def open_cache_db(path: Path) -> sqlite3.Connection:
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(path, timeout=60)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode = WAL")
    conn.execute("PRAGMA synchronous = NORMAL")
    conn.executescript(
        """
        CREATE TABLE IF NOT EXISTS selected_commits (
            commit_key TEXT PRIMARY KEY,
            repo_name TEXT NOT NULL,
            default_branch TEXT NOT NULL,
            skill_dir_path TEXT NOT NULL,
            commit_sha TEXT NOT NULL,
            parent_sha TEXT,
            row_json TEXT NOT NULL,
            selected_at TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS repo_cache (
            repo_name TEXT PRIMARY KEY,
            repo_path TEXT,
            source TEXT,
            status TEXT NOT NULL,
            error TEXT,
            updated_at TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS materializations (
            commit_key TEXT PRIMARY KEY,
            status TEXT NOT NULL,
            before_dir TEXT,
            after_dir TEXT,
            before_skill_dir TEXT,
            after_skill_dir TEXT,
            error TEXT,
            updated_at TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS scanner_runs (
            scanner TEXT NOT NULL,
            commit_key TEXT NOT NULL,
            side TEXT NOT NULL,
            command_hash TEXT NOT NULL,
            command TEXT NOT NULL,
            status TEXT NOT NULL,
            exit_code INTEGER,
            output_json TEXT,
            stdout_path TEXT,
            stderr_path TEXT,
            duration_seconds REAL,
            error TEXT,
            updated_at TEXT NOT NULL,
            PRIMARY KEY (scanner, commit_key, side, command_hash)
        );
        CREATE TABLE IF NOT EXISTS delta_results (
            commit_key TEXT PRIMARY KEY,
            status TEXT NOT NULL,
            verdict TEXT,
            row_json TEXT NOT NULL,
            updated_at TEXT NOT NULL
        );
        """
    )
    conn.commit()
    return conn


def write_csv(path: Path, rows: list[dict[str, Any]], fieldnames: list[str] | None = None) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    if fieldnames is None:
        fieldnames = []
        for row in rows:
            for key in row:
                if key not in fieldnames:
                    fieldnames.append(key)
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=fieldnames)
        writer.writeheader()
        for row in rows:
            writer.writerow({key: csv_value(row.get(key)) for key in fieldnames})


def csv_value(value: Any) -> Any:
    if isinstance(value, (dict, list, tuple, set)):
        return json.dumps(value, ensure_ascii=False, sort_keys=True)
    return value


def write_json(path: Path, payload: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temp = path.with_suffix(path.suffix + ".tmp")
    temp.write_text(json.dumps(payload, ensure_ascii=False, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    temp.replace(path)


def write_jsonl(path: Path, rows: list[dict[str, Any]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8") as handle:
        for row in rows:
            handle.write(json.dumps(row, ensure_ascii=False, sort_keys=True))
            handle.write("\n")


def why_values(value: Any) -> list[str]:
    if isinstance(value, str):
        return [value.strip()] if value.strip() else []
    if isinstance(value, list):
        return [str(item).strip() for item in value if str(item).strip()]
    return []


def has_security_enhancement(value: Any) -> bool:
    target = WHY_TARGET.lower()
    return any(target in item.lower() for item in why_values(value))


def select_security_commits(args: argparse.Namespace, conn: sqlite3.Connection) -> list[dict[str, Any]]:
    selected: dict[str, dict[str, Any]] = {}
    scanned_rows = 0
    component_hits = 0
    excluded_commits = 0

    for row in read_jsonl(args.annotations_input):
        scanned_rows += 1
        hits = []
        for change in row.get("changed_components") or []:
            if not isinstance(change, dict):
                continue
            if not has_security_enhancement(change.get("why")):
                continue
            component_hits += 1
            hits.append(
                {
                    "component": change.get("component"),
                    "subcomponent": change.get("subcomponent"),
                    "file_scope": change.get("file_scope"),
                    "files": change.get("files"),
                }
            )
        if not hits:
            continue

        item = {
            "repo_name": row.get("repo_name"),
            "default_branch": row.get("default_branch") or "",
            "skill_dir_path": row.get("skill_dir_path") or "",
            "commit_sha": row.get("commit_sha"),
            "parent_sha": row.get("parent_sha"),
            "committed_at": row.get("committed_at"),
            "message": row.get("message"),
            "security_enhancement_component_count": len(hits),
            "security_components": sorted({str(hit.get("component") or "unknown") for hit in hits}),
            "security_subcomponents": sorted(
                {
                    f"{hit.get('component')}.{hit.get('subcomponent')}"
                    for hit in hits
                    if hit.get("subcomponent") is not None
                }
            ),
            "has_skill_main_change": any(hit.get("file_scope") == "skill_main" for hit in hits),
            "has_auxiliary_change": any(hit.get("file_scope") == "auxiliary" for hit in hits),
            "security_component_hits": hits,
        }
        key = commit_key(item)
        if key in EXCLUDED_COMMIT_KEYS:
            excluded_commits += 1
            continue
        if key in selected:
            existing = selected[key]
            existing["security_enhancement_component_count"] += len(hits)
            existing["security_component_hits"].extend(hits)
            existing["security_components"] = sorted(
                set(existing["security_components"]) | set(item["security_components"])
            )
            existing["security_subcomponents"] = sorted(
                set(existing["security_subcomponents"]) | set(item["security_subcomponents"])
            )
            existing["has_skill_main_change"] = existing["has_skill_main_change"] or item["has_skill_main_change"]
            existing["has_auxiliary_change"] = existing["has_auxiliary_change"] or item["has_auxiliary_change"]
        else:
            selected[key] = item

    rows = sorted(selected.values(), key=lambda item: (str(item["repo_name"]), str(item["skill_dir_path"]), str(item["commit_sha"])))
    if args.limit_skills is not None:
        kept_skills: set[tuple[str, str, str]] = set()
        limited_rows = []
        for row in rows:
            key = skill_key(row)
            if key not in kept_skills and len(kept_skills) >= args.limit_skills:
                continue
            kept_skills.add(key)
            limited_rows.append(row)
        rows = limited_rows
    if args.limit_commits is not None:
        rows = rows[: args.limit_commits]

    now = iso_now()
    conn.execute("DELETE FROM selected_commits")
    conn.executemany(
        """
        INSERT INTO selected_commits (
            commit_key, repo_name, default_branch, skill_dir_path,
            commit_sha, parent_sha, row_json, selected_at
        )
        VALUES (?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(commit_key) DO UPDATE SET
            row_json = excluded.row_json,
            selected_at = excluded.selected_at,
            parent_sha = excluded.parent_sha
        """,
        [
            (
                commit_key(row),
                str(row["repo_name"]),
                str(row["default_branch"]),
                str(row["skill_dir_path"]),
                str(row["commit_sha"]),
                str(row.get("parent_sha") or ""),
                json.dumps(row, ensure_ascii=False, sort_keys=True),
                now,
            )
            for row in rows
        ],
    )
    conn.commit()
    args.output_dir.mkdir(parents=True, exist_ok=True)
    write_csv(args.output_dir / "security_enhancement_commits.csv", rows)
    write_json(
        args.output_dir / "security_enhancement_selection_stats.json",
        {
            "generated_at": now,
            "annotations_input": str(args.annotations_input),
            "scanned_annotation_rows": scanned_rows,
            "security_enhancement_component_changes": component_hits,
            "excluded_skill_commits": excluded_commits,
            "excluded_commit_keys": sorted(EXCLUDED_COMMIT_KEYS),
            "selected_skill_commits": len(rows),
            "selected_skills": len({skill_key(row) for row in rows}),
            "limit_skills": args.limit_skills,
            "limit_commits": args.limit_commits,
        },
    )
    return rows


def load_selected_commits(conn: sqlite3.Connection, limit: int | None = None) -> list[dict[str, Any]]:
    rows = []
    for db_row in conn.execute("SELECT row_json FROM selected_commits ORDER BY repo_name, skill_dir_path, commit_sha"):
        payload = json.loads(db_row["row_json"])
        rows.append(payload)
        if limit is not None and len(rows) >= limit:
            break
    return rows


def repo_cache_path(repo_name: str, repo_cache_dir: Path) -> Path:
    digest = hashlib.sha1(repo_name.encode("utf-8")).hexdigest()[:12]
    safe_repo = re.sub(r"[^A-Za-z0-9_.-]+", "__", repo_name)
    return repo_cache_dir / f"{safe_repo}__{digest}"


def find_existing_repo(repo_name: str, roots: list[Path]) -> Path | None:
    candidates = []
    owner, _, repo = repo_name.partition("/")
    normal_cache_path = repo_cache_path(repo_name, Path(""))
    for root in roots:
        candidates.extend(
            [
                root / owner / repo,
                root / f"{owner}__{repo}",
                root / normal_cache_path,
                root / f"{normal_cache_path.name}__full",
            ]
        )
    for candidate in candidates:
        if (candidate / ".git").exists():
            return candidate
    return None


def public_clone_url(base_url: str, repo_name: str) -> str:
    return f"{base_url.rstrip('/')}/{repo_name}.git"


def load_optional_clone_token(args: argparse.Namespace) -> str | None:
    try:
        tokens = load_github_tokens(args)
    except SystemExit:
        return os.environ.get("GITHUB_TOKEN")
    return tokens[0] if tokens else os.environ.get("GITHUB_TOKEN")


def git_auth_env(args: argparse.Namespace, token: str | None) -> dict[str, str]:
    env = {"GIT_TERMINAL_PROMPT": "0"}
    if not token:
        return env
    askpass = args.cache_db.parent / "git_askpass_github_token.sh"
    askpass.parent.mkdir(parents=True, exist_ok=True)
    if not askpass.exists():
        askpass.write_text(
            "#!/bin/sh\n"
            "case \"$1\" in\n"
            "  *Username*) printf '%s\\n' x-access-token ;;\n"
            "  *) printf '%s\\n' \"$GITHUB_TOKEN\" ;;\n"
            "esac\n",
            encoding="utf-8",
        )
        askpass.chmod(0o700)
    env.update(
        {
            "GIT_ASKPASS": str(askpass),
            "GITHUB_TOKEN": token,
        }
    )
    return env


@contextmanager
def git_clone_lock(repo_cache_dir: Path):
    repo_cache_dir.mkdir(parents=True, exist_ok=True)
    lock_path = repo_cache_dir / ".security_scan_git_clone.lock"
    with lock_path.open("w", encoding="utf-8") as handle:
        fcntl.flock(handle.fileno(), fcntl.LOCK_EX)
        try:
            yield lock_path
        finally:
            fcntl.flock(handle.fileno(), fcntl.LOCK_UN)


def run_subprocess(
    cmd: list[str],
    *,
    cwd: Path | None = None,
    timeout: int,
    stdout_path: Path | None = None,
    stderr_path: Path | None = None,
    env: dict[str, str] | None = None,
) -> subprocess.CompletedProcess[str]:
    stdout_handle = stdout_path.open("w", encoding="utf-8") if stdout_path else subprocess.PIPE
    stderr_handle = stderr_path.open("w", encoding="utf-8") if stderr_path else subprocess.PIPE
    run_env = os.environ.copy()
    if env:
        run_env.update(env)
    try:
        return subprocess.run(
            cmd,
            cwd=cwd,
            text=True,
            stdout=stdout_handle,
            stderr=stderr_handle,
            timeout=timeout,
            env=run_env,
            check=False,
        )
    finally:
        if stdout_path:
            stdout_handle.close()
        if stderr_path:
            stderr_handle.close()


CLONE_PROGRESS_PHASES = {
    "Counting objects": (5.0, 10.0),
    "Compressing objects": (15.0, 15.0),
    "Receiving objects": (30.0, 55.0),
    "Resolving deltas": (85.0, 10.0),
    "Filtering content": (95.0, 3.0),
    "Checking connectivity": (98.0, 1.0),
}
CLONE_PROGRESS_RE = re.compile(
    r"(?P<phase>Counting objects|Compressing objects|Receiving objects|Resolving deltas|Filtering content|Checking connectivity):"
    r"(?:\s+(?P<pct>\d{1,3})%)?"
)


def update_git_clone_progress(progress: Progress, task_id: int, repo_name: str, message: str) -> None:
    text = re.sub(r"\s+", " ", message.strip())
    if not text:
        return
    if text.startswith("Cloning into"):
        progress.update(task_id, total=100, completed=0, description=f"Git clone current - {repo_name} starting")
        return
    match = CLONE_PROGRESS_RE.search(text)
    if not match:
        return
    phase = match.group("phase")
    pct = int(match.group("pct") or 0)
    base, width = CLONE_PROGRESS_PHASES.get(phase, (0.0, 1.0))
    completed = min(99.0, base + width * max(0, min(100, pct)) / 100.0)
    suffix = f"{phase} {pct}%" if match.group("pct") else phase
    progress.update(task_id, total=100, completed=completed, description=f"Git clone current - {repo_name} {suffix}")


def run_git_clone_with_progress(
    cmd: list[str],
    *,
    timeout: int,
    env: dict[str, str] | None,
    progress: Progress | None,
    task_id: int | None,
    repo_name: str,
) -> subprocess.CompletedProcess[str]:
    run_env = os.environ.copy()
    if env:
        run_env.update(env)
    proc = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, env=run_env)
    selector = selectors.DefaultSelector()
    stdout_chunks: list[bytes] = []
    stderr_chunks: list[bytes] = []
    progress_buffer = ""
    timed_out = False
    deadline = time.monotonic() + timeout
    assert proc.stdout is not None
    assert proc.stderr is not None
    os.set_blocking(proc.stdout.fileno(), False)
    os.set_blocking(proc.stderr.fileno(), False)
    selector.register(proc.stdout, selectors.EVENT_READ, "stdout")
    selector.register(proc.stderr, selectors.EVENT_READ, "stderr")
    if progress is not None and task_id is not None:
        progress.update(task_id, total=100, completed=0, description=f"Git clone current - {repo_name} starting")
    try:
        while selector.get_map():
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                timed_out = True
                proc.kill()
                break
            events = selector.select(timeout=min(0.25, remaining))
            if not events and proc.poll() is not None:
                break
            for key, _ in events:
                stream = key.data
                try:
                    chunk = os.read(key.fileobj.fileno(), 8192)
                except BlockingIOError:
                    continue
                if not chunk:
                    selector.unregister(key.fileobj)
                    continue
                if stream == "stdout":
                    stdout_chunks.append(chunk)
                else:
                    stderr_chunks.append(chunk)
                    if progress is not None and task_id is not None:
                        progress_buffer += chunk.decode("utf-8", errors="replace")
                        parts = re.split(r"[\r\n]+", progress_buffer)
                        progress_buffer = parts.pop()[-1000:]
                        for part in parts:
                            update_git_clone_progress(progress, task_id, repo_name, part)
        returncode = proc.wait(timeout=5)
    finally:
        for fileobj in (proc.stdout, proc.stderr):
            try:
                selector.unregister(fileobj)
            except Exception:
                pass
        selector.close()
    if progress_buffer and progress is not None and task_id is not None:
        update_git_clone_progress(progress, task_id, repo_name, progress_buffer)
    if timed_out:
        stderr_chunks.append(f"\ngit clone timed out after {timeout} seconds\n".encode("utf-8"))
        returncode = proc.returncode if proc.returncode is not None else -9
    stdout = b"".join(stdout_chunks).decode("utf-8", errors="replace")
    stderr = b"".join(stderr_chunks).decode("utf-8", errors="replace")
    if progress is not None and task_id is not None:
        if returncode == 0:
            progress.update(task_id, total=100, completed=100, description=f"Git clone current - {repo_name} done")
        else:
            progress.update(task_id, description=f"Git clone current - {repo_name} failed")
    return subprocess.CompletedProcess(cmd, returncode, stdout, stderr)


def ensure_repo(
    *,
    repo_name: str,
    args: argparse.Namespace,
    conn: sqlite3.Connection,
    token: str | None,
    progress: Progress | None = None,
    clone_task_id: int | None = None,
) -> dict[str, Any]:
    cached = conn.execute("SELECT * FROM repo_cache WHERE repo_name = ?", (repo_name,)).fetchone()
    if cached and cached["status"] == "ok" and cached["repo_path"] and (Path(cached["repo_path"]) / ".git").exists():
        return {"repo_name": repo_name, "repo_path": cached["repo_path"], "status": "ok", "source": cached["source"]}

    lookup_roots = [*args.existing_repo_root, args.repo_cache_dir, *args.extra_repo_cache_dir]
    existing = find_existing_repo(repo_name, lookup_roots)
    if existing is not None:
        repo_path = existing
        source = "existing_or_repo_cache"
    else:
        repo_path = repo_cache_path(repo_name, args.repo_cache_dir)
        source = "cloned"

    status = "ok"
    error = None
    try:
        if not (repo_path / ".git").exists():
            if args.no_clone_missing:
                raise RuntimeError("repo missing and --no-clone-missing was set")
            with git_clone_lock(args.repo_cache_dir):
                existing_after_lock = find_existing_repo(repo_name, lookup_roots)
                if existing_after_lock is not None:
                    repo_path = existing_after_lock
                    source = "existing_or_repo_cache"
                elif not (repo_path / ".git").exists():
                    repo_path.parent.mkdir(parents=True, exist_ok=True)
                    clone_url = public_clone_url(args.git_clone_base_url, repo_name)
                    cmd = [
                        "git",
                        "clone",
                        "--progress",
                        "--no-checkout",
                        "--filter=blob:none",
                        "--no-tags",
                        clone_url,
                        str(repo_path),
                    ]
                    proc = run_git_clone_with_progress(
                        cmd,
                        timeout=args.git_timeout,
                        env=git_auth_env(args, token),
                        progress=progress,
                        task_id=clone_task_id,
                        repo_name=repo_name,
                    )
                    if proc.returncode != 0:
                        raise RuntimeError(f"git clone failed: {(proc.stderr or proc.stdout or '').strip()[:1000]}")
    except Exception as exc:
        status = "error"
        error = f"{type(exc).__name__}: {exc}"[:2000]

    conn.execute(
        """
        INSERT INTO repo_cache (repo_name, repo_path, source, status, error, updated_at)
        VALUES (?, ?, ?, ?, ?, ?)
        ON CONFLICT(repo_name) DO UPDATE SET
            repo_path = excluded.repo_path,
            source = excluded.source,
            status = excluded.status,
            error = excluded.error,
            updated_at = excluded.updated_at
        """,
        (repo_name, str(repo_path), source, status, error, iso_now()),
    )
    conn.commit()
    return {"repo_name": repo_name, "repo_path": str(repo_path), "status": status, "source": source, "error": error}


def ensure_commit(repo_path: Path, commit_sha: str, default_branch: str, timeout: int) -> None:
    if not commit_sha:
        raise RuntimeError("missing commit sha")
    proc = run_subprocess(["git", "-C", str(repo_path), "cat-file", "-e", f"{commit_sha}^{{commit}}"], timeout=timeout)
    if proc.returncode == 0:
        return
    fetch_specs = [commit_sha]
    if default_branch:
        fetch_specs.append(default_branch)
    for spec in fetch_specs:
        proc = run_subprocess(["git", "-C", str(repo_path), "fetch", "origin", spec, "--depth=1"], timeout=timeout)
        if proc.returncode == 0:
            proc2 = run_subprocess(["git", "-C", str(repo_path), "cat-file", "-e", f"{commit_sha}^{{commit}}"], timeout=timeout)
            if proc2.returncode == 0:
                return
    raise RuntimeError(f"commit not available in local repo: {commit_sha}")


def archive_skill_dir(
    *,
    repo_path: Path,
    commit_sha: str,
    skill_dir_path: str,
    extract_root: Path,
    timeout: int,
) -> Path:
    if extract_root.exists():
        shutil.rmtree(extract_root)
    extract_root.mkdir(parents=True, exist_ok=True)
    cmd = ["git", "-C", str(repo_path), "archive", "--format=tar", commit_sha]
    if skill_dir_path:
        cmd.append(skill_dir_path)
    p1 = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    p2 = subprocess.run(["tar", "-x", "-C", str(extract_root)], stdin=p1.stdout, stderr=subprocess.PIPE, timeout=timeout)
    if p1.stdout:
        p1.stdout.close()
    _, stderr = p1.communicate(timeout=timeout)
    if p1.returncode != 0:
        raise RuntimeError(f"git archive failed: {stderr.decode('utf-8', errors='replace')[:1000]}")
    if p2.returncode != 0:
        raise RuntimeError(f"tar extract failed: {p2.stderr.decode('utf-8', errors='replace')[:1000]}")
    target = extract_root / skill_dir_path if skill_dir_path else extract_root
    if not target.exists():
        raise RuntimeError(f"materialized skill_dir missing after archive: {target}")
    return target


def clone_repos_for_rows(args: argparse.Namespace, conn: sqlite3.Connection, rows: list[dict[str, Any]], progress: Progress) -> None:
    token = load_optional_clone_token(args)
    repos = sorted({str(row["repo_name"]) for row in rows if row.get("repo_name")})
    if args.limit_repos is not None:
        repos = repos[: args.limit_repos]
    task = progress.add_task("Clone/fetch repos - waiting", total=len(repos))
    clone_task = progress.add_task("Git clone current - idle", total=100)
    ok = 0
    err = 0
    for index, repo_name in enumerate(repos, start=1):
        progress.update(clone_task, total=100, completed=0, description="Git clone current - idle")
        progress.update(task, description=f"Clone/fetch repos - {index:,}/{len(repos):,} {repo_name}")
        result = ensure_repo(
            repo_name=repo_name,
            args=args,
            conn=conn,
            token=token,
            progress=progress,
            clone_task_id=clone_task,
        )
        if result.get("status") == "ok":
            ok += 1
        else:
            err += 1
        progress.update(
            task,
            advance=1,
            description=f"Clone/fetch repos - {index:,}/{len(repos):,}, ok {ok:,}, err {err:,}",
        )
    write_json(
        args.output_dir / "security_scan_repo_summary.json",
        {
            "generated_at": iso_now(),
            "selected_commits": len(rows),
            "repos_considered": len(repos),
            "repo_ok": ok,
            "repo_error": err,
            "limit_repos": args.limit_repos,
            "no_clone_missing": args.no_clone_missing,
            "repo_cache_dir": str(args.repo_cache_dir),
            "extra_repo_cache_dirs": [str(path) for path in args.extra_repo_cache_dir],
        },
    )


def materialize_rows(args: argparse.Namespace, conn: sqlite3.Connection, rows: list[dict[str, Any]], progress: Progress) -> None:
    repo_rows = {row["repo_name"]: conn.execute("SELECT * FROM repo_cache WHERE repo_name = ?", (row["repo_name"],)).fetchone() for row in rows}
    pending = []
    cached_ok = 0
    skipped_failed_cache = 0
    for row in rows:
        key = commit_key(row)
        cached = conn.execute("SELECT status FROM materializations WHERE commit_key = ?", (key,)).fetchone()
        if cached and cached["status"] == "ok":
            cached_ok += 1
            continue
        if cached and cached["status"] != "ok" and not args.retry_failed_materialization:
            skipped_failed_cache += 1
            continue
        pending.append(row)
    task = progress.add_task("Materialize skill dirs - waiting", total=len(pending))
    ok = 0
    err = 0
    for index, row in enumerate(pending, start=1):
        key = commit_key(row)
        repo_name = str(row["repo_name"])
        repo_cache = repo_rows.get(repo_name)
        status = "ok"
        error = None
        before_dir = after_dir = before_skill_dir = after_skill_dir = None
        try:
            if not repo_cache or repo_cache["status"] != "ok":
                raise RuntimeError(f"repo not available: {repo_name}")
            parent_sha = str(row.get("parent_sha") or "")
            commit_sha = str(row.get("commit_sha") or "")
            if not parent_sha:
                raise RuntimeError("missing parent_sha")
            repo_path = Path(repo_cache["repo_path"])
            ensure_commit(repo_path, parent_sha, str(row.get("default_branch") or ""), args.git_timeout)
            ensure_commit(repo_path, commit_sha, str(row.get("default_branch") or ""), args.git_timeout)
            base = args.materialized_dir / safe_name(repo_name) / safe_name(str(row.get("skill_dir_path") or "root")) / commit_sha
            before_dir_path = base / "before_tree"
            after_dir_path = base / "after_tree"
            before_skill = archive_skill_dir(
                repo_path=repo_path,
                commit_sha=parent_sha,
                skill_dir_path=str(row.get("skill_dir_path") or ""),
                extract_root=before_dir_path,
                timeout=args.git_timeout,
            )
            after_skill = archive_skill_dir(
                repo_path=repo_path,
                commit_sha=commit_sha,
                skill_dir_path=str(row.get("skill_dir_path") or ""),
                extract_root=after_dir_path,
                timeout=args.git_timeout,
            )
            before_dir = str(before_dir_path)
            after_dir = str(after_dir_path)
            before_skill_dir = str(before_skill)
            after_skill_dir = str(after_skill)
            (base / "materialization.json").write_text(
                json.dumps(
                    {
                        "status": "ok",
                        "repo_name": repo_name,
                        "skill_dir_path": row.get("skill_dir_path") or "",
                        "commit_sha": commit_sha,
                        "parent_sha": parent_sha,
                        "before_skill_dir": before_skill_dir,
                        "after_skill_dir": after_skill_dir,
                        "materialized_at": iso_now(),
                    },
                    ensure_ascii=False,
                    indent=2,
                    sort_keys=True,
                )
                + "\n",
                encoding="utf-8",
            )
            ok += 1
        except Exception as exc:
            status = "error"
            error = f"{type(exc).__name__}: {exc}"[:2000]
            err += 1
        conn.execute(
            """
            INSERT INTO materializations (
                commit_key, status, before_dir, after_dir,
                before_skill_dir, after_skill_dir, error, updated_at
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(commit_key) DO UPDATE SET
                status = excluded.status,
                before_dir = excluded.before_dir,
                after_dir = excluded.after_dir,
                before_skill_dir = excluded.before_skill_dir,
                after_skill_dir = excluded.after_skill_dir,
                error = excluded.error,
                updated_at = excluded.updated_at
            """,
            (key, status, before_dir, after_dir, before_skill_dir, after_skill_dir, error, iso_now()),
        )
        conn.commit()
        progress.update(
            task,
            advance=1,
            description=f"Materialize skill dirs - {index:,}/{len(pending):,}, ok {ok:,}, err {err:,}",
        )
    write_json(
        args.output_dir / "security_scan_materialization_summary.json",
        {
            "generated_at": iso_now(),
            "selected_commits": len(rows),
            "materialization_pending": len(pending),
            "materialization_cached_ok": cached_ok,
            "materialization_skipped_failed_cache": skipped_failed_cache,
            "materialization_ok": ok,
            "materialization_error": err,
            "retry_failed_materialization": args.retry_failed_materialization,
            "materialized_dir": str(args.materialized_dir),
        },
    )


def parse_scanners(args: argparse.Namespace) -> dict[str, str]:
    scanners = {} if args.disable_default_scanners else dict(DEFAULT_SCANNERS)
    for item in args.scanner:
        if "=" not in item:
            raise SystemExit(f"--scanner must be name=command, got: {item}")
        name, command = item.split("=", 1)
        name = name.strip()
        command = command.strip()
        if not name or not command:
            raise SystemExit(f"invalid --scanner value: {item}")
        scanners[name] = command
    return scanners


def scanner_output_paths(args: argparse.Namespace, row: dict[str, Any], scanner: str, side: str) -> dict[str, Path]:
    key_hash = sha1_text(commit_key(row), 16)
    base = args.output_dir / "scanner_runs" / key_hash / scanner / side
    return {
        "base": base,
        "output_json": base / "output.json",
        "stdout_path": base / "stdout.txt",
        "stderr_path": base / "stderr.txt",
    }


def format_scanner_command(template: str, variables: dict[str, str]) -> str:
    quoted = {key: shlex.quote(str(value)) for key, value in variables.items()}
    return template.format(**quoted)


def run_scanner_task(
    args: argparse.Namespace,
    row: dict[str, Any],
    materialization: sqlite3.Row,
    scanner: str,
    template: str,
    side: str,
) -> dict[str, Any]:
    paths = scanner_output_paths(args, row, scanner, side)
    paths["base"].mkdir(parents=True, exist_ok=True)
    target_dir = materialization["before_skill_dir"] if side == "before" else materialization["after_skill_dir"]
    variables = {
        "target_dir": str(target_dir),
        "output_json": str(paths["output_json"]),
        "stdout_path": str(paths["stdout_path"]),
        "stderr_path": str(paths["stderr_path"]),
        "side": side,
        "repo_name": str(row.get("repo_name") or ""),
        "skill_dir_path": str(row.get("skill_dir_path") or ""),
        "commit_sha": str(row.get("commit_sha") or ""),
    }
    command = format_scanner_command(template, variables)
    start = time.time()
    status = "error"
    error = None
    exit_code = None
    for attempt in range(1, args.scanner_retries + 1):
        try:
            with paths["stdout_path"].open("w", encoding="utf-8") as stdout_handle, paths[
                "stderr_path"
            ].open("w", encoding="utf-8") as stderr_handle:
                proc = subprocess.run(
                    command,
                    shell=True,
                    text=True,
                    stdout=stdout_handle,
                    stderr=stderr_handle,
                    timeout=args.scanner_timeout,
                    check=False,
                )
            exit_code = proc.returncode
            if proc.returncode == 0:
                status = "ok"
                error = None
                break
            error = f"exit_code={proc.returncode}"
        except Exception as exc:
            error = f"{type(exc).__name__}: {exc}"[:2000]
        if attempt < args.scanner_retries:
            time.sleep(min(2 * attempt, 10))
    duration = time.time() - start
    return {
        "scanner": scanner,
        "commit_key": commit_key(row),
        "side": side,
        "command_hash": scanner_command_hash(scanner, template),
        "command": command,
        "status": status,
        "exit_code": exit_code,
        "output_json": str(paths["output_json"]),
        "stdout_path": str(paths["stdout_path"]),
        "stderr_path": str(paths["stderr_path"]),
        "duration_seconds": duration,
        "error": error,
    }


def scanner_run_status(
    conn: sqlite3.Connection,
    scanner: str,
    row: dict[str, Any],
    side: str,
    template: str,
) -> str | None:
    db_row = conn.execute(
        """
        SELECT status FROM scanner_runs
        WHERE scanner = ? AND commit_key = ? AND side = ? AND command_hash = ?
        """,
        (scanner, commit_key(row), side, scanner_command_hash(scanner, template)),
    ).fetchone()
    return str(db_row["status"]) if db_row else None


def save_scanner_run(conn: sqlite3.Connection, result: dict[str, Any]) -> None:
    conn.execute(
        """
        INSERT INTO scanner_runs (
            scanner, commit_key, side, command_hash, command, status, exit_code,
            output_json, stdout_path, stderr_path, duration_seconds, error, updated_at
        )
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(scanner, commit_key, side, command_hash) DO UPDATE SET
            command = excluded.command,
            status = excluded.status,
            exit_code = excluded.exit_code,
            output_json = excluded.output_json,
            stdout_path = excluded.stdout_path,
            stderr_path = excluded.stderr_path,
            duration_seconds = excluded.duration_seconds,
            error = excluded.error,
            updated_at = excluded.updated_at
        """,
        (
            result["scanner"],
            result["commit_key"],
            result["side"],
            result["command_hash"],
            result["command"],
            result["status"],
            result["exit_code"],
            result["output_json"],
            result["stdout_path"],
            result["stderr_path"],
            result["duration_seconds"],
            result["error"],
            iso_now(),
        ),
    )
    conn.commit()


def run_scanners(args: argparse.Namespace, conn: sqlite3.Connection, rows: list[dict[str, Any]], progress: Progress) -> None:
    scanners = parse_scanners(args)
    if not scanners:
        progress.console.log("No scanners configured; skipping scan stage")
        return
    materializations = {
        row["commit_key"]: row
        for row in conn.execute("SELECT * FROM materializations WHERE status = 'ok'")
    }
    tasks = []
    commits_with_materialization = 0
    cached_ok = 0
    skipped_failed_cache = 0
    for row in rows:
        mat = materializations.get(commit_key(row))
        if mat is None:
            continue
        commits_with_materialization += 1
        for scanner, template in scanners.items():
            for side in ("before", "after"):
                cached_status = scanner_run_status(conn, scanner, row, side, template)
                if cached_status == "ok":
                    cached_ok += 1
                    continue
                if cached_status is not None and not args.retry_failed_scans:
                    skipped_failed_cache += 1
                    continue
                tasks.append((row, mat, scanner, template, side))
    task = progress.add_task("Run scanners - waiting", total=len(tasks))
    ok = 0
    err = 0
    pending = set()
    index = 0
    last_started_at = 0.0
    with ThreadPoolExecutor(max_workers=args.scanner_workers) as executor:
        while pending or index < len(tasks):
            while index < len(tasks) and len(pending) < args.scanner_workers:
                if args.scanner_request_interval > 0 and last_started_at > 0:
                    wait_seconds = args.scanner_request_interval - (time.monotonic() - last_started_at)
                    if wait_seconds > 0:
                        time.sleep(wait_seconds)
                row, mat, scanner, template, side = tasks[index]
                index += 1
                pending.add(executor.submit(run_scanner_task, args, row, mat, scanner, template, side))
                last_started_at = time.monotonic()
            if not pending:
                break
            done, pending = wait(pending, return_when=FIRST_COMPLETED)
            for future in done:
                result = future.result()
                save_scanner_run(conn, result)
                if result["status"] == "ok":
                    ok += 1
                else:
                    err += 1
                processed = ok + err
                progress.update(
                    task,
                    advance=1,
                    description=f"Run scanners - {processed:,}/{len(tasks):,}, ok {ok:,}, err {err:,}",
                )
    write_json(
        args.output_dir / "security_scan_scanner_run_summary.json",
        {
            "generated_at": iso_now(),
            "selected_commits": len(rows),
            "commits_with_materialization": commits_with_materialization,
            "scanners": sorted(scanners),
            "expected_scan_tasks": commits_with_materialization * len(scanners) * 2,
            "scan_pending": len(tasks),
            "scan_cached_ok": cached_ok,
            "scan_skipped_failed_cache": skipped_failed_cache,
            "scan_ok": ok,
            "scan_error": err,
            "retry_failed_scans": args.retry_failed_scans,
            "scanner_workers": args.scanner_workers,
            "scanner_timeout": args.scanner_timeout,
            "scanner_request_interval": args.scanner_request_interval,
        },
    )


def try_load_json(path: Path) -> Any | None:
    if not path.exists() or path.stat().st_size == 0:
        return None
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        return None


def candidate_findings(payload: Any) -> list[dict[str, Any]]:
    if payload is None:
        return []
    if isinstance(payload, list):
        return [item for item in payload if isinstance(item, dict)]
    if not isinstance(payload, dict):
        return []
    if "runs" in payload and isinstance(payload.get("runs"), list):
        findings = []
        for run in payload["runs"]:
            if not isinstance(run, dict):
                continue
            for result in run.get("results") or []:
                if isinstance(result, dict):
                    findings.append(result)
        return findings
    if "scan_path_results" in payload and isinstance(payload.get("scan_path_results"), list):
        findings = []
        for scan_path in payload["scan_path_results"]:
            if not isinstance(scan_path, dict):
                continue
            scan_path_value = str(scan_path.get("path") or "")
            for issue in scan_path.get("issues") or []:
                if isinstance(issue, dict):
                    item = dict(issue)
                    item.setdefault("path", scan_path_value)
                    findings.append(item)
        return findings
    for key in ("findings", "issues", "results", "vulnerabilities", "alerts", "problems"):
        value = payload.get(key)
        if isinstance(value, list):
            return [item for item in value if isinstance(item, dict)]
    path_keyed_findings = []
    for key, value in payload.items():
        if not isinstance(key, str) or not key.startswith("/"):
            continue
        if not isinstance(value, dict):
            continue
        scan_path_value = str(value.get("path") or key)
        for issue in value.get("issues") or []:
            if isinstance(issue, dict):
                item = dict(issue)
                item.setdefault("path", scan_path_value)
                path_keyed_findings.append(item)
    if path_keyed_findings:
        return path_keyed_findings
    return []


def string_value(item: dict[str, Any], keys: tuple[str, ...], default: str = "") -> str:
    for key in keys:
        value = item.get(key)
        if value is not None:
            if isinstance(value, dict):
                value = value.get("text") or value.get("message") or value.get("name")
            return str(value)
    return default


def normalize_severity(value: str) -> str:
    text = value.strip().lower()
    if text in {"error", "critical"}:
        return "critical"
    if text in {"warn", "warning"}:
        return "medium"
    if text in SEVERITY_WEIGHTS:
        return text
    return "info"


def normalize_finding(raw: dict[str, Any], *, scanner: str, side: str, commit_key_value: str) -> dict[str, Any]:
    rule_id = string_value(raw, ("rule_id", "ruleId", "id", "check_id", "code", "name"), "unknown")
    message = string_value(raw, ("message", "description", "detail", "title", "text"), "")
    severity_value = string_value(raw, ("severity", "level", "impact", "risk"), "")
    extra_data = raw.get("extra_data") if isinstance(raw.get("extra_data"), dict) else {}
    if not severity_value and extra_data:
        severity_value = str(extra_data.get("severity") or "")
    severity = normalize_severity(severity_value or "info")
    category = string_value(raw, ("category", "type", "cwe", "taxonomy"), "")
    if not category and extra_data:
        category = str(extra_data.get("category") or extra_data.get("type") or "")
    category = category or "unknown"
    file_path = string_value(raw, ("file", "file_path", "path", "artifactLocation"), "")
    if not file_path and isinstance(raw.get("locations"), list) and raw["locations"]:
        loc = raw["locations"][0]
        if isinstance(loc, dict):
            physical = loc.get("physicalLocation") if isinstance(loc.get("physicalLocation"), dict) else {}
            artifact = physical.get("artifactLocation") if isinstance(physical.get("artifactLocation"), dict) else {}
            file_path = str(artifact.get("uri") or "")
    fingerprint_source = "\n".join((scanner, rule_id, category, file_path, re.sub(r"\s+", " ", message).strip()))
    return {
        "scanner": scanner,
        "side": side,
        "commit_key": commit_key_value,
        "rule_id": rule_id,
        "severity": severity,
        "category": category,
        "file_path": file_path,
        "message": message[:1000],
        "analyzer": string_value(raw, ("analyzer", "source"), ""),
        "fingerprint": hashlib.sha256(fingerprint_source.encode("utf-8")).hexdigest(),
        "risk_weight": SEVERITY_WEIGHTS.get(severity, 0.25),
    }


def load_normalized_findings(run: sqlite3.Row) -> list[dict[str, Any]]:
    payload = try_load_json(Path(run["output_json"] or ""))
    if payload is None:
        payload = try_load_json(Path(run["stdout_path"] or ""))
    return [
        normalize_finding(raw, scanner=run["scanner"], side=run["side"], commit_key_value=run["commit_key"])
        for raw in candidate_findings(payload)
    ]


def scanner_verdict(before: list[dict[str, Any]], after: list[dict[str, Any]]) -> dict[str, Any]:
    before_by_fp = {item["fingerprint"]: item for item in before}
    after_by_fp = {item["fingerprint"]: item for item in after}
    resolved = sorted(set(before_by_fp) - set(after_by_fp))
    introduced = sorted(set(after_by_fp) - set(before_by_fp))
    persistent = sorted(set(before_by_fp) & set(after_by_fp))
    before_score = sum(float(item["risk_weight"]) for item in before)
    after_score = sum(float(item["risk_weight"]) for item in after)
    introduced_high = [
        fp for fp in introduced if after_by_fp[fp]["severity"] in {"critical", "high"}
    ]
    if introduced_high or after_score > before_score:
        verdict = "regressed"
    elif before_score > after_score or resolved:
        verdict = "improved"
    else:
        verdict = "unchanged"
    return {
        "verdict": verdict,
        "risk_before": before_score,
        "risk_after": after_score,
        "resolved_count": len(resolved),
        "introduced_count": len(introduced),
        "persistent_count": len(persistent),
        "introduced_high_or_critical": len(introduced_high),
    }


def aggregate_final_verdict(scanner_rows: list[dict[str, Any]]) -> str:
    verdicts = [row["verdict"] for row in scanner_rows]
    if not verdicts:
        return "inconclusive"
    if len(verdicts) == 1:
        return verdicts[0]
    if "regressed" in verdicts:
        return "regressed"
    if verdicts.count("improved") >= 2:
        return "improved"
    if "improved" in verdicts and "unchanged" in verdicts:
        return "mixed"
    if all(verdict == "unchanged" for verdict in verdicts):
        return "unchanged"
    return "inconclusive"


def compute_deltas(args: argparse.Namespace, conn: sqlite3.Connection, rows: list[dict[str, Any]], progress: Progress) -> None:
    command_hashes = {
        scanner: scanner_command_hash(scanner, template)
        for scanner, template in parse_scanners(args).items()
    }
    output_rows = []
    all_findings = []
    task = progress.add_task("Compute deltas - waiting", total=len(rows))
    for index, row in enumerate(rows, start=1):
        key = commit_key(row)
        scanner_summaries = []
        for scanner, command_hash in command_hashes.items():
            runs = {
                db_row["side"]: db_row
                for db_row in conn.execute(
                    """
                    SELECT * FROM scanner_runs
                    WHERE scanner = ? AND commit_key = ? AND command_hash = ? AND status = 'ok'
                    """,
                    (scanner, key, command_hash),
                )
            }
            if "before" not in runs or "after" not in runs:
                continue
            before = load_normalized_findings(runs["before"])
            after = load_normalized_findings(runs["after"])
            all_findings.extend(before)
            all_findings.extend(after)
            summary = scanner_verdict(before, after)
            summary["scanner"] = scanner
            scanner_summaries.append(summary)
        final = aggregate_final_verdict(scanner_summaries)
        out = {
            "repo_name": row.get("repo_name"),
            "default_branch": row.get("default_branch"),
            "skill_dir_path": row.get("skill_dir_path"),
            "commit_sha": row.get("commit_sha"),
            "parent_sha": row.get("parent_sha"),
            "security_enhancement_component_count": row.get("security_enhancement_component_count"),
            "scanner_count": len(scanner_summaries),
            "final_security_delta": final,
            "scanner_summaries": scanner_summaries,
        }
        output_rows.append(out)
        conn.execute(
            """
            INSERT INTO delta_results (commit_key, status, verdict, row_json, updated_at)
            VALUES (?, ?, ?, ?, ?)
            ON CONFLICT(commit_key) DO UPDATE SET
                status = excluded.status,
                verdict = excluded.verdict,
                row_json = excluded.row_json,
                updated_at = excluded.updated_at
            """,
            (key, "ok", final, json.dumps(out, ensure_ascii=False, sort_keys=True), iso_now()),
        )
        progress.update(
            task,
            advance=1,
            description=f"Compute deltas - {index:,}/{len(rows):,}",
        )
    conn.commit()
    csv_rows = []
    for row in output_rows:
        flat = {key: value for key, value in row.items() if key != "scanner_summaries"}
        for summary in row["scanner_summaries"]:
            prefix = summary["scanner"]
            for key, value in summary.items():
                if key != "scanner":
                    flat[f"{prefix}_{key}"] = value
        csv_rows.append(flat)
    write_csv(args.output_dir / "security_delta_by_commit.csv", csv_rows)
    write_jsonl(args.output_dir / "security_scan_findings_normalized.jsonl", all_findings)
    verdict_counter = Counter(row["final_security_delta"] for row in output_rows)
    write_json(
        args.output_dir / "security_delta_summary.json",
        {
            "generated_at": iso_now(),
            "total_commits": len(output_rows),
            "verdict_counts": dict(verdict_counter),
            "scanner_templates": parse_scanners(args),
        },
    )


def run(args: argparse.Namespace) -> None:
    console = Console()
    conn = open_cache_db(args.cache_db)
    args.output_dir.mkdir(parents=True, exist_ok=True)
    rows: list[dict[str, Any]]
    progress = make_progress(args.no_progress)
    with progress:
        if args.stage in {"all", "select"}:
            progress.console.log("Selecting Security Enhancement skill commits")
            rows = select_security_commits(args, conn)
        else:
            rows = load_selected_commits(conn, args.limit_commits)
        if not rows:
            console.print("No selected commits. Run --stage select first or check input.", style="bold red")
            return

        if args.only_clone:
            progress.console.log("Ensuring repositories are available")
            clone_repos_for_rows(args, conn, rows, progress)
        else:
            if args.stage in {"all", "materialize"}:
                progress.console.log("Ensuring repositories are available")
                clone_repos_for_rows(args, conn, rows, progress)
                progress.console.log("Materializing before/after skill directories")
                materialize_rows(args, conn, rows, progress)

            if args.stage in {"all", "scan"}:
                progress.console.log("Running configured security scanners")
                run_scanners(args, conn, rows, progress)

            if args.stage in {"all", "delta"}:
                progress.console.log("Computing before/after security deltas")
                compute_deltas(args, conn, rows, progress)

    conn.close()
    console.print(f"Done. Outputs: {args.output_dir}", style="bold green")


def main() -> None:
    run(parse_args())


if __name__ == "__main__":
    main()
