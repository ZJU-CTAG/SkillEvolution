#!/usr/bin/env python3

from __future__ import annotations

import argparse
import calendar
import json
import re
import shutil
import sqlite3
from dataclasses import dataclass
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Iterable

from google.api_core.exceptions import NotFound
from google.cloud import bigquery
from rich.console import Console
from rich.progress import (
    BarColumn,
    MofNCompleteColumn,
    Progress,
    SpinnerColumn,
    TaskID,
    TextColumn,
    TimeElapsedColumn,
)


MONTH_RE = re.compile(r"^\d{6}$")
QUERY_VERSION = 2
DATA_ROOT = Path(__file__).resolve().parents[2] / "data/collection"
DEFAULT_MAXIMUM_BYTES_BILLED = 1_000_000_000_000
PROGRESS_UPDATE_ROW_INTERVAL = 100_000
CACHE_MIN_FREE_RATIO = 0.05
DAILY_CACHE_ESTIMATE_SAMPLE_ROWS = 1_000
MONTH_REBUILD_ESTIMATE_MULTIPLIER = 3
MERGE_DB_ESTIMATE_MULTIPLIER = 2
QUERY_TEMPLATE = """
SELECT
  CAST(repo.id AS INT64) AS repo_id,
  ARRAY_AGG(repo.name IGNORE NULLS ORDER BY created_at DESC LIMIT 1)[OFFSET(0)] AS repo_name,
  COUNT(1) AS push_event_count,
  FORMAT_TIMESTAMP('%Y-%m-%dT%H:%M:%SZ', MIN(created_at)) AS first_push_at,
  FORMAT_TIMESTAMP('%Y-%m-%dT%H:%M:%SZ', MAX(created_at)) AS last_push_at
FROM `githubarchive.day.{day_table}`
WHERE type = 'PushEvent'
  AND repo.id IS NOT NULL
  AND repo.name IS NOT NULL
GROUP BY repo_id
"""


@dataclass(frozen=True)
class DaySpec:
    dt: date

    @property
    def key(self) -> str:
        return self.dt.isoformat()

    @property
    def month(self) -> str:
        return self.dt.strftime("%Y%m")

    @property
    def table_suffix(self) -> str:
        return self.dt.strftime("%Y%m%d")

    @property
    def stat_name(self) -> str:
        return f"{self.key}.jsonl"


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Collect GitHub candidate repos from GH Archive BigQuery PushEvent data."
    )
    parser.add_argument(
        "--start-month",
        default="202401",
        help="First GH Archive month to query, formatted as YYYYMM. Default: 202401.",
    )
    parser.add_argument(
        "--end-month",
        default=datetime.now(UTC).strftime("%Y%m"),
        help="Last GH Archive month to query, formatted as YYYYMM. Default: current UTC month.",
    )
    parser.add_argument(
        "--billing-project",
        help="Google Cloud project used for BigQuery billing. Defaults to ADC project.",
    )
    parser.add_argument(
        "--location",
        help="Optional BigQuery job location, for example US.",
    )
    parser.add_argument(
        "--maximum-bytes-billed",
        type=int,
        default=DEFAULT_MAXIMUM_BYTES_BILLED,
        help=(
            "BigQuery safety cap for each daily query. "
            f"Default: {DEFAULT_MAXIMUM_BYTES_BILLED} bytes (1 TB)."
        ),
    )
    parser.add_argument(
        "--cache-dir",
        type=Path,
        default=DATA_ROOT / "gharchive-bigquery-candidates",
        help="Directory for daily/monthly BigQuery statistics and resumable manifests.",
    )
    parser.add_argument(
        "--candidate-cache-dir",
        type=Path,
        default=DATA_ROOT,
        help=(
            "Fallback cache directory used when --cache-dir would have less than "
            f"5%% free disk space after a cache write. Default: {DATA_ROOT}."
        ),
    )
    parser.add_argument(
        "--candidiate-cache-dir",
        dest="candidate_cache_dir",
        type=Path,
        default=argparse.SUPPRESS,
        help=argparse.SUPPRESS,
    )
    parser.add_argument(
        "--output",
        type=Path,
        default=DATA_ROOT / "candidate_repos_bigquery.json",
        help=f"Final JSON output path. Default: {DATA_ROOT / 'candidate_repos_bigquery.json'}.",
    )
    parser.add_argument(
        "--force",
        action="store_true",
        help="Re-query days and rebuild monthly statistics even when caches exist.",
    )
    parser.add_argument(
        "--reuse-current-day-cache",
        action="store_true",
        help="Reuse current-day cache. By default, current UTC day is re-queried because it is still changing.",
    )
    parser.add_argument(
        "--reuse-current-month-cache",
        dest="reuse_current_day_cache",
        action="store_true",
        help=argparse.SUPPRESS,
    )
    parser.add_argument(
        "--skip-missing-days",
        action="store_true",
        help="Continue if a GH Archive BigQuery daily table is unavailable.",
    )
    parser.add_argument(
        "--skip-missing-months",
        dest="skip_missing_days",
        action="store_true",
        help=argparse.SUPPRESS,
    )
    parser.add_argument(
        "--indent",
        type=int,
        default=2,
        help="JSON indentation for final output. Use 0 for compact JSON.",
    )
    return parser.parse_args()


def validate_month(value: str) -> None:
    if not MONTH_RE.match(value):
        raise SystemExit(f"Invalid month {value!r}; expected YYYYMM.")
    month = int(value[4:6])
    if month < 1 or month > 12:
        raise SystemExit(f"Invalid month {value!r}; month must be 01-12.")


def iter_months(start_month: str, end_month: str) -> list[str]:
    validate_month(start_month)
    validate_month(end_month)

    start_year, start_mon = int(start_month[:4]), int(start_month[4:])
    end_year, end_mon = int(end_month[:4]), int(end_month[4:])
    if (start_year, start_mon) > (end_year, end_mon):
        raise SystemExit("--start-month must be earlier than or equal to --end-month.")

    current_month = datetime.now(UTC).strftime("%Y%m")
    if end_month > current_month:
        raise SystemExit("--end-month cannot be later than the current UTC month.")

    months: list[str] = []
    year, month = start_year, start_mon
    while (year, month) <= (end_year, end_mon):
        months.append(f"{year:04d}{month:02d}")
        month += 1
        if month == 13:
            year += 1
            month = 1
    return months


def month_day_count(month: str) -> int:
    year = int(month[:4])
    month_number = int(month[4:])
    return calendar.monthrange(year, month_number)[1]


def iter_month_days(month: str) -> list[DaySpec]:
    validate_month(month)
    year = int(month[:4])
    month_number = int(month[4:])
    days = calendar.monthrange(year, month_number)[1]
    today = datetime.now(UTC).date()
    specs: list[DaySpec] = []

    for day_number in range(1, days + 1):
        day = date(year, month_number, day_number)
        if day > today:
            continue
        specs.append(DaySpec(day))
    return specs


def iso_now() -> str:
    return datetime.now(UTC).isoformat().replace("+00:00", "Z")


def unique_cache_dirs(*cache_dirs: Path) -> list[Path]:
    unique_dirs: list[Path] = []
    seen: set[str] = set()
    for cache_dir in cache_dirs:
        key = str(cache_dir.expanduser().resolve(strict=False))
        if key in seen:
            continue
        seen.add(key)
        unique_dirs.append(cache_dir)
    return unique_dirs


def existing_disk_usage_path(path: Path) -> Path:
    target = path
    while not target.exists():
        parent = target.parent
        if parent == target:
            return target
        target = parent
    return target


def cache_free_ratio_after_write(cache_dir: Path, estimated_write_bytes: int) -> float:
    usage = shutil.disk_usage(existing_disk_usage_path(cache_dir))
    remaining_free = usage.free - max(0, estimated_write_bytes)
    return remaining_free / usage.total


def cache_has_capacity(cache_dir: Path, estimated_write_bytes: int) -> bool:
    return cache_free_ratio_after_write(cache_dir, estimated_write_bytes) >= CACHE_MIN_FREE_RATIO


def format_bytes(value: int) -> str:
    units = ["B", "KiB", "MiB", "GiB", "TiB"]
    size = float(value)
    for unit in units:
        if size < 1024 or unit == units[-1]:
            return f"{size:.1f} {unit}" if unit != "B" else f"{int(size)} B"
        size /= 1024
    return f"{value} B"


def choose_cache_write_dir(
    cache_dir: Path,
    candidate_cache_dir: Path,
    estimated_write_bytes: int = 0,
) -> Path:
    cache_dirs = unique_cache_dirs(cache_dir, candidate_cache_dir)
    for current_cache_dir in cache_dirs:
        if cache_has_capacity(current_cache_dir, estimated_write_bytes):
            return current_cache_dir

    details = [
        (
            f"{current_cache_dir} would have "
            f"{cache_free_ratio_after_write(current_cache_dir, estimated_write_bytes):.2%} free"
        )
        for current_cache_dir in cache_dirs
    ]
    raise RuntimeError(
        "No cache directory has enough free space for an estimated "
        f"{format_bytes(estimated_write_bytes)} write while keeping "
        f"{CACHE_MIN_FREE_RATIO:.0%} free: "
        + "; ".join(details)
    )


def estimate_jsonl_write_bytes(sample_lines: list[str], total_rows: int | None) -> int:
    sample_bytes = sum(len(line.encode("utf-8")) for line in sample_lines)
    if not sample_lines or total_rows is None:
        return sample_bytes
    return max(sample_bytes, (sample_bytes * total_rows // len(sample_lines)) + 1)


def path_size(path: Path | None) -> int:
    if path is None or not path.exists():
        return 0
    return path.stat().st_size


def day_cache_paths(cache_dir: Path, day: DaySpec) -> tuple[Path, Path]:
    return (
        cache_dir / "daily-stats" / day.month / day.stat_name,
        cache_dir / "manifests" / "daily" / day.month / f"{day.key}.json",
    )


def month_cache_paths(cache_dir: Path, month: str) -> tuple[Path, Path]:
    return (
        cache_dir / "monthly-stats" / f"{month}.jsonl",
        cache_dir / "manifests" / f"{month}.json",
    )


def merge_cache_path(cache_dir: Path) -> Path:
    return cache_dir / "candidate_merge.sqlite"


def atomic_write_json(path: Path, payload: object) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temp_path = path.with_suffix(path.suffix + ".tmp")
    with temp_path.open("w", encoding="utf-8") as handle:
        json.dump(payload, handle, indent=2, sort_keys=True)
        handle.write("\n")
    temp_path.replace(path)


def read_day_manifest(path: Path, spec: DaySpec) -> dict[str, object]:
    if not path.exists():
        return {
            "day": spec.key,
            "month": spec.month,
            "source": "GH Archive BigQuery",
            "event_type": "PushEvent",
            "query_version": QUERY_VERSION,
            "query_granularity": "day",
            "daily_stats": None,
            "updated_at": iso_now(),
        }

    with path.open("r", encoding="utf-8") as handle:
        manifest = json.load(handle)

    manifest.setdefault("daily_stats", None)
    return manifest


def read_month_manifest(path: Path, month: str) -> dict[str, object]:
    if not path.exists():
        return {
            "month": month,
            "source": "GH Archive BigQuery",
            "event_type": "PushEvent",
            "query_version": QUERY_VERSION,
            "query_granularity": "day",
            "monthly_stats": None,
            "updated_at": iso_now(),
        }

    with path.open("r", encoding="utf-8") as handle:
        manifest = json.load(handle)

    manifest.setdefault("monthly_stats", None)
    return manifest


def write_manifest(path: Path, manifest: dict[str, object]) -> None:
    manifest["updated_at"] = iso_now()
    atomic_write_json(path, manifest)


def build_query(day: DaySpec) -> str:
    return QUERY_TEMPLATE.format(day_table=day.table_suffix)


def row_to_dict(row: bigquery.table.Row, day: DaySpec) -> dict[str, object]:
    return {
        "repo_id": int(row["repo_id"]),
        "repo_name": row["repo_name"],
        "push_event_count": int(row["push_event_count"]),
        "first_push_at": row["first_push_at"],
        "last_push_at": row["last_push_at"],
        "day": day.key,
        "month": day.month,
    }


def day_cache_current(
    manifest: dict[str, object],
    daily_stat_path: Path,
    day: DaySpec,
    *,
    force: bool,
    reuse_current_day_cache: bool,
) -> bool:
    if force or not daily_stat_path.exists():
        return False

    current_day = datetime.now(UTC).date().isoformat()
    if day.key == current_day and not reuse_current_day_cache:
        return False

    daily_stats = manifest.get("daily_stats")
    if not isinstance(daily_stats, dict):
        return False

    return (
        manifest.get("source") == "GH Archive BigQuery"
        and manifest.get("event_type") == "PushEvent"
        and manifest.get("query_version") == QUERY_VERSION
        and manifest.get("query_granularity") == "day"
        and daily_stats.get("table") == f"githubarchive.day.{day.table_suffix}"
    )


def month_cache_current(
    manifest: dict[str, object],
    monthly_stat_path: Path,
    day_keys: list[str],
    *,
    force: bool,
) -> bool:
    if force or not monthly_stat_path.exists():
        return False

    monthly_stats = manifest.get("monthly_stats")
    if not isinstance(monthly_stats, dict):
        return False

    return (
        manifest.get("source") == "GH Archive BigQuery"
        and manifest.get("event_type") == "PushEvent"
        and manifest.get("query_version") == QUERY_VERSION
        and manifest.get("query_granularity") == "day"
        and monthly_stats.get("day_keys") == day_keys
    )


def cached_row_count(path: Path) -> int:
    if not path.exists():
        return 0
    with path.open("r", encoding="utf-8") as handle:
        return sum(1 for _ in handle)


def update_phase(
    progress: Progress | None,
    phase_task: TaskID | None,
    description: str,
) -> None:
    if progress is not None and phase_task is not None:
        progress.update(phase_task, description=description)


def query_day_to_cache(
    client: bigquery.Client,
    day: DaySpec,
    *,
    cache_dir: Path,
    candidate_cache_dir: Path,
    job_config: bigquery.QueryJobConfig,
    progress: Progress | None = None,
    phase_task: TaskID | None = None,
) -> tuple[int, bigquery.QueryJob, Path, Path]:
    query = build_query(day)

    update_phase(progress, phase_task, f"{day.key} - submitting BigQuery query")
    job = client.query(query, job_config=job_config)
    update_phase(progress, phase_task, f"{day.key} - waiting for BigQuery job {job.job_id}")
    rows = job.result(page_size=10_000)
    row_iter = iter(rows)
    sample_lines: list[str] = []
    for row in row_iter:
        sample_lines.append(json.dumps(row_to_dict(row, day), sort_keys=True) + "\n")
        if len(sample_lines) >= DAILY_CACHE_ESTIMATE_SAMPLE_ROWS:
            break

    estimated_write_bytes = estimate_jsonl_write_bytes(
        sample_lines,
        getattr(rows, "total_rows", None),
    )
    write_cache_dir = choose_cache_write_dir(
        cache_dir,
        candidate_cache_dir,
        estimated_write_bytes,
    )
    daily_stat_path, manifest_path = day_cache_paths(write_cache_dir, day)
    daily_stat_path.parent.mkdir(parents=True, exist_ok=True)
    temp_path = daily_stat_path.with_suffix(daily_stat_path.suffix + ".tmp")
    rows_written = 0

    update_phase(progress, phase_task, f"{day.key} - writing daily cache (0 repos)")

    with temp_path.open("w", encoding="utf-8") as handle:
        for line in sample_lines:
            handle.write(line)
            rows_written += 1
            if rows_written % PROGRESS_UPDATE_ROW_INTERVAL == 0:
                update_phase(
                    progress,
                    phase_task,
                    f"{day.key} - writing daily cache ({rows_written:,} repos)",
                )

        for row in row_iter:
            handle.write(json.dumps(row_to_dict(row, day), sort_keys=True))
            handle.write("\n")
            rows_written += 1
            if rows_written % PROGRESS_UPDATE_ROW_INTERVAL == 0:
                update_phase(
                    progress,
                    phase_task,
                    f"{day.key} - writing daily cache ({rows_written:,} repos)",
                )

    update_phase(
        progress,
        phase_task,
        f"{day.key} - finalizing daily cache ({rows_written:,} repos)",
    )
    temp_path.replace(daily_stat_path)
    return rows_written, job, daily_stat_path, manifest_path


def ensure_day_cache(
    client: bigquery.Client,
    day: DaySpec,
    *,
    cache_dir: Path,
    candidate_cache_dir: Path,
    job_config: bigquery.QueryJobConfig,
    force: bool,
    reuse_current_day_cache: bool,
    progress: Progress | None = None,
    phase_task: TaskID | None = None,
) -> dict[str, object]:
    update_phase(progress, phase_task, f"{day.key} - checking daily cache")

    for current_cache_dir in unique_cache_dirs(cache_dir, candidate_cache_dir):
        daily_stat_path, manifest_path = day_cache_paths(current_cache_dir, day)
        manifest = read_day_manifest(manifest_path, day)
        if day_cache_current(
            manifest,
            daily_stat_path,
            day,
            force=force,
            reuse_current_day_cache=reuse_current_day_cache,
        ):
            daily_stats = manifest["daily_stats"]
            assert isinstance(daily_stats, dict)
            update_phase(progress, phase_task, f"{day.key} - reading cached daily stats")
            return {
                "day": day.key,
                "month": day.month,
                "status": manifest.get("status", "cached"),
                "daily_stat_path": str(daily_stat_path),
                "repo_count": cached_row_count(daily_stat_path),
                "cached": True,
                "job_id": daily_stats.get("job_id"),
                "total_bytes_processed": daily_stats.get("total_bytes_processed"),
                "total_bytes_billed": daily_stats.get("total_bytes_billed"),
                "cache_hit": daily_stats.get("cache_hit"),
            }

    row_count, job, daily_stat_path, manifest_path = query_day_to_cache(
        client,
        day,
        cache_dir=cache_dir,
        candidate_cache_dir=candidate_cache_dir,
        job_config=job_config,
        progress=progress,
        phase_task=phase_task,
    )
    manifest = read_day_manifest(manifest_path, day)

    current_day = datetime.now(UTC).date().isoformat()
    status = "partial" if day.key == current_day else "complete"
    manifest.update(
        {
            "day": day.key,
            "month": day.month,
            "status": status,
            "source": "GH Archive BigQuery",
            "event_type": "PushEvent",
            "query_version": QUERY_VERSION,
            "query_granularity": "day",
            "daily_stats": {
                "path": str(daily_stat_path),
                "table": f"githubarchive.day.{day.table_suffix}",
                "repo_count": row_count,
                "job_id": job.job_id,
                "location": job.location,
                "cache_hit": job.cache_hit,
                "total_bytes_processed": job.total_bytes_processed,
                "total_bytes_billed": job.total_bytes_billed,
                "queried_at": iso_now(),
            },
        }
    )
    write_manifest(manifest_path, manifest)

    return {
        "day": day.key,
        "month": day.month,
        "status": status,
        "daily_stat_path": str(daily_stat_path),
        "repo_count": row_count,
        "cached": False,
        "job_id": job.job_id,
        "total_bytes_processed": job.total_bytes_processed,
        "total_bytes_billed": job.total_bytes_billed,
        "cache_hit": job.cache_hit,
    }


def open_merge_db(path: Path) -> sqlite3.Connection:
    path.parent.mkdir(parents=True, exist_ok=True)
    if path.exists():
        path.unlink()

    conn = sqlite3.connect(path)
    conn.row_factory = sqlite3.Row
    conn.execute(
        """
        CREATE TABLE candidates (
            repo_id INTEGER PRIMARY KEY,
            repo_name TEXT NOT NULL,
            push_event_count INTEGER NOT NULL,
            first_push_at TEXT NOT NULL,
            last_push_at TEXT NOT NULL,
            first_seen_month TEXT NOT NULL,
            last_seen_month TEXT NOT NULL,
            months_seen INTEGER NOT NULL
        )
        """
    )
    return conn


def open_cached_merge_db(path: Path) -> sqlite3.Connection:
    conn = sqlite3.connect(path)
    conn.row_factory = sqlite3.Row
    return conn


def open_month_db(path: Path) -> sqlite3.Connection:
    path.parent.mkdir(parents=True, exist_ok=True)
    if path.exists():
        path.unlink()

    conn = sqlite3.connect(path)
    conn.row_factory = sqlite3.Row
    conn.execute(
        """
        CREATE TABLE monthly_repos (
            repo_id INTEGER PRIMARY KEY,
            repo_name TEXT NOT NULL,
            push_event_count INTEGER NOT NULL,
            first_push_at TEXT NOT NULL,
            last_push_at TEXT NOT NULL
        )
        """
    )
    return conn


def batched(iterable: Iterable[dict[str, object]], size: int) -> Iterable[list[dict[str, object]]]:
    batch: list[dict[str, object]] = []
    for item in iterable:
        batch.append(item)
        if len(batch) >= size:
            yield batch
            batch = []
    if batch:
        yield batch


def read_jsonl(path: Path) -> Iterable[dict[str, object]]:
    with path.open("r", encoding="utf-8") as handle:
        for line_number, line in enumerate(handle, start=1):
            line = line.strip()
            if not line:
                continue
            try:
                yield json.loads(line)
            except json.JSONDecodeError as exc:
                raise RuntimeError(f"Invalid JSON in {path}:{line_number}: {exc}") from exc


def rebuild_month_cache(
    month: str,
    day_results: list[dict[str, object]],
    *,
    monthly_stat_path: Path,
    work_db_path: Path,
    progress: Progress | None = None,
    phase_task: TaskID | None = None,
) -> int:
    conn = open_month_db(work_db_path)
    sql = """
    INSERT INTO monthly_repos (
        repo_id,
        repo_name,
        push_event_count,
        first_push_at,
        last_push_at
    )
    VALUES (?, ?, ?, ?, ?)
    ON CONFLICT(repo_id) DO UPDATE SET
        repo_name = CASE
            WHEN excluded.last_push_at >= monthly_repos.last_push_at
            THEN excluded.repo_name
            ELSE monthly_repos.repo_name
        END,
        push_event_count = monthly_repos.push_event_count + excluded.push_event_count,
        first_push_at = min(monthly_repos.first_push_at, excluded.first_push_at),
        last_push_at = max(monthly_repos.last_push_at, excluded.last_push_at)
    """

    for result in day_results:
        update_phase(progress, phase_task, f"{month} - merging daily cache {result['day']}")
        daily_stat_path = Path(str(result["daily_stat_path"]))
        for batch in batched(read_jsonl(daily_stat_path), 10_000):
            conn.executemany(
                sql,
                [
                    (
                        item["repo_id"],
                        item["repo_name"],
                        item["push_event_count"],
                        item["first_push_at"],
                        item["last_push_at"],
                    )
                    for item in batch
                ],
            )
            conn.commit()

    monthly_stat_path.parent.mkdir(parents=True, exist_ok=True)
    temp_path = monthly_stat_path.with_suffix(monthly_stat_path.suffix + ".tmp")
    query = """
    SELECT repo_id, repo_name, push_event_count, first_push_at, last_push_at
    FROM monthly_repos
    ORDER BY repo_name
    """

    rows_written = 0
    update_phase(progress, phase_task, f"{month} - writing rebuilt monthly cache")
    with temp_path.open("w", encoding="utf-8") as handle:
        for row in conn.execute(query):
            payload = dict(row)
            payload["month"] = month
            handle.write(json.dumps(payload, sort_keys=True))
            handle.write("\n")
            rows_written += 1
    temp_path.replace(monthly_stat_path)
    conn.close()
    return rows_written


def sum_optional_int(items: Iterable[dict[str, object]], key: str) -> int | None:
    values = [item.get(key) for item in items if item.get(key) is not None]
    if not values:
        return None
    return sum(int(value) for value in values)


def process_month(
    client: bigquery.Client,
    month: str,
    day_specs: list[DaySpec],
    *,
    cache_dir: Path,
    candidate_cache_dir: Path,
    job_config: bigquery.QueryJobConfig,
    force: bool,
    reuse_current_day_cache: bool,
    skip_missing_days: bool,
    progress: Progress,
    phase_task: TaskID,
    day_task: TaskID,
) -> dict[str, object]:
    if not day_specs:
        raise RuntimeError(f"No GH Archive days are available for {month}.")

    day_results: list[dict[str, object]] = []
    any_daily_refresh = False
    for day in day_specs:
        progress.update(day_task, description=f"Days processed - {day.key}")
        try:
            result = ensure_day_cache(
                client,
                day,
                cache_dir=cache_dir,
                candidate_cache_dir=candidate_cache_dir,
                job_config=job_config,
                force=force,
                reuse_current_day_cache=reuse_current_day_cache,
                progress=progress,
                phase_task=phase_task,
            )
        except NotFound:
            if not skip_missing_days:
                raise
            update_phase(progress, phase_task, f"{day.key} - BigQuery daily table missing")
            result = {
                "day": day.key,
                "month": day.month,
                "status": "missing",
                "daily_stat_path": None,
                "repo_count": 0,
                "cached": False,
            }

        if result.get("daily_stat_path") and not result.get("cached"):
            any_daily_refresh = True
        day_results.append(result)
        progress.advance(day_task)

    mergeable_day_results = [
        result for result in day_results if result.get("daily_stat_path")
    ]
    if not mergeable_day_results:
        raise RuntimeError(f"No daily stats were produced for {month}.")

    day_keys = [str(result["day"]) for result in mergeable_day_results]
    monthly_cached = False
    monthly_stat_path: Path | None = None
    manifest_path: Path | None = None
    manifest: dict[str, object] | None = None

    if not any_daily_refresh:
        for current_cache_dir in unique_cache_dirs(cache_dir, candidate_cache_dir):
            candidate_monthly_stat_path, candidate_manifest_path = month_cache_paths(
                current_cache_dir,
                month,
            )
            candidate_manifest = read_month_manifest(candidate_manifest_path, month)
            if month_cache_current(
                candidate_manifest,
                candidate_monthly_stat_path,
                day_keys,
                force=force,
            ):
                monthly_cached = True
                monthly_stat_path = candidate_monthly_stat_path
                manifest_path = candidate_manifest_path
                manifest = candidate_manifest
                break

    if monthly_cached:
        assert monthly_stat_path is not None
        update_phase(progress, phase_task, f"{month} - reading cached monthly stats")
        monthly_rows = cached_row_count(monthly_stat_path)
    else:
        update_phase(progress, phase_task, f"{month} - rebuilding monthly cache from daily stats")
        estimated_rebuild_bytes = (
            sum(path_size(Path(str(result["daily_stat_path"]))) for result in mergeable_day_results)
            * MONTH_REBUILD_ESTIMATE_MULTIPLIER
        )
        write_cache_dir = choose_cache_write_dir(
            cache_dir,
            candidate_cache_dir,
            estimated_rebuild_bytes,
        )
        monthly_stat_path, manifest_path = month_cache_paths(write_cache_dir, month)
        manifest = read_month_manifest(manifest_path, month)
        monthly_rows = rebuild_month_cache(
            month,
            mergeable_day_results,
            monthly_stat_path=monthly_stat_path,
            work_db_path=write_cache_dir / "monthly-stats" / f"{month}.sqlite",
            progress=progress,
            phase_task=phase_task,
        )

    current_month = datetime.now(UTC).strftime("%Y%m")
    status = (
        "complete"
        if month < current_month and len(mergeable_day_results) == month_day_count(month)
        else "partial"
    )

    if not monthly_cached:
        assert manifest is not None
        assert manifest_path is not None
        assert monthly_stat_path is not None
        manifest.update(
            {
                "month": month,
                "status": status,
                "source": "GH Archive BigQuery",
                "event_type": "PushEvent",
                "query_version": QUERY_VERSION,
                "query_granularity": "day",
                "monthly_stats": {
                    "path": str(monthly_stat_path),
                    "repo_count": monthly_rows,
                    "day_keys": day_keys,
                    "rebuilt_at": iso_now(),
                },
            }
        )
        write_manifest(manifest_path, manifest)

    assert monthly_stat_path is not None
    return {
        "month": month,
        "status": status,
        "monthly_stat_path": str(monthly_stat_path),
        "repo_count": monthly_rows,
        "day_count": len(mergeable_day_results),
        "cached": monthly_cached and all(bool(result.get("cached")) for result in day_results),
        "total_bytes_processed": sum_optional_int(day_results, "total_bytes_processed"),
        "total_bytes_billed": sum_optional_int(day_results, "total_bytes_billed"),
        "days": day_results,
    }


def merge_month_cache(conn: sqlite3.Connection, path: Path) -> int:
    rows = 0
    sql = """
    INSERT INTO candidates (
        repo_id,
        repo_name,
        push_event_count,
        first_push_at,
        last_push_at,
        first_seen_month,
        last_seen_month,
        months_seen
    )
    VALUES (?, ?, ?, ?, ?, ?, ?, 1)
    ON CONFLICT(repo_id) DO UPDATE SET
        repo_name = CASE
            WHEN excluded.last_push_at >= candidates.last_push_at
            THEN excluded.repo_name
            ELSE candidates.repo_name
        END,
        push_event_count = candidates.push_event_count + excluded.push_event_count,
        first_push_at = min(candidates.first_push_at, excluded.first_push_at),
        last_push_at = max(candidates.last_push_at, excluded.last_push_at),
        first_seen_month = min(candidates.first_seen_month, excluded.first_seen_month),
        last_seen_month = max(candidates.last_seen_month, excluded.last_seen_month),
        months_seen = candidates.months_seen + 1
    """

    for batch in batched(read_jsonl(path), 10_000):
        conn.executemany(
            sql,
            [
                (
                    item["repo_id"],
                    item["repo_name"],
                    item["push_event_count"],
                    item["first_push_at"],
                    item["last_push_at"],
                    item["month"],
                    item["month"],
                )
                for item in batch
            ],
        )
        conn.commit()
        rows += len(batch)
    return rows


def ensure_candidates_table(conn: sqlite3.Connection) -> None:
    conn.execute("SELECT 1 FROM candidates LIMIT 1").fetchone()


def count_candidates(conn: sqlite3.Connection) -> int:
    row = conn.execute("SELECT COUNT(1) FROM candidates").fetchone()
    return int(row[0])


def write_json_output(
    conn: sqlite3.Connection,
    output_path: Path,
    *,
    start_month: str,
    end_month: str,
    month_results: list[dict[str, object]],
    repository_count: int,
    indent: int,
) -> None:
    output_path.parent.mkdir(parents=True, exist_ok=True)
    temp_path = output_path.with_suffix(output_path.suffix + ".tmp")
    compact = indent == 0

    metadata = {
        "generated_at": iso_now(),
        "source": "GH Archive BigQuery",
        "event_type": "PushEvent",
        "query_granularity": "day",
        "start_month": start_month,
        "end_month": end_month,
        "repository_count": repository_count,
        "months": month_results,
    }

    query = """
    SELECT
        repo_id,
        repo_name,
        push_event_count,
        first_push_at,
        last_push_at,
        first_seen_month,
        last_seen_month,
        months_seen
    FROM candidates
    ORDER BY repo_id
    """

    with temp_path.open("w", encoding="utf-8") as handle:
        if compact:
            handle.write("{")
            for index, (key, value) in enumerate(metadata.items()):
                if index:
                    handle.write(",")
                handle.write(json.dumps(key))
                handle.write(":")
                handle.write(json.dumps(value))
            handle.write(',"repositories":[')
            first = True
            for row in conn.execute(query):
                if not first:
                    handle.write(",")
                first = False
                handle.write(json.dumps(dict(row), sort_keys=True))
            handle.write("]}")
        else:
            spaces = " " * indent
            handle.write("{\n")
            for key, value in metadata.items():
                handle.write(f'{spaces}{json.dumps(key)}: {json.dumps(value)},\n')
            handle.write(f'{spaces}"repositories": [\n')
            first = True
            for row in conn.execute(query):
                if not first:
                    handle.write(",\n")
                first = False
                payload = json.dumps(dict(row), sort_keys=True)
                handle.write(f"{spaces}{spaces}{payload}")
            handle.write(f"\n{spaces}]\n")
            handle.write("}\n")

    temp_path.replace(output_path)


def make_job_config(args: argparse.Namespace) -> bigquery.QueryJobConfig:
    job_config = bigquery.QueryJobConfig(use_query_cache=True)
    if args.maximum_bytes_billed is not None:
        if args.maximum_bytes_billed < 1:
            raise SystemExit("--maximum-bytes-billed must be at least 1.")
        job_config.maximum_bytes_billed = args.maximum_bytes_billed
    return job_config


def main() -> None:
    args = parse_args()
    months = iter_months(args.start_month, args.end_month)
    month_days = {month: iter_month_days(month) for month in months}
    total_days = sum(len(day_specs) for day_specs in month_days.values())
    if total_days == 0:
        raise SystemExit("No GH Archive days are available for the selected month range.")

    console = Console()

    client = bigquery.Client(project=args.billing_project, location=args.location)
    job_config = make_job_config(args)

    progress = Progress(
        SpinnerColumn(),
        TextColumn("[progress.description]{task.description}"),
        BarColumn(),
        MofNCompleteColumn(),
        TimeElapsedColumn(),
        console=console,
    )

    month_results: list[dict[str, object]] = []
    with progress:
        phase_task = progress.add_task("Current step - preparing", total=None)
        day_task = progress.add_task("Days processed", total=total_days)
        month_task = progress.add_task("Months processed", total=len(months))

        for month in months:
            progress.update(month_task, description=f"Months processed - {month}")
            result = process_month(
                client,
                month,
                month_days[month],
                cache_dir=args.cache_dir,
                candidate_cache_dir=args.candidate_cache_dir,
                job_config=job_config,
                force=args.force,
                reuse_current_day_cache=args.reuse_current_day_cache,
                skip_missing_days=args.skip_missing_days,
                progress=progress,
                phase_task=phase_task,
                day_task=day_task,
            )

            month_results.append(result)
            progress.advance(month_task)
            bytes_processed = result.get("total_bytes_processed")
            bytes_label = f", {bytes_processed:,} bytes processed" if bytes_processed else ""
            console.log(
                f"{month}: {result['status']}, {result['repo_count']:,} repos"
                f", {result['day_count']:,} days"
                f"{', cached' if result.get('cached') else ''}{bytes_label}"
            )

        mergeable_results = [
            result for result in month_results if result.get("monthly_stat_path")
        ]
        conn: sqlite3.Connection | None = None
        repository_count: int | None = None

        if not args.force:
            progress.update(phase_task, description="Checking cached merge SQLite")
            for current_cache_dir in unique_cache_dirs(args.cache_dir, args.candidate_cache_dir):
                candidate_db_path = merge_cache_path(current_cache_dir)
                console.log(f"Checking cached merge SQLite at {candidate_db_path}")
                if not candidate_db_path.exists():
                    continue

                try:
                    conn = open_cached_merge_db(candidate_db_path)
                    ensure_candidates_table(conn)
                except sqlite3.Error as exc:
                    if conn is not None:
                        conn.close()
                    conn = None
                    repository_count = None
                    console.log(
                        f"{candidate_db_path}: cached merge SQLite is not reusable ({exc})"
                    )
                    continue

                progress.update(
                    phase_task,
                    description=f"Using cached merge SQLite {candidate_db_path}",
                )
                console.log(f"Reusing cached merge SQLite at {candidate_db_path}")
                break

        if conn is None:
            progress.update(
                phase_task,
                description="Merging monthly stats - opening SQLite database",
            )
            merge_db_estimated_bytes = (
                sum(
                    path_size(Path(str(result["monthly_stat_path"])))
                    for result in mergeable_results
                )
                * MERGE_DB_ESTIMATE_MULTIPLIER
            )
            merge_cache_dir = choose_cache_write_dir(
                args.cache_dir,
                args.candidate_cache_dir,
                merge_db_estimated_bytes,
            )
            db_path = merge_cache_path(merge_cache_dir)
            conn = open_merge_db(db_path)

            merge_task = progress.add_task(
                "Merge monthly statistics",
                total=len(mergeable_results),
            )
            for result in mergeable_results:
                progress.update(phase_task, description=f"Merging {result['month']} monthly cache")
                monthly_stat_path = Path(str(result["monthly_stat_path"]))
                row_count = merge_month_cache(conn, monthly_stat_path)
                console.log(f"{result['month']}: merged {row_count:,} monthly rows")
                progress.advance(merge_task)

            repository_count = count_candidates(conn)

        if repository_count is None:
            repository_count = count_candidates(conn)

        progress.update(phase_task, description=f"Writing final JSON to {args.output}")
        output_task = progress.add_task("Write final JSON", total=1)
        write_json_output(
            conn,
            args.output,
            start_month=args.start_month,
            end_month=args.end_month,
            month_results=month_results,
            repository_count=repository_count,
            indent=args.indent,
        )
        progress.advance(output_task)
        conn.close()
        progress.update(phase_task, description="Done")

    console.print(
        f"Wrote {repository_count:,} candidate repositories to {args.output}",
        style="bold green",
    )


if __name__ == "__main__":
    main()
