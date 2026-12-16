#!/usr/bin/env python3

from __future__ import annotations

import argparse
import calendar
import gzip
import json
import re
import sqlite3
import time
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Iterable

import requests
from rich.console import Console
from rich.progress import (
    BarColumn,
    MofNCompleteColumn,
    Progress,
    SpinnerColumn,
    TextColumn,
    TimeElapsedColumn,
)


BASE_URL = "https://data.gharchive.org"
MONTH_RE = re.compile(r"^\d{6}$")
DATA_ROOT = Path(__file__).resolve().parents[2] / "data/collection"


@dataclass(frozen=True)
class HourSpec:
    dt: datetime

    @property
    def month(self) -> str:
        return self.dt.strftime("%Y%m")

    @property
    def key(self) -> str:
        return f"{self.dt.year:04d}-{self.dt.month:02d}-{self.dt.day:02d}-{self.dt.hour}"

    @property
    def archive_name(self) -> str:
        return f"{self.key}.json.gz"

    @property
    def stat_name(self) -> str:
        return f"{self.key}.jsonl"

    @property
    def url(self) -> str:
        return f"{BASE_URL}/{self.archive_name}"


class ArchiveNotFoundError(RuntimeError):
    pass


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Collect GitHub candidate repos from downloaded GH Archive PushEvent data."
    )
    parser.add_argument(
        "--start-month",
        default="202401",
        help="First GH Archive month to process, formatted as YYYYMM. Default: 202401.",
    )
    parser.add_argument(
        "--end-month",
        default=datetime.now(UTC).strftime("%Y%m"),
        help="Last GH Archive month to process, formatted as YYYYMM. Default: current UTC month.",
    )
    parser.add_argument(
        "--download-dir",
        type=Path,
        default=DATA_ROOT / "gharchive-raw",
        help="Directory for downloaded GH Archive .json.gz files.",
    )
    parser.add_argument(
        "--cache-dir",
        type=Path,
        default=DATA_ROOT / "gharchive-candidates",
        help="Directory for hourly/monthly statistics and resumable manifests.",
    )
    parser.add_argument(
        "--output",
        type=Path,
        default=DATA_ROOT / "candidate_repos.json",
        help="Final JSON output path.",
    )
    parser.add_argument(
        "--force",
        action="store_true",
        help="Rebuild cached hourly and monthly statistics.",
    )
    parser.add_argument(
        "--keep-archives",
        action="store_true",
        help="Keep downloaded .json.gz archives after hourly stats are cached.",
    )
    parser.add_argument(
        "--lag-hours",
        type=int,
        default=2,
        help="For the current month, only process hours older than this UTC lag. Default: 2.",
    )
    parser.add_argument(
        "--retries",
        type=int,
        default=5,
        help="Download retry count per hourly archive. Default: 5.",
    )
    parser.add_argument(
        "--timeout",
        type=int,
        default=60,
        help="HTTP timeout in seconds for each request. Default: 60.",
    )
    parser.add_argument(
        "--skip-failed-hours",
        action="store_true",
        help="Continue past unavailable hours and mark the month as partial.",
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


def iter_month_hours(month: str, *, lag_hours: int) -> list[HourSpec]:
    year = int(month[:4])
    month_number = int(month[4:])
    days = calendar.monthrange(year, month_number)[1]
    now_floor = datetime.now(UTC).replace(minute=0, second=0, microsecond=0)
    cutoff = now_floor - timedelta(hours=max(lag_hours, 0))
    specs: list[HourSpec] = []

    for day in range(1, days + 1):
        for hour in range(24):
            dt = datetime(year, month_number, day, hour, tzinfo=UTC)
            if dt >= cutoff:
                continue
            specs.append(HourSpec(dt))
    return specs


def full_month_hour_count(month: str) -> int:
    year = int(month[:4])
    month_number = int(month[4:])
    return calendar.monthrange(year, month_number)[1] * 24


def unique_day_keys(hour_specs: list[HourSpec]) -> list[str]:
    seen: set[str] = set()
    days: list[str] = []
    for spec in hour_specs:
        day = spec.dt.strftime("%Y-%m-%d")
        if day not in seen:
            seen.add(day)
            days.append(day)
    return days


def group_specs_by_day(hour_specs: list[HourSpec]) -> list[tuple[str, list[HourSpec]]]:
    groups: list[tuple[str, list[HourSpec]]] = []
    current_day = ""
    current_specs: list[HourSpec] = []

    for spec in hour_specs:
        day = spec.dt.strftime("%Y-%m-%d")
        if current_specs and day != current_day:
            groups.append((current_day, current_specs))
            current_specs = []
        current_day = day
        current_specs.append(spec)

    if current_specs:
        groups.append((current_day, current_specs))
    return groups


def iso_now() -> str:
    return datetime.now(UTC).isoformat().replace("+00:00", "Z")


def atomic_write_json(path: Path, payload: object) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temp_path = path.with_suffix(path.suffix + ".tmp")
    with temp_path.open("w", encoding="utf-8") as handle:
        json.dump(payload, handle, indent=2, sort_keys=True)
        handle.write("\n")
    temp_path.replace(path)


def read_manifest(path: Path, month: str) -> dict[str, object]:
    if not path.exists():
        return {
            "month": month,
            "source": "GH Archive hourly archives",
            "event_type": "PushEvent",
            "processed_hours": {},
            "failed_hours": {},
            "skipped_hours": {},
            "monthly_stats": None,
            "updated_at": iso_now(),
        }

    with path.open("r", encoding="utf-8") as handle:
        manifest = json.load(handle)

    manifest.setdefault("processed_hours", {})
    manifest.setdefault("failed_hours", {})
    manifest.setdefault("skipped_hours", {})
    manifest.setdefault("monthly_stats", None)
    return manifest


def write_manifest(path: Path, manifest: dict[str, object]) -> None:
    manifest["updated_at"] = iso_now()
    atomic_write_json(path, manifest)


def download_archive(
    session: requests.Session,
    spec: HourSpec,
    archive_path: Path,
    *,
    retries: int,
    timeout: int,
) -> str:
    if archive_path.exists() and archive_path.stat().st_size > 0:
        return "cached"

    archive_path.parent.mkdir(parents=True, exist_ok=True)
    temp_path = archive_path.with_suffix(archive_path.suffix + ".tmp")
    if temp_path.exists():
        temp_path.unlink()

    last_error = ""
    for attempt in range(1, retries + 1):
        try:
            with session.get(spec.url, stream=True, timeout=timeout) as response:
                if response.status_code == 404:
                    raise ArchiveNotFoundError(f"{spec.url} returned 404")
                if response.status_code in {429, 500, 502, 503, 504}:
                    retry_after = response.headers.get("retry-after")
                    if retry_after:
                        sleep_for = int(retry_after)
                    else:
                        sleep_for = min(2**attempt, 60)
                    last_error = f"HTTP {response.status_code}"
                    time.sleep(sleep_for)
                    continue
                response.raise_for_status()

                with temp_path.open("wb") as handle:
                    for chunk in response.iter_content(chunk_size=1024 * 1024):
                        if chunk:
                            handle.write(chunk)
                temp_path.replace(archive_path)
                return "downloaded"
        except requests.RequestException as exc:
            last_error = str(exc)
            if attempt == retries:
                break
            time.sleep(min(2**attempt, 60))

    if temp_path.exists():
        temp_path.unlink()
    raise RuntimeError(f"Failed to download {spec.url}: {last_error}")


def process_archive(spec: HourSpec, archive_path: Path, stat_path: Path) -> dict[str, int]:
    stats: dict[int, dict[str, object]] = {}
    push_event_count = 0
    line_count = 0

    with gzip.open(archive_path, "rt", encoding="utf-8") as handle:
        for line_count, line in enumerate(handle, start=1):
            if not line.strip():
                continue
            event = json.loads(line)
            if event.get("type") != "PushEvent":
                continue

            repo = event.get("repo") or {}
            repo_id = repo.get("id")
            repo_name = repo.get("name")
            created_at = event.get("created_at")
            if repo_id is None or not repo_name or not created_at:
                continue

            repo_id = int(repo_id)
            current = stats.get(repo_id)
            if current is None:
                stats[repo_id] = {
                    "repo_id": repo_id,
                    "repo_name": repo_name,
                    "push_event_count": 1,
                    "first_push_at": created_at,
                    "last_push_at": created_at,
                    "hour": spec.key,
                }
            else:
                current["push_event_count"] = int(current["push_event_count"]) + 1
                if created_at < str(current["first_push_at"]):
                    current["first_push_at"] = created_at
                if created_at >= str(current["last_push_at"]):
                    current["last_push_at"] = created_at
                    current["repo_name"] = repo_name
            push_event_count += 1

    stat_path.parent.mkdir(parents=True, exist_ok=True)
    temp_path = stat_path.with_suffix(stat_path.suffix + ".tmp")
    with temp_path.open("w", encoding="utf-8") as handle:
        for item in sorted(stats.values(), key=lambda value: str(value["repo_name"])):
            handle.write(json.dumps(item, sort_keys=True))
            handle.write("\n")
    temp_path.replace(stat_path)

    return {
        "line_count": line_count,
        "push_event_count": push_event_count,
        "repo_count": len(stats),
    }


def cached_row_count(path: Path) -> int:
    if not path.exists():
        return 0
    with path.open("r", encoding="utf-8") as handle:
        return sum(1 for _ in handle)


def ensure_hour_stat(
    session: requests.Session,
    spec: HourSpec,
    *,
    archive_dir: Path,
    hourly_stat_dir: Path,
    manifest: dict[str, object],
    manifest_path: Path,
    keep_archives: bool,
    force: bool,
    retries: int,
    timeout: int,
    set_step: Callable[[str], None],
) -> str:
    archive_path = archive_dir / spec.archive_name
    stat_path = hourly_stat_dir / spec.stat_name
    processed_hours = manifest["processed_hours"]
    assert isinstance(processed_hours, dict)

    if stat_path.exists() and not force:
        set_step(f"using cached hourly stats for {spec.key}")
        failed_hours = manifest["failed_hours"]
        assert isinstance(failed_hours, dict)
        failed_hours.pop(spec.key, None)
        skipped_hours = manifest["skipped_hours"]
        assert isinstance(skipped_hours, dict)
        skipped_hours.pop(spec.key, None)
        if spec.key not in processed_hours:
            processed_hours[spec.key] = {
                "stat_path": str(stat_path),
                "repo_count": cached_row_count(stat_path),
                "processed_at": iso_now(),
                "cached": True,
            }
        write_manifest(manifest_path, manifest)
        return "cached"

    if archive_path.exists() and archive_path.stat().st_size > 0:
        set_step(f"using cached archive for {spec.key}")
    else:
        set_step(f"downloading {spec.archive_name}")
    download_status = download_archive(
        session,
        spec,
        archive_path,
        retries=retries,
        timeout=timeout,
    )
    set_step(f"parsing PushEvent data from {spec.archive_name}")
    counts = process_archive(spec, archive_path, stat_path)
    set_step(f"writing hourly stats for {spec.key}")
    processed_hours[spec.key] = {
        "archive_status": download_status,
        "stat_path": str(stat_path),
        "line_count": counts["line_count"],
        "push_event_count": counts["push_event_count"],
        "repo_count": counts["repo_count"],
        "processed_at": iso_now(),
        "cached": False,
    }

    failed_hours = manifest["failed_hours"]
    assert isinstance(failed_hours, dict)
    failed_hours.pop(spec.key, None)
    skipped_hours = manifest["skipped_hours"]
    assert isinstance(skipped_hours, dict)
    skipped_hours.pop(spec.key, None)
    write_manifest(manifest_path, manifest)

    if not keep_archives and archive_path.exists():
        archive_path.unlink()

    return download_status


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
    hour_specs: list[HourSpec],
    *,
    hourly_stat_dir: Path,
    monthly_stat_path: Path,
    work_db_path: Path,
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

    for spec in hour_specs:
        stat_path = hourly_stat_dir / spec.stat_name
        for batch in batched(read_jsonl(stat_path), 10_000):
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


def month_cache_current(
    manifest: dict[str, object],
    monthly_stat_path: Path,
    expected_hour_keys: list[str],
    *,
    force: bool,
) -> bool:
    if force or not monthly_stat_path.exists():
        return False

    monthly_stats = manifest.get("monthly_stats")
    if not isinstance(monthly_stats, dict):
        return False

    failed_hours = manifest.get("failed_hours")
    if isinstance(failed_hours, dict):
        active_failed_hours = [key for key in failed_hours if key in expected_hour_keys]
        if active_failed_hours:
            return False

    skipped_hours = manifest.get("skipped_hours")
    if not isinstance(skipped_hours, dict):
        skipped_hours = {}

    skipped_hour_keys = [key for key in expected_hour_keys if key in skipped_hours]
    skipped_hour_key_set = set(skipped_hour_keys)
    expected_processed_hour_keys = [
        key for key in expected_hour_keys if key not in skipped_hour_key_set
    ]
    if skipped_hour_keys:
        return (
            monthly_stats.get("hour_keys") == expected_processed_hour_keys
            and monthly_stats.get("skipped_hour_keys") == skipped_hour_keys
        )

    return monthly_stats.get("hour_keys") == expected_hour_keys


def process_month(
    session: requests.Session,
    month: str,
    hour_specs: list[HourSpec],
    *,
    download_dir: Path,
    cache_dir: Path,
    progress: Progress,
    day_task: int,
    keep_archives: bool,
    force: bool,
    retries: int,
    timeout: int,
    skip_failed_hours: bool,
) -> dict[str, object]:
    archive_dir = download_dir / month
    hourly_stat_dir = cache_dir / "hourly-stats" / month
    monthly_stat_path = cache_dir / "monthly-stats" / f"{month}.jsonl"
    manifest_path = cache_dir / "manifests" / f"{month}.json"
    manifest = read_manifest(manifest_path, month)

    expected_hour_keys = [spec.key for spec in hour_specs]
    if not expected_hour_keys:
        raise RuntimeError(f"No available GH Archive hours for {month}.")

    if month_cache_current(manifest, monthly_stat_path, expected_hour_keys, force=force):
        progress.update(day_task, description=f"Days completed - using cached {month} monthly stats")
        progress.advance(day_task, advance=len(unique_day_keys(hour_specs)))
        monthly_stats = manifest.get("monthly_stats")
        assert isinstance(monthly_stats, dict)
        cached_hour_keys = monthly_stats.get("hour_keys", expected_hour_keys)
        if not isinstance(cached_hour_keys, list):
            cached_hour_keys = expected_hour_keys
        cached_skipped_hour_keys = monthly_stats.get("skipped_hour_keys", [])
        if not isinstance(cached_skipped_hour_keys, list):
            cached_skipped_hour_keys = []
        return {
            "month": month,
            "status": manifest.get("status", "cached"),
            "monthly_stat_path": str(monthly_stat_path),
            "repo_count": cached_row_count(monthly_stat_path),
            "hour_count": len(cached_hour_keys),
            "skipped_hour_count": len(cached_skipped_hour_keys),
            "cached": True,
        }

    hour_task = progress.add_task(f"Hourly archives - {month}", total=len(hour_specs))
    processed_specs: list[HourSpec] = []
    failed_hours = manifest["failed_hours"]
    assert isinstance(failed_hours, dict)
    skipped_hours = manifest["skipped_hours"]
    assert isinstance(skipped_hours, dict)

    def set_step(message: str) -> None:
        progress.update(day_task, description=f"Days completed - {message}")
        progress.update(hour_task, description=f"Hourly archives - {message}")

    try:
        for day, day_specs in group_specs_by_day(hour_specs):
            set_step(f"processing {day}")
            for spec in day_specs:
                try:
                    ensure_hour_stat(
                        session,
                        spec,
                        archive_dir=archive_dir,
                        hourly_stat_dir=hourly_stat_dir,
                        manifest=manifest,
                        manifest_path=manifest_path,
                        keep_archives=keep_archives,
                        force=force,
                        retries=retries,
                        timeout=timeout,
                        set_step=set_step,
                    )
                    processed_specs.append(spec)
                except ArchiveNotFoundError as exc:
                    failed_hours.pop(spec.key, None)
                    skipped_hours[spec.key] = {
                        "url": spec.url,
                        "status": "missing",
                        "http_status": 404,
                        "error": str(exc),
                        "skipped_at": iso_now(),
                    }
                    write_manifest(manifest_path, manifest)
                    set_step(f"skipping missing archive for {spec.key}")
                except Exception as exc:
                    skipped_hours.pop(spec.key, None)
                    failed_hours[spec.key] = {
                        "url": spec.url,
                        "error": str(exc),
                        "failed_at": iso_now(),
                    }
                    write_manifest(manifest_path, manifest)
                    if not skip_failed_hours:
                        raise
                finally:
                    progress.advance(hour_task)

            day_complete = all(
                (
                    (hourly_stat_dir / spec.stat_name).exists()
                    and spec.key not in failed_hours
                )
                or spec.key in skipped_hours
                for spec in day_specs
            )
            if day_complete:
                progress.advance(day_task)
    finally:
        progress.remove_task(hour_task)

    processed_specs = [
        spec
        for spec in hour_specs
        if (hourly_stat_dir / spec.stat_name).exists() and spec.key not in failed_hours
    ]
    if not processed_specs:
        raise RuntimeError(f"No hourly stats were produced for {month}.")

    progress.update(day_task, description=f"Days completed - rebuilding {month} monthly stats")
    monthly_rows = rebuild_month_cache(
        month,
        processed_specs,
        hourly_stat_dir=hourly_stat_dir,
        monthly_stat_path=monthly_stat_path,
        work_db_path=cache_dir / "monthly-stats" / f"{month}.sqlite",
    )

    full_hour_count = full_month_hour_count(month)
    active_failed_hours = [key for key in failed_hours if key in expected_hour_keys]
    active_skipped_hours = [
        spec.key for spec in hour_specs if spec.key in skipped_hours
    ]
    status = (
        "complete"
        if (
            len(processed_specs) == full_hour_count
            and not active_failed_hours
            and not active_skipped_hours
        )
        else "partial"
    )
    manifest["status"] = status
    manifest["expected_hour_count"] = len(expected_hour_keys)
    manifest["processed_hour_count"] = len(processed_specs)
    manifest["skipped_hour_count"] = len(active_skipped_hours)
    manifest["monthly_stats"] = {
        "path": str(monthly_stat_path),
        "repo_count": monthly_rows,
        "hour_keys": [spec.key for spec in processed_specs],
        "skipped_hour_keys": active_skipped_hours,
        "rebuilt_at": iso_now(),
    }
    write_manifest(manifest_path, manifest)

    return {
        "month": month,
        "status": status,
        "monthly_stat_path": str(monthly_stat_path),
        "repo_count": monthly_rows,
        "hour_count": len(processed_specs),
        "skipped_hour_count": len(active_skipped_hours),
        "cached": False,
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
        "source": "GH Archive hourly archives",
        "event_type": "PushEvent",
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
    ORDER BY repo_name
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
            metadata_items = list(metadata.items())
            for key, value in metadata_items:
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


def main() -> None:
    args = parse_args()
    if args.retries < 1:
        raise SystemExit("--retries must be at least 1.")
    if args.timeout < 1:
        raise SystemExit("--timeout must be at least 1.")
    if args.lag_hours < 0:
        raise SystemExit("--lag-hours cannot be negative.")

    months = iter_months(args.start_month, args.end_month)
    month_hours = {
        month: iter_month_hours(month, lag_hours=args.lag_hours)
        for month in months
    }
    total_days = sum(len(unique_day_keys(hour_specs)) for hour_specs in month_hours.values())
    if total_days == 0:
        raise SystemExit("No GH Archive days are available for the selected month range.")

    args.download_dir.mkdir(parents=True, exist_ok=True)
    args.cache_dir.mkdir(parents=True, exist_ok=True)
    console = Console()

    progress = Progress(
        SpinnerColumn(),
        TextColumn("[progress.description]{task.description}"),
        BarColumn(),
        MofNCompleteColumn(),
        TimeElapsedColumn(),
        console=console,
    )

    session = requests.Session()
    session.headers.update({"User-Agent": "skillemp-gharchive-candidate-collector/0.1"})

    month_results: list[dict[str, object]] = []
    with progress:
        day_task = progress.add_task("Days completed - preparing", total=total_days)
        month_task = progress.add_task("Process monthly GH Archive data", total=len(months))
        for month in months:
            progress.update(day_task, description=f"Days completed - starting {month}")
            result = process_month(
                session,
                month,
                month_hours[month],
                download_dir=args.download_dir,
                cache_dir=args.cache_dir,
                progress=progress,
                day_task=day_task,
                keep_archives=args.keep_archives,
                force=args.force,
                retries=args.retries,
                timeout=args.timeout,
                skip_failed_hours=args.skip_failed_hours,
            )
            month_results.append(result)
            skipped_hour_count = int(result.get("skipped_hour_count", 0))
            skipped_summary = (
                f", {skipped_hour_count:,} skipped" if skipped_hour_count else ""
            )
            console.log(
                f"{month}: {result['status']}, {result['repo_count']:,} repos, "
                f"{result['hour_count']:,} hours{skipped_summary}"
            )
            progress.advance(month_task)

        db_path = args.cache_dir / "candidate_merge.sqlite"
        conn = open_merge_db(db_path)

        progress.update(day_task, description="Days completed - merging monthly stats")
        merge_task = progress.add_task("Merge monthly statistics", total=len(month_results))
        for result in month_results:
            monthly_stat_path = Path(str(result["monthly_stat_path"]))
            row_count = merge_month_cache(conn, monthly_stat_path)
            console.log(f"{result['month']}: merged {row_count:,} monthly rows")
            progress.advance(merge_task)

        repository_count = count_candidates(conn)
        progress.update(day_task, description="Days completed - writing final JSON")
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

    console.print(
        f"Wrote {repository_count:,} candidate repositories to {args.output}",
        style="bold green",
    )


if __name__ == "__main__":
    main()
