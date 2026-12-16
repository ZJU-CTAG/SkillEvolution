#!/usr/bin/env python3

from __future__ import annotations

import argparse
import calendar
import json
import re
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any, Iterable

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
DEFAULT_MAXIMUM_BYTES_BILLED = 1_000_000_000_000
PROGRESS_UPDATE_ROW_INTERVAL = 5_000
QUERY_VERSION = 1
DATA_ROOT = Path(__file__).resolve().parents[2] / "data/collection"

QUERY_TEMPLATE = """
SELECT
  CAST(repo.id AS INT64) AS repo_id,
  ARRAY_AGG(repo.name IGNORE NULLS ORDER BY created_at DESC LIMIT 1)[OFFSET(0)] AS repo_name,
  COUNTIF(type = 'WatchEvent') AS watch_event_count,
  COUNTIF(type = 'PushEvent') AS push_event_count,
  COUNT(DISTINCT CONCAT('20', _TABLE_SUFFIX)) AS days_seen,
  COUNT(DISTINCT IF(type = 'WatchEvent', CONCAT('20', _TABLE_SUFFIX), NULL)) AS watch_days_seen,
  COUNT(DISTINCT IF(type = 'PushEvent', CONCAT('20', _TABLE_SUFFIX), NULL)) AS push_days_seen,
  COUNT(DISTINCT SUBSTR(CONCAT('20', _TABLE_SUFFIX), 1, 6)) AS months_seen,
  SUBSTR(MIN(CONCAT('20', _TABLE_SUFFIX)), 1, 6) AS first_seen_month,
  SUBSTR(MAX(CONCAT('20', _TABLE_SUFFIX)), 1, 6) AS last_seen_month,
  FORMAT_TIMESTAMP('%Y-%m-%dT%H:%M:%SZ', MIN(created_at)) AS first_event_at,
  FORMAT_TIMESTAMP('%Y-%m-%dT%H:%M:%SZ', MAX(created_at)) AS last_event_at,
  FORMAT_TIMESTAMP(
    '%Y-%m-%dT%H:%M:%SZ',
    MIN(IF(type = 'WatchEvent', created_at, NULL))
  ) AS first_watch_at,
  FORMAT_TIMESTAMP(
    '%Y-%m-%dT%H:%M:%SZ',
    MAX(IF(type = 'WatchEvent', created_at, NULL))
  ) AS last_watch_at,
  FORMAT_TIMESTAMP(
    '%Y-%m-%dT%H:%M:%SZ',
    MIN(IF(type = 'PushEvent', created_at, NULL))
  ) AS first_push_at,
  FORMAT_TIMESTAMP(
    '%Y-%m-%dT%H:%M:%SZ',
    MAX(IF(type = 'PushEvent', created_at, NULL))
  ) AS last_push_at
FROM `githubarchive.day.20*`
WHERE _TABLE_SUFFIX BETWEEN '{start_suffix}' AND '{end_suffix}'
  AND type IN ('WatchEvent', 'PushEvent')
  AND repo.id IS NOT NULL
  AND repo.name IS NOT NULL
GROUP BY repo_id
HAVING COUNTIF(type = 'WatchEvent') >= @min_watch_events
   AND COUNTIF(type = 'PushEvent') >= @min_push_events
ORDER BY watch_event_count DESC, push_event_count DESC, repo_name
"""


def parse_args() -> argparse.Namespace:
    current_month = datetime.now(UTC).strftime("%Y%m")
    parser = argparse.ArgumentParser(
        description=(
            "Collect repositories from GH Archive BigQuery where WatchEvent and "
            "PushEvent counts pass configured thresholds."
        )
    )
    parser.add_argument(
        "--start-month",
        default=current_month,
        help=f"First GH Archive month to query, formatted as YYYYMM. Default: {current_month}.",
    )
    parser.add_argument(
        "--end-month",
        default=current_month,
        help=f"Last GH Archive month to query, formatted as YYYYMM. Default: {current_month}.",
    )
    parser.add_argument(
        "--min-watch-events",
        "--min-star-events",
        dest="min_watch_events",
        type=int,
        default=0,
        help=(
            "Minimum WatchEvent count to keep. Default: 0, meaning WatchEvent >= 0."
        ),
    )
    parser.add_argument(
        "--min-push-events",
        type=int,
        default=1,
        help=(
            "Minimum PushEvent count to keep. Default: 1, meaning PushEvent >= 1."
        ),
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
            "BigQuery safety cap for the query. "
            f"Default: {DEFAULT_MAXIMUM_BYTES_BILLED} bytes (1 TB)."
        ),
    )
    parser.add_argument(
        "--output",
        type=Path,
        help=(
            "JSONL output path. Default includes the selected thresholds, for example "
            f"{default_output_path(0, 1)}."
        ),
    )
    parser.add_argument(
        "--page-size",
        type=int,
        default=10_000,
        help="BigQuery result page size. Default: 10000.",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Estimate bytes processed without writing output.",
    )
    args = parser.parse_args()
    if args.output is None:
        args.output = default_output_path(args.min_watch_events, args.min_push_events)
    return args


def default_output_path(min_watch_events: int, min_push_events: int) -> Path:
    return (
        DATA_ROOT
        / f"star_push_repos_bigquery_watch_ge_{min_watch_events}_push_ge_{min_push_events}.jsonl"
    )


def validate_month(value: str) -> None:
    if not MONTH_RE.match(value):
        raise SystemExit(f"Invalid month {value!r}; expected YYYYMM.")

    year = int(value[:4])
    month = int(value[4:6])
    if year < 2000 or year > 2099:
        raise SystemExit(
            f"Invalid month {value!r}; this script expects GH Archive years 2000-2099."
        )
    if month < 1 or month > 12:
        raise SystemExit(f"Invalid month {value!r}; month must be 01-12.")


def month_start(value: str) -> date:
    validate_month(value)
    return date(int(value[:4]), int(value[4:6]), 1)


def month_end(value: str) -> date:
    validate_month(value)
    year = int(value[:4])
    month = int(value[4:6])
    return date(year, month, calendar.monthrange(year, month)[1])


def selected_date_range(start_month: str, end_month: str) -> tuple[date, date]:
    start = month_start(start_month)
    end = month_end(end_month)
    if start > end:
        raise SystemExit("--start-month must be earlier than or equal to --end-month.")

    today = datetime.now(UTC).date()
    if month_start(end_month) > month_start(today.strftime("%Y%m")):
        raise SystemExit("--end-month cannot be later than the current UTC month.")
    if end > today:
        end = today
    if start > end:
        raise SystemExit("No GH Archive days are available for the selected month range.")
    return start, end


def yymmdd(value: date) -> str:
    return value.strftime("%y%m%d")


def yyyymmdd(value: date) -> str:
    return value.strftime("%Y%m%d")


def iso_now() -> str:
    return datetime.now(UTC).isoformat().replace("+00:00", "Z")


def build_query(start: date, end: date) -> str:
    return QUERY_TEMPLATE.format(start_suffix=yymmdd(start), end_suffix=yymmdd(end))


def make_job_config(args: argparse.Namespace) -> bigquery.QueryJobConfig:
    if args.maximum_bytes_billed is not None and args.maximum_bytes_billed < 1:
        raise SystemExit("--maximum-bytes-billed must be at least 1.")
    if args.min_watch_events < 0:
        raise SystemExit("--min-watch-events cannot be negative.")
    if args.min_push_events < 0:
        raise SystemExit("--min-push-events cannot be negative.")
    if args.page_size < 1:
        raise SystemExit("--page-size must be at least 1.")

    job_config = bigquery.QueryJobConfig(
        use_query_cache=not args.dry_run,
        dry_run=args.dry_run,
        query_parameters=[
            bigquery.ScalarQueryParameter(
                "min_watch_events",
                "INT64",
                args.min_watch_events,
            ),
            bigquery.ScalarQueryParameter(
                "min_push_events",
                "INT64",
                args.min_push_events,
            ),
        ],
    )
    if args.maximum_bytes_billed is not None:
        job_config.maximum_bytes_billed = args.maximum_bytes_billed
    return job_config


def row_to_record(row: bigquery.table.Row) -> dict[str, Any]:
    return {
        "repo_id": int(row["repo_id"]),
        "repo_name": row["repo_name"],
        "watch_event_count": int(row["watch_event_count"]),
        "push_event_count": int(row["push_event_count"]),
        "days_seen": int(row["days_seen"]),
        "watch_days_seen": int(row["watch_days_seen"]),
        "push_days_seen": int(row["push_days_seen"]),
        "months_seen": int(row["months_seen"]),
        "first_seen_month": row["first_seen_month"],
        "last_seen_month": row["last_seen_month"],
        "first_event_at": row["first_event_at"],
        "last_event_at": row["last_event_at"],
        "first_watch_at": row["first_watch_at"],
        "last_watch_at": row["last_watch_at"],
        "first_push_at": row["first_push_at"],
        "last_push_at": row["last_push_at"],
    }


def write_jsonl_output(
    rows: Iterable[bigquery.table.Row],
    output_path: Path,
    *,
    progress: Progress,
    task: TaskID,
    total_rows: int | None,
) -> int:
    output_path.parent.mkdir(parents=True, exist_ok=True)
    temp_path = output_path.with_suffix(output_path.suffix + ".tmp")
    rows_written = 0

    with temp_path.open("w", encoding="utf-8") as handle:
        for row in rows:
            handle.write(json.dumps(row_to_record(row), sort_keys=True))
            handle.write("\n")
            rows_written += 1
            if rows_written % PROGRESS_UPDATE_ROW_INTERVAL == 0:
                progress.update(
                    task,
                    completed=rows_written,
                    description=write_progress_description(rows_written, total_rows),
                )

    progress.update(
        task,
        completed=rows_written,
        description=write_progress_description(rows_written, total_rows),
    )
    temp_path.replace(output_path)
    return rows_written


def write_progress_description(rows_written: int, total_rows: int | None) -> str:
    if total_rows is None:
        return f"Writing JSONL - {rows_written:,} repos"
    return f"Writing JSONL - {rows_written:,}/{total_rows:,} repos"


def format_bytes(value: int | None) -> str:
    if value is None:
        return "unknown"
    units = ["B", "KiB", "MiB", "GiB", "TiB"]
    size = float(value)
    for unit in units:
        if size < 1024 or unit == units[-1]:
            return f"{size:.1f} {unit}" if unit != "B" else f"{int(size)} B"
        size /= 1024
    return f"{value} B"


def print_run_summary(
    console: Console,
    *,
    output_path: Path,
    rows_written: int,
    start: date,
    end: date,
    args: argparse.Namespace,
    job: bigquery.QueryJob,
) -> None:
    console.print(
        f"Wrote {rows_written:,} repositories to {output_path}",
        style="bold green",
    )
    console.print(
        json.dumps(
            {
                "generated_at": iso_now(),
                "source": "GH Archive BigQuery",
                "query_version": QUERY_VERSION,
                "event_types": ["WatchEvent", "PushEvent"],
                "start_day": yyyymmdd(start),
                "end_day": yyyymmdd(end),
                "min_watch_events": args.min_watch_events,
                "min_push_events": args.min_push_events,
                "repository_count": rows_written,
                "output": str(output_path),
                "job_id": job.job_id,
                "location": job.location,
                "cache_hit": job.cache_hit,
                "total_bytes_processed": job.total_bytes_processed,
                "total_bytes_billed": job.total_bytes_billed,
            },
            sort_keys=True,
        )
    )


def main() -> None:
    args = parse_args()
    start, end = selected_date_range(args.start_month, args.end_month)
    query = build_query(start, end)
    job_config = make_job_config(args)

    console = Console()
    console.log(
        "Querying GH Archive day tables "
        f"{yyyymmdd(start)} through {yyyymmdd(end)} "
        f"with WatchEvent >= {args.min_watch_events} and "
        f"PushEvent >= {args.min_push_events}"
    )

    client = bigquery.Client(project=args.billing_project, location=args.location)

    if args.dry_run:
        job = client.query(query, job_config=job_config)
        console.print(
            json.dumps(
                {
                    "source": "GH Archive BigQuery",
                    "query_version": QUERY_VERSION,
                    "dry_run": True,
                    "start_day": yyyymmdd(start),
                    "end_day": yyyymmdd(end),
                    "min_watch_events": args.min_watch_events,
                    "min_push_events": args.min_push_events,
                    "total_bytes_processed": job.total_bytes_processed,
                    "total_bytes_processed_human": format_bytes(
                        job.total_bytes_processed
                    ),
                },
                sort_keys=True,
            )
        )
        return

    progress = Progress(
        SpinnerColumn(),
        TextColumn("[progress.description]{task.description}"),
        BarColumn(),
        MofNCompleteColumn(),
        TimeElapsedColumn(),
        console=console,
    )

    with progress:
        task = progress.add_task("Submitting BigQuery query", total=None)
        job = client.query(query, job_config=job_config)
        progress.update(task, description=f"Waiting for BigQuery job {job.job_id}")
        rows = job.result(page_size=args.page_size)
        total_rows = getattr(rows, "total_rows", None)
        if total_rows is not None:
            progress.update(
                task,
                total=total_rows,
                completed=0,
                description=write_progress_description(0, total_rows),
            )
        else:
            progress.update(task, description=write_progress_description(0, None))

        rows_written = write_jsonl_output(
            rows,
            args.output,
            progress=progress,
            task=task,
            total_rows=total_rows,
        )

    print_run_summary(
        console,
        output_path=args.output,
        rows_written=rows_written,
        start=start,
        end=end,
        args=args,
        job=job,
    )


if __name__ == "__main__":
    main()
