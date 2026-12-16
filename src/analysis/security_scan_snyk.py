#!/usr/bin/env python3

from __future__ import annotations

import os
import sys
from pathlib import Path

from security_scan_security_enhancement_commits import DEFAULT_CACHE_DIR, parse_args, run

SCANNER_NAME = "snyk"
SCANNER_TEMPLATE = (
    "snyk-agent-scan scan {target_dir} --skills --json --no-bootstrap --print-errors > {output_json}"
)


def main() -> None:
    args = parse_args()
    if args.stage in {"all", "scan"} and not os.environ.get("SNYK_TOKEN"):
        raise SystemExit("SNYK_TOKEN is required for snyk-agent-scan scan.")
    if not args.disable_default_scanners and not args.scanner:
        args.disable_default_scanners = True
        args.scanner = [f"{SCANNER_NAME}={SCANNER_TEMPLATE}"]
    if "--cache-db" not in sys.argv:
        args.cache_db = DEFAULT_CACHE_DIR / f"{SCANNER_NAME}_security_enhancement_scan_cache.sqlite"
    if "--materialized-dir" not in sys.argv:
        args.materialized_dir = DEFAULT_CACHE_DIR / f"{SCANNER_NAME}_materialized"
    if "--output-dir" not in sys.argv:
        args.output_dir = Path(__file__).resolve().parents[2] / "results/security" / SCANNER_NAME
    if "--scanner-workers" not in sys.argv:
        args.scanner_workers = 1
    if "--scanner-timeout" not in sys.argv:
        args.scanner_timeout = 1200
    if "--scanner-request-interval" not in sys.argv:
        args.scanner_request_interval = 1.0
    run(args)


if __name__ == "__main__":
    main()
