#!/usr/bin/env python3

from __future__ import annotations

import sys
from pathlib import Path

from security_scan_security_enhancement_commits import DEFAULT_CACHE_DIR, parse_args, run

SCANNER_NAME = "cisco"
SCANNER_TEMPLATE = (
    "skill-scanner scan {target_dir} --format json --output-json {output_json} "
    "--lenient --use-behavioral --use-trigger --use-llm "
    "--llm-provider openai-compatible --llm-max-tokens 81920"
)


def main() -> None:
    args = parse_args()
    if not args.disable_default_scanners and not args.scanner:
        args.disable_default_scanners = True
        args.scanner = [f"{SCANNER_NAME}={SCANNER_TEMPLATE}"]
    if "--cache-db" not in sys.argv:
        args.cache_db = DEFAULT_CACHE_DIR / f"{SCANNER_NAME}_security_enhancement_scan_cache.sqlite"
    if "--materialized-dir" not in sys.argv:
        args.materialized_dir = DEFAULT_CACHE_DIR / f"{SCANNER_NAME}_materialized"
    if "--output-dir" not in sys.argv:
        args.output_dir = Path(__file__).resolve().parents[2] / "results/security" / SCANNER_NAME
    run(args)


if __name__ == "__main__":
    main()
