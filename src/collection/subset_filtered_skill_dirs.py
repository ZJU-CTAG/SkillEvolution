#!/usr/bin/env python3

from __future__ import annotations

import argparse
import json
import random
from collections.abc import Iterable
from datetime import UTC, datetime
from pathlib import Path
from typing import Any


DATA_ROOT = Path(__file__).resolve().parents[2] / "data/collection"
DEFAULT_INPUT = DATA_ROOT / "filter-valid-skill-dirs" / "08_final_valid_skill_dirs.jsonl"
DEFAULT_OUTPUT_DIR = DATA_ROOT / "filter-valid-skill-dirs" / "subsets"
DEFAULT_COMMIT_FIELD = "valid_commit_count"
DEFAULT_COMMIT_THRESHOLD = 10


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Build a JSONL subset from 08_final_valid_skill_dirs.jsonl. "
            "Use --mode sample for random sampling, or --mode select for exact "
            "repo_name + skill_dir_path selection."
        )
    )
    parser.add_argument(
        "--mode",
        required=True,
        choices=("sample", "select"),
        help="sample: random sample from matching candidates; select: output all matching rows.",
    )
    parser.add_argument(
        "--input",
        type=Path,
        default=DEFAULT_INPUT,
        help=f"Final filtered skill-dir JSONL. Default: {DEFAULT_INPUT}.",
    )
    parser.add_argument(
        "--output",
        type=Path,
        help=f"Subset output JSONL. Default is generated under {DEFAULT_OUTPUT_DIR}.",
    )
    parser.add_argument(
        "--stats-output",
        type=Path,
        help="Optional stats JSON. Default: <output>.stats.json.",
    )
    parser.add_argument(
        "--missing-output",
        type=Path,
        help="Optional JSONL of requested include pairs not found in input.",
    )
    parser.add_argument(
        "--pair",
        action="append",
        default=[],
        help=(
            "Include one repo_name + skill_dir_path pair, formatted as "
            "'repo/name::skill/dir'. Root skill_dir can be 'repo/name::' or "
            "'repo/name::.'. Can be repeated."
        ),
    )
    parser.add_argument(
        "--pairs-file",
        type=Path,
        help=(
            "Optional include list. Supports JSONL objects with repo_name and "
            "skill_dir_path, TSV 'repo<TAB>skill_dir', or 'repo::skill_dir'."
        ),
    )
    parser.add_argument(
        "--exclude-pair",
        action="append",
        default=[],
        help=(
            "Exclude one repo_name + skill_dir_path pair. Same format as "
            "--pair. Can be repeated."
        ),
    )
    parser.add_argument(
        "--exclude-pairs-file",
        type=Path,
        help="Optional exclude list. Same formats as --pairs-file.",
    )
    parser.add_argument(
        "--exclude-repo",
        action="append",
        default=[],
        help=(
            "Exclude a repo owner or full repo_name, for example 'majiayu000' "
            "or 'owner/repo'. Can be repeated."
        ),
    )
    parser.add_argument(
        "--select-all",
        action="store_true",
        help=(
            "When no include pairs are given, allow all input rows as the "
            "candidate pool before condition and exclusion filters."
        ),
    )
    parser.add_argument(
        "--skill-dir-location",
        choices=("all", "root", "non-root"),
        default="all",
        help=(
            "Filter by skill_dir_path location. root keeps only repository-root "
            "skill dirs; non-root keeps only subdirectory skill dirs. Default: all."
        ),
    )
    parser.add_argument(
        "--min-stars",
        type=int,
        default=40,
        help="Require repository stargazers_count > this value. Default: 40.",
    )
    parser.add_argument(
        "--commit-field",
        default=DEFAULT_COMMIT_FIELD,
        help=f"Commit count field for threshold filtering. Default: {DEFAULT_COMMIT_FIELD}.",
    )
    parser.add_argument(
        "--commit-threshold",
        type=int,
        default=DEFAULT_COMMIT_THRESHOLD,
        help=f"Keep commit counts above this threshold. Default: {DEFAULT_COMMIT_THRESHOLD}.",
    )
    parser.add_argument(
        "--commit-max",
        type=int,
        help="Optional inclusive upper bound for the commit count field.",
    )
    parser.add_argument(
        "--include-equal",
        action="store_true",
        help="Use >= threshold instead of > threshold.",
    )
    parser.add_argument(
        "--sample-size",
        type=int,
        help="Required for --mode sample. Number of rows to sample without replacement.",
    )
    parser.add_argument(
        "--seed",
        type=int,
        default=0,
        help="Random seed for reproducible sampling. Default: 0.",
    )
    parser.add_argument(
        "--allow-smaller",
        action="store_true",
        help=(
            "In sample mode, if candidates are fewer than --sample-size, write "
            "all candidates instead of failing."
        ),
    )
    return parser.parse_args()


def iso_now() -> str:
    return datetime.now(UTC).isoformat().replace("+00:00", "Z")


def normalize_path(value: Any) -> str:
    path = str(value or "").strip().strip("/")
    return "" if path == "." else path


def skill_dir_pair(row: dict[str, Any]) -> tuple[str, str]:
    return (
        str(row.get("repo_name") or row.get("github_full_name") or ""),
        normalize_path(row.get("skill_dir_path")),
    )


def pair_to_payload(pair: tuple[str, str]) -> dict[str, str]:
    return {"repo_name": pair[0], "skill_dir_path": pair[1]}


def parse_pair_text(value: str, *, source: str) -> tuple[str, str]:
    if "::" in value:
        repo_name, skill_dir_path = value.split("::", 1)
    elif "\t" in value:
        repo_name, skill_dir_path = value.split("\t", 1)
    else:
        raise SystemExit(
            f"{source}: expected 'repo/name::skill/dir' or TSV "
            "'repo/name<TAB>skill/dir'"
        )
    repo_name = repo_name.strip()
    if not repo_name:
        raise SystemExit(f"{source}: repo_name is empty")
    return repo_name, normalize_path(skill_dir_path)


def parse_pair_json(payload: dict[str, Any], *, source: str) -> tuple[str, str]:
    repo_name = str(payload.get("repo_name") or payload.get("github_full_name") or "")
    repo_name = repo_name.strip()
    if not repo_name:
        raise SystemExit(f"{source}: repo_name is empty")
    return repo_name, normalize_path(payload.get("skill_dir_path"))


def read_pairs_file(path: Path) -> set[tuple[str, str]]:
    pairs: set[tuple[str, str]] = set()
    if not path.exists():
        raise SystemExit(f"Pairs file does not exist: {path}")
    with path.open("r", encoding="utf-8") as handle:
        for line_number, raw_line in enumerate(handle, start=1):
            line = raw_line.strip()
            if not line or line.startswith("#"):
                continue
            source = f"{path}:{line_number}"
            if line.startswith("{"):
                try:
                    payload = json.loads(line)
                except json.JSONDecodeError as exc:
                    raise SystemExit(f"{source}: invalid JSON: {exc}") from exc
                if not isinstance(payload, dict):
                    raise SystemExit(f"{source}: expected JSON object")
                pairs.add(parse_pair_json(payload, source=source))
            else:
                pairs.add(parse_pair_text(line, source=source))
    return pairs


def collect_pairs(
    values: list[str],
    pairs_file: Path | None,
    *,
    value_source: str,
) -> set[tuple[str, str]]:
    pairs = {parse_pair_text(value, source=value_source) for value in values}
    if pairs_file is not None:
        pairs.update(read_pairs_file(pairs_file))
    return pairs


def read_jsonl(path: Path) -> Iterable[dict[str, Any]]:
    if not path.exists():
        raise SystemExit(f"Input JSONL does not exist: {path}")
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


def int_or_none(value: Any) -> int | None:
    if value is None:
        return None
    try:
        parsed = int(value)
    except (TypeError, ValueError):
        return None
    return parsed if parsed >= 0 else None


def threshold_label(args: argparse.Namespace) -> str:
    if args.commit_threshold is None and args.commit_max is None:
        return f"stars_gt_{args.min_stars}"
    parts = [f"stars_gt_{args.min_stars}", args.commit_field]
    if args.commit_threshold is not None:
        op = "gte" if args.include_equal else "gt"
        parts.append(f"{op}_{args.commit_threshold}")
    if args.commit_max is not None:
        parts.append(f"lte_{args.commit_max}")
    return "_".join(parts)


def default_output_path(args: argparse.Namespace) -> Path:
    if args.mode == "sample":
        sample_size = args.sample_size if args.sample_size is not None else "missing"
        filename = (
            f"skill_dir_subset_sample_{threshold_label(args)}_"
            f"n_{sample_size}_seed_{args.seed}.jsonl"
        )
    else:
        filename = f"skill_dir_subset_select_{threshold_label(args)}.jsonl"
    return DEFAULT_OUTPUT_DIR / filename


def write_jsonl(path: Path, rows: Iterable[dict[str, Any]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temp_path = path.with_suffix(path.suffix + ".tmp")
    with temp_path.open("w", encoding="utf-8") as handle:
        for row in rows:
            handle.write(json.dumps(row, ensure_ascii=False, sort_keys=True))
            handle.write("\n")
    temp_path.replace(path)


def write_json(path: Path, payload: object) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temp_path = path.with_suffix(path.suffix + ".tmp")
    with temp_path.open("w", encoding="utf-8") as handle:
        json.dump(payload, handle, ensure_ascii=False, indent=2, sort_keys=True)
        handle.write("\n")
    temp_path.replace(path)


def row_matches_threshold(row: dict[str, Any], args: argparse.Namespace) -> bool:
    value = int_or_none(row.get(args.commit_field))
    if args.commit_threshold is None and args.commit_max is None:
        return True
    if value is None:
        return False
    if args.commit_threshold is not None:
        if args.include_equal:
            if value < args.commit_threshold:
                return False
        elif value <= args.commit_threshold:
            return False
    if args.commit_max is not None and value > args.commit_max:
        return False
    return True


def row_matches_excluded_repo(row: dict[str, Any], excluded_repos: set[str]) -> bool:
    if not excluded_repos:
        return False
    repo_name = str(row.get("repo_name") or row.get("github_full_name") or "")
    if not repo_name:
        return False
    owner = repo_name.split("/", 1)[0]
    return repo_name in excluded_repos or owner in excluded_repos


def row_matches_location(row: dict[str, Any], args: argparse.Namespace) -> bool:
    if args.skill_dir_location == "all":
        return True
    is_root = normalize_path(row.get("skill_dir_path")) == ""
    if args.skill_dir_location == "root":
        return is_root
    return not is_root


def validate_args(args: argparse.Namespace, include_pairs: set[tuple[str, str]]) -> None:
    if args.commit_threshold is not None and args.commit_threshold < 0:
        raise SystemExit("--commit-threshold must be >= 0")
    if args.min_stars < 0:
        raise SystemExit("--min-stars must be >= 0")
    if args.commit_max is not None and args.commit_max < 0:
        raise SystemExit("--commit-max must be >= 0")
    if (
        args.commit_threshold is not None
        and args.commit_max is not None
        and args.include_equal
        and args.commit_threshold > args.commit_max
    ):
        raise SystemExit("--commit-threshold cannot be greater than --commit-max")
    if (
        args.commit_threshold is not None
        and args.commit_max is not None
        and not args.include_equal
        and args.commit_threshold >= args.commit_max
    ):
        raise SystemExit(
            "--commit-threshold must be less than --commit-max when --include-equal is not used"
        )
    if args.mode == "sample":
        if args.sample_size is None:
            raise SystemExit("--sample-size is required when --mode sample")
        if args.sample_size <= 0:
            raise SystemExit("--sample-size must be > 0")
    if args.mode == "select" and args.sample_size is not None:
        raise SystemExit("--sample-size is only valid when --mode sample")
    if not include_pairs and not args.select_all:
        raise SystemExit(
            "Provide --pair/--pairs-file, or use --select-all to allow all "
            "rows before condition and exclusion filters."
        )


def build_candidates(
    args: argparse.Namespace,
    *,
    include_pairs: set[tuple[str, str]],
    exclude_pairs: set[tuple[str, str]],
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    candidates: list[dict[str, Any]] = []
    excluded_repos = {repo.strip().rstrip("/") for repo in args.exclude_repo if repo.strip()}
    input_rows = 0
    include_matched_rows = 0
    location_matched_rows = 0
    location_filtered_rows = 0
    threshold_matched_rows = 0
    excluded_rows = 0
    excluded_repo_rows = 0
    missing_commit_field_rows = 0
    found_include_pairs: set[tuple[str, str]] = set()
    selected_candidate_pairs: set[tuple[str, str]] = set()

    for row in read_jsonl(args.input):
        input_rows += 1
        pair = skill_dir_pair(row)

        if include_pairs and pair not in include_pairs:
            continue
        if include_pairs:
            include_matched_rows += 1
            found_include_pairs.add(pair)

        if not row_matches_location(row, args):
            location_filtered_rows += 1
            continue
        location_matched_rows += 1

        stars = int_or_none(row.get("stargazers_count"))
        if stars is None or stars <= args.min_stars:
            continue

        if (
            (args.commit_threshold is not None or args.commit_max is not None)
            and int_or_none(row.get(args.commit_field)) is None
        ):
            missing_commit_field_rows += 1
        if not row_matches_threshold(row, args):
            continue
        threshold_matched_rows += 1

        if row_matches_excluded_repo(row, excluded_repos):
            excluded_repo_rows += 1
            continue

        if pair in exclude_pairs:
            excluded_rows += 1
            continue

        candidates.append(row)
        selected_candidate_pairs.add(pair)

    missing_include_pairs = sorted(include_pairs - found_include_pairs)
    filtered_include_pairs = sorted(found_include_pairs - selected_candidate_pairs)
    excluded_requested_pairs = sorted(include_pairs & exclude_pairs)

    return candidates, {
        "input_rows": input_rows,
        "include_pair_count": len(include_pairs),
        "exclude_pair_count": len(exclude_pairs),
        "exclude_repos": sorted(excluded_repos),
        "select_all": bool(args.select_all and not include_pairs),
        "include_matched_rows_before_condition": include_matched_rows,
        "skill_dir_location": args.skill_dir_location,
        "location_matched_rows_before_condition": location_matched_rows,
        "location_filtered_rows": location_filtered_rows,
        "missing_commit_field_rows": missing_commit_field_rows,
        "condition_matched_rows_before_exclusion": threshold_matched_rows,
        "excluded_repo_rows": excluded_repo_rows,
        "excluded_rows": excluded_rows,
        "candidate_rows_after_exclusion": len(candidates),
        "missing_include_pair_count": len(missing_include_pairs),
        "missing_include_pairs": [
            pair_to_payload(pair) for pair in missing_include_pairs
        ],
        "filtered_include_pair_count": len(filtered_include_pairs),
        "filtered_include_pairs": [
            pair_to_payload(pair) for pair in filtered_include_pairs
        ],
        "excluded_requested_pair_count": len(excluded_requested_pairs),
        "excluded_requested_pairs": [
            pair_to_payload(pair) for pair in excluded_requested_pairs
        ],
    }


def select_output_rows(
    args: argparse.Namespace,
    candidates: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    if args.mode == "select":
        return candidates

    sample_size = min(args.sample_size, len(candidates))
    if len(candidates) < args.sample_size and not args.allow_smaller:
        raise SystemExit(
            f"Only {len(candidates):,} candidates are available after filtering, "
            f"but --sample-size is {args.sample_size:,}. Use --allow-smaller to "
            "write all candidates."
        )

    sampled_rows = random.Random(args.seed).sample(candidates, sample_size)
    sampled_rows.sort(
        key=lambda row: (
            str(row.get("repo_name") or row.get("github_full_name") or ""),
            normalize_path(row.get("skill_dir_path")),
        )
    )
    return sampled_rows


def main() -> None:
    args = parse_args()
    include_pairs = collect_pairs(
        args.pair,
        args.pairs_file,
        value_source="--pair",
    )
    exclude_pairs = collect_pairs(
        args.exclude_pair,
        args.exclude_pairs_file,
        value_source="--exclude-pair",
    )
    validate_args(args, include_pairs)

    output_path = args.output or default_output_path(args)
    stats_output = args.stats_output or output_path.with_suffix(
        output_path.suffix + ".stats.json"
    )
    missing_output = args.missing_output or output_path.with_suffix(
        output_path.suffix + ".missing.jsonl"
    )

    candidates, scan_stats = build_candidates(
        args,
        include_pairs=include_pairs,
        exclude_pairs=exclude_pairs,
    )
    output_rows = select_output_rows(args, candidates)

    write_jsonl(output_path, output_rows)
    write_jsonl(missing_output, scan_stats["missing_include_pairs"])
    write_json(
        stats_output,
        {
            "generated_at": iso_now(),
            "source": str(args.input),
            "output": str(output_path),
            "missing_output": str(missing_output),
            "mode": args.mode,
            "commit_field": args.commit_field,
            "commit_threshold": args.commit_threshold,
            "min_stars_exclusive": args.min_stars,
            "commit_max": args.commit_max,
            "comparison": ">=" if args.include_equal else ">",
            "skill_dir_location": args.skill_dir_location,
            "exclude_repos": scan_stats["exclude_repos"],
            "seed": args.seed if args.mode == "sample" else None,
            "sample_size_requested": args.sample_size if args.mode == "sample" else None,
            "allow_smaller": bool(args.allow_smaller),
            "output_rows": len(output_rows),
            **scan_stats,
        },
    )

    print(f"Mode: {args.mode}")
    print(f"Input rows: {scan_stats['input_rows']:,}")
    if include_pairs:
        print(f"Include pairs: {len(include_pairs):,}")
        print(
            "Matched include rows before condition: "
            f"{scan_stats['include_matched_rows_before_condition']:,}"
        )
        print(f"Missing include pairs: {scan_stats['missing_include_pair_count']:,}")
    else:
        print("Include pairs: all rows")
    print(f"Skill dir location: {args.skill_dir_location}")
    print(
        "Location matched rows before condition: "
        f"{scan_stats['location_matched_rows_before_condition']:,}"
    )
    print(f"Location filtered rows: {scan_stats['location_filtered_rows']:,}")
    if args.commit_threshold is not None:
        print(
            f"Condition matched rows before exclusion: "
            f"{scan_stats['condition_matched_rows_before_exclusion']:,}"
        )
    elif args.commit_max is not None:
        print(
            f"Condition matched rows before exclusion: "
            f"{scan_stats['condition_matched_rows_before_exclusion']:,}"
        )
    if scan_stats["exclude_repos"]:
        print(f"Exclude repos: {', '.join(scan_stats['exclude_repos'])}")
    print(f"Repo excluded rows: {scan_stats['excluded_repo_rows']:,}")
    print(f"Pair excluded rows: {scan_stats['excluded_rows']:,}")
    print(f"Candidate rows after exclusion: {len(candidates):,}")
    print(f"Output rows: {len(output_rows):,}")
    print(f"Wrote subset: {output_path}")
    print(f"Wrote missing pairs: {missing_output}")
    print(f"Wrote stats: {stats_output}")


if __name__ == "__main__":
    main()
