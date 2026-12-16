import argparse
import json
from pathlib import Path

from heldout_annotation_metrics import metrics


def read_units(path):
    units = {}
    with path.open(encoding="utf-8") as source:
        for line in source:
            if not line.strip():
                continue
            row = json.loads(line)
            key = row["unit_id"]
            if key in units:
                raise ValueError(f"Duplicate unit {key} in {path}")
            units[key] = row
    if not units:
        raise ValueError(f"No annotation units in {path}")
    return units


def main():
    parser = argparse.ArgumentParser(description="Score local How and Why annotations by unit_id.")
    parser.add_argument("reference", nargs="?", type=Path, default=Path(__file__).resolve().parents[2] / "data/accuracy/subset_pattern_motivation_label_results.jsonl", help="JSONL with human_how and human_why lists")
    parser.add_argument("--predictions", type=Path, help="JSONL with model_how and model_why lists. Defaults to the reference file.")
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    gold = read_units(args.reference)
    predicted = read_units(args.predictions) if args.predictions else gold
    if gold.keys() != predicted.keys():
        raise ValueError(f"{len(gold.keys() ^ predicted.keys())} unmatched unit IDs")
    result = {"reference": str(args.reference), "predictions": str(args.predictions or args.reference)}
    for dimension in ("how", "why"):
        scores = metrics(gold, predicted, dimension, f"human_{dimension}")
        scores["accuracy"] = scores["exact_agreement"]
        for category in scores["per_class"].values():
            category["accuracy"] = category["recall"]
        result[dimension] = scores
    report = json.dumps(result, ensure_ascii=False, indent=2)
    if args.output:
        args.output.write_text(report + "\n", encoding="utf-8")
    else:
        print(report)


if __name__ == "__main__":
    main()
