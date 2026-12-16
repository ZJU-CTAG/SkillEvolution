#!/usr/bin/env python3

from __future__ import annotations

import argparse
import json
import subprocess
from collections import Counter
from pathlib import Path


REMOTE_DIR = "/data/huangjinjun/skillemp/skillemp-source/analysis/rb_q5_independent_404"


def remote_jsonl(host: str, filename: str) -> dict[str, dict]:
    result = subprocess.run(
        ["ssh", host, "cat", f"{REMOTE_DIR}/{filename}"],
        check=True,
        capture_output=True,
        text=True,
    )
    rows = [json.loads(line) for line in result.stdout.splitlines() if line.strip()]
    by_id = {row["unit_id"]: row for row in rows}
    if len(by_id) != len(rows):
        raise ValueError(f"Duplicate unit_id in {filename}")
    return by_id


def metrics(
    review: dict[str, dict], predictions: dict[str, dict], dimension: str, review_key: str
) -> dict:
    prediction_key = f"model_{dimension}" if all(f"model_{dimension}" in r for r in predictions.values()) else f"deepseek_{dimension}"
    pairs = []
    for unit_id in sorted(review):
        reference = review[unit_id][review_key]
        predicted = predictions[unit_id][prediction_key]
        if not isinstance(reference, list) or not isinstance(predicted, list):
            raise ValueError(f"Non-list labels for {unit_id} ({dimension})")
        if len(reference) != 1 or len(predicted) != 1:
            raise ValueError(f"Expected one label per unit for {unit_id} ({dimension})")
        pairs.append((reference[0], predicted[0]))

    support = Counter(gold for gold, _ in pairs)
    predicted_support = Counter(predicted for _, predicted in pairs)
    true_positives = Counter(gold for gold, predicted in pairs if gold == predicted)
    per_class = {}
    for label in sorted(support.keys() | predicted_support.keys()):
        tp = true_positives[label]
        gold_n = support[label]
        predicted_n = predicted_support[label]
        precision = tp / predicted_n if predicted_n else None
        recall = tp / gold_n if gold_n else None
        f1 = 2 * tp / (gold_n + predicted_n) if gold_n + predicted_n else None
        per_class[label] = {
            "gold_support": gold_n,
            "predicted_support": predicted_n,
            "tp": tp,
            "fp": predicted_n - tp,
            "fn": gold_n - tp,
            "precision": precision,
            "recall": recall,
            "f1": f1,
        }

    confusion = Counter((gold, predicted) for gold, predicted in pairs if gold != predicted)
    supported = [item for item in per_class.values() if item["gold_support"]]
    return {
        "n_units": len(pairs),
        "exact_matches": sum(true_positives.values()),
        "exact_agreement": sum(true_positives.values()) / len(pairs),
        "macro_recall": sum(item["recall"] for item in supported) / len(supported),
        "per_class": per_class,
        "confusion": [
            {"reference": gold, "predicted": predicted, "count": count}
            for (gold, predicted), count in confusion.most_common()
        ],
    }


def main() -> None:
    import sys
    if "--host" not in sys.argv:
        from compute_change_annotation_accuracy import main as score_local
        return score_local()
    parser = argparse.ArgumentParser(description="Compare the frozen held-out sample's model labels with review labels.")
    parser.add_argument("--host", default="Server2")
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()

    review = remote_jsonl(args.host, "codex_content_review_v3.jsonl")
    predictions = remote_jsonl(args.host, "rb_q5_human_labels_final_reconsidered_how35.jsonl")
    if review.keys() != predictions.keys():
        raise ValueError("Review and prediction unit IDs differ")

    revised = {
        dimension: metrics(predictions, predictions, dimension, f"human_{dimension}")
        for dimension in ("how", "why")
    }
    original = {
        dimension: metrics(review, predictions, dimension, dimension)
        for dimension in ("how", "why")
    }
    result = {
        "sample": "404 held-out commits, one per skill; 907 changed-component units",
        "review_source": f"{REMOTE_DIR}/codex_content_review_v3.jsonl",
        "prediction_source": f"{REMOTE_DIR}/rb_q5_human_labels_final_reconsidered_how35.jsonl",
        "initial_review_provenance": "Assistant semantic review; prior model comparisons were visible.",
        "reconsidered_review_provenance": "Final labels were manually checked by the author, as confirmed in the conversation; the review was not blind to model output.",
        "initial_review": original,
        "reconsidered_review": revised,
        "label_changes_after_review": {
            dimension: sum(
                review[unit_id][dimension]
                != predictions[unit_id][f"human_{dimension}"]
                for unit_id in review
            )
            for dimension in ("how", "why")
        },
    }
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(result, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    print(f"Wrote {args.output}")
    for phase in ("initial_review", "reconsidered_review"):
        for dimension in ("how", "why"):
            value = result[phase][dimension]
            print(
                f"{phase} {dimension}: "
                f"{value['exact_matches']}/{value['n_units']} = {value['exact_agreement']:.3f}"
            )


if __name__ == "__main__":
    main()
