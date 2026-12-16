import argparse
import json
from pathlib import Path


def load_blocks(path):
    skills = set()
    labels = {}
    with path.open(encoding="utf-8") as source:
        for line in source:
            if not line.strip():
                continue
            row = json.loads(line)
            key = (row.get("github_full_name") or row["repo_name"], row["default_branch"],
                   row["skill_dir_path"], row["skill_file_path"])
            if key in skills:
                raise ValueError(f"Duplicate skill {key} in {path}")
            skills.add(key)
            for block in row["main_file_blocks"]:
                unit = (*key, block["block_id"])
                if unit in labels:
                    raise ValueError(f"Duplicate block {unit} in {path}")
                label = block["component_id"]
                if not isinstance(label, str) or not label.strip():
                    raise ValueError(f"Missing label for {unit} in {path}")
                labels[unit] = label
    return skills, labels


def main():
    parser = argparse.ArgumentParser(description="Compare component IDs by skill and Markdown block.")
    folder = Path(__file__).resolve().parents[2] / "data/accuracy"
    parser.add_argument("manual", nargs="?", type=Path, default=folder / "final_subset_component_manual_label.jsonl")
    parser.add_argument("model", nargs="?", type=Path, default=folder / "final_subset_component_model_label.jsonl")
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    skills, gold = load_blocks(args.manual)
    predicted_skills, predicted = load_blocks(args.model)
    if not gold or skills != predicted_skills or gold.keys() != predicted.keys():
        raise ValueError(f"Check input alignment. {len(skills ^ predicted_skills)} unmatched skills, "
                         f"{len(gold.keys() ^ predicted.keys())} unmatched blocks, {len(gold)} reference blocks")
    correct = sum(predicted[key] == label for key, label in gold.items())
    result = json.dumps({
        "manual": str(args.manual), "model": str(args.model),
        "skills": len(skills), "blocks": len(gold),
        "correct": correct, "accuracy": correct / len(gold)
    }, indent=2)
    if args.output:
        args.output.write_text(result + "\n", encoding="utf-8")
    else:
        print(result)


if __name__ == "__main__":
    main()
