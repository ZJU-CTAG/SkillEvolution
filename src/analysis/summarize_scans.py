import argparse
import csv
from collections import Counter
from pathlib import Path
from statistics import mean


def summarize(path):
    changes = Counter()
    commits = set()
    total = 0
    with path.open(encoding="utf-8-sig", newline="") as stream:
        for row in csv.DictReader(stream):
            total += 1
            before = int(row["high_or_critical_before"])
            if before < 1:
                continue
            after = int(row["high_or_critical_after"])
            commits.add((row["repo_name"], row["commit_sha"]))
            changes["Decreased" if after < before else "Increased" if after > before else "Unchanged"] += 1
    n = changes.total()
    if not n:
        raise ValueError(f"No eligible observations in {path}")
    print(path.name, "paired", total, "eligible", n, "distinct repository commits", len(commits))
    for label in ("Decreased", "Unchanged", "Increased"):
        print(label, changes[label], f"{changes[label] / n:.1%}")
    return changes["Decreased"] / n


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description='Recompute Table IV from the two scanner CSV exports.')
    parser.add_argument("data", nargs="?", type=Path, default=Path(__file__).resolve().parents[2] / "data/rqs")
    args = parser.parse_args()
    rates = [summarize(args.data / f"{tool}_high_critical.csv")
             for tool in ("cisco", "snyk")]
    print("Mean decrease rate", f"{mean(rates):.1%}")
