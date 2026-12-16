
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.ticker import PercentFormatter


import json
from collections import Counter

ROOT = Path(__file__).resolve().parents[2]
OUT = ROOT / "results/figures/rq1_component_presence_combined"
OUT.parent.mkdir(parents=True, exist_ok=True)
source = ROOT / "data/rqs/final_components_label_results.jsonl"
labels_order = ['Metadata', 'Metadata: identity', 'Metadata: functionality', 'Metadata: trigger condition', 'Workflow', 'Workflow: execution', 'Workflow: formulation', 'Workflow: recovery', 'Workflow: verification', 'Knowledge', 'Knowledge: internal guide', 'Knowledge: complement guide', 'Resources', 'Resources: data file', 'Resources: code script', 'Others']
presence = Counter()
missing_both = 0
total = 0
with source.open(encoding="utf-8") as stream:
    for line in stream:
        row = json.loads(line)
        total += 1
        keys = set()
        for entry in row["main_file_components"] + row["auxiliary_files"]["components"]:
            major = entry["component"].lower()
            keys.add(major)
            if entry["subcomponent"]:
                keys.add(major + ": " + entry["subcomponent"].lower())
        presence.update(keys)
        missing_both += keys.isdisjoint({"metadata: trigger condition", "metadata: functionality"})
rows = [(label, presence[label.lower()] / total, presence[label.lower()],
         label.split(":")[0].lower()) for label in labels_order]
OUT.with_suffix(".json").write_text(json.dumps(dict(skills=total, missing_both=missing_both,
    presence=presence), indent=2), encoding="utf-8")
colors = {
    "metadata": "#4C78A8",
    "workflow": "#59A14F",
    "knowledge": "#B07AA1",
    "resources": "#9C755F",
    "others": "#8C8C8C",
}

plt.rcParams.update({
    "font.family": "DejaVu Sans",
    "axes.titlesize": 16,
    "axes.labelsize": 13,
    "xtick.labelsize": 12,
    "ytick.labelsize": 12,
})
ordered = list(reversed(rows))
labels = [row[0] for row in ordered]
values = [row[1] for row in ordered]
fig, ax = plt.subplots(figsize=(8.8, 8.05))
bars = ax.barh(labels, values,
               color=[colors[row[3]] for row in ordered],
               edgecolor="white", linewidth=.8)
ax.set_xlim(0, min(1.05, max(values + [.05]) * 1.08))
ax.xaxis.set_major_formatter(PercentFormatter(1.0))
ax.set_xlabel("Percentage of skills containing the component", fontsize=15)
ax.grid(axis="x", color="#d0d0d0", linewidth=.7, alpha=.7)
ax.set_axisbelow(True)
for spine in ("top", "right", "left"):
    ax.spines[spine].set_visible(False)
ax.spines["bottom"].set_color("#999999")
ax.tick_params(axis="both", labelsize=14)
ax.tick_params(axis="y", length=0)

for bar, (_, value, count, _) in zip(bars, ordered):
    ax.text(min(value + .01, ax.get_xlim()[1] * .985),
            bar.get_y() + bar.get_height() / 2,
            f"{value * 100:.1f}% ({count:,})",
            va="center", ha="left", fontsize=13,
            color="#333333", clip_on=False)

fig.tight_layout()
for extension in ("pdf", "png"):
    fig.savefig(OUT.with_suffix("." + extension), dpi=300, bbox_inches="tight")
plt.close(fig)
