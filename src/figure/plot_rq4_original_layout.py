#!/usr/bin/env python3

from __future__ import annotations

import json
import math
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.patches import Patch


from plot_skill_evolution_rq234 import DEFAULT_ANNOTATIONS_INPUT, load_annotation_stats

OUTPUT = Path(__file__).resolve().parents[2] / "results/figures/rq4_combined.png"
COLORS = {
    "Perfective": "#4E79A7",
    "Adaptive": "#59A14F",
    "Corrective": "#B07AA1",
    "Preventive": "#9C755F",
}
PER_CATEGORY = {
    "Completeness Improvement": "Perfective",
    "Knowledge Improvement": "Perfective",
    "Retrieval Improvement": "Perfective",
    "Traceability Enhancement": "Preventive",
    "Environment Alignment": "Adaptive",
    "Conciseness Improvement": "Perfective",
    "Functionality Correction": "Corrective",
    "Functionality Completion": "Corrective",
    "Tooling Alignment": "Adaptive",
    "Artifact Simplification": "Preventive",
    "Target Alignment": "Adaptive",
    "Readability Improvement": "Perfective",
    "Performance Optimization": "Perfective",
    "Resource Refinement": "Perfective",
    "Validation Enhancement": "Corrective",
    "Controllability Enhancement": "Corrective",
    "Robustness Enhancement": "Preventive",
    "Ambiguity Clarification": "Corrective",
    "Security Enhancement": "Preventive",
    "Evaluation Enhancement": "Preventive",
}


def main() -> None:
    stats = load_annotation_stats(DEFAULT_ANNOTATIONS_INPUT, top_n=20)
    fine = stats["why_distribution"]
    counts = {r["why"]: r["count"] for r in fine[:20]}
    counts["Others"] = sum(r["count"] for r in fine[20:])
    top_counts = {r["top_level"]: r["count"] for r in stats["top_level_motivation_distribution"]}
    total = sum(counts.values())
    if total != sum(top_counts.values()):
        raise ValueError("Inconsistent motivation totals")
    OUTPUT.parent.mkdir(parents=True, exist_ok=True)
    labels = list(reversed(counts))
    values = [counts[label] * 100 / total for label in labels]
    colors = [COLORS.get(PER_CATEGORY.get(label), "#A9B4C6") for label in labels]

    plt.rcParams.update({"font.family": "DejaVu Sans"})
    fig = plt.figure(figsize=(1928 / 144, 1776 / 144), dpi=144, facecolor="white")
    ax = fig.add_axes([570 / 1928, 130 / 1776, 1348 / 1928, 1642 / 1776])
    bars = ax.barh(range(len(labels)), values, height=0.58, color=colors)
    ax.set_ylim(-1.3, 21.3)
    ax.set_xlim(0, 18.4)
    ax.set_yticks(range(len(labels)), labels, fontsize=20)
    ax.set_xticks([0, 2.5, 5, 7.5, 10, 12.5, 15, 17.5])
    ax.tick_params(axis="x", labelsize=20, width=1.2, length=5)
    ax.tick_params(axis="y", length=0)
    ax.set_xlabel("Share of component-level changed units (%)", fontsize=21)
    ax.grid(axis="x", color="#E6E9EF", linewidth=1.25)
    ax.set_axisbelow(True)
    for side in ("top", "right"):
        ax.spines[side].set_visible(False)
    for side in ("left", "bottom"):
        ax.spines[side].set_color("#C8CDD6")
        ax.spines[side].set_linewidth(1.2)
    for bar, value in zip(bars, values, strict=True):
        ax.text(value + 0.24, bar.get_y() + bar.get_height() / 2,
                f"{value:.2f}%", va="center", ha="left", fontsize=19,
                color="#2F3542")

    pie_ax = fig.add_axes([1282 / 1928, 358 / 1776, 580 / 1928, 580 / 1776])
    pie_values = list(top_counts.values())
    pie_colors = [COLORS.get(label, "#A9B4C6") for label in top_counts]
    wedges, _ = pie_ax.pie(pie_values, startangle=88, counterclock=False,
                           colors=pie_colors,
                           wedgeprops={"linewidth": 1.6, "edgecolor": "white"})
    for wedge, count in zip(wedges, pie_values, strict=True):
        if count / total < 0.01:
            continue
        angle = math.radians((wedge.theta1 + wedge.theta2) / 2)
        pie_ax.text(0.58 * math.cos(angle), 0.58 * math.sin(angle),
                    f"{count / total * 100:.1f}%", color="white",
                    fontsize=15.5, fontweight="bold", ha="center", va="center")
    pie_ax.set_aspect("equal")
    pie_ax.set_axis_off()

    legend_labels = [f"{name}: {count / total * 100:.1f}% ({count:,})"
                     for name, count in top_counts.items()]
    fig.legend([Patch(facecolor=color, edgecolor="none") for color in pie_colors],
               legend_labels, loc="upper left",
               bbox_to_anchor=(1336 / 1928, 388 / 1776),
               bbox_transform=fig.transFigure, frameon=False, fontsize=15.2,
               handlelength=0.8, handletextpad=0.35, labelspacing=0.26,
               borderpad=0)
    fig.savefig(OUTPUT, dpi=144, facecolor="white")
    plt.close(fig)
    print(json.dumps({"output": str(OUTPUT), "size_px": [1928, 1776], "total": total}))


if __name__ == "__main__":
    main()
