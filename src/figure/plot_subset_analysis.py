#!/usr/bin/env python3

from __future__ import annotations

from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np


from plot_skill_evolution_rq234 import DEFAULT_ANNOTATIONS_INPUT, load_annotation_stats

ROOT = Path(__file__).resolve().parents[2]
OUT = ROOT / "results/figures/active_comparison_top2"
OUT.parent.mkdir(parents=True, exist_ok=True)
SOURCE = ROOT / "data/representativeness/annotations.jsonl"
SAMPLE = load_annotation_stats(SOURCE, top_n=20)
sample_top = {r["top_level"]: r["count"] for r in SAMPLE["top_level_motivation_distribution"]}
sample_how = {r["how"]: r["count"] for r in SAMPLE["how_distribution"]}
ACTIVE = load_annotation_stats(DEFAULT_ANNOTATIONS_INPUT, top_n=20)
ACTIVE_TOTAL = ACTIVE["summary"]["fully_labeled_component_changes"]
REMAINDER_TOTAL = SAMPLE["summary"]["fully_labeled_component_changes"]
top = {r["top_level"]: r["count"] for r in ACTIVE["top_level_motivation_distribution"]}
MOTIVATION = [(label, top[label], sample_top[label])
              for label in ("Perfective", "Adaptive", "Corrective", "Preventive")]
HOW = [(row["how"].replace(" ", "\n", 1), row["count"], sample_how.get(row["how"], 0))
       for row in ACTIVE["how_distribution"][:2]]
ACTIVE_COLOR = (72 / 255, 105 / 255, 108 / 255)
REMAINDER_COLOR = (130 / 255, 174 / 255, 168 / 255)


def grouped_bars(ax: plt.Axes, rows: list[tuple[str, int, int]], ymax: int) -> None:
    labels = [row[0] for row in rows]
    x = np.array([0, 1, 2, 3, 4.3, 5.3])
    width = 0.30
    active = [count / ACTIVE_TOTAL * 100 for _, count, _ in rows]
    mapped_total = sum(count for _, _, count in MOTIVATION)
    remainder = [count / (mapped_total if i < len(MOTIVATION) else REMAINDER_TOTAL) * 100
                 for i, (_, _, count) in enumerate(rows)]
    bars_a = ax.bar(x - width / 2, active, width, color=ACTIVE_COLOR,
                    label="Skill subset")
    bars_r = ax.bar(x + width / 2, remainder, width, color=REMAINDER_COLOR,
                    label="Random sample")
    ax.set_xticks(x, labels, fontsize=6.2, rotation=35,
                  ha="right", rotation_mode="anchor")
    ax.set_xlim(-0.5, 5.8)
    ax.set_ylim(0, ymax)
    ax.set_yticks(np.arange(0, 71, 10))
    ax.tick_params(axis="y", labelsize=6.5)
    ax.set_ylabel("Share of labeled changes (%)", fontsize=7)
    ax.grid(axis="y", color="#E5E9EA", linewidth=0.7)
    ax.set_axisbelow(True)
    ax.spines[["top", "right"]].set_visible(False)
    for bars, x_shift in ((bars_a, -2), (bars_r, 2)):
        for i, bar in enumerate(bars):
            y_shift = 8 if bars is bars_a and abs(active[i] - remainder[i]) < 3 else 2
            ax.annotate(f"{bar.get_height():.2f}",
                        (bar.get_x() + bar.get_width() / 2, bar.get_height()),
                        xytext=(x_shift, y_shift), textcoords="offset points",
                        ha="center", va="bottom", fontsize=5.1)


def main() -> None:
    plt.rcParams.update({"font.family": "DejaVu Sans", "font.size": 6.5})
    fig, ax = plt.subplots(figsize=(3.45, 3.05), dpi=300)
    grouped_bars(ax, MOTIVATION + HOW, 80)
    ax.axvline(3.65, color="#A8B1B2", linestyle="--", linewidth=0.6)
    ax.text(1.5, 76, "Main motivations (Why)", ha="center", fontsize=6.5)
    ax.text(4.8, 76, "Top-2 patterns (How)", ha="center", fontsize=6.5)
    handles, labels = ax.get_legend_handles_labels()
    fig.legend(handles, labels, loc="upper center", ncol=2,
               bbox_to_anchor=(0.5, 1.01), frameon=False, fontsize=6.2,
               handlelength=1.1, columnspacing=0.8)
    fig.subplots_adjust(left=0.14, right=0.99, bottom=0.35, top=0.84)
    for suffix in ("pdf", "png"):
        fig.savefig(OUT.with_suffix(f".{suffix}"), dpi=300,
                    bbox_inches="tight", pad_inches=0.03)
    plt.close(fig)


if __name__ == "__main__":
    main()
