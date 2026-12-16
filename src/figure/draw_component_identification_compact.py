from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.patches import FancyBboxPatch


ROOT = Path(__file__).resolve().parents[2] / "results"
OUT = ROOT / "figures"
plt.rcParams.update({"font.family": "Times New Roman", "pdf.fonttype": 42})

fig = plt.figure(figsize=(3.5, 3.1), facecolor="white")
ax = fig.add_axes([0, 0, 1, 1])
ax.set(xlim=(0, 100), ylim=(0, 100))
ax.axis("off")

INK = "#243238"
MUTED = "#52656B"
BLUE = "#356C9A"
PURPLE = "#775997"
RED = "#A03F3F"
GREEN = "#287452"
TEAL = "#48696C"


def label(x, y, value, size=7.6, color=INK, weight="normal", **kwargs):
    ax.text(x, y, value, fontsize=size, color=color, weight=weight,
            va="top", **kwargs)


def box(x, y, width, height, fill, border):
    ax.add_patch(FancyBboxPatch(
        (x, y), width, height,
        boxstyle="round,pad=0,rounding_size=0.5",
        linewidth=0.8, edgecolor=border, facecolor=fill,
    ))


def heading(y, number, title):
    box(2, y - 3.8, 5.6, 5.6, TEAL, TEAL)
    label(4.8, y + 1, str(number), 8.3, "white", "bold", ha="center")
    label(10, y + 1, title, 9.2, INK, "bold")


heading(97, 1, "Construct versioned blocks")

blocks = [
    (70, BLUE, "#EDF4FA", r"$B_1^{-}$ / $B_1^{+}$   compound   L64–76", "Step 1: Gather State",
     "− L74  ao badge …", "+ L74  ao quality badge …"),
    (45, PURPLE, "#F4EFF8", r"$B_2^{-}$ / $B_2^{+}$   compound   L106–175", "Step 2: Render Dashboard",
     "− L144  Badge: <ao badge output …>",
     "+ L144  Badge: <ao quality badge output …>"),
]
for y, color, fill, title, context, before, after in blocks:
    box(2, y, 96, 22, fill, color)
    label(5, y + 20.3, title, 8.5, color, "bold")
    label(5, y + 14.5, "Heading: … > " + context, 8.2, MUTED)
    label(5, y + 10, before, 7.8, RED, fontfamily="DejaVu Sans Mono")
    label(5, y + 5.3, after, 7.8, GREEN, fontfamily="DejaVu Sans Mono")

heading(41, 2, "Label blocks and locate changes")
box(2, 22, 96, 14, "#F8FAFA", "#CBD5D8")
label(5, 34.2, r"L74 → $B_1^{-}$ / $B_1^{+}$ → Workflow execution", 8.3, BLUE, "bold")
label(5, 27.8, r"L144 → $B_2^{-}$ / $B_2^{+}$ → Format specification", 8.3, PURPLE, "bold")

heading(18, 3, "Aggregate within the event")
box(2, 0.5, 96, 11.5, "#EDF4F3", TEAL)
label(5, 10.1, "4 changed lines → 2 changed components", 8.5, TEAL, "bold")
label(5, 5.6, "Workflow execution  ·  Format specification", 8.1)

OUT.mkdir(parents=True, exist_ok=True)
for extension in ("pdf", "png", "svg"):
    fig.savefig(OUT / f"component_identification_compact.{extension}",
                dpi=220, bbox_inches="tight", pad_inches=0.025)
plt.close(fig)
