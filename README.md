# How Agent Skills Evolve: A Large-Scale Empirical Study of Skills on GitHub

We provide the replication package for our paper *How Agent Skills Evolve: A Large-Scale Empirical Study of Skills on GitHub*. It includes the scripts, annotation prompts, and data used to study which skill components change, how developers modify them, and why they make these changes.

## Data availability

The collected skill file versions and two annotation files are hosted on [Google Drive](https://drive.google.com/drive/folders/1fNqHINzaAGwauZWoMNURvEn12vCBcyFN?usp=drive_link) because they are too large to include in this repository.

## Reproduce analyses

### Step 0 — Download the annotation files

Download the following two files from [Google Drive](https://drive.google.com/drive/folders/1fNqHINzaAGwauZWoMNURvEn12vCBcyFN?usp=drive_link) and save them in `data/rqs/` under the repository root. Keep the original filenames.

| File | Required for |
| --- | --- |
| `final_components_label_results.jsonl` | RQ1.1 skill composition |
| `final_pattern_motivation_label_results.jsonl` | RQ2–RQ4 change distributions and the subset comparison |


### Main Results

**RQ1.1 — Skill composition**

```bash
python3 src/figure/plot_rq1_component_presence_combined.py
```

The script reads `data/rqs/final_components_label_results.jsonl` and computes how often each component occurs in skills. It saves the statistics as `results/figures/rq1_component_presence_combined.json` and the figure as PDF and PNG files with the same base name.

**RQ1.2 — Evolution frequency and timing**

- `08_final_valid_skill_dirs.jsonl.gz` contains skill identifiers and valid commit counts for 84,200 skills.
- `07_valid_commit_evidence.jsonl.gz` contains skill identifiers, commit hashes, and timestamps for 750,898 skill–commit pairs.

```bash
python3 src/figure/plot_skill_evolution_rq12.py
```

The script writes the distribution of evolution events per skill and the intervals between consecutive events to `results/rq12/`. If you already have the summary JSON, pass its path with `--from-stats` to regenerate the plots.

**RQ2–RQ4 — Changed components, change patterns, and motivations**

```bash
python3 src/figure/plot_skill_evolution_rq234.py
python3 src/figure/plot_rq4_original_layout.py
```

| Analysis | Main output |
| --- | --- |
| RQ2 — Which components change? | `results/rq234/rq2_modified_component_distribution.csv` |
| RQ3 — How do skills change? | `results/rq234/table_iii.csv` and `results/rq234/rq3_how_distribution.csv` |
| RQ4 — Why do skills change? | `results/rq234/rq4_top_level_motivation.csv`, `results/rq234/rq4_fine_grained_motivation.csv`, and `results/figures/rq4_combined.png` |

**RQ4 — Security Enhancement (Table IV)**

```bash
python3 src/analysis/summarize_scans.py
```

The script reads `cisco_high_critical.csv` and `snyk_high_critical.csv` from `data/rqs/`. For each scanner, it prints the counts and percentages of cases with fewer, unchanged, or more high or critical findings.

### Discussion: Accuracy

```bash
python3 src/analysis/compute_component_accuracy.py
python3 src/analysis/compute_change_annotation_accuracy.py
```

Both scripts compare human and model labels in `data/accuracy/` and print JSON to the terminal. The first reports accuracy across Markdown blocks in 383 skills. The second reports exact agreement, macro recall, and per-class metrics for change patterns and motivations.

### Discussion: Representative

```bash
python3 src/figure/plot_subset_analysis.py
```

The script compares the 5,628 skills in the RQ2–RQ4 subset with 383 additional skills from `data/representativeness/annotations.jsonl`. It plots the four top-level motivations and the two most frequent change patterns in the main subset. The figure is saved as `results/figures/active_comparison_top2.pdf` and `results/figures/active_comparison_top2.png`.
