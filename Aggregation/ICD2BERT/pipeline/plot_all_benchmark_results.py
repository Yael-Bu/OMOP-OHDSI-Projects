#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
plot_all_benchmark_results.py

Comprehensive benchmark visualization script for BEHRT MLM pre-training and
frozen [CLS] + Random Forest downstream evaluations across one or more result
directories (such as `results` for Depth 3 and `results_depth4` for Depth 4).

Generates (when matching files are found):
- 1_mlm_loss_and_perplexity.png: Train/val MLM loss and validation perplexity.
- 2_mlm_topk_recall.png: Validation Top-1 precision and Top-5 / Top-10 recall.
- 3_downstream_auroc_comparison.png: Grouped test AUROC bars with 95% CI.
- 4_bootstrap_distributions.png: Bootstrap AUROC boxplots per clinical task.
"""

import os
import argparse
from typing import Dict, List, Optional, Tuple

import numpy as np
import pandas as pd
import matplotlib.pyplot as plt

# Publication-grade visual styling configuration
plt.style.use(
    "seaborn-v0_8-whitegrid"
    if "seaborn-v0_8-whitegrid" in plt.style.available
    else "default"
)
plt.rcParams["font.size"] = 11
plt.rcParams["axes.labelsize"] = 12
plt.rcParams["axes.titlesize"] = 13
plt.rcParams["xtick.labelsize"] = 10
plt.rcParams["ytick.labelsize"] = 10
plt.rcParams["legend.fontsize"] = 9.5
plt.rcParams["figure.titlesize"] = 14

DEFAULT_MODES: List[str] = ["mimic", "omop_raw", "omop_aggregated"]

LABELS: Dict[str, str] = {
    "mimic": "MIMIC-IV (ICD Raw)",
    "omop_raw": "OMOP (SNOMED Raw)",
    "omop_aggregated": "OMOP (SNOMED Aggregated)",
}

COLORS: Dict[str, str] = {
    "mimic": "#1f77b4",
    "omop_raw": "#d62728",
    "omop_aggregated": "#2ca02c",
}

TASKS: List[Tuple[str, str, str]] = [
    ("mortality_mean", "mortality_boots", "Mortality"),
    ("rehosp_mean", "rehosp_boots", "Rehospitalization (30d)"),
    ("future_disease_mean", "future_disease_boots", "Future Disease (Macro)"),
]


def _pick_column(df: pd.DataFrame, candidates: List[str]) -> Optional[str]:
    """Return the first column name from candidates present in df."""
    for col in candidates:
        if col in df.columns:
            return col
    return None


def _collect_dirs(results_dir: str, extra_dirs: Optional[List[str]]) -> List[str]:
    """Return existing unique directories in deterministic order."""
    raw = [results_dir] + (list(extra_dirs) if extra_dirs else [])
    seen = set()
    out: List[str] = []
    for d in raw:
        if not d:
            continue
        ad = os.path.abspath(d)
        if ad not in seen and os.path.isdir(d):
            seen.add(ad)
            out.append(d)
    return out


def _run_label(mode: str, results_dir: str, multi_dir: bool) -> str:
    """Format legend label for a mode and directory."""
    dir_name = os.path.basename(os.path.normpath(results_dir))
    base = LABELS.get(mode, mode)
    if mode == "omop_aggregated" and "depth4" in dir_name.lower():
        base = "OMOP (SNOMED Depth-4 Agg)"
    elif mode == "omop_aggregated" and dir_name == "results":
        base = "OMOP (SNOMED Depth-3 Agg)"
    return f"{base} [{dir_name}]" if multi_dir else base


def plot_mlm_loss_and_perplexity(dirs: List[str], modes: List[str], out_dir: str) -> None:
    """Plot MLM train/validation cross-entropy loss and validation perplexity."""
    multi_dir = len(dirs) > 1
    fig, axes = plt.subplots(1, 2, figsize=(14.5, 5.8))
    plotted_loss = False
    plotted_ppl = False

    for r_dir in dirs:
        for mode in modes:
            csv_path = os.path.join(r_dir, f"loss_history_{mode}.csv")
            if not os.path.exists(csv_path):
                continue
            df = pd.read_csv(csv_path)
            ep_col = _pick_column(df, ["epoch", "step"]) or df.columns[0]
            tr_col = _pick_column(df, ["train_mlm_loss", "train_loss"])
            va_col = _pick_column(df, ["val_mlm_loss", "val_loss"])
            ppl_col = _pick_column(df, ["val_perplexity", "val_ppl"])

            lbl = _run_label(mode, r_dir, multi_dir)
            col = COLORS.get(mode) if not multi_dir else None

            if tr_col:
                axes[0].plot(
                    df[ep_col],
                    df[tr_col],
                    linestyle=":",
                    linewidth=1.8,
                    alpha=0.7,
                    color=col,
                    label=f"{lbl} (Train)",
                )
                plotted_loss = True
            if va_col:
                axes[0].plot(
                    df[ep_col],
                    df[va_col],
                    linewidth=2.2,
                    color=col,
                    label=f"{lbl} (Val)",
                )
                plotted_loss = True
            if ppl_col:
                axes[1].plot(
                    df[ep_col],
                    df[ppl_col],
                    linewidth=2.2,
                    color=col,
                    label=lbl,
                )
                plotted_ppl = True

    if not plotted_loss and not plotted_ppl:
        plt.close(fig)
        print("No loss history CSVs found; skipping loss & perplexity plot.")
        return

    axes[0].set_title("MLM Pre-training Loss (Train vs. Validation)", pad=12)
    axes[0].set_xlabel("Epoch")
    axes[0].set_ylabel("Cross-Entropy Loss")
    axes[0].grid(True, linestyle=":", alpha=0.6)
    axes[0].legend(loc="upper right", frameon=True, fontsize=8.5)

    if plotted_ppl:
        axes[1].set_title("Validation Perplexity (Lower = Better)", pad=12)
        axes[1].set_xlabel("Epoch")
        axes[1].set_ylabel("Perplexity (PPL)")
        axes[1].set_yscale("log")
        axes[1].grid(True, which="both", linestyle=":", alpha=0.6)
        axes[1].legend(loc="upper right", frameon=True, fontsize=8.5)
    else:
        axes[1].set_visible(False)

    plt.tight_layout()
    out_path = os.path.join(out_dir, "1_mlm_loss_and_perplexity.png")
    plt.savefig(out_path, dpi=300, bbox_inches="tight")
    plt.close(fig)
    print(f"Saved {out_path}")


def plot_mlm_topk_recall(dirs: List[str], modes: List[str], out_dir: str) -> None:
    """Plot validation Top-1 precision and Top-5 / Top-10 recall curves."""
    multi_dir = len(dirs) > 1
    fig, axes = plt.subplots(1, 3, figsize=(16.5, 5.2), sharey=True)
    metrics = [
        (["val_top1_acc", "top1"], "Top-1 Precision (%)"),
        (["val_top5_recall", "top5"], "Top-5 Recall (%)"),
        (["val_top10_recall", "top10"], "Top-10 Recall (%)"),
    ]
    plotted_any = False

    for ax, (col_cands, title) in zip(axes, metrics):
        for r_dir in dirs:
            for mode in modes:
                csv_path = os.path.join(r_dir, f"loss_history_{mode}.csv")
                if not os.path.exists(csv_path):
                    continue
                df = pd.read_csv(csv_path)
                col = _pick_column(df, col_cands)
                if not col:
                    continue
                ep_col = _pick_column(df, ["epoch", "step"]) or df.columns[0]
                vals = df[col] * 100.0 if df[col].max() <= 1.0 else df[col]
                ax.plot(
                    df[ep_col],
                    vals,
                    linewidth=2.2,
                    color=COLORS.get(mode) if not multi_dir else None,
                    label=_run_label(mode, r_dir, multi_dir),
                )
                plotted_any = True

        ax.set_title(title, pad=12)
        ax.set_xlabel("Epoch")
        ax.grid(True, linestyle=":", alpha=0.6)

    if not plotted_any:
        plt.close(fig)
        print("No Top-K metrics found in loss history CSVs; skipping Top-K plot.")
        return

    axes[0].set_ylabel("Accuracy / Recall (%)")
    axes[2].legend(loc="lower right", frameon=True, fontsize=8.5)
    plt.tight_layout()
    out_path = os.path.join(out_dir, "2_mlm_topk_recall.png")
    plt.savefig(out_path, dpi=300, bbox_inches="tight")
    plt.close(fig)
    print(f"Saved {out_path}")


def plot_downstream_auroc_bars(dirs: List[str], modes: List[str], out_dir: str) -> None:
    """Plot bar chart of test AUROC with 95% bootstrap confidence intervals."""
    multi_dir = len(dirs) > 1
    runs: List[Tuple[str, np.lib.npyio.NpzFile, Optional[str]]] = []
    for r_dir in dirs:
        for mode in modes:
            npz_path = os.path.join(r_dir, f"eval_bundle_{mode}.npz")
            if os.path.exists(npz_path):
                runs.append((_run_label(mode, r_dir, multi_dir), np.load(npz_path, allow_pickle=True), COLORS.get(mode) if not multi_dir else None))

    if not runs:
        print("No eval_bundle_*.npz files found; skipping downstream AUROC bar chart.")
        return

    x = np.arange(len(TASKS))
    n_runs = len(runs)
    width = min(0.82 / n_runs, 0.25)

    fig, ax = plt.subplots(figsize=(max(10.5, 1.3 * n_runs + 6.5), 6.0))
    for idx, (lbl, bundle, col) in enumerate(runs):
        means, err_low, err_high = [], [], []
        for m_key, b_key, _ in TASKS:
            if m_key not in bundle:
                means.append(0.0)
                err_low.append(0.0)
                err_high.append(0.0)
                continue
            m_val = float(bundle[m_key])
            means.append(m_val)
            if b_key in bundle and len(bundle[b_key]) > 0:
                boots = np.asarray(bundle[b_key], dtype=float)
                err_low.append(max(0.0, m_val - float(np.percentile(boots, 2.5))))
                err_high.append(max(0.0, float(np.percentile(boots, 97.5)) - m_val))
            else:
                err_low.append(0.0)
                err_high.append(0.0)

        offset = (idx - (n_runs - 1) / 2.0) * width
        bars = ax.bar(
            x + offset,
            means,
            width,
            yerr=[err_low, err_high],
            capsize=4,
            color=col,
            alpha=0.9,
            label=lbl,
        )
        for bar, val in zip(bars, means):
            if val > 0.0:
                ax.text(
                    bar.get_x() + bar.get_width() / 2.0,
                    val + 0.008,
                    f"{val:.3f}",
                    ha="center",
                    va="bottom",
                    fontsize=8.5,
                    fontweight="bold",
                    rotation=90 if n_runs > 6 else 0,
                )

    ax.set_ylabel("Test AUROC (with 95% Bootstrap CI)")
    ax.set_title("Downstream Clinical Prediction Benchmark (Bootstrap)", pad=12)
    ax.set_xticks(x)
    ax.set_xticklabels([t[2] for t in TASKS], fontsize=11)
    ax.set_ylim(0.50, 0.92)
    ax.grid(axis="y", linestyle=":", alpha=0.6)
    ax.legend(loc="upper right", frameon=True, fontsize=8.5, ncol=2 if n_runs > 6 else 1)

    plt.tight_layout()
    out_path = os.path.join(out_dir, "3_downstream_auroc_comparison.png")
    plt.savefig(out_path, dpi=300, bbox_inches="tight")
    plt.close(fig)
    print(f"Saved {out_path}")


def plot_bootstrap_boxplots(dirs: List[str], modes: List[str], out_dir: str) -> None:
    """Plot bootstrap AUROC boxplots for each downstream clinical task."""
    multi_dir = len(dirs) > 1
    runs: List[Tuple[str, np.lib.npyio.NpzFile, Optional[str]]] = []
    for r_dir in dirs:
        for mode in modes:
            npz_path = os.path.join(r_dir, f"eval_bundle_{mode}.npz")
            if os.path.exists(npz_path):
                runs.append(
                    (
                        _run_label(mode, r_dir, multi_dir),
                        np.load(npz_path, allow_pickle=True),
                        COLORS.get(mode) if not multi_dir else None,
                    )
                )

    if not runs:
        return

    fig, axes = plt.subplots(1, 3, figsize=(15.5, 5.2))
    plotted = False
    for ax, (_, b_key, title) in zip(axes, TASKS):
        box_data, box_labels, box_colors = [], [], []
        for lbl, bundle, col in runs:
            if b_key in bundle and len(bundle[b_key]) > 0:
                box_data.append(np.asarray(bundle[b_key], dtype=float))
                box_labels.append(lbl.replace("OMOP (", "OMOP\n("))
                box_colors.append(col)
                plotted = True

        if box_data:
            bp = ax.boxplot(
                box_data, tick_labels=box_labels, patch_artist=True, widths=0.45
            )
            for patch, color in zip(bp["boxes"], box_colors):
                if color is not None:
                    patch.set_facecolor(color)
                patch.set_alpha(0.78)

        ax.set_title(title, pad=12)
        ax.set_ylabel("Test AUROC")
        ax.tick_params(axis="x", labelsize=8.5, rotation=20 if len(box_labels) > 3 else 0)
        ax.grid(axis="y", linestyle=":", alpha=0.6)

    if plotted:
        plt.tight_layout()
        out_path = os.path.join(out_dir, "4_bootstrap_distributions.png")
        plt.savefig(out_path, dpi=300, bbox_inches="tight")
        print(f"Saved {out_path}")
    plt.close(fig)


def parse_args() -> argparse.Namespace:
    """Parse CLI arguments for benchmark plotting."""
    parser = argparse.ArgumentParser(
        description="Plot comprehensive BEHRT benchmark results"
    )
    parser.add_argument("--results_dir", type=str, default="results")
    parser.add_argument(
        "--extra_dirs",
        type=str,
        nargs="*",
        default=None,
        help="Additional result directories (e.g., results_depth4)",
    )
    parser.add_argument("--output_dir", type=str, default=None)
    parser.add_argument("--modes", type=str, nargs="+", default=DEFAULT_MODES)
    return parser.parse_args()


def main() -> None:
    """Generate all benchmark plots across requested directories and modes."""
    args = parse_args()
    out_dir = args.output_dir if args.output_dir else os.path.join(args.results_dir, "plots")
    os.makedirs(out_dir, exist_ok=True)

    dirs = _collect_dirs(args.results_dir, args.extra_dirs)
    if not dirs:
        print(f"No valid result directories found starting from '{args.results_dir}'.")
        return

    plot_mlm_loss_and_perplexity(dirs, args.modes, out_dir)
    plot_mlm_topk_recall(dirs, args.modes, out_dir)
    plot_downstream_auroc_bars(dirs, args.modes, out_dir)
    plot_bootstrap_boxplots(dirs, args.modes, out_dir)
    print(f"Finished benchmark plots in: {out_dir}")


if __name__ == "__main__":
    main()