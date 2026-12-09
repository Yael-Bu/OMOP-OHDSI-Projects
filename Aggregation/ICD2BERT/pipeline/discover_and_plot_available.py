#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
discover_and_plot_available.py

Auto-discovery and publication-styled plotting utility that scans search
directories for available BEHRT experiment artifacts and renders plots for
whatever data files are present on disk.

Generates (when matching files exist):
- 01_mlm_loss_ppl.png: MLM train/validation loss and validation perplexity.
- 02_mlm_top1.png: MLM validation Top-1 accuracy (%).
- 03_subsampling.png: Subsampling AUROC curves across training fractions.
- 04_finetune_val_curves.png: Fine-tuning validation AUROC, AUPRC, and Brier.
- 05_finetuned_roc_pr_cal.png: Fine-tuned test ROC, PR, and calibration curves.
- 06_frozen_roc_pr_cal.png: Frozen [CLS]+RF test ROC, PR, and calibration curves.
"""

import os
import glob
import argparse
from typing import Dict, List, Optional

import numpy as np
import pandas as pd
import matplotlib.pyplot as plt
from sklearn.metrics import (
    roc_curve,
    roc_auc_score,
    precision_recall_curve,
    average_precision_score,
    brier_score_loss,
)
from sklearn.calibration import calibration_curve

# Publication-grade visual styling configuration
plt.style.use(
    "seaborn-v0_8-whitegrid"
    if "seaborn-v0_8-whitegrid" in plt.style.available
    else "default"
)
plt.rcParams["figure.dpi"] = 200
plt.rcParams["font.size"] = 11
plt.rcParams["axes.labelsize"] = 12
plt.rcParams["axes.titlesize"] = 13
plt.rcParams["xtick.labelsize"] = 10
plt.rcParams["ytick.labelsize"] = 10
plt.rcParams["legend.fontsize"] = 9
plt.rcParams["figure.titlesize"] = 14

DEFAULT_SEARCH_DIRS: List[str] = [
    ".",
    "results",
    "results_depth4",
    "results_run1",
    "pipeline",
    "pipeline/results",
    "pipeline/results_depth4",
    "archive_original_repo",
]

MODE_COLORS: Dict[str, str] = {
    "mimic": "#1f77b4",
    "omop_raw": "#d62728",
    "omop_aggregated": "#2ca02c",
}


def discover_files(search_dirs: List[str]) -> Dict[str, List[str]]:
    """Scan search directories recursively for known BEHRT result artifacts."""
    found: Dict[str, List[str]] = {
        "loss_csv": [],
        "ft_hist_csv": [],
        "ft_bm_csv": [],
        "sub_csv": [],
        "eval_npz": [],
        "ft_preds_npz": [],
        "pkl": [],
    }
    seen = set()

    for base in search_dirs:
        if not os.path.isdir(base):
            continue
        for path in glob.glob(os.path.join(base, "**", "*"), recursive=True):
            if not os.path.isfile(path):
                continue
            abs_path = os.path.abspath(path)
            if abs_path in seen:
                continue
            seen.add(abs_path)

            base_name = os.path.basename(path)
            if base_name.startswith("loss_history_") and base_name.endswith(".csv"):
                found["loss_csv"].append(path)
            elif base_name.startswith("finetune_history_") and base_name.endswith(".csv"):
                found["ft_hist_csv"].append(path)
            elif base_name == "finetuned_benchmark.csv":
                found["ft_bm_csv"].append(path)
            elif "subsampling" in base_name and base_name.endswith(".csv"):
                found["sub_csv"].append(path)
            elif base_name.startswith("eval_bundle_") and base_name.endswith(".npz"):
                found["eval_npz"].append(path)
            elif base_name.startswith("finetuned_preds_") and base_name.endswith(".npz"):
                found["ft_preds_npz"].append(path)
            elif base_name.endswith(".pkl"):
                found["pkl"].append(path)

    return found


def pick_col(df: pd.DataFrame, names: List[str]) -> Optional[str]:
    """Return the first matching column name found in a DataFrame."""
    for name in names:
        if name in df.columns:
            return name
    return None


def _color_for_tag(tag: str, fallback: Optional[str] = None) -> Optional[str]:
    """Match a known experiment mode color from a file tag when possible."""
    for mode_key, color_val in MODE_COLORS.items():
        if mode_key in tag:
            return color_val
    return fallback


def plot_mlm_loss_and_ppl(loss_files: List[str], out_dir: str) -> None:
    """Plot MLM train/validation loss and validation perplexity across discovered CSVs."""
    if not loss_files:
        return

    fig, axes = plt.subplots(1, 2, figsize=(14.0, 5.2))
    plotted = False
    for path in sorted(loss_files):
        df = pd.read_csv(path)
        ep = pick_col(df, ["epoch", "step"]) or df.columns[0]
        tr = pick_col(df, ["train_mlm_loss", "train_loss"])
        va = pick_col(df, ["val_mlm_loss", "val_loss"])
        ppl = pick_col(df, ["val_perplexity", "val_ppl"])

        tag = os.path.basename(path).replace("loss_history_", "").replace(".csv", "")
        parent = os.path.basename(os.path.dirname(os.path.abspath(path)))
        lbl = f"{tag} ({parent})"
        col = _color_for_tag(tag)

        if tr:
            axes[0].plot(
                df[ep],
                df[tr],
                lw=1.8,
                ls=":",
                alpha=0.75,
                color=col,
                label=f"{lbl} Train",
            )
            plotted = True
        if va:
            axes[0].plot(
                df[ep],
                df[va],
                lw=2.2,
                ls="--",
                color=col,
                label=f"{lbl} Val",
            )
            plotted = True
        if ppl:
            axes[1].plot(df[ep], df[ppl], lw=2.2, color=col, label=lbl)
            plotted = True

    if plotted:
        axes[0].set_title("MLM Pre-training Loss", pad=12)
        axes[0].set_xlabel("Epoch")
        axes[0].set_ylabel("Cross-Entropy Loss")
        axes[0].legend(loc="upper right", frameon=True, fontsize=8)
        axes[0].grid(True, ls=":", alpha=0.6)

        axes[1].set_title("Validation Perplexity", pad=12)
        axes[1].set_xlabel("Epoch")
        axes[1].set_ylabel("Perplexity (PPL)")
        axes[1].legend(loc="upper right", frameon=True, fontsize=8.5)
        axes[1].grid(True, ls=":", alpha=0.6)

        plt.tight_layout()
        out_path = os.path.join(out_dir, "01_mlm_loss_ppl.png")
        plt.savefig(out_path, dpi=300, bbox_inches="tight")
        print(f"Saved: {out_path}")
    plt.close(fig)


def plot_mlm_top1(loss_files: List[str], out_dir: str) -> None:
    """Plot MLM validation Top-1 accuracy (%) across discovered loss history CSVs."""
    if not loss_files:
        return

    fig, ax = plt.subplots(figsize=(9.5, 5.0))
    plotted = False
    for path in sorted(loss_files):
        df = pd.read_csv(path)
        ep = pick_col(df, ["epoch", "step"]) or df.columns[0]
        t1 = pick_col(df, ["val_top1_acc", "top1"])
        if t1:
            vals = df[t1] * 100.0 if df[t1].max() <= 1.0 else df[t1]
            tag = os.path.basename(path).replace("loss_history_", "").replace(".csv", "")
            ax.plot(
                df[ep],
                vals,
                lw=2.2,
                color=_color_for_tag(tag),
                label=f"{tag} Top-1 (%)",
            )
            plotted = True

    if plotted:
        ax.set_title("MLM Validation Top-1 Accuracy (%)", pad=12)
        ax.set_xlabel("Epoch")
        ax.set_ylabel("Top-1 Accuracy (%)")
        ax.legend(loc="lower right", frameon=True, fontsize=8.5)
        ax.grid(True, ls=":", alpha=0.6)
        plt.tight_layout()
        out_path = os.path.join(out_dir, "02_mlm_top1.png")
        plt.savefig(out_path, dpi=300, bbox_inches="tight")
        print(f"Saved: {out_path}")
    plt.close(fig)


def plot_subsampling(sub_files: List[str], out_dir: str) -> None:
    """Plot subsampling AUROC curves across discovered subsampling CSV files."""
    if not sub_files:
        return

    dfs = [pd.read_csv(p) for p in sub_files]
    sub_all = pd.concat(dfs, ignore_index=True)
    pct_c = pick_col(sub_all, ["Train_Pct", "fraction", "pct"])
    mean_c = pick_col(sub_all, ["AUROC_Mean", "auroc_mean", "mean_auroc"])
    std_c = pick_col(sub_all, ["AUROC_Std", "auroc_std", "std_auroc"])
    task_c = pick_col(sub_all, ["Task", "task"])
    mode_c = pick_col(sub_all, ["Mode", "mode"])

    if not (pct_c and mean_c and task_c):
        return

    def to_pct(x) -> float:
        """Normalize training fraction or percentage string to numeric percentage."""
        if isinstance(x, str):
            return float(x.replace("%", "").strip())
        val = float(x)
        return val * 100.0 if val <= 1.0 else val

    sub_all = sub_all.copy()
    sub_all["_pct"] = sub_all[pct_c].apply(to_pct)
    tasks = list(sub_all[task_c].unique())
    if not tasks:
        return

    fig, axes = plt.subplots(1, len(tasks), figsize=(6.0 * len(tasks), 5.0))
    if len(tasks) == 1:
        axes = [axes]

    for ax, task_name in zip(axes, tasks):
        sub_task = sub_all[sub_all[task_c] == task_name]
        if mode_c:
            for m_val in sorted(sub_task[mode_c].unique()):
                grp = sub_task[sub_task[mode_c] == m_val].sort_values("_pct")
                yerr = grp[std_c] if std_c and std_c in grp.columns else None
                ax.errorbar(
                    grp["_pct"],
                    grp[mean_c],
                    yerr=yerr,
                    marker="o",
                    capsize=4,
                    lw=2.2,
                    color=_color_for_tag(str(m_val)),
                    label=str(m_val),
                )
            ax.legend(loc="lower right", frameon=True, fontsize=8.5)
        else:
            grp = sub_task.sort_values("_pct")
            yerr = grp[std_c] if std_c and std_c in grp.columns else None
            ax.errorbar(
                grp["_pct"],
                grp[mean_c],
                yerr=yerr,
                marker="o",
                capsize=4,
                lw=2.2,
            )

        ax.set_title(f"Subsampling: {task_name}", pad=12)
        ax.set_xlabel("Train Data (%)")
        ax.set_ylabel("AUROC")
        ax.grid(True, ls=":", alpha=0.6)

    plt.tight_layout()
    out_path = os.path.join(out_dir, "03_subsampling.png")
    plt.savefig(out_path, dpi=300, bbox_inches="tight")
    plt.close(fig)
    print(f"Saved: {out_path}")


def plot_finetune_history(ft_hist_files: List[str], out_dir: str) -> None:
    """Plot per-epoch validation AUROC, AUPRC, and Brier score from fine-tuning CSVs."""
    if not ft_hist_files:
        return

    fth = pd.concat([pd.read_csv(p) for p in ft_hist_files], ignore_index=True)
    if "Task" not in fth.columns or "Epoch" not in fth.columns:
        return

    tasks = list(fth["Task"].unique())
    if not tasks:
        return

    fig, axes = plt.subplots(1, len(tasks), figsize=(6.0 * len(tasks), 5.0))
    if len(tasks) == 1:
        axes = [axes]

    for ax, task_name in zip(axes, tasks):
        sub = fth[fth["Task"] == task_name].sort_values("Epoch")
        if "Val_AUROC" in sub.columns:
            ax.plot(sub["Epoch"], sub["Val_AUROC"], marker="o", lw=2.2, label="Val AUROC")
        if "Val_AUPRC" in sub.columns:
            ax.plot(sub["Epoch"], sub["Val_AUPRC"], marker="s", lw=2.2, label="Val AUPRC")
        if "Val_Brier" in sub.columns:
            ax.plot(sub["Epoch"], sub["Val_Brier"], marker="^", lw=2.2, label="Val Brier")
        ax.set_title(f"Fine-Tune Val: {task_name}", pad=12)
        ax.set_xlabel("Epoch")
        ax.legend(loc="best", frameon=True, fontsize=8.5)
        ax.grid(True, ls=":", alpha=0.6)

    plt.tight_layout()
    out_path = os.path.join(out_dir, "04_finetune_val_curves.png")
    plt.savefig(out_path, dpi=300, bbox_inches="tight")
    plt.close(fig)
    print(f"Saved: {out_path}")


def _plot_roc_pr_cal_panel(npz_path: str, pairs: List, title_prefix: str, out_path: str) -> None:
    """Render a 3-panel ROC, Precision-Recall, and calibration figure for an NPZ bundle."""
    bundle = np.load(npz_path, allow_pickle=True)
    if not all(k in bundle for _, yk, pk in pairs for k in (yk, pk)):
        return

    fig, axes = plt.subplots(1, 3, figsize=(16.0, 5.0))
    axes[0].plot([0, 1], [0, 1], "k--", lw=1.2, alpha=0.7)

    for lbl, yk, pk in pairs:
        y_true = np.asarray(bundle[yk]).ravel()
        y_prob = np.asarray(bundle[pk]).ravel()
        fpr, tpr, _ = roc_curve(y_true, y_prob)
        axes[0].plot(
            fpr,
            tpr,
            lw=2.2,
            label=f"{lbl} ({roc_auc_score(y_true, y_prob):.3f})",
        )
        prec, rec, _ = precision_recall_curve(y_true, y_prob)
        axes[1].plot(
            rec,
            prec,
            lw=2.2,
            label=f"{lbl} ({average_precision_score(y_true, y_prob):.3f})",
        )
        prob_true, prob_pred = calibration_curve(
            y_true, y_prob, n_bins=10, strategy="uniform"
        )
        axes[2].plot(
            prob_pred,
            prob_true,
            marker="o",
            lw=2.2,
            label=f"{lbl} (Brier={brier_score_loss(y_true, y_prob):.3f})",
        )

    axes[2].plot([0, 1], [0, 1], "k--", lw=1.2, alpha=0.7)
    axes[0].set_title(f"{title_prefix} ROC", pad=12)
    axes[0].set_xlabel("False Positive Rate")
    axes[0].set_ylabel("True Positive Rate")
    axes[0].legend(loc="lower right", frameon=True, fontsize=8.5)
    axes[0].grid(True, ls=":", alpha=0.6)

    axes[1].set_title(f"{title_prefix} Precision-Recall", pad=12)
    axes[1].set_xlabel("Recall")
    axes[1].set_ylabel("Precision")
    axes[1].legend(loc="upper right", frameon=True, fontsize=8.5)
    axes[1].grid(True, ls=":", alpha=0.6)

    axes[2].set_title(f"{title_prefix} Calibration", pad=12)
    axes[2].set_xlabel("Mean Predicted Probability")
    axes[2].set_ylabel("Observed Fraction of Positives")
    axes[2].legend(loc="lower right", frameon=True, fontsize=8)
    axes[2].grid(True, ls=":", alpha=0.6)

    plt.tight_layout()
    plt.savefig(out_path, dpi=300, bbox_inches="tight")
    plt.close(fig)
    print(f"Saved: {out_path}")


def parse_args() -> argparse.Namespace:
    """Parse CLI arguments for artifact discovery and plotting."""
    parser = argparse.ArgumentParser(
        description="Discover available BEHRT experiment artifacts and generate plots"
    )
    parser.add_argument(
        "--search_dirs",
        nargs="+",
        default=DEFAULT_SEARCH_DIRS,
        help="Directories to scan for experiment files",
    )
    parser.add_argument(
        "--output_dir",
        type=str,
        default="generated_omop_plots",
        help="Output directory for generated figures",
    )
    return parser.parse_args()


def main() -> None:
    """Discover experiment files and generate plots for available artifacts."""
    args = parse_args()
    os.makedirs(args.output_dir, exist_ok=True)
    files = discover_files(args.search_dirs)

    print("=== Discovered files across search directories ===")
    for key, paths in files.items():
        print(f"  {key}: {paths}")

    plot_mlm_loss_and_ppl(files["loss_csv"], args.output_dir)
    plot_mlm_top1(files["loss_csv"], args.output_dir)
    plot_subsampling(files["sub_csv"], args.output_dir)
    plot_finetune_history(files["ft_hist_csv"], args.output_dir)

    if files["ft_preds_npz"]:
        _plot_roc_pr_cal_panel(
            files["ft_preds_npz"][0],
            pairs=[
                ("Mortality", "mortality_true", "mortality_probs"),
                ("Rehospitalization 30d", "rehospitalization_true", "rehospitalization_probs"),
            ],
            title_prefix="Fine-Tuned",
            out_path=os.path.join(args.output_dir, "05_finetuned_roc_pr_cal.png"),
        )

    if files["eval_npz"]:
        _plot_roc_pr_cal_panel(
            files["eval_npz"][0],
            pairs=[
                ("Mortality (Frozen)", "y_mort_test", "mort_probs"),
                ("Rehospitalization 30d (Frozen)", "y_rehosp_test", "rehosp_probs"),
            ],
            title_prefix="Frozen [CLS]+RF",
            out_path=os.path.join(args.output_dir, "06_frozen_roc_pr_cal.png"),
        )

    print("\n=== Missing items status ===")
    print(
        "  - Future Disease ROC/PR/Calibration for Frozen [CLS]+RF: missing 'fut_probs' in eval_bundle_*.npz"
    )
    print(
        "  - Train vs Val vs Test RF overfitting chart: missing RF train/val predictions or rf_models_*.pkl"
    )
    print(
        "  - Per-disease / First-incidence / Age / Seq-len / SHAP / Attention: missing raw event sequences or model checkpoints/scripts"
    )
    print(f"\nDone. Plots saved in: {args.output_dir}")


if __name__ == "__main__":
    main()