#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
plot_experiment_results.py

Publication-styled plotting script for BEHRT experiments across available runs,
modes, and training stages (MLM pre-training, frozen [CLS] + Random Forest,
and end-to-end fine-tuning).

Generates:
- loss_comparison_curve.png: Train vs. validation MLM loss and perplexity.
- roc_comparison.png: Test ROC curves for binary clinical tasks.
- overfitting_check_bars.png: Downstream AUROC comparison across clinical tasks.
- all_runs_consolidated_summary.csv: Consolidated benchmark table.
"""

import os
import argparse
from typing import Dict, List, Optional, Tuple

import numpy as np
import pandas as pd
import matplotlib.pyplot as plt
from sklearn.metrics import roc_curve, roc_auc_score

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

MODE_LABELS: Dict[str, str] = {
    "mimic": "MIMIC-IV (ICD Baseline)",
    "omop_raw": "OMOP (Raw SNOMED)",
    "omop_aggregated": "OMOP (Aggregated SNOMED)",
}

MODE_COLORS: Dict[str, str] = {
    "mimic": "#1f77b4",
    "omop_raw": "#d62728",
    "omop_aggregated": "#2ca02c",
}


def pick_column(df: pd.DataFrame, candidates: List[str]) -> Optional[str]:
    """Return the first column name from candidates present in df."""
    for col in candidates:
        if col in df.columns:
            return col
    return None


def pick_key(npz_obj, candidates: List[str]) -> Optional[str]:
    """Return the first key from candidates present in an NPZ archive."""
    for key in candidates:
        if key in npz_obj:
            return key
    return None


def format_run_label(mode: str, results_dir: str, include_dir: bool = True) -> str:
    """Create a descriptive legend label for a mode and results directory."""
    base_lbl = MODE_LABELS.get(mode, mode)
    dir_name = os.path.basename(os.path.normpath(results_dir))
    if "depth4" in dir_name.lower() and mode == "omop_aggregated":
        base_lbl = "OMOP (SNOMED Depth-4 Agg)"
    elif mode == "omop_aggregated" and dir_name == "results":
        base_lbl = "OMOP (SNOMED Depth-3 Agg)"
    return f"{base_lbl} [{dir_name}]" if include_dir else base_lbl


def collect_directories(results_dir: str, extra_dirs: Optional[List[str]]) -> List[str]:
    """Collect unique existing result directories in deterministic order."""
    ordered = [results_dir]
    if extra_dirs:
        ordered.extend(extra_dirs)
    seen = set()
    unique_dirs: List[str] = []
    for d in ordered:
        if not d:
            continue
        abs_d = os.path.abspath(d)
        if abs_d not in seen and os.path.isdir(d):
            seen.add(abs_d)
            unique_dirs.append(d)
    return unique_dirs


def plot_loss_curves(dirs: List[str], modes: List[str], output_dir: str) -> None:
    """Plot MLM train/validation loss curves and validation perplexity."""
    multi_dir = len(dirs) > 1
    fig, axes = plt.subplots(1, 2, figsize=(14.5, 5.8))
    plotted_loss = False
    plotted_ppl = False

    color_cycle = plt.rcParams["axes.prop_cycle"].by_key()["color"]
    color_idx = 0

    for d_idx, r_dir in enumerate(dirs):
        for mode in modes:
            csv_path = os.path.join(r_dir, f"loss_history_{mode}.csv")
            if not os.path.exists(csv_path):
                continue
            df = pd.read_csv(csv_path)
            ep_col = pick_column(df, ["epoch", "step"]) or df.columns[0]
            tr_col = pick_column(df, ["train_mlm_loss", "train_loss", "loss"])
            va_col = pick_column(df, ["val_mlm_loss", "val_loss", "eval_loss"])
            ppl_col = pick_column(df, ["val_perplexity", "val_ppl"])

            lbl = format_run_label(mode, r_dir, include_dir=multi_dir)
            col = (
                MODE_COLORS.get(mode)
                if d_idx == 0
                else color_cycle[color_idx % len(color_cycle)]
            )
            color_idx += 1

            if tr_col:
                tr_df = df.dropna(subset=[ep_col, tr_col])
                axes[0].plot(
                    tr_df[ep_col],
                    tr_df[tr_col],
                    label=f"{lbl} (Train)",
                    alpha=0.65,
                    linestyle=":",
                    linewidth=1.8,
                    color=col,
                )
                plotted_loss = True

            if va_col:
                va_df = df.dropna(subset=[ep_col, va_col])
                axes[0].plot(
                    va_df[ep_col],
                    va_df[va_col],
                    label=f"{lbl} (Val)",
                    linewidth=2.3,
                    color=col,
                )
                plotted_loss = True

            if ppl_col:
                ppl_df = df.dropna(subset=[ep_col, ppl_col])
                axes[1].plot(
                    ppl_df[ep_col],
                    ppl_df[ppl_col],
                    label=lbl,
                    linewidth=2.2,
                    color=col,
                )
                plotted_ppl = True

    if not plotted_loss and not plotted_ppl:
        plt.close(fig)
        print("No MLM loss history CSVs found; skipping loss curves.")
        return

    axes[0].set_title("MLM Pre-training Loss: Train vs. Validation", pad=12)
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
    out_file = os.path.join(output_dir, "loss_comparison_curve.png")
    plt.savefig(out_file, dpi=300, bbox_inches="tight")
    plt.close(fig)
    print(f"Saved {out_file}")


def _collect_roc_series(
    dirs: List[str],
    modes: List[str],
    y_candidates: List[str],
    p_candidates: List[str],
    stage: str = "frozen",
) -> List[Tuple[str, np.ndarray, np.ndarray, Optional[str]]]:
    """Collect ROC curve arrays across directories and modes for one stage."""
    multi_dir = len(dirs) > 1
    series: List[Tuple[str, np.ndarray, np.ndarray, Optional[str]]] = []
    for d_idx, r_dir in enumerate(dirs):
        for mode in modes:
            if stage == "finetuned":
                npz_path = os.path.join(r_dir, f"finetuned_preds_{mode}.npz")
            else:
                npz_path = os.path.join(r_dir, f"eval_bundle_{mode}.npz")
                if not os.path.exists(npz_path):
                    nested = os.path.join(r_dir, f"eval_bundle_{mode}", "eval_bundle.npz")
                    if os.path.exists(nested):
                        npz_path = nested

            if not os.path.exists(npz_path):
                continue

            data = np.load(npz_path, allow_pickle=True)
            yk = pick_key(data, y_candidates)
            pk = pick_key(data, p_candidates)
            if yk and pk:
                y_true = np.asarray(data[yk]).ravel()
                y_prob = np.asarray(data[pk]).ravel()
                if len(np.unique(y_true)) > 1:
                    lbl = format_run_label(mode, r_dir, include_dir=multi_dir)
                    col = MODE_COLORS.get(mode) if d_idx == 0 else None
                    series.append((lbl, y_true, y_prob, col))
    return series


def plot_roc_comparison(dirs: List[str], modes: List[str], output_dir: str) -> None:
    """Plot test ROC curves for binary clinical tasks."""
    binary_tasks = [
        (
            ["y_mort_test", "mort_test", "mortality_test", "mortality_true"],
            ["mort_probs", "mortality_probs"],
            "Mortality",
        ),
        (
            [
                "y_rehosp_test",
                "rehosp_test",
                "rehospitalization_test",
                "rehospitalization_true",
            ],
            ["rehosp_probs", "rehospitalization_probs"],
            "Rehospitalization (30d)",
        ),
    ]

    fig, axes = plt.subplots(1, 2, figsize=(14.5, 6.2))
    plotted_any = False

    for ax, (y_cands, p_cands, task_title) in zip(axes, binary_tasks):
        ax.plot([0, 1], [0, 1], "k--", linewidth=1.2, alpha=0.7, label="Random Chance (AUC = 0.50)")
        frozen_series = _collect_roc_series(dirs, modes, y_cands, p_cands, stage="frozen")
        ft_series = _collect_roc_series(dirs, modes, y_cands, p_cands, stage="finetuned")

        for lbl, yt, yp, col in frozen_series:
            fpr, tpr, _ = roc_curve(yt, yp)
            auc_val = roc_auc_score(yt, yp)
            ax.plot(
                fpr,
                tpr,
                label=f"{lbl} [Frozen] (AUROC = {auc_val:.4f})",
                linewidth=2.2,
                color=col,
            )
            plotted_any = True

        for lbl, yt, yp, col in ft_series:
            fpr, tpr, _ = roc_curve(yt, yp)
            auc_val = roc_auc_score(yt, yp)
            ax.plot(
                fpr,
                tpr,
                label=f"{lbl} [Fine-Tuned] (AUROC = {auc_val:.4f})",
                linewidth=2.2,
                linestyle="--",
                color=col,
            )
            plotted_any = True

        ax.set_title(f"{task_title} - Test ROC Curves", pad=12)
        ax.set_xlabel("False Positive Rate (1 - Specificity)")
        ax.set_ylabel("True Positive Rate (Sensitivity)")
        ax.grid(True, linestyle=":", alpha=0.6)
        ax.legend(loc="lower right", frameon=True, fontsize=8.5)

    if not plotted_any:
        plt.close(fig)
        print("No binary prediction bundles found; skipping ROC comparison.")
        return

    plt.tight_layout()
    out_file = os.path.join(output_dir, "roc_comparison.png")
    plt.savefig(out_file, dpi=300, bbox_inches="tight")
    plt.close(fig)
    print(f"Saved {out_file}")


def _collect_task_scores(
    dirs: List[str], modes: List[str]
) -> Dict[str, List[Tuple[str, float, float, float]]]:
    """Collect mean AUROC and error bars per task across available runs."""
    multi_dir = len(dirs) > 1
    task_map: Dict[str, List[Tuple[str, float, float, float]]] = {
        "Mortality": [],
        "Rehospitalization (30d)": [],
        "Future Disease (Macro)": [],
    }
    boot_specs = [
        ("mortality_mean", "mortality_boots", "Mortality"),
        ("rehosp_mean", "rehosp_boots", "Rehospitalization (30d)"),
        ("future_disease_mean", "future_disease_boots", "Future Disease (Macro)"),
    ]

    for r_dir in dirs:
        for mode in modes:
            npz_path = os.path.join(r_dir, f"eval_bundle_{mode}.npz")
            if os.path.exists(npz_path):
                data = np.load(npz_path, allow_pickle=True)
                lbl = f"{format_run_label(mode, r_dir, include_dir=multi_dir)} [Frozen]"
                for m_key, b_key, t_name in boot_specs:
                    if m_key in data:
                        m_val = float(data[m_key])
                        if b_key in data and len(data[b_key]) > 0:
                            boots = np.asarray(data[b_key], dtype=float)
                            err_l = max(0.0, m_val - float(np.percentile(boots, 2.5)))
                            err_h = max(0.0, float(np.percentile(boots, 97.5)) - m_val)
                        else:
                            err_l, err_h = 0.0, 0.0
                        task_map[t_name].append((lbl, m_val, err_l, err_h))

        ft_bm_path = os.path.join(r_dir, "finetuned_benchmark.csv")
        if os.path.exists(ft_bm_path):
            ft_df = pd.read_csv(ft_bm_path)
            for _, row in ft_df.iterrows():
                r_mode = str(row.get("Mode", ""))
                if r_mode not in modes:
                    continue
                raw_task = str(row.get("Task", "")).lower()
                if "mort" in raw_task:
                    t_name = "Mortality"
                elif "rehosp" in raw_task:
                    t_name = "Rehospitalization (30d)"
                elif "future" in raw_task or "disease" in raw_task:
                    t_name = "Future Disease (Macro)"
                else:
                    continue

                val_col = (
                    "Boot_Mean"
                    if "Boot_Mean" in row and pd.notnull(row["Boot_Mean"])
                    else "Test_AUROC"
                )
                m_val = float(row[val_col])
                err_l = err_h = (
                    float(row["Boot_Std"])
                    if "Boot_Std" in row and pd.notnull(row["Boot_Std"])
                    else 0.0
                )
                lbl = f"{format_run_label(r_mode, r_dir, include_dir=multi_dir)} [Fine-Tuned]"
                task_map[t_name].append((lbl, m_val, err_l, err_h))

    return task_map


def plot_downstream_bars(dirs: List[str], modes: List[str], output_dir: str) -> None:
    """Plot grouped AUROC bars across downstream clinical tasks."""
    task_map = _collect_task_scores(dirs, modes)
    tasks = [t for t, entries in task_map.items() if entries]
    if not tasks:
        print("No downstream benchmark results found; skipping bar chart.")
        return

    all_series_labels: List[str] = []
    for t in tasks:
        for lbl, _, _, _ in task_map[t]:
            if lbl not in all_series_labels:
                all_series_labels.append(lbl)

    n_series = max(len(all_series_labels), 1)
    bar_width = min(0.82 / n_series, 0.25)
    x = np.arange(len(tasks))

    fig, ax = plt.subplots(figsize=(max(11.0, 1.4 * n_series + 6.5), 6.2))
    for s_idx, s_lbl in enumerate(all_series_labels):
        means, err_lows, err_highs = [], [], []
        for t in tasks:
            match = next((item for item in task_map[t] if item[0] == s_lbl), None)
            if match is not None:
                _, m_v, e_l, e_h = match
                means.append(m_v)
                err_lows.append(e_l)
                err_highs.append(e_h)
            else:
                means.append(0.0)
                err_lows.append(0.0)
                err_highs.append(0.0)

        offset = (s_idx - (n_series - 1) / 2.0) * bar_width
        bars = ax.bar(
            x + offset,
            means,
            width=bar_width,
            yerr=[err_lows, err_highs],
            capsize=4,
            alpha=0.9,
            label=s_lbl,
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
                    rotation=90 if n_series > 6 else 0,
                )

    ax.set_xticks(x)
    ax.set_xticklabels(tasks, fontsize=11)
    ax.set_ylabel("Test AUROC (with Bootstrap CI / SD)")
    ax.set_ylim(0.50, 0.96)
    ax.set_title("Downstream Clinical Tasks Comparison Across Runs", pad=12)
    ax.legend(loc="upper right", frameon=True, fontsize=8.5, ncol=2 if n_series > 6 else 1)
    ax.grid(axis="y", linestyle=":", alpha=0.6)

    plt.tight_layout()
    out_file = os.path.join(output_dir, "overfitting_check_bars.png")
    plt.savefig(out_file, dpi=300, bbox_inches="tight")
    plt.close(fig)
    print(f"Saved {out_file}")


def save_consolidated_summary(dirs: List[str], modes: List[str], output_dir: str) -> None:
    """Save a combined CSV table of all available downstream and fine-tuning metrics."""
    rows = []
    boot_specs = [
        ("mortality_mean", "mortality_std", "Mortality"),
        ("rehosp_mean", "rehosp_std", "Rehospitalization (30d)"),
        ("future_disease_mean", "future_disease_std", "Future Disease (Macro)"),
    ]

    for r_dir in dirs:
        for mode in modes:
            npz_path = os.path.join(r_dir, f"eval_bundle_{mode}.npz")
            if os.path.exists(npz_path):
                data = np.load(npz_path, allow_pickle=True)
                for m_key, s_key, t_name in boot_specs:
                    if m_key in data:
                        rows.append(
                            {
                                "Results_Dir": r_dir,
                                "Mode": mode,
                                "Stage": "Frozen [CLS] + RF",
                                "Task": t_name,
                                "Score_Mean": round(float(data[m_key]), 4),
                                "Score_Std": round(float(data[s_key]), 4)
                                if s_key in data
                                else np.nan,
                            }
                        )

        ft_bm_path = os.path.join(r_dir, "finetuned_benchmark.csv")
        if os.path.exists(ft_bm_path):
            ft_df = pd.read_csv(ft_bm_path)
            for _, r in ft_df.iterrows():
                if str(r.get("Mode", "")) in modes:
                    rows.append(
                        {
                            "Results_Dir": r_dir,
                            "Mode": r.get("Mode"),
                            "Stage": "Fine-Tuned",
                            "Task": r.get("Task"),
                            "Score_Mean": r.get("Boot_Mean", r.get("Test_AUROC")),
                            "Score_Std": r.get("Boot_Std", np.nan),
                            "Test_AUROC": r.get("Test_AUROC"),
                            "Test_AUPRC": r.get("Test_AUPRC"),
                            "Test_Brier": r.get("Test_Brier"),
                        }
                    )

    if rows:
        out_csv = os.path.join(output_dir, "all_runs_consolidated_summary.csv")
        pd.DataFrame(rows).to_csv(out_csv, index=False)
        print(f"Saved {out_csv}")


def parse_args() -> argparse.Namespace:
    """Parse CLI arguments for plotting experiment results."""
    parser = argparse.ArgumentParser(
        description="Plot BEHRT experiment results across available runs"
    )
    parser.add_argument("--results_dir", type=str, default="./results")
    parser.add_argument(
        "--extra_dirs",
        type=str,
        nargs="*",
        default=None,
        help="Additional result directories (e.g., results_depth4)",
    )
    parser.add_argument(
        "--compare_dir",
        type=str,
        default=None,
        help="Optional comparison directory (e.g., results_depth4)",
    )
    parser.add_argument("--output_dir", type=str, default="./results/plots")
    parser.add_argument("--modes", type=str, nargs="+", default=DEFAULT_MODES)
    return parser.parse_args()


def main() -> None:
    """Run all experiment result plots and export consolidated summary CSV."""
    args = parse_args()
    os.makedirs(args.output_dir, exist_ok=True)

    extra = list(args.extra_dirs) if args.extra_dirs else []
    if args.compare_dir:
        extra.append(args.compare_dir)

    dirs = collect_directories(args.results_dir, extra)
    if not dirs:
        print(f"No valid result directories found starting from '{args.results_dir}'.")
        return

    plot_loss_curves(dirs, args.modes, args.output_dir)
    plot_roc_comparison(dirs, args.modes, args.output_dir)
    plot_downstream_bars(dirs, args.modes, args.output_dir)
    save_consolidated_summary(dirs, args.modes, args.output_dir)
    print(f"All available results plotted to: {args.output_dir}")


if __name__ == "__main__":
    main()