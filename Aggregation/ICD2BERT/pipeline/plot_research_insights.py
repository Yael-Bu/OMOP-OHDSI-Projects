#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
plot_research_insights.py

Publication-styled clinical and statistical insight plotting script for BEHRT
SNOMED CT aggregation experiments.

Generates:
- research_insights_metrics.csv: AUROC, bootstrap CI, AUPRC, Brier score, and ECE.
- clinical_calibration_curves.png: Calibration / reliability curves (Brier score).
- precision_recall_insights.png: Precision-Recall curves (AUPRC).
- risk_separation_distribution.png: Predicted probability density by outcome class.
- bootstrap_stability_analysis.png: Bootstrap AUROC distributions across tasks.
- subsampling_insights.png: Low-data subsampling learning curves when CSV exists.
"""

import os
import argparse
from typing import Callable, Dict, List, Optional, Tuple

import numpy as np
import pandas as pd
import matplotlib.pyplot as plt
from sklearn.calibration import calibration_curve
from sklearn.metrics import (
    roc_auc_score,
    average_precision_score,
    brier_score_loss,
    precision_recall_curve,
)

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

COLORS: Dict[str, str] = {
    "mimic": "#1f77b4",
    "omop_raw": "#d62728",
    "omop_aggregated": "#2ca02c",
}

LABELS: Dict[str, str] = {
    "mimic": "MIMIC-IV (ICD Baseline)",
    "omop_raw": "OMOP (Raw SNOMED)",
    "omop_aggregated": "OMOP (Aggregated SNOMED)",
}

BINARY_TASK_SPECS: List[Tuple[str, List[str], List[str]]] = [
    (
        "Mortality",
        ["y_mort_test", "mort_test", "mortality_test", "mortality_true"],
        ["mort_probs", "mortality_probs"],
    ),
    (
        "Rehospitalization (30d)",
        [
            "y_rehosp_test",
            "rehosp_test",
            "rehospitalization_test",
            "rehospitalization_true",
        ],
        ["rehosp_probs", "rehospitalization_probs"],
    ),
]


def compute_ece(y_true: np.ndarray, y_prob: np.ndarray, n_bins: int = 10) -> float:
    """Compute Expected Calibration Error (ECE) over uniform probability bins."""
    bins = np.linspace(0.0, 1.0, n_bins + 1)
    ece = 0.0
    n = len(y_true)
    if n == 0:
        return float("nan")

    for i in range(n_bins):
        if i < n_bins - 1:
            mask = (y_prob >= bins[i]) & (y_prob < bins[i + 1])
        else:
            mask = (y_prob >= bins[i]) & (y_prob <= bins[i + 1])
        if np.any(mask):
            acc = float(np.mean(y_true[mask]))
            conf = float(np.mean(y_prob[mask]))
            ece += (float(np.sum(mask)) / float(n)) * abs(acc - conf)
    return float(ece)


def bootstrap_summary(
    y_true: np.ndarray,
    y_prob: np.ndarray,
    metric_fn: Callable[[np.ndarray, np.ndarray], float],
    n_boot: int = 10,
    seed: int = 42,
) -> Tuple[float, float, float, float]:
    """Compute bootstrap mean, standard deviation, and 95% percentile interval."""
    rng = np.random.RandomState(seed)
    n = len(y_true)
    scores: List[float] = []
    for _ in range(n_boot):
        idx = rng.choice(n, size=n, replace=True)
        try:
            scores.append(float(metric_fn(y_true[idx], y_prob[idx])))
        except ValueError:
            continue
    if not scores:
        nan = float("nan")
        return nan, nan, nan, nan
    return (
        float(np.mean(scores)),
        float(np.std(scores)),
        float(np.percentile(scores, 2.5)),
        float(np.percentile(scores, 97.5)),
    )


def resolve_prediction_bundle(results_dir: str, mode: str) -> Tuple[Optional[str], Optional[str]]:
    """Prefer fine-tuned predictions when available, falling back to frozen bundles."""
    ft_path = os.path.join(results_dir, f"finetuned_preds_{mode}.npz")
    bundle_path = os.path.join(results_dir, f"eval_bundle_{mode}.npz")
    if os.path.exists(ft_path):
        return ft_path, "Fine-Tuned"
    if os.path.exists(bundle_path):
        return bundle_path, "Frozen [CLS] + RF"
    return None, None


def load_bundles(results_dir: str, modes: List[str]) -> Dict[str, np.lib.npyio.NpzFile]:
    """Load available prediction bundles across modes."""
    bundles: Dict[str, np.lib.npyio.NpzFile] = {}
    for mode in modes:
        npz_path, _ = resolve_prediction_bundle(results_dir, mode)
        if npz_path:
            bundles[mode] = np.load(npz_path, allow_pickle=True)
    return bundles


def extract_prediction_metrics(results_dir: str, mode: str) -> List[Dict]:
    """Extract AUROC, bootstrap CI, AUPRC, Brier score, and ECE for one mode."""
    rows: List[Dict] = []
    npz_path, eval_stage = resolve_prediction_bundle(results_dir, mode)
    if not npz_path:
        return rows

    data = np.load(npz_path, allow_pickle=True)

    for task_label, y_keys, p_keys in BINARY_TASK_SPECS:
        y_key = next((k for k in y_keys if k in data), None)
        p_key = next((k for k in p_keys if k in data), None)
        if y_key and p_key:
            y_t = np.asarray(data[y_key]).ravel()
            y_p = np.asarray(data[p_key]).ravel()
            if len(np.unique(y_t)) < 2:
                continue
            auroc = float(roc_auc_score(y_t, y_p))
            auprc = float(average_precision_score(y_t, y_p))
            brier = float(brier_score_loss(y_t, y_p))
            ece = compute_ece(y_t, y_p)
            b_mean, b_std, ci_low, ci_high = bootstrap_summary(y_t, y_p, roc_auc_score)

            rows.append(
                {
                    "Results_Dir": results_dir,
                    "Mode": mode,
                    "Stage": eval_stage,
                    "Task": task_label,
                    "AUROC": round(auroc, 4),
                    "Boot_Mean": round(b_mean, 4),
                    "Boot_Std": round(b_std, 4),
                    "CI_95": f"[{ci_low:.4f}, {ci_high:.4f}]",
                    "AUPRC": round(auprc, 4),
                    "Brier_Score": round(brier, 4),
                    "ECE": round(ece, 4),
                }
            )

    fut_y = next((k for k in ["y_fut_test", "future_disease_true"] if k in data), None)
    fut_p = next((k for k in ["fut_probs", "future_disease_probs"] if k in data), None)
    if fut_y and fut_p:
        y_ft = np.asarray(data[fut_y])
        p_ft = np.asarray(data[fut_p])
        per_cls_auc = [
            roc_auc_score(y_ft[:, c], p_ft[:, c])
            for c in range(y_ft.shape[1])
            if len(np.unique(y_ft[:, c])) > 1
        ]
        per_cls_ap = [
            average_precision_score(y_ft[:, c], p_ft[:, c])
            for c in range(y_ft.shape[1])
            if len(np.unique(y_ft[:, c])) > 1
        ]
        rows.append(
            {
                "Results_Dir": results_dir,
                "Mode": mode,
                "Stage": eval_stage,
                "Task": "Future Disease (Macro)",
                "AUROC": round(float(np.mean(per_cls_auc)), 4) if per_cls_auc else float("nan"),
                "Boot_Mean": float("nan"),
                "Boot_Std": float("nan"),
                "CI_95": "",
                "AUPRC": round(float(np.mean(per_cls_ap)), 4) if per_cls_ap else float("nan"),
                "Brier_Score": float("nan"),
                "ECE": float("nan"),
            }
        )

    return rows


def plot_calibration_curves(bundles: Dict, output_dir: str) -> None:
    """Plot clinical reliability / calibration curves with Brier scores."""
    fig, axes = plt.subplots(1, 2, figsize=(14.5, 6.0))
    plotted = False

    for ax, (task_name, y_keys, p_keys) in zip(axes, BINARY_TASK_SPECS):
        ax.plot([0, 1], [0, 1], "k--", linewidth=1.2, alpha=0.7, label="Perfect Calibration")
        for mode, bundle in bundles.items():
            yk = next((k for k in y_keys if k in bundle), None)
            pk = next((k for k in p_keys if k in bundle), None)
            if yk and pk:
                y_true = np.asarray(bundle[yk]).ravel()
                y_prob = np.asarray(bundle[pk]).ravel()
                if len(np.unique(y_true)) < 2:
                    continue
                prob_true, prob_pred = calibration_curve(
                    y_true, y_prob, n_bins=10, strategy="uniform"
                )
                brier = brier_score_loss(y_true, y_prob)
                ax.plot(
                    prob_pred,
                    prob_true,
                    marker="o",
                    linewidth=2.2,
                    color=COLORS.get(mode, "#1f77b4"),
                    label=f"{LABELS.get(mode, mode)} (Brier: {brier:.4f})",
                )
                plotted = True

        ax.set_title(f"{task_name} - Clinical Calibration", pad=12)
        ax.set_xlabel("Mean Predicted Probability (Confidence)")
        ax.set_ylabel("Observed Fraction of Positives (Actual Risk)")
        ax.set_xlim(0, 1)
        ax.set_ylim(0, 1)
        ax.grid(True, linestyle=":", alpha=0.6)
        ax.legend(loc="lower right", frameon=True, fontsize=9)

    if plotted:
        plt.tight_layout()
        out_file = os.path.join(output_dir, "clinical_calibration_curves.png")
        plt.savefig(out_file, dpi=300, bbox_inches="tight")
        print(f"Saved {out_file}")
    plt.close(fig)


def plot_pr_curves(bundles: Dict, output_dir: str) -> None:
    """Plot Precision-Recall curves for binary clinical tasks."""
    fig, axes = plt.subplots(1, 2, figsize=(14.5, 6.0))
    plotted = False

    for ax, (task_name, y_keys, p_keys) in zip(axes, BINARY_TASK_SPECS):
        for mode, bundle in bundles.items():
            yk = next((k for k in y_keys if k in bundle), None)
            pk = next((k for k in p_keys if k in bundle), None)
            if yk and pk:
                y_true = np.asarray(bundle[yk]).ravel()
                y_prob = np.asarray(bundle[pk]).ravel()
                if len(np.unique(y_true)) < 2:
                    continue
                precision, recall, _ = precision_recall_curve(y_true, y_prob)
                auprc = average_precision_score(y_true, y_prob)
                ax.plot(
                    recall,
                    precision,
                    linewidth=2.2,
                    color=COLORS.get(mode, "#1f77b4"),
                    label=f"{LABELS.get(mode, mode)} (AUPRC = {auprc:.4f})",
                )
                plotted = True

        ax.set_title(f"{task_name} - Precision-Recall Curve", pad=12)
        ax.set_xlabel("Recall (Sensitivity)")
        ax.set_ylabel("Precision (Positive Predictive Value)")
        ax.set_xlim(0, 1)
        ax.set_ylim(0, 1)
        ax.grid(True, linestyle=":", alpha=0.6)
        ax.legend(loc="upper right", frameon=True, fontsize=9)

    if plotted:
        plt.tight_layout()
        out_file = os.path.join(output_dir, "precision_recall_insights.png")
        plt.savefig(out_file, dpi=300, bbox_inches="tight")
        print(f"Saved {out_file}")
    plt.close(fig)


def plot_risk_distribution(bundles: Dict, output_dir: str) -> None:
    """Plot predicted risk probability density distributions across cohort classes."""
    if not bundles:
        return

    task_rows = [
        (
            ["y_mort_test", "mort_test", "mortality_test", "mortality_true"],
            ["mort_probs", "mortality_probs"],
            "Mortality",
            "No Event (0)",
            "Mortality (1)",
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
            "No Readmission (0)",
            "Readmission (1)",
        ),
    ]

    fig, axes = plt.subplots(2, len(bundles), figsize=(5.8 * len(bundles), 9.2), sharey="row")
    if len(bundles) == 1:
        axes = np.asarray(axes).reshape(2, 1)

    plotted = False
    for row_idx, (y_keys, p_keys, task_name, neg_lbl, pos_lbl) in enumerate(task_rows):
        for col_idx, (mode, bundle) in enumerate(bundles.items()):
            ax = axes[row_idx, col_idx]
            yk = next((k for k in y_keys if k in bundle), None)
            pk = next((k for k in p_keys if k in bundle), None)
            if yk and pk:
                y_true = np.asarray(bundle[yk]).ravel()
                y_prob = np.asarray(bundle[pk]).ravel()
                ax.hist(
                    y_prob[y_true == 0],
                    bins=25,
                    alpha=0.5,
                    color="gray",
                    label=neg_lbl,
                    density=True,
                )
                ax.hist(
                    y_prob[y_true == 1],
                    bins=25,
                    alpha=0.72,
                    color=COLORS.get(mode, "#1f77b4"),
                    label=pos_lbl,
                    density=True,
                )
                plotted = True
            ax.set_title(f"{task_name}\n{LABELS.get(mode, mode)}", fontsize=11, pad=10)
            ax.set_xlabel("Predicted Probability")
            ax.set_xlim(0, 1)
            ax.grid(True, linestyle=":", alpha=0.6)
            ax.legend(loc="upper right", frameon=True, fontsize=8.5)
            if col_idx == 0:
                ax.set_ylabel("Probability Density")

    if plotted:
        fig.suptitle("Predicted Risk Separation Between Cohort Classes", fontsize=15, y=1.02)
        plt.tight_layout()
        out_file = os.path.join(output_dir, "risk_separation_distribution.png")
        plt.savefig(out_file, dpi=300, bbox_inches="tight")
        print(f"Saved {out_file}")
    plt.close(fig)


def plot_bootstrap_stability(bundles: Dict, output_dir: str) -> None:
    """Plot bootstrap AUROC boxplots across tasks and available modes."""
    tasks = [
        ("mortality_boots", "Mortality"),
        ("rehosp_boots", "Rehospitalization (30d)"),
        ("future_disease_boots", "Future Disease (Macro)"),
    ]

    fig, axes = plt.subplots(1, 3, figsize=(15.5, 5.2))
    plotted = False

    for ax, (b_key, title) in zip(axes, tasks):
        box_data, box_labels, box_colors = [], [], []
        for mode, bundle in bundles.items():
            if b_key in bundle and len(bundle[b_key]) > 0:
                box_data.append(np.asarray(bundle[b_key], dtype=float))
                box_labels.append(mode.replace("omop_", "OMOP\n").upper())
                box_colors.append(COLORS.get(mode, "#1f77b4"))
                plotted = True

        if box_data:
            bp = ax.boxplot(
                box_data, tick_labels=box_labels, patch_artist=True, widths=0.45
            )
            for patch, color in zip(bp["boxes"], box_colors):
                patch.set_facecolor(color)
                patch.set_alpha(0.78)

        ax.set_title(title, pad=12)
        ax.set_ylabel("Test AUROC (Bootstrap)")
        ax.grid(axis="y", linestyle=":", alpha=0.6)

    if plotted:
        plt.tight_layout()
        out_file = os.path.join(output_dir, "bootstrap_stability_analysis.png")
        plt.savefig(out_file, dpi=300, bbox_inches="tight")
        print(f"Saved {out_file}")
    plt.close(fig)


def plot_subsampling_curves(results_dir: str, output_dir: str) -> None:
    """Plot subsampling learning curves when a subsampling CSV is present."""
    sub_path = os.path.join(results_dir, "subsampling_benchmark.csv")
    if not os.path.exists(sub_path):
        return

    sub_df = pd.read_csv(sub_path)
    frac_col = "fraction" if "fraction" in sub_df.columns else "Train_Pct"
    mean_col = "auroc_mean" if "auroc_mean" in sub_df.columns else "AUROC_Mean"
    std_col = "auroc_std" if "auroc_std" in sub_df.columns else "AUROC_Std"
    mode_col = "mode" if "mode" in sub_df.columns else "Mode"
    task_col = "task" if "task" in sub_df.columns else "Task"

    if not all(col in sub_df.columns for col in [frac_col, mean_col, mode_col, task_col]):
        return

    def parse_pct(val) -> float:
        num = float(str(val).replace("%", "").strip())
        return num * 100.0 if num <= 1.0 else num

    sub_df = sub_df.copy()
    sub_df["_pct"] = sub_df[frac_col].apply(parse_pct)
    tasks = sorted(sub_df[task_col].unique())
    if not tasks:
        return

    fig, axes = plt.subplots(1, len(tasks), figsize=(6.2 * len(tasks), 5.0))
    if len(tasks) == 1:
        axes = [axes]

    for ax, t in zip(axes, tasks):
        for m in sorted(sub_df[mode_col].unique()):
            grp = sub_df[
                (sub_df[task_col] == t) & (sub_df[mode_col] == m)
            ].sort_values("_pct")
            if not grp.empty:
                yerr = grp[std_col] if std_col in grp.columns else None
                ax.errorbar(
                    grp["_pct"],
                    grp[mean_col],
                    yerr=yerr,
                    label=LABELS.get(str(m), str(m)),
                    marker="o",
                    capsize=4,
                    linewidth=2.2,
                    color=COLORS.get(str(m)),
                )
        ax.set_title(f"Subsampling: {t}", pad=12)
        ax.set_xlabel("Training Data (%)")
        ax.set_ylabel("Test AUROC (Mean +/- SD)")
        ax.set_xticks([10, 25, 50, 100])
        ax.grid(True, linestyle=":", alpha=0.6)
        ax.legend(loc="lower right", frameon=True, fontsize=8.5)

    plt.tight_layout()
    out_file = os.path.join(output_dir, "subsampling_insights.png")
    plt.savefig(out_file, dpi=300, bbox_inches="tight")
    plt.close(fig)
    print(f"Saved {out_file}")


def plot_research_insights(
    results_dir: str,
    output_dir: str,
    compare_dir: Optional[str] = None,
    modes: Optional[List[str]] = None,
) -> None:
    """Compute consolidated research metrics and generate all insight plots."""
    os.makedirs(output_dir, exist_ok=True)
    active_modes = modes if modes else DEFAULT_MODES
    bundles = load_bundles(results_dir, active_modes)

    metric_rows: List[Dict] = []
    for m in active_modes:
        metric_rows.extend(extract_prediction_metrics(results_dir, m))
    if compare_dir and os.path.isdir(compare_dir):
        metric_rows.extend(extract_prediction_metrics(compare_dir, "omop_aggregated"))

    if metric_rows:
        df_metrics = pd.DataFrame(metric_rows)
        metrics_csv = os.path.join(output_dir, "research_insights_metrics.csv")
        df_metrics.to_csv(metrics_csv, index=False)
        print(f"Saved {metrics_csv}")

    if bundles:
        plot_calibration_curves(bundles, output_dir)
        plot_pr_curves(bundles, output_dir)
        plot_risk_distribution(bundles, output_dir)
        plot_bootstrap_stability(bundles, output_dir)

    plot_subsampling_curves(results_dir, output_dir)


def parse_args() -> argparse.Namespace:
    """Parse CLI arguments for research insight generation."""
    parser = argparse.ArgumentParser(
        description="Generate BEHRT research insight tables and plots"
    )
    parser.add_argument("--results_dir", type=str, default="./results")
    parser.add_argument("--output_dir", type=str, default="./results/research_plots")
    parser.add_argument(
        "--compare_dir",
        type=str,
        default=None,
        help="Optional second results directory (e.g., results_depth4)",
    )
    parser.add_argument("--modes", type=str, nargs="+", default=DEFAULT_MODES)
    return parser.parse_args()


def main() -> None:
    """Entry point for generating research insight tables and plots."""
    args = parse_args()
    plot_research_insights(
        results_dir=args.results_dir,
        output_dir=args.output_dir,
        compare_dir=args.compare_dir,
        modes=args.modes,
    )
    print(f"Research insights saved to: {args.output_dir}")


if __name__ == "__main__":
    main()