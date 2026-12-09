#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
src/train_pipeline.py

Pure-PyTorch BEHRT Masked Language Modeling (MLM) pre-training and frozen
[CLS] clinical evaluation pipeline across MIMIC, raw OMOP SNOMED, and
aggregated OMOP SNOMED modes.

Workflow:
1. Extract patient histories and labels via `src.dataset_builder` using a
   deterministic 70% / 15% / 15% train/validation/test split.
2. Pre-train `BEHRTModel` with 15% token masking while logging per-epoch train
   loss, validation MLM loss, perplexity, and Top-1 / Top-5 / Top-10 metrics.
3. Save the best MLM checkpoint (`best_behrt_model_<mode>.pt`) and per-epoch
   history (`loss_history_<mode>.csv`).
4. Extract unmasked `[CLS]` representations and evaluate Mortality, 30-Day
   Rehospitalization, and Future Disease (macro AUROC) with Grid-Search and
   bootstrap resampling, saving `eval_bundle_<mode>.npz`, `rf_models_<mode>.pkl`,
   and `benchmark_summary.txt`.
"""

import os
import sys
import math
import copy
import json
import pickle
import logging
import argparse
from typing import Dict, List, Optional, Tuple

import numpy as np
import pandas as pd
import torch
import torch.nn as nn
from torch.utils.data import DataLoader
from sklearn.ensemble import RandomForestClassifier
from sklearn.metrics import roc_auc_score
from sklearn.model_selection import ParameterGrid
from sklearn.utils import resample

# Ensure repository root is importable regardless of current working directory
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
from src.dataset_builder import extract_patient_records, build_token_sequences, ClinicalEHRDataset

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
logger = logging.getLogger(__name__)


# ==========================================
# 1. BEHRT Architecture in Pure PyTorch
# ==========================================
class BEHRTEmbeddings(nn.Module):
    """Summed disease, age, positional, and segment embeddings for BEHRT."""

    def __init__(
        self,
        vocab_size: int,
        hidden_size: int = 240,
        max_len: int = 512,
        max_age: int = 125,
    ):
        """Initialize embedding tables, normalization, and dropout."""
        super().__init__()
        self.max_len = max_len
        self.max_age = max_age
        self.disease_embeddings = nn.Embedding(vocab_size, hidden_size, padding_idx=0)
        self.age_embeddings = nn.Embedding(max_age, hidden_size)
        self.pos_embeddings = nn.Embedding(max_len, hidden_size)
        self.seg_embeddings = nn.Embedding(4, hidden_size)

        self.layer_norm = nn.LayerNorm(hidden_size)
        self.dropout = nn.Dropout(0.1)

    def forward(
        self,
        input_ids: torch.Tensor,
        age_ids: Optional[torch.Tensor] = None,
        pos_ids: Optional[torch.Tensor] = None,
        seg_ids: Optional[torch.Tensor] = None,
    ) -> torch.Tensor:
        """Compute normalized sequence representations from token and context IDs."""
        seq_len = input_ids.size(1)
        device = input_ids.device

        if age_ids is None:
            age_ids = torch.full_like(input_ids, 50)
        if seg_ids is None:
            seg_ids = torch.zeros_like(input_ids)
        if pos_ids is None:
            pos_ids = (
                torch.arange(seq_len, dtype=torch.long, device=device)
                .unsqueeze(0)
                .expand_as(input_ids)
            )

        embeddings = (
            self.disease_embeddings(input_ids)
            + self.age_embeddings(age_ids.clamp(0, self.max_age - 1))
            + self.pos_embeddings(pos_ids.clamp(0, self.max_len - 1))
            + self.seg_embeddings(seg_ids.clamp(0, 3))
        )
        return self.dropout(self.layer_norm(embeddings))


class BEHRTModel(nn.Module):
    """Transformer encoder backbone with a linear Masked Language Modeling head."""

    def __init__(
        self,
        vocab_size: int,
        hidden_size: int = 240,
        num_layers: int = 4,
        num_heads: int = 4,
        max_len: int = 512,
    ):
        """Initialize BEHRT embeddings, encoder stack, and vocabulary projection head."""
        super().__init__()
        self.vocab_size = vocab_size
        self.hidden_size = hidden_size
        self.num_layers = num_layers
        self.num_heads = num_heads
        self.max_len = max_len

        self.embeddings = BEHRTEmbeddings(
            vocab_size=vocab_size,
            hidden_size=hidden_size,
            max_len=max_len,
        )
        encoder_layer = nn.TransformerEncoderLayer(
            d_model=hidden_size,
            nhead=num_heads,
            dim_feedforward=hidden_size * 4,
            dropout=0.1,
            activation="gelu",
            batch_first=True,
        )
        self.encoder = nn.TransformerEncoder(encoder_layer, num_layers=num_layers)
        self.cls_head = nn.Linear(hidden_size, vocab_size)

    def forward(
        self,
        input_ids: torch.Tensor,
        age_ids: Optional[torch.Tensor] = None,
        pos_ids: Optional[torch.Tensor] = None,
        seg_ids: Optional[torch.Tensor] = None,
        attention_mask: Optional[torch.Tensor] = None,
    ) -> Tuple[torch.Tensor, torch.Tensor]:
        """Return contextual sequence hidden states and MLM logits."""
        x = self.embeddings(input_ids, age_ids=age_ids, pos_ids=pos_ids, seg_ids=seg_ids)
        src_key_padding_mask = (
            (input_ids == 0) if attention_mask is None else (~attention_mask.bool())
        )
        encoded = self.encoder(x, src_key_padding_mask=src_key_padding_mask)
        prediction_scores = self.cls_head(encoded)
        return encoded, prediction_scores


# ==========================================
# 2. Collate Functions & MLM Evaluation
# ==========================================
def behrt_train_collate_fn(
    batch: List[Dict[str, torch.Tensor]],
    pad_token_id: int = 0,
    mask_token_id: int = 3,
    mlm_prob: float = 0.15,
) -> Dict[str, torch.Tensor]:
    """Pad batch sequences and apply 15% MLM masking while protecting special tokens."""
    input_ids_list = [item["input_ids"] for item in batch]
    padded_inputs = torch.nn.utils.rnn.pad_sequence(
        input_ids_list, batch_first=True, padding_value=pad_token_id
    )
    mlm_labels = padded_inputs.clone()

    prob_matrix = torch.full(padded_inputs.shape, mlm_prob)
    # Exclude [PAD]=0, [CLS]=1, [SEP]=2 from masking
    special_mask = (padded_inputs <= 2) | (padded_inputs == pad_token_id)
    prob_matrix.masked_fill_(special_mask, 0.0)

    masked_indices = torch.bernoulli(prob_matrix).bool()
    mlm_labels[~masked_indices] = -100

    replace_mask = torch.bernoulli(torch.full(padded_inputs.shape, 0.8)).bool() & masked_indices
    padded_inputs[replace_mask] = mask_token_id

    return {"input_ids": padded_inputs, "labels": mlm_labels}


def behrt_eval_collate_fn(
    batch: List[Dict[str, torch.Tensor]],
    pad_token_id: int = 0,
) -> Dict[str, torch.Tensor]:
    """Pad sequences without masking for clean representation extraction."""
    input_ids_list = [item["input_ids"] for item in batch]
    padded_inputs = torch.nn.utils.rnn.pad_sequence(
        input_ids_list, batch_first=True, padding_value=pad_token_id
    )
    return {
        "input_ids": padded_inputs,
        "mortality": torch.tensor([item["mortality"] for item in batch], dtype=torch.long),
        "rehospitalization": torch.tensor(
            [item["rehospitalization"] for item in batch], dtype=torch.long
        ),
        "future_disease": torch.stack([item["future_disease"] for item in batch]),
    }


def evaluate_mlm_quality(
    model: nn.Module,
    val_mlm_loader: DataLoader,
    criterion: nn.Module,
    vocab_size: int,
    device: torch.device,
) -> Dict[str, float]:
    """Evaluate validation MLM loss, perplexity, and Top-1 / Top-5 / Top-10 metrics."""
    model.eval()
    total_val_loss = 0.0
    total_masked = 0
    correct_top1 = 0
    correct_top5 = 0
    correct_top10 = 0

    with torch.no_grad():
        for batch in val_mlm_loader:
            inputs = batch["input_ids"].to(device)
            targets = batch["labels"].to(device)

            _, logits = model(inputs)
            loss = criterion(logits.view(-1, vocab_size), targets.view(-1))
            total_val_loss += loss.item()

            mask = targets != -100
            if mask.sum().item() > 0:
                masked_logits = logits[mask]
                masked_targets = targets[mask]

                top10_preds = torch.topk(
                    masked_logits, k=min(10, vocab_size), dim=-1
                ).indices
                correct_top1 += (top10_preds[:, 0] == masked_targets).sum().item()
                correct_top5 += (
                    (top10_preds[:, :5] == masked_targets.unsqueeze(1)).any(dim=1).sum().item()
                )
                correct_top10 += (
                    (top10_preds == masked_targets.unsqueeze(1)).any(dim=1).sum().item()
                )
                total_masked += masked_targets.size(0)

    avg_val_loss = total_val_loss / max(len(val_mlm_loader), 1)
    perplexity = math.exp(min(avg_val_loss, 20.0))
    top1_acc = correct_top1 / max(total_masked, 1)
    top5_acc = correct_top5 / max(total_masked, 1)
    top10_acc = correct_top10 / max(total_masked, 1)

    model.train()
    return {
        "val_mlm_loss": avg_val_loss,
        "val_perplexity": perplexity,
        "val_top1_acc": top1_acc,
        "val_top5_recall": top5_acc,
        "val_top10_recall": top10_acc,
    }


# ==========================================
# 3. Downstream Evaluation (Grid + Bootstrap)
# ==========================================
def evaluate_binary_task_bootstrap(
    X_train: np.ndarray,
    y_train: np.ndarray,
    X_val: np.ndarray,
    y_val: np.ndarray,
    X_test: np.ndarray,
    y_test: np.ndarray,
    task_name: str,
    n_bootstraps: int = 10,
    seed: int = 42,
):
    """Tune a binary Random Forest on validation AUROC and evaluate via bootstrap."""
    if len(np.unique(y_test)) < 2 or len(np.unique(y_train)) < 2:
        logger.warning(
            "[%s] Skipping evaluation: insufficient classes in train/test labels.",
            task_name,
        )
        return 0.0, 0.0, (0.0, 0.0), [0.0] * n_bootstraps, np.zeros(len(y_test)), None

    param_grid = {
        "n_estimators": [50, 100, 250],
        "max_depth": [5, 10, None],
        "class_weight": ["balanced"],
    }

    best_auc_val = -1.0
    best_params = {"n_estimators": 100, "max_depth": 10, "class_weight": "balanced"}

    if len(np.unique(y_val)) > 1:
        for params in ParameterGrid(param_grid):
            clf = RandomForestClassifier(**params, random_state=seed, n_jobs=4)
            clf.fit(X_train, y_train)
            preds = clf.predict_proba(X_val)[:, 1]
            val_auc = roc_auc_score(y_val, preds)
            if not np.isnan(val_auc) and val_auc > best_auc_val:
                best_auc_val = val_auc
                best_params = params

    logger.info(
        "[%s] Best Val Params: %s (Val AUROC: %.4f)",
        task_name,
        best_params,
        best_auc_val,
    )

    test_aucs = []
    all_test_preds = []
    last_clf = None
    for b_seed in range(n_bootstraps):
        X_res, y_res = resample(X_train, y_train, replace=True, random_state=b_seed)
        if len(np.unique(y_res)) < 2:
            continue
        clf = RandomForestClassifier(**best_params, random_state=b_seed, n_jobs=4)
        clf.fit(X_res, y_res)
        last_clf = clf
        preds = clf.predict_proba(X_test)[:, 1]
        all_test_preds.append(preds)
        test_aucs.append(roc_auc_score(y_test, preds))

    if not test_aucs:
        return 0.0, 0.0, (0.0, 0.0), [0.0] * n_bootstraps, np.zeros(len(y_test)), None

    mean_preds = np.mean(all_test_preds, axis=0)
    mean_auc = float(np.mean(test_aucs))
    std_auc = float(np.std(test_aucs))
    ci_lower = float(np.percentile(test_aucs, 2.5))
    ci_upper = float(np.percentile(test_aucs, 97.5))
    return mean_auc, std_auc, (ci_lower, ci_upper), test_aucs, mean_preds, last_clf


def evaluate_multilabel_task_bootstrap(
    X_train: np.ndarray,
    y_train: np.ndarray,
    X_test: np.ndarray,
    y_test: np.ndarray,
    n_bootstraps: int = 10,
):
    """Compute bootstrap macro-AUROC across multi-label future disease targets."""
    base_rf = RandomForestClassifier(
        n_estimators=100,
        max_depth=10,
        class_weight="balanced",
        random_state=42,
        n_jobs=4,
    )
    clf = MultiOutputClassifier(base_rf)

    test_macro_aucs = []
    for b_seed in range(n_bootstraps):
        X_res, y_res = resample(X_train, y_train, replace=True, random_state=b_seed)
        clf.fit(X_res, y_res)

        preds = np.array(
            [
                est.predict_proba(X_test)[:, 1]
                if len(est.classes_) > 1
                else np.zeros(len(X_test))
                for est in clf.estimators_
            ]
        ).T

        valid_aucs = [
            roc_auc_score(y_test[:, i], preds[:, i])
            for i in range(y_test.shape[1])
            if len(np.unique(y_test[:, i])) > 1
        ]
        if valid_aucs:
            test_macro_aucs.append(float(np.mean(valid_aucs)))

    if not test_macro_aucs:
        return 0.0, 0.0, (0.0, 0.0), [0.0] * n_bootstraps

    mean_auc = float(np.mean(test_macro_aucs))
    std_auc = float(np.std(test_macro_aucs))
    ci_lower = float(np.percentile(test_macro_aucs, 2.5))
    ci_upper = float(np.percentile(test_macro_aucs, 97.5))
    return mean_auc, std_auc, (ci_lower, ci_upper), test_macro_aucs


# ==========================================
# 4. Main Training & Evaluation Pipeline
# ==========================================
def parse_args() -> argparse.Namespace:
    """Parse CLI arguments for MLM pre-training and frozen evaluation."""
    parser = argparse.ArgumentParser(description="BEHRT MLM Pre-training & Clinical Evaluation")
    parser.add_argument(
        "--mode",
        type=str,
        default="mimic",
        choices=["mimic", "omop_raw", "omop_aggregated"],
    )
    parser.add_argument("--data_dir", type=str, default="data")
    parser.add_argument(
        "--mapping_csv",
        type=str,
        default="mapping_snomed_depth3_production_clean.csv",
    )
    parser.add_argument("--epochs", type=int, default=60)
    parser.add_argument("--batch_size", type=int, default=64)
    parser.add_argument("--lr", type=float, default=5e-4)
    parser.add_argument("--hidden_size", type=int, default=240)
    parser.add_argument("--num_layers", type=int, default=4)
    parser.add_argument("--num_heads", type=int, default=4)
    parser.add_argument("--max_len", type=int, default=512)
    parser.add_argument("--n_bootstraps", type=int, default=10)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--output_dir", type=str, default="results")
    parser.add_argument(
        "--results_dir",
        type=str,
        default=None,
        help="Optional override for output directory",
    )
    return parser.parse_args()


def main():
    """Run MLM pre-training, save best weights, extract [CLS], and evaluate tasks."""
    args = parse_args()
    out_dir = args.results_dir if args.results_dir else args.output_dir
    effective_mapping_csv = args.mapping_csv if args.mode == "omop_aggregated" else None

    rng = np.random.RandomState(args.seed)
    np.random.seed(args.seed)
    torch.manual_seed(args.seed)
    if torch.cuda.is_available():
        torch.cuda.manual_seed_all(args.seed)

    os.makedirs(out_dir, exist_ok=True)
    device = torch.device("cuda" if torch.cuda.is_available() else "cpu")
    logger.info("Running on device: %s | Mode: %s | Output: %s", device, args.mode, out_dir)

    # Step 1: Extract patient sequences and labels
    records, vocab_to_id = extract_patient_records(
        data_dir=args.data_dir,
        mapping_csv_path=effective_mapping_csv,
        mode=args.mode,
    )
    tokenized_seqs, y_mort, y_rehosp, y_fut = build_token_sequences(records, vocab_to_id)

    num_samples = len(tokenized_seqs)
    indices = rng.permutation(num_samples)
    train_end = int(0.70 * num_samples)
    val_end = int(0.85 * num_samples)

    train_idx = indices[:train_end]
    val_idx = indices[train_end:val_end]
    test_idx = indices[val_end:]

    def build_split_ds(idx_arr):
        """Build ClinicalEHRDataset for a given sample index slice."""
        return ClinicalEHRDataset(
            [tokenized_seqs[i] for i in idx_arr],
            [y_mort[i] for i in idx_arr],
            [y_rehosp[i] for i in idx_arr],
            [y_fut[i] for i in idx_arr],
            max_len=args.max_len,
        )

    train_ds = build_split_ds(train_idx)
    val_ds = build_split_ds(val_idx)
    test_ds = build_split_ds(test_idx)

    mask_id = vocab_to_id.get("[MASK]", 3)
    train_loader = DataLoader(
        train_ds,
        batch_size=args.batch_size,
        shuffle=True,
        collate_fn=lambda b: behrt_train_collate_fn(
            b, pad_token_id=0, mask_token_id=mask_id
        ),
    )
    val_mlm_loader = DataLoader(
        val_ds,
        batch_size=args.batch_size,
        shuffle=False,
        collate_fn=lambda b: behrt_train_collate_fn(
            b, pad_token_id=0, mask_token_id=mask_id
        ),
    )

    # Step 2: MLM Pre-training with validation tracking and best-checkpoint selection
    vocab_size = len(vocab_to_id)
    model = BEHRTModel(
        vocab_size=vocab_size,
        hidden_size=args.hidden_size,
        num_layers=args.num_layers,
        num_heads=args.num_heads,
        max_len=args.max_len,
    ).to(device)
    optimizer = torch.optim.AdamW(model.parameters(), lr=args.lr, weight_decay=0.01)
    criterion = nn.CrossEntropyLoss(ignore_index=-100)

    logger.info(
        "--- Phase 1: Pre-training MLM (%d epochs) with Validation Tracking ---",
        args.epochs,
    )
    loss_history = []
    best_val_loss = float("inf")
    best_epoch = 1
    best_model_weights = copy.deepcopy(model.state_dict())

    model.train()
    for epoch in range(1, args.epochs + 1):
        total_loss = 0.0
        for step, batch in enumerate(train_loader):
            inputs = batch["input_ids"].to(device)
            targets = batch["labels"].to(device)

            optimizer.zero_grad()
            _, logits = model(inputs)
            loss = criterion(logits.view(-1, vocab_size), targets.view(-1))
            loss.backward()
            optimizer.step()

            total_loss += loss.item()
            if (step + 1) % 200 == 0:
                logger.info(
                    "Epoch %d/%d | Step %d/%d | Train Loss: %.4f",
                    epoch,
                    args.epochs,
                    step + 1,
                    len(train_loader),
                    loss.item(),
                )

        avg_train_loss = total_loss / max(len(train_loader), 1)
        val_metrics = evaluate_mlm_quality(
            model, val_mlm_loader, criterion, vocab_size, device
        )

        is_best = ""
        if val_metrics["val_mlm_loss"] < best_val_loss:
            best_val_loss = val_metrics["val_mlm_loss"]
            best_epoch = epoch
            best_model_weights = copy.deepcopy(model.state_dict())
            is_best = " [NEW BEST]"

        row = {"epoch": epoch, "train_mlm_loss": avg_train_loss, **val_metrics}
        loss_history.append(row)

        logger.info(
            "--> Epoch %d/%d | Train Loss: %.4f | Val Loss: %.4f | PPL: %.2f | "
            "Top-1: %.2f%% | Top-5: %.2f%% | Top-10: %.2f%%%s",
            epoch,
            args.epochs,
            avg_train_loss,
            val_metrics["val_mlm_loss"],
            val_metrics["val_perplexity"],
            val_metrics["val_top1_acc"] * 100.0,
            val_metrics["val_top5_recall"] * 100.0,
            val_metrics["val_top10_recall"] * 100.0,
            is_best,
        )

    model.load_state_dict(best_model_weights)
    best_model_path = os.path.join(out_dir, f"best_behrt_model_{args.mode}.pt")
    torch.save(
        {
            "epoch": best_epoch,
            "val_mlm_loss": best_val_loss,
            "vocab_size": vocab_size,
            "hidden_size": args.hidden_size,
            "num_layers": args.num_layers,
            "num_heads": args.num_heads,
            "max_len": args.max_len,
            "model_state_dict": best_model_weights,
            "vocab_to_id": vocab_to_id,
        },
        best_model_path,
    )
    logger.info(
        "Saved Best BEHRT Model from Epoch %d (Val MLM Loss: %.4f) -> '%s'",
        best_epoch,
        best_val_loss,
        best_model_path,
    )

    history_path = os.path.join(out_dir, f"loss_history_{args.mode}.csv")
    pd.DataFrame(loss_history).to_csv(history_path, index=False)

    vocab_path = os.path.join(out_dir, f"vocab_{args.mode}.json")
    with open(vocab_path, "w", encoding="utf-8") as f:
        json.dump(vocab_to_id, f, ensure_ascii=False)

    # Step 3: Extract unmasked [CLS] representations from best model
    logger.info("--- Phase 2: Extracting clean [CLS] embeddings from Best Model ---")
    model.eval()

    def extract_cls(dataset: ClinicalEHRDataset):
        """Extract [CLS] feature matrix and task labels for a dataset split."""
        loader = DataLoader(
            dataset,
            batch_size=args.batch_size,
            shuffle=False,
            collate_fn=lambda b: behrt_eval_collate_fn(b, pad_token_id=0),
        )
        feats, mort, rehosp, fut = [], [], [], []
        with torch.no_grad():
            for batch in loader:
                inputs = batch["input_ids"].to(device)
                encoded, _ = model(inputs)
                feats.append(encoded[:, 0, :].cpu().numpy())
                mort.append(batch["mortality"].numpy())
                rehosp.append(batch["rehospitalization"].numpy())
                fut.append(batch["future_disease"].numpy())
        return (
            np.vstack(feats),
            np.concatenate(mort),
            np.concatenate(rehosp),
            np.vstack(fut),
        )

    X_train, y_mort_train, y_rehosp_train, y_fut_train = extract_cls(train_ds)
    X_val, y_mort_val, y_rehosp_val, _ = extract_cls(val_ds)
    X_test, y_mort_test, y_rehosp_test, y_fut_test = extract_cls(test_ds)

    # Step 4: Evaluate all three downstream clinical tasks
    logger.info(
        "--- Phase 3: Evaluating Clinical Tasks (%d Bootstrap Iterations) ---",
        args.n_bootstraps,
    )

    mean_m, std_m, ci_m, boots_m, preds_m, clf_m = evaluate_binary_task_bootstrap(
        X_train,
        y_mort_train,
        X_val,
        y_mort_val,
        X_test,
        y_mort_test,
        task_name="Mortality",
        n_bootstraps=args.n_bootstraps,
        seed=args.seed,
    )
    logger.info(
        "=== [Mortality] AUROC: %.4f +/- %.4f | 95%% CI: [%.4f, %.4f] ===",
        mean_m,
        std_m,
        ci_m[0],
        ci_m[1],
    )

    mean_r, std_r, ci_r, boots_r, preds_r, clf_r = evaluate_binary_task_bootstrap(
        X_train,
        y_rehosp_train,
        X_val,
        y_rehosp_val,
        X_test,
        y_rehosp_test,
        task_name="Rehospitalization",
        n_bootstraps=args.n_bootstraps,
        seed=args.seed,
    )
    logger.info(
        "=== [Rehospitalization] AUROC: %.4f +/- %.4f | 95%% CI: [%.4f, %.4f] ===",
        mean_r,
        std_r,
        ci_r[0],
        ci_r[1],
    )

    mean_f, std_f, ci_f, boots_f = evaluate_multilabel_task_bootstrap(
        X_train,
        y_fut_train,
        X_test,
        y_fut_test,
        n_bootstraps=args.n_bootstraps,
    )
    logger.info(
        "=== [Future Disease] Macro AUROC: %.4f +/- %.4f | 95%% CI: [%.4f, %.4f] ===",
        mean_f,
        std_f,
        ci_f[0],
        ci_f[1],
    )

    res_path = os.path.join(out_dir, f"eval_bundle_{args.mode}.npz")
    np.savez_compressed(
        res_path,
        X_train=X_train,
        X_val=X_val,
        X_test=X_test,
        y_mort_test=y_mort_test,
        mort_probs=preds_m,
        mortality_mean=mean_m,
        mortality_std=std_m,
        mortality_boots=boots_m,
        y_rehosp_test=y_rehosp_test,
        rehosp_probs=preds_r,
        rehosp_mean=mean_r,
        rehosp_std=std_r,
        rehosp_boots=boots_r,
        y_fut_test=y_fut_test,
        future_disease_mean=mean_f,
        future_disease_std=std_f,
        future_disease_boots=boots_f,
    )

    rf_path = os.path.join(out_dir, f"rf_models_{args.mode}.pkl")
    with open(rf_path, "wb") as f:
        pickle.dump({"mortality_rf": clf_m, "rehosp_rf": clf_r}, f)

    best_row = loss_history[best_epoch - 1]
    summary_file = os.path.join(out_dir, "benchmark_summary.txt")
    with open(summary_file, "a", encoding="utf-8") as f:
        f.write(
            f"\n================ Mode: {args.mode} (Vocab: {vocab_size:,} | Best MLM Epoch: {best_epoch}) ================\n"
        )
        f.write(
            f"MLM Quality (Val):       Loss={best_row['val_mlm_loss']:.4f} | PPL={best_row['val_perplexity']:.2f} | "
            f"Top-1={best_row['val_top1_acc']*100:.2f}% | Top-5={best_row['val_top5_recall']*100:.2f}% | "
            f"Top-10={best_row['val_top10_recall']*100:.2f}%\n"
        )
        f.write(
            f"Mortality AUROC:         {mean_m:.4f} +/- {std_m:.4f} (95% CI: {ci_m[0]:.4f}-{ci_m[1]:.4f})\n"
        )
        f.write(
            f"Rehospitalization AUROC: {mean_r:.4f} +/- {std_r:.4f} (95% CI: {ci_r[0]:.4f}-{ci_r[1]:.4f})\n"
        )
        f.write(
            f"Future Disease AUROC:    {mean_f:.4f} +/- {std_f:.4f} (95% CI: {ci_f[0]:.4f}-{ci_f[1]:.4f})\n"
        )


if __name__ == "__main__":
    main()