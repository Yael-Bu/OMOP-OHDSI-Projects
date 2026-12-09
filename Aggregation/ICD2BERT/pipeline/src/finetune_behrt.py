#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
src/finetune_behrt.py

End-to-End Fine-Tuning of Pre-trained BEHRT (MLM) on Three Clinical Tasks:
1. Mortality (binary classification)
2. 30-Day Rehospitalization (binary classification)
3. Future Disease Prediction (multi-label classification)

Features:
- Loads pre-trained MLM weights from `<output_dir>/best_behrt_model_<mode>.pt`
  (or `--results_dir` when provided) and adapts architecture dimensions if stored
  in the checkpoint metadata.
- Uses differential learning rates (`lr` for BEHRT backbone, `lr * 10` for the
  classification head), cosine warmup schedule, gradient clipping, and AMP.
- Saves best per-task checkpoints (`best_finetuned_<mode>_<task>.pt`), per-epoch
  training/validation history (`finetune_history_<mode>.csv`), validation and
  test predictions (`finetuned_preds_<mode>.npz`), and summary metrics
  (`finetuned_benchmark.csv`).
- Preserves identical 70% / 15% / 15% train/validation/test split ordering
  (`seed=42`) across experiments.
"""

import os
import sys
import math
import inspect
import logging
import argparse
from typing import Dict, List, Optional, Tuple

import numpy as np
import pandas as pd
import torch
import torch.nn as nn
from torch.utils.data import Dataset, DataLoader
from sklearn.metrics import roc_auc_score, average_precision_score, brier_score_loss

# Ensure repository root is importable regardless of current working directory
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
from src.dataset_builder import extract_patient_records, build_token_sequences
import src.train_pipeline as tp

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[logging.StreamHandler(sys.stdout)],
)
logger = logging.getLogger(__name__)


def safe_torch_load(path: str, map_location="cpu"):
    """Load a PyTorch checkpoint safely across PyTorch versions."""
    try:
        return torch.load(path, map_location=map_location, weights_only=False)
    except TypeError:
        return torch.load(path, map_location=map_location)


def get_amp_autocast(enabled: bool):
    """Return an autocast context manager compatible with modern and legacy PyTorch."""
    if not enabled:
        return (
            torch.amp.autocast("cpu", enabled=False)
            if hasattr(torch, "amp")
            else torch.cuda.amp.autocast(enabled=False)
        )
    if hasattr(torch, "amp") and hasattr(torch.amp, "autocast"):
        return torch.amp.autocast("cuda", dtype=torch.float16, enabled=True)
    return torch.cuda.amp.autocast(enabled=True)


def get_grad_scaler(enabled: bool):
    """Return a GradScaler instance compatible with modern and legacy PyTorch."""
    if hasattr(torch, "amp") and hasattr(torch.amp, "GradScaler"):
        try:
            return torch.amp.GradScaler("cuda", enabled=enabled)
        except TypeError:
            return torch.amp.GradScaler(enabled=enabled)
    return torch.cuda.amp.GradScaler(enabled=enabled)


class BEHRTDownstreamDataset(Dataset):
    """Dataset wrapper converting sequence records into downstream model tensors."""

    def __init__(self, seqs, labels, max_len: int = 512):
        """Store patient sequences, target labels, and maximum sequence length."""
        self.seqs = seqs
        self.labels = np.array(labels, dtype=np.float32)
        self.max_len = max_len

    def __len__(self) -> int:
        """Return dataset sample count."""
        return len(self.seqs)

    def __getitem__(self, idx: int) -> Dict[str, torch.Tensor]:
        """Extract sequence token/age/segment/position IDs and target label."""
        item = self.seqs[idx]
        if isinstance(item, dict):
            input_ids = np.asarray(item["input_ids"], dtype=np.int64)[: self.max_len]
            length = len(input_ids)
            age_ids = np.asarray(
                item.get("age_ids", np.full(length, 50, dtype=np.int64)),
                dtype=np.int64,
            )[: self.max_len]
            seg_ids = np.asarray(
                item.get("seg_ids", np.zeros(length, dtype=np.int64)),
                dtype=np.int64,
            )[: self.max_len]
            pos_ids = np.asarray(
                item.get("pos_ids", np.arange(length, dtype=np.int64)),
                dtype=np.int64,
            )[: self.max_len]
        else:
            raw_ids = item[0] if isinstance(item, (tuple, list)) else item
            input_ids = np.asarray(raw_ids, dtype=np.int64)[: self.max_len]
            length = len(input_ids)
            age_ids = (
                np.asarray(item[1], dtype=np.int64)[: self.max_len]
                if isinstance(item, (tuple, list)) and len(item) > 1
                else np.full(length, 50, dtype=np.int64)
            )
            seg_ids = (
                np.asarray(item[2], dtype=np.int64)[: self.max_len]
                if isinstance(item, (tuple, list)) and len(item) > 2
                else np.zeros(length, dtype=np.int64)
            )
            pos_ids = (
                np.asarray(item[3], dtype=np.int64)[: self.max_len]
                if isinstance(item, (tuple, list)) and len(item) > 3
                else np.arange(length, dtype=np.int64)
            )

        return {
            "input_ids": torch.tensor(input_ids, dtype=torch.long),
            "age_ids": torch.tensor(age_ids, dtype=torch.long),
            "seg_ids": torch.tensor(seg_ids, dtype=torch.long),
            "pos_ids": torch.tensor(pos_ids, dtype=torch.long),
            "label": torch.tensor(self.labels[idx], dtype=torch.float32),
        }


def collate_downstream(batch: List[Dict[str, torch.Tensor]]) -> Dict[str, torch.Tensor]:
    """Pad variable-length patient sequences dynamically within each batch."""
    max_len = max(len(x["input_ids"]) for x in batch)
    bsz = len(batch)

    input_ids = torch.zeros((bsz, max_len), dtype=torch.long)
    age_ids = torch.zeros((bsz, max_len), dtype=torch.long)
    seg_ids = torch.zeros((bsz, max_len), dtype=torch.long)
    pos_ids = torch.zeros((bsz, max_len), dtype=torch.long)
    attention_mask = torch.zeros((bsz, max_len), dtype=torch.bool)
    labels = torch.stack([x["label"] for x in batch])

    for i, x in enumerate(batch):
        seq_len = len(x["input_ids"])
        input_ids[i, :seq_len] = x["input_ids"]
        age_ids[i, :seq_len] = x["age_ids"]
        seg_ids[i, :seq_len] = x["seg_ids"]
        pos_ids[i, :seq_len] = x["pos_ids"]
        attention_mask[i, :seq_len] = True

    return {
        "input_ids": input_ids,
        "age_ids": age_ids,
        "seg_ids": seg_ids,
        "pos_ids": pos_ids,
        "attention_mask": attention_mask,
        "labels": labels,
    }


def instantiate_pretrained_backbone(
    vocab_size: int,
    checkpoint_path: str,
    device: torch.device,
    hidden_size: int = 240,
    num_layers: int = 4,
    num_heads: int = 4,
    max_len: int = 512,
) -> Tuple[nn.Module, int]:
    """Instantiate the pre-trained BEHRT backbone and load MLM checkpoint weights."""
    model_cls = getattr(tp, "BEHRTModel", None)
    if model_cls is None:
        for _, obj in inspect.getmembers(tp, inspect.isclass):
            if issubclass(obj, nn.Module) and obj is not nn.Module and obj.__module__ == tp.__name__:
                model_cls = obj
                break

    if model_cls is None:
        raise RuntimeError("Could not locate BEHRT nn.Module class inside src/train_pipeline.py")

    ckpt_obj = safe_torch_load(checkpoint_path, map_location="cpu")
    if isinstance(ckpt_obj, dict) and "model_state_dict" in ckpt_obj:
        state_dict = ckpt_obj["model_state_dict"]
        ckpt_vocab_size = int(ckpt_obj.get("vocab_size", vocab_size))
        ckpt_hidden = int(ckpt_obj.get("hidden_size", hidden_size))
        ckpt_layers = int(ckpt_obj.get("num_layers", num_layers))
        ckpt_heads = int(ckpt_obj.get("num_heads", num_heads))
        ckpt_max_len = int(ckpt_obj.get("max_len", max_len))
    else:
        state_dict = ckpt_obj
        ckpt_vocab_size = vocab_size
        ckpt_hidden = hidden_size
        ckpt_layers = num_layers
        ckpt_heads = num_heads
        ckpt_max_len = max_len

    sig = inspect.signature(model_cls.__init__)
    kwargs = {}
    for pname in sig.parameters:
        if pname == "self":
            continue
        if pname in ("vocab_size", "num_tokens", "n_tokens"):
            kwargs[pname] = ckpt_vocab_size
        elif pname in ("hidden_size", "d_model", "embed_dim"):
            kwargs[pname] = ckpt_hidden
        elif pname in ("num_layers", "n_layers", "num_hidden_layers"):
            kwargs[pname] = ckpt_layers
        elif pname in ("num_heads", "n_heads", "nhead"):
            kwargs[pname] = ckpt_heads
        elif pname in ("max_len", "max_position_embeddings", "max_seq_len"):
            kwargs[pname] = ckpt_max_len

    backbone = model_cls(**kwargs)
    model_keys = set(backbone.state_dict().keys())
    missing, unexpected = backbone.load_state_dict(state_dict, strict=False)
    matched = len(model_keys) - len(missing)

    logger.info(
        "Loaded MLM checkpoint '%s' into %s | Matched: %d/%d tensors | vocab=%d | missing=%d, unexpected=%d",
        checkpoint_path,
        model_cls.__name__,
        matched,
        len(model_keys),
        ckpt_vocab_size,
        len(missing),
        len(unexpected),
    )
    return backbone.to(device), ckpt_hidden


class BEHRTForClinicalPrediction(nn.Module):
    """End-to-end clinical prediction wrapper over a BEHRT backbone and [CLS] token."""

    def __init__(
        self,
        backbone: nn.Module,
        hidden_size: int = 240,
        num_labels: int = 1,
        dropout: float = 0.2,
    ):
        """Initialize classification head over the sequence representation."""
        super().__init__()
        self.backbone = backbone
        self.classifier = nn.Sequential(
            nn.LayerNorm(hidden_size),
            nn.Dropout(dropout),
            nn.Linear(hidden_size, hidden_size),
            nn.GELU(),
            nn.Dropout(dropout),
            nn.Linear(hidden_size, num_labels),
        )
        self._forward_sig = inspect.signature(self.backbone.forward)

    def extract_cls(self, batch: Dict[str, torch.Tensor]) -> torch.Tensor:
        """Extract the [CLS] / pooled representation from the BEHRT backbone output."""
        params = self._forward_sig.parameters
        call_kwargs = {}
        if "input_ids" in params:
            call_kwargs["input_ids"] = batch["input_ids"]
        if "age_ids" in params:
            call_kwargs["age_ids"] = batch["age_ids"]
        if "seg_ids" in params:
            call_kwargs["seg_ids"] = batch["seg_ids"]
        if "pos_ids" in params:
            call_kwargs["pos_ids"] = batch["pos_ids"]
        if "attention_mask" in params:
            call_kwargs["attention_mask"] = batch["attention_mask"]
        elif "padding_mask" in params:
            call_kwargs["padding_mask"] = ~batch["attention_mask"]

        out = self.backbone(**call_kwargs) if call_kwargs else self.backbone(batch["input_ids"])

        if isinstance(out, tuple):
            first = out[0]
            if first.dim() == 3:
                return first[:, 0, :]
            if len(out) > 1 and out[1].dim() == 2:
                return out[1]
            return first
        if isinstance(out, dict):
            if "cls_embedding" in out:
                return out["cls_embedding"]
            if "hidden_states" in out:
                return out["hidden_states"][:, 0, :]
        return out[:, 0, :] if out.dim() == 3 else out

    def forward(self, batch: Dict[str, torch.Tensor]) -> torch.Tensor:
        """Compute task logits from extracted [CLS] representations."""
        cls_rep = self.extract_cls(batch)
        logits = self.classifier(cls_rep)
        return logits.squeeze(-1) if logits.shape[-1] == 1 else logits


def compute_metrics(
    y_true: np.ndarray,
    y_probs: np.ndarray,
    is_multilabel: bool = False,
) -> Tuple[float, float, float]:
    """Compute AUROC, AUPRC, and Brier score for binary or macro multi-label targets."""
    if not is_multilabel:
        auroc = float(roc_auc_score(y_true, y_probs))
        auprc = float(average_precision_score(y_true, y_probs))
        brier = float(brier_score_loss(y_true, y_probs))
        return auroc, auprc, brier

    valid_aurocs, valid_auprcs, valid_briers = [], [], []
    for i in range(y_true.shape[1]):
        if len(np.unique(y_true[:, i])) > 1:
            valid_aurocs.append(roc_auc_score(y_true[:, i], y_probs[:, i]))
            valid_auprcs.append(average_precision_score(y_true[:, i], y_probs[:, i]))
            valid_briers.append(brier_score_loss(y_true[:, i], y_probs[:, i]))
    return (
        float(np.mean(valid_aurocs)),
        float(np.mean(valid_auprcs)),
        float(np.mean(valid_briers)),
    )


def bootstrap_test_auroc(
    y_true: np.ndarray,
    y_probs: np.ndarray,
    is_multilabel: bool = False,
    n_bootstraps: int = 10,
    seed: int = 42,
) -> Tuple[float, float, float, float]:
    """Compute bootstrap mean, standard deviation, and 95% confidence interval."""
    rng = np.random.RandomState(seed)
    n = len(y_true)
    scores: List[float] = []
    for _ in range(n_bootstraps):
        idx = rng.choice(n, size=n, replace=True)
        try:
            auroc, _, _ = compute_metrics(y_true[idx], y_probs[idx], is_multilabel)
            scores.append(auroc)
        except ValueError:
            continue
    return (
        float(np.mean(scores)),
        float(np.std(scores)),
        float(np.percentile(scores, 2.5)),
        float(np.percentile(scores, 97.5)),
    )


@torch.no_grad()
def evaluate_loader(
    model: nn.Module,
    loader: DataLoader,
    device: torch.device,
    is_multilabel: bool = False,
) -> Tuple[float, float, float, np.ndarray, np.ndarray]:
    """Evaluate a fine-tuned model over a DataLoader and return metrics and predictions."""
    model.eval()
    all_probs, all_labels = [], []
    for batch in loader:
        batch_dev = {k: v.to(device, non_blocking=True) for k, v in batch.items()}
        logits = model(batch_dev)
        probs = torch.sigmoid(logits).cpu().numpy()
        all_probs.append(probs)
        all_labels.append(batch["labels"].numpy())

    y_probs = np.concatenate(all_probs, axis=0)
    y_true = np.concatenate(all_labels, axis=0)
    auroc, auprc, brier = compute_metrics(y_true, y_probs, is_multilabel)
    return auroc, auprc, brier, y_true, y_probs


def train_single_task(
    mode: str,
    task_name: str,
    task_slug: str,
    seqs_train,
    y_train: np.ndarray,
    seqs_val,
    y_val: np.ndarray,
    seqs_test,
    y_test: np.ndarray,
    vocab_size: int,
    checkpoint_path: str,
    output_dir: str,
    device: torch.device,
    epochs: int = 20,
    batch_size: int = 64,
    lr: float = 3e-5,
    patience: int = 5,
    max_len: int = 512,
    dropout: float = 0.2,
    n_bootstraps: int = 10,
) -> Dict:
    """Fine-tune pre-trained BEHRT end-to-end on one downstream clinical task."""
    is_multilabel = y_train.ndim > 1 and y_train.shape[1] > 1
    num_labels = y_train.shape[1] if is_multilabel else 1
    use_cuda = device.type == "cuda"

    train_loader = DataLoader(
        BEHRTDownstreamDataset(seqs_train, y_train, max_len=max_len),
        batch_size=batch_size,
        shuffle=True,
        collate_fn=collate_downstream,
        num_workers=2,
        pin_memory=use_cuda,
    )
    val_loader = DataLoader(
        BEHRTDownstreamDataset(seqs_val, y_val, max_len=max_len),
        batch_size=batch_size * 2,
        shuffle=False,
        collate_fn=collate_downstream,
        num_workers=2,
        pin_memory=use_cuda,
    )
    test_loader = DataLoader(
        BEHRTDownstreamDataset(seqs_test, y_test, max_len=max_len),
        batch_size=batch_size * 2,
        shuffle=False,
        collate_fn=collate_downstream,
        num_workers=2,
        pin_memory=use_cuda,
    )

    backbone, hidden_size = instantiate_pretrained_backbone(
        vocab_size=vocab_size,
        checkpoint_path=checkpoint_path,
        device=device,
        max_len=max_len,
    )
    model = BEHRTForClinicalPrediction(
        backbone=backbone,
        hidden_size=hidden_size,
        num_labels=num_labels,
        dropout=dropout,
    ).to(device)

    if not is_multilabel:
        pos_count = float(np.sum(y_train == 1))
        neg_count = float(np.sum(y_train == 0))
        pos_weight = torch.tensor(
            [neg_count / max(pos_count, 1.0)],
            dtype=torch.float32,
            device=device,
        )
    else:
        pos_counts = np.sum(y_train == 1, axis=0)
        neg_counts = np.sum(y_train == 0, axis=0)
        pos_weight = torch.tensor(
            np.clip(neg_counts / np.maximum(pos_counts, 1.0), 1.0, 15.0),
            dtype=torch.float32,
            device=device,
        )

    criterion = nn.BCEWithLogitsLoss(pos_weight=pos_weight)

    optimizer = torch.optim.AdamW(
        [
            {"params": model.backbone.parameters(), "lr": lr, "weight_decay": 0.01},
            {"params": model.classifier.parameters(), "lr": lr * 10.0, "weight_decay": 0.01},
        ]
    )

    total_steps = max(len(train_loader) * epochs, 1)
    warmup_steps = int(0.1 * total_steps)

    def cosine_warmup_lambda(current_step: int) -> float:
        """Compute linear warmup followed by cosine decay learning rate factor."""
        if current_step < warmup_steps:
            return float(current_step + 1) / float(max(1, warmup_steps))
        progress = float(current_step - warmup_steps) / float(max(1, total_steps - warmup_steps))
        return max(0.05, 0.5 * (1.0 + math.cos(math.pi * progress)))

    scheduler = torch.optim.lr_scheduler.LambdaLR(optimizer, cosine_warmup_lambda)
    scaler = get_grad_scaler(enabled=use_cuda)

    best_val_auroc = -1.0
    best_val_auprc = -1.0
    best_val_brier = -1.0
    best_epoch = 0
    best_model_path = os.path.join(output_dir, f"best_finetuned_{mode}_{task_slug}.pt")
    no_improve_epochs = 0
    epoch_history = []

    logger.info("==================== Fine-Tuning [%s] | Task: %s ====================", mode, task_name)
    for epoch in range(1, epochs + 1):
        model.train()
        total_loss = 0.0
        for batch in train_loader:
            batch_dev = {k: v.to(device, non_blocking=True) for k, v in batch.items()}
            optimizer.zero_grad(set_to_none=True)

            with get_amp_autocast(enabled=use_cuda):
                logits = model(batch_dev)
                loss = criterion(logits, batch_dev["labels"])

            scaler.scale(loss).backward()
            scaler.unscale_(optimizer)
            torch.nn.utils.clip_grad_norm_(model.parameters(), max_norm=1.0)
            scaler.step(optimizer)
            scaler.update()
            scheduler.step()
            total_loss += loss.item()

        avg_loss = total_loss / max(len(train_loader), 1)
        current_lr = optimizer.param_groups[0]["lr"]
        val_auroc, val_auprc, val_brier, _, _ = evaluate_loader(model, val_loader, device, is_multilabel)

        is_best = False
        status = ""
        if val_auroc > best_val_auroc:
            best_val_auroc = val_auroc
            best_val_auprc = val_auprc
            best_val_brier = val_brier
            best_epoch = epoch
            no_improve_epochs = 0
            is_best = True
            status = " [NEW BEST -> SAVED]"
            torch.save(
                {
                    "mode": mode,
                    "task": task_name,
                    "epoch": epoch,
                    "val_auroc": best_val_auroc,
                    "val_auprc": best_val_auprc,
                    "val_brier": best_val_brier,
                    "vocab_size": vocab_size,
                    "hidden_size": hidden_size,
                    "model_state_dict": model.state_dict(),
                },
                best_model_path,
            )
        else:
            no_improve_epochs += 1

        epoch_history.append(
            {
                "Mode": mode,
                "Task": task_name,
                "Task_Slug": task_slug,
                "Epoch": epoch,
                "Train_Loss": round(avg_loss, 6),
                "Val_AUROC": round(val_auroc, 6),
                "Val_AUPRC": round(val_auprc, 6),
                "Val_Brier": round(val_brier, 6),
                "Backbone_LR": round(current_lr, 8),
                "Is_Best": int(is_best),
            }
        )

        logger.info(
            "[%s] Epoch %02d/%02d | Train Loss: %.4f | Val AUROC: %.4f | Val AUPRC: %.4f | Val Brier: %.4f%s",
            task_name,
            epoch,
            epochs,
            avg_loss,
            val_auroc,
            val_auprc,
            val_brier,
            status,
        )

        if no_improve_epochs >= patience:
            logger.info(
                "[%s] Early stopping at epoch %d (Best Epoch: %d, Best Val AUROC: %.4f)",
                task_name,
                epoch,
                best_epoch,
                best_val_auroc,
            )
            break

    best_ckpt = safe_torch_load(best_model_path, map_location=device)
    model.load_state_dict(best_ckpt["model_state_dict"])
    _, _, _, y_true_val, y_probs_val = evaluate_loader(model, val_loader, device, is_multilabel)
    test_auroc, test_auprc, test_brier, y_true_test, y_probs_test = evaluate_loader(
        model, test_loader, device, is_multilabel
    )
    boot_mean, boot_std, ci_low, ci_high = bootstrap_test_auroc(
        y_true_test,
        y_probs_test,
        is_multilabel=is_multilabel,
        n_bootstraps=n_bootstraps,
    )

    logger.info(
        "=== [Fine-Tuned | %s | %s] Best Ep: %d | Test AUROC: %.4f (AUPRC: %.4f, Brier: %.4f) | "
        "Bootstrap: %.4f +/- %.4f | 95%% CI: [%.4f, %.4f] ===",
        mode,
        task_name,
        best_epoch,
        test_auroc,
        test_auprc,
        test_brier,
        boot_mean,
        boot_std,
        ci_low,
        ci_high,
    )

    return {
        "task": task_name,
        "best_epoch": best_epoch,
        "val_auroc": round(best_val_auroc, 4),
        "val_auprc": round(best_val_auprc, 4),
        "val_brier": round(best_val_brier, 4),
        "test_auroc": round(test_auroc, 4),
        "test_auprc": round(test_auprc, 4),
        "test_brier": round(test_brier, 4),
        "boot_mean": round(boot_mean, 4),
        "boot_std": round(boot_std, 4),
        "ci_low": round(ci_low, 4),
        "ci_high": round(ci_high, 4),
        "checkpoint_path": best_model_path,
        "y_val_true": y_true_val,
        "y_val_probs": y_probs_val,
        "y_true": y_true_test,
        "y_probs": y_probs_test,
        "epoch_history": epoch_history,
    }


def main():
    """Parse CLI arguments, load data and MLM checkpoint, fine-tune tasks, and save outputs."""
    parser = argparse.ArgumentParser(description="End-to-End Fine-Tuning of Pre-trained BEHRT")
    parser.add_argument("--mode", type=str, required=True, choices=["mimic", "omop_raw", "omop_aggregated"])
    parser.add_argument("--data_dir", type=str, default="data")
    parser.add_argument("--mapping_csv", type=str, default=None)
    parser.add_argument("--output_dir", type=str, default="results")
    parser.add_argument("--results_dir", type=str, default=None, help="Optional override for output directory")
    parser.add_argument("--epochs", type=int, default=20)
    parser.add_argument("--batch_size", type=int, default=64)
    parser.add_argument("--lr", type=float, default=3e-5)
    parser.add_argument("--patience", type=int, default=5)
    parser.add_argument("--max_len", type=int, default=512)
    parser.add_argument("--dropout", type=float, default=0.2)
    parser.add_argument("--n_bootstraps", type=int, default=10)
    parser.add_argument("--seed", type=int, default=42)
    args = parser.parse_args()

    out_dir = args.results_dir if args.results_dir else args.output_dir
    effective_mapping_csv = args.mapping_csv if args.mode == "omop_aggregated" else None

    torch.manual_seed(args.seed)
    np.random.seed(args.seed)
    if torch.cuda.is_available():
        torch.cuda.manual_seed_all(args.seed)

    device = torch.device("cuda" if torch.cuda.is_available() else "cpu")
    os.makedirs(out_dir, exist_ok=True)
    logger.info(
        "Running End-to-End Fine-Tuning on device: %s | Mode: %s | Output: %s",
        device,
        args.mode,
        out_dir,
    )

    checkpoint_path = os.path.join(out_dir, f"best_behrt_model_{args.mode}.pt")
    if not os.path.exists(checkpoint_path):
        raise FileNotFoundError(f"Pre-trained MLM checkpoint not found: {checkpoint_path}")

    records, vocab_to_id = extract_patient_records(
        data_dir=args.data_dir,
        mapping_csv_path=effective_mapping_csv,
        mode=args.mode,
    )
    seqs, y_mort, y_rehosp, y_fut = build_token_sequences(records, vocab_to_id)

    y_mort_arr = np.array(y_mort)
    y_rehosp_arr = np.array(y_rehosp)
    y_fut_arr = np.array(y_fut)

    num_samples = len(seqs)
    rng = np.random.RandomState(42)
    indices = rng.permutation(num_samples)
    train_end = int(0.70 * num_samples)
    val_end = int(0.85 * num_samples)

    train_idx = indices[:train_end]
    val_idx = indices[train_end:val_end]
    test_idx = indices[val_end:]

    seqs_train = [seqs[i] for i in train_idx]
    seqs_val = [seqs[i] for i in val_idx]
    seqs_test = [seqs[i] for i in test_idx]

    logger.info(
        "Split sizes -> Train: %d, Val: %d, Test: %d | Vocab: %d",
        len(train_idx),
        len(val_idx),
        len(test_idx),
        len(vocab_to_id),
    )

    tasks = [
        ("Mortality", "mortality", y_mort_arr[train_idx], y_mort_arr[val_idx], y_mort_arr[test_idx]),
        (
            "Rehospitalization (30d)",
            "rehospitalization",
            y_rehosp_arr[train_idx],
            y_rehosp_arr[val_idx],
            y_rehosp_arr[test_idx],
        ),
        (
            "Future Disease (Macro)",
            "future_disease",
            y_fut_arr[train_idx],
            y_fut_arr[val_idx],
            y_fut_arr[test_idx],
        ),
    ]

    results = []
    all_epoch_histories = []
    pred_bundle = {}

    for task_name, task_slug, y_tr, y_va, y_te in tasks:
        res = train_single_task(
            mode=args.mode,
            task_name=task_name,
            task_slug=task_slug,
            seqs_train=seqs_train,
            y_train=y_tr,
            seqs_val=seqs_val,
            y_val=y_va,
            seqs_test=seqs_test,
            y_test=y_te,
            vocab_size=len(vocab_to_id),
            checkpoint_path=checkpoint_path,
            output_dir=out_dir,
            device=device,
            epochs=args.epochs,
            batch_size=args.batch_size,
            lr=args.lr,
            patience=args.patience,
            max_len=args.max_len,
            dropout=args.dropout,
            n_bootstraps=args.n_bootstraps,
        )
        results.append(res)
        all_epoch_histories.extend(res["epoch_history"])
        pred_bundle[f"{task_slug}_val_true"] = res["y_val_true"]
        pred_bundle[f"{task_slug}_val_probs"] = res["y_val_probs"]
        pred_bundle[f"{task_slug}_true"] = res["y_true"]
        pred_bundle[f"{task_slug}_probs"] = res["y_probs"]

    history_csv_path = os.path.join(out_dir, f"finetune_history_{args.mode}.csv")
    pd.DataFrame(all_epoch_histories).to_csv(history_csv_path, index=False)
    logger.info("Saved per-epoch Fine-Tuning history to '%s'", history_csv_path)

    preds_npz_path = os.path.join(out_dir, f"finetuned_preds_{args.mode}.npz")
    np.savez_compressed(preds_npz_path, **pred_bundle)
    logger.info("Saved validation/test predictions bundle to '%s'", preds_npz_path)

    csv_path = os.path.join(out_dir, "finetuned_benchmark.csv")
    new_rows = pd.DataFrame(
        [
            {
                "Mode": args.mode,
                "Task": r["task"],
                "Best_Epoch": r["best_epoch"],
                "Val_AUROC": r["val_auroc"],
                "Val_AUPRC": r["val_auprc"],
                "Val_Brier": r["val_brier"],
                "Test_AUROC": r["test_auroc"],
                "Test_AUPRC": r["test_auprc"],
                "Test_Brier": r["test_brier"],
                "Boot_Mean": r["boot_mean"],
                "Boot_Std": r["boot_std"],
                "CI_95": f"[{r['ci_low']:.4f}, {r['ci_high']:.4f}]",
                "Saved_Model": r["checkpoint_path"],
            }
            for r in results
        ]
    )

    if os.path.exists(csv_path):
        old_df = pd.read_csv(csv_path)
        old_df = old_df[old_df["Mode"] != args.mode]
        final_df = pd.concat([old_df, new_rows], ignore_index=True)
    else:
        final_df = new_rows

    final_df.to_csv(csv_path, index=False)
    logger.info("Saved Fine-Tuning summary to '%s'", csv_path)
    print("\n" + final_df.to_string(index=False))


if __name__ == "__main__":
    main()