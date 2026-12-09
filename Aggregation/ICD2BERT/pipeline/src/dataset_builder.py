#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
dataset_builder.py

Dynamic cohort extraction, clinical label construction, and on-the-fly
SNOMED CT aggregation mapping for MIMIC-IV and OMOP CDM longitudinal EHRs.

Downstream prediction tasks follow the leave-the-last-visit-out protocol:
1. mortality: Binary indicator of mortality on the final visit.
2. rehospitalization: Binary indicator of 30-day readmission from the penultimate
   visit to the final visit.
3. future_disease: Multi-label indicator across 25 ICD chapter buckets (A-Z
   excluding U) derived from the final visit.
"""

import os
import hashlib
import logging
from typing import Dict, List, Optional, Tuple

import numpy as np
import pandas as pd
import torch
from torch.utils.data import Dataset

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
logger = logging.getLogger(__name__)

DISEASE_CHAPTERS: List[str] = [c for c in "ABCDEFGHIJKLMNOPQRSTUVWXYZ" if c != "U"]


class ClinicalEHRDataset(Dataset):
    """PyTorch Dataset storing tokenized diagnosis sequences and multi-task labels."""

    def __init__(
        self,
        tokenized_sequences: List[List[int]],
        mortality_labels: List[int],
        rehosp_labels: List[int],
        future_disease_labels: List[List[int]],
        max_len: int = 512,
    ):
        """Initialize dataset containers and sequence truncation limit."""
        self.tokenized_sequences = tokenized_sequences
        self.mortality_labels = mortality_labels
        self.rehosp_labels = rehosp_labels
        self.future_disease_labels = future_disease_labels
        self.max_len = max_len

    def __len__(self) -> int:
        """Return total number of patient records."""
        return len(self.tokenized_sequences)

    def __getitem__(self, idx: int) -> Dict[str, torch.Tensor]:
        """Return truncated input token IDs and target tensors for one patient."""
        seq = self.tokenized_sequences[idx][: self.max_len]
        return {
            "input_ids": torch.tensor(seq, dtype=torch.long),
            "mortality": torch.tensor(self.mortality_labels[idx], dtype=torch.long),
            "rehospitalization": torch.tensor(self.rehosp_labels[idx], dtype=torch.long),
            "future_disease": torch.tensor(self.future_disease_labels[idx], dtype=torch.float),
        }


def _clean_code_str(val) -> str:
    """Normalize numeric concept IDs loaded as floats (e.g., '40481087.0' -> '40481087')."""
    s = str(val).strip()
    if s.endswith(".0"):
        return s[:-2]
    return s


def _resolve_mapping_file(mapping_csv_path: Optional[str], data_dir: str) -> str:
    """Resolve an aggregation mapping CSV path across current working dir and data_dir."""
    if mapping_csv_path and os.path.exists(mapping_csv_path):
        return mapping_csv_path
    if mapping_csv_path:
        alt_path = os.path.join(data_dir, os.path.basename(mapping_csv_path))
        if os.path.exists(alt_path):
            return alt_path
    raise FileNotFoundError(f"Mapping CSV file not found: {mapping_csv_path}")


def _map_code_to_chapter_index(code_str: str) -> int:
    """
    Map a diagnosis code string to one of the 25 ICD chapter indices.

    For ICD-10 / ICD-9 formatted tokens, uses the leading chapter character.
    For non-ICD codes (such as OMOP condition_concept_id / SNOMED groups), uses a
    deterministic MD5 bucket assignment as a lightweight fallback when no direct
    SNOMED-to-ICD-chapter lookup table is provided.
    """
    if code_str.startswith("d_10_") and len(code_str) > 5 and code_str[5].isalpha():
        ch = code_str[5].upper()
        if ch in DISEASE_CHAPTERS:
            return DISEASE_CHAPTERS.index(ch)

    if code_str.startswith("d_9_") and len(code_str) > 4:
        lead = code_str[4].upper()
        mapped_ch = "E" if lead == "E" else ("V" if lead == "V" else "A")
        return DISEASE_CHAPTERS.index(mapped_ch)

    digest = hashlib.md5(code_str.encode("utf-8")).hexdigest()
    return int(digest, 16) % len(DISEASE_CHAPTERS)


def extract_patient_records(
    data_dir: str = "data",
    mapping_csv_path: Optional[str] = None,
    mode: str = "mimic",
) -> Tuple[List[Dict], Dict[str, int]]:
    """
    Extract chronological patient visit histories, downstream labels, and vocabulary.

    Supported modes:
    - 'mimic': Reads MIMIC-style stay and diagnosis tables.
    - 'omop_raw': Reads OMOP condition_occurrence, visit_occurrence, and death tables.
    - 'omop_aggregated': Reads OMOP tables and maps condition_concept_id on the fly
      using `mapping_csv_path` (supporting Depth 3, Depth 4, or custom mappings).
    """
    logger.info("Loading cohort data in mode [%s] from '%s'", mode, data_dir)

    mapping_dict: Dict[str, str] = {}
    if mode == "omop_aggregated":
        resolved_map_path = _resolve_mapping_file(mapping_csv_path, data_dir)
        logger.info("Loading aggregation mapping from '%s'", resolved_map_path)
        map_df = pd.read_csv(resolved_map_path, low_memory=False)
        src_col = "source_code" if "source_code" in map_df.columns else map_df.columns[0]
        tgt_col = "target_group_code" if "target_group_code" in map_df.columns else map_df.columns[1]
        clean_src = map_df[src_col].dropna().apply(_clean_code_str)
        clean_tgt = map_df[tgt_col].dropna().apply(_clean_code_str)
        mapping_dict = dict(zip(clean_src, clean_tgt))
        logger.info("Loaded %s aggregation rules into memory", f"{len(mapping_dict):,}")
    elif mapping_csv_path:
        logger.info("Ignoring mapping_csv_path='%s' because mode is '%s'", mapping_csv_path, mode)

    if mode == "mimic":
        stays_path = os.path.join(data_dir, "admissions.csv")
        if not os.path.exists(stays_path) or os.path.getsize(stays_path) == 0:
            stays_path = os.path.join(data_dir, "edstays.csv")

        diag_path = os.path.join(data_dir, "diagnosis.csv")
        if not os.path.exists(diag_path) or os.path.getsize(diag_path) == 0:
            diag_path = os.path.join(data_dir, "diagnoses_icd.csv")

        if not os.path.exists(stays_path) or not os.path.exists(diag_path):
            raise FileNotFoundError(f"Missing required MIMIC files in '{data_dir}'")

        logger.info("Using MIMIC stays file '%s' and diagnoses file '%s'", stays_path, diag_path)
        stays_df = pd.read_csv(stays_path, low_memory=False)
        diag_df = pd.read_csv(diag_path, low_memory=False)

        in_col = "admittime" if "admittime" in stays_df.columns else "intime"
        out_col = "dischtime" if "dischtime" in stays_df.columns else "outtime"
        stay_id_col = "hadm_id" if "hadm_id" in stays_df.columns else "stay_id"

        stays_df[in_col] = pd.to_datetime(stays_df[in_col])
        stays_df[out_col] = pd.to_datetime(stays_df[out_col])
        stays_df = stays_df.sort_values(by=["subject_id", in_col])

        # Compute 30-day readmission from current discharge to next admission
        stays_df["next_intime"] = stays_df.groupby("subject_id")[in_col].shift(-1)
        stays_df["days_to_next"] = (
            stays_df["next_intime"] - stays_df[out_col]
        ).dt.total_seconds() / (24.0 * 3600.0)
        stays_df["rehospitalized_30d"] = (
            (stays_df["days_to_next"] >= 0) & (stays_df["days_to_next"] <= 30)
        ).astype(int)

        if "hospital_expire_flag" in stays_df.columns:
            stays_df["mortality"] = stays_df["hospital_expire_flag"].fillna(0).astype(int)
        elif "deathtime" in stays_df.columns:
            stays_df["mortality"] = stays_df["deathtime"].notnull().astype(int)
        elif "dod" in stays_df.columns:
            stays_df["mortality"] = stays_df["dod"].notnull().astype(int)
        else:
            stays_df["mortality"] = 0

        diag_df["icd_version"] = diag_df["icd_version"].astype(str)
        diag_df["formatted_code"] = (
            "d_"
            + diag_df["icd_version"]
            + "_"
            + diag_df["icd_code"].astype(str).str.replace(".", "", regex=False).str.strip()
        )

        diag_join_col = "hadm_id" if "hadm_id" in diag_df.columns else stay_id_col
        stays_cols_to_merge = [stay_id_col, in_col, "rehospitalized_30d", "mortality"]
        if "subject_id" not in diag_df.columns:
            stays_cols_to_merge.append("subject_id")

        merged = diag_df.merge(
            stays_df[stays_cols_to_merge],
            left_on=diag_join_col,
            right_on=stay_id_col,
            how="inner",
        )
        merged = merged.sort_values(by=["subject_id", in_col])

        patient_group_col = "subject_id"
        visit_group_col = stay_id_col
        code_col = "formatted_code"

    else:
        cond_path = os.path.join(data_dir, "condition_occurrence.csv")
        visit_path = os.path.join(data_dir, "visit_occurrence.csv")
        death_path = os.path.join(data_dir, "death.csv")

        if not os.path.exists(cond_path) or not os.path.exists(visit_path):
            raise FileNotFoundError(f"Missing required OMOP files in '{data_dir}'")

        cond_df = pd.read_csv(cond_path, low_memory=False)
        visit_df = pd.read_csv(visit_path, low_memory=False)

        start_col = "visit_start_date" if "visit_start_date" in visit_df.columns else "visit_start_datetime"
        end_col = "visit_end_date" if "visit_end_date" in visit_df.columns else "visit_end_datetime"

        visit_df[start_col] = pd.to_datetime(visit_df[start_col])
        visit_df[end_col] = pd.to_datetime(visit_df[end_col]).fillna(visit_df[start_col])
        visit_df = visit_df.sort_values(by=["person_id", start_col])

        # Compute 30-day readmission from current visit end to next visit start
        visit_df["next_visit_date"] = visit_df.groupby("person_id")[start_col].shift(-1)
        visit_df["days_to_next"] = (
            visit_df["next_visit_date"] - visit_df[end_col]
        ).dt.total_seconds() / (24.0 * 3600.0)
        visit_df["rehospitalized_30d"] = (
            (visit_df["days_to_next"] >= 0) & (visit_df["days_to_next"] <= 30)
        ).astype(int)

        if os.path.exists(death_path) and os.path.getsize(death_path) > 0:
            death_df = pd.read_csv(death_path, low_memory=False)
            dead_persons = set(death_df["person_id"].dropna().unique())
            visit_df["mortality"] = visit_df["person_id"].isin(dead_persons).astype(int)
            logger.info("Loaded %s mortality person_ids from '%s'", f"{len(dead_persons):,}", death_path)
        elif "discharge_to_concept_id" in visit_df.columns:
            visit_df["mortality"] = (visit_df["discharge_to_concept_id"] == 4216643).astype(int)
        else:
            visit_df["mortality"] = 0

        visit_cols = ["visit_occurrence_id", start_col, "rehospitalized_30d", "mortality"]
        if "person_id" not in cond_df.columns:
            visit_cols.append("person_id")

        merged = cond_df.merge(visit_df[visit_cols], on="visit_occurrence_id", how="inner")
        merged = merged.sort_values(by=["person_id", start_col])

        patient_group_col = "person_id"
        visit_group_col = "visit_occurrence_id"
        code_col = "condition_concept_id"

    records: List[Dict] = []
    vocab_set = set()
    mapped_hits = 0
    total_tokens = 0

    for pid, pdata in merged.groupby(patient_group_col):
        visits_list: List[List[str]] = []
        visits_codes_raw: List[List[str]] = []
        visits_rehosp: List[int] = []
        visits_mort: List[int] = []

        for _, vdata in pdata.groupby(visit_group_col, sort=False):
            raw_codes = [_clean_code_str(c) for c in vdata[code_col].dropna().tolist()]
            if not raw_codes:
                continue

            if mode == "omop_aggregated":
                processed_codes = []
                for c in raw_codes:
                    total_tokens += 1
                    if c in mapping_dict:
                        processed_codes.append(mapping_dict[c])
                        mapped_hits += 1
                    else:
                        processed_codes.append(c)
            else:
                processed_codes = raw_codes

            visits_list.append(processed_codes)
            visits_codes_raw.append(raw_codes)
            visits_rehosp.append(int(vdata["rehospitalized_30d"].iloc[0]))
            visits_mort.append(int(vdata["mortality"].iloc[0]))
            vocab_set.update(processed_codes)

        # Require at least 2 visits: history up to penultimate visit + target final visit
        if len(visits_list) >= 2:
            last_visit_raw = visits_codes_raw[-1]
            active_chapter_indices = {
                _map_code_to_chapter_index(str(code)) for code in last_visit_raw
            }
            future_vec = [
                1 if idx in active_chapter_indices else 0
                for idx in range(len(DISEASE_CHAPTERS))
            ]

            records.append(
                {
                    "patient_id": pid,
                    "history_visits": visits_list[:-1],
                    "mortality": visits_mort[-1],
                    "rehospitalization": visits_rehosp[-2],
                    "future_disease": future_vec,
                }
            )

    vocab_to_id: Dict[str, int] = {
        "[PAD]": 0,
        "[CLS]": 1,
        "[SEP]": 2,
        "[MASK]": 3,
        "[UNK]": 4,
    }
    for idx, token in enumerate(sorted(vocab_set), start=5):
        vocab_to_id[token] = idx

    mort_pos = sum(r["mortality"] for r in records)
    rehosp_pos = sum(r["rehospitalization"] for r in records)
    if mode == "omop_aggregated" and total_tokens > 0:
        cov_pct = (mapped_hits / total_tokens) * 100.0
        logger.info(
            "Aggregation mapping coverage: %s/%s tokens (%.2f%%)",
            f"{mapped_hits:,}",
            f"{total_tokens:,}",
            cov_pct,
        )

    n_rec = max(len(records), 1)
    logger.info(
        "Extraction complete [%s]: %s patients | Vocab: %s | Mortality+: %s (%.2f%%) | Rehosp+: %s (%.2f%%)",
        mode,
        f"{len(records):,}",
        f"{len(vocab_to_id):,}",
        f"{mort_pos:,}",
        (mort_pos / n_rec) * 100.0,
        f"{rehosp_pos:,}",
        (rehosp_pos / n_rec) * 100.0,
    )
    return records, vocab_to_id


def build_token_sequences(
    records: List[Dict],
    vocab_to_id: Dict[str, int],
) -> Tuple[List[List[int]], List[int], List[int], List[List[int]]]:
    """Convert visit histories into flat token ID sequences and label lists."""
    unk_id = vocab_to_id["[UNK]"]
    cls_id = vocab_to_id["[CLS]"]
    sep_id = vocab_to_id["[SEP]"]

    tokenized_seqs: List[List[int]] = []
    mortality_labels: List[int] = []
    rehosp_labels: List[int] = []
    future_disease_labels: List[List[int]] = []

    for item in records:
        tokens = [cls_id]
        for visit in item["history_visits"]:
            for code in visit:
                tokens.append(vocab_to_id.get(str(code), unk_id))
            tokens.append(sep_id)

        tokenized_seqs.append(tokens)
        mortality_labels.append(item["mortality"])
        rehosp_labels.append(item["rehospitalization"])
        future_disease_labels.append(item["future_disease"])

    return tokenized_seqs, mortality_labels, rehosp_labels, future_disease_labels