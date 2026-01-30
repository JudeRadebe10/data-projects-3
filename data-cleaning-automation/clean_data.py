#!/usr/bin/env python3
"""
Data Cleaning Automation (human-friendly)
-----------------------------------------
- Batch process CSV/Excel files.
- Enforce schema, rename columns, cast types.
- Trim strings, standardize casing, parse dates.
- Fill/drop nulls, deduplicate, clip outliers.
- Validate simple rules and write clean outputs.
- Optional config via YAML (or edit CLEANING_RULES below).

Usage examples:
  python clean_data.py --input ./raw --output ./clean
  python clean_data.py --input ./raw --output ./clean --config ./config/cleaning.yml
"""

from __future__ import annotations
import argparse
import logging
import sys
from dataclasses import dataclass, field
from pathlib import Path
from typing import Dict, List, Optional, Any

import pandas as pd

try:
    import yaml  # optional; only needed if you pass --config
except Exception:
    yaml = None

# ------------------- Defaults you can edit quickly -------------------
CLEANING_RULES: Dict[str, Any] = {
    "rename_map": {  # old -> new
        "CustomerID": "customer_id",
        "EmailAddress": "email",
        "SignupDate": "signup_date",
        "City": "city",
        "Age": "age",
        "Country": "country",
    },
    "dtypes": {  # target dtypes
        "customer_id": "Int64",   # nullable int
        "email": "string",
        "city": "string",
        "country": "string",
        "age": "float",
        "signup_date": "datetime",
    },
    "required_columns": ["customer_id"],
    "standardize": {
        "strip_whitespace": ["email", "city"],
        "lowercase": ["email"],
        "titlecase": ["city"],
    },
    "nulls": {
        "fillna": {
            "city": "Unknown",
            "country": "Unknown",
        },
        "drop_rows_if_null_any_of": ["customer_id"]
    },
    "dedupe": {
        "subset": ["customer_id", "email"],
        "keep": "last"
    },
    "dates": {
        "parse": {"signup_date": ["%Y-%m-%d", "%d/%m/%Y"]}  # try these formats in order
    },
    "numbers": {
        "clip": {  # keep within these bounds if column exists
            "age": {"min": 0, "max": 120}
        }
    },
    "validate": {
        "allowed_sets": {
            "country": ["ZA", "NG", "KE", "UK", "US", "Unknown"]
        }
    }
}
# ---------------------------------------------------------------------

@dataclass
class CleanerConfig:
    rename_map: Dict[str, str] = field(default_factory=dict)
    dtypes: Dict[str, str] = field(default_factory=dict)
    required_columns: List[str] = field(default_factory=list)
    standardize: Dict[str, List[str]] = field(default_factory=dict)
    nulls: Dict[str, Any] = field(default_factory=dict)
    dedupe: Dict[str, Any] = field(default_factory=dict)
    dates: Dict[str, Any] = field(default_factory=dict)
    numbers: Dict[str, Any] = field(default_factory=dict)
    validate: Dict[str, Any] = field(default_factory=dict)

def setup_logging(logs_dir: Path) -> None:
    logs_dir.mkdir(parents=True, exist_ok=True)
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(message)s",
        handlers=[logging.FileHandler(logs_dir / "clean_data.log"), logging.StreamHandler(sys.stdout)]
    )

def load_config(path: Optional[Path]) -> CleanerConfig:
    if path is None:
        return CleanerConfig(**CLEANING_RULES)
    if yaml is None:
        raise RuntimeError("PyYAML is not installed. Either install it or omit --config.")
    with open(path, "r", encoding="utf-8") as f:
        data = yaml.safe_load(f)
    # Merge with defaults so you can specify only what you need.
    merged = {**CLEANING_RULES, **(data or {})}
    return CleanerConfig(**merged)

def _rename_columns(df: pd.DataFrame, rename_map: Dict[str, str]) -> pd.DataFrame:
    if rename_map:
        missing = [col for col in rename_map.keys() if col not in df.columns]
        if missing:
            logging.info(f"Some columns to rename not found (skipping): {missing}")
        df = df.rename(columns=rename_map)
    return df

def _cast_types(df: pd.DataFrame, dtypes: Dict[str, str]) -> pd.DataFrame:
    for col, target in dtypes.items():
        if col not in df.columns:
            continue
        try:
            if str(target).lower().startswith("datetime"):
                df[col] = pd.to_datetime(df[col], errors="coerce")
            else:
                # Use pandas nullable types where possible
                if str(target).lower() in {"int64", "int"}:
                    target = "Int64"
                df[col] = df[col].astype(target)
        except Exception as e:
            logging.warning(f"Type cast failed for {col} -> {target}: {e}")
    return df

def _ensure_required(df: pd.DataFrame, required: List[str]) -> None:
    missing = [c for c in required if c not in df.columns]
    if missing:
        raise ValueError(f"Required columns missing: {missing}")

def _standardize_strings(df: pd.DataFrame, rules: Dict[str, List[str]]) -> pd.DataFrame:
    for col in rules.get("strip_whitespace", []):
        if col in df.columns:
            df[col] = df[col].astype("string").str.strip()
    for col in rules.get("lowercase", []):
        if col in df.columns:
            df[col] = df[col].astype("string").str.lower()
    for col in rules.get("titlecase", []):
        if col in df.columns:
            df[col] = df[col].astype("string").str.title()
    return df

def _null_handling(df: pd.DataFrame, cfg: Dict[str, Any]) -> pd.DataFrame:
    fillna = cfg.get("fillna", {})
    if fillna:
        df = df.fillna(fillna)
    drop_any = cfg.get("drop_rows_if_null_any_of", [])
    if drop_any:
        before = len(df)
        df = df.dropna(subset=[c for c in drop_any if c in df.columns])
        logging.info(f"Dropped {before - len(df)} row(s) due to nulls in {drop_any}")
    return df

def _dedupe(df: pd.DataFrame, cfg: Dict[str, Any]) -> pd.DataFrame:
    subset = cfg.get("subset", [])
    keep = cfg.get("keep", "last")
    if subset:
        before = len(df)
        df = df.drop_duplicates(subset=[c for c in subset if c in df.columns], keep=keep)
        logging.info(f"Removed {before - len(df)} duplicate row(s) on {subset}")
    return df

def _parse_dates(df: pd.DataFrame, cfg: Dict[str, Any]) -> pd.DataFrame:
    patterns = cfg.get("parse", {})
    for col, fmts in patterns.items():
        if col not in df.columns:
            continue
        parsed = None
        for fmt in fmts:
            try:
                parsed = pd.to_datetime(df[col], format=fmt, errors="raise")
                df[col] = parsed
                break
            except Exception:
                parsed = None
        if parsed is None:
            df[col] = pd.to_datetime(df[col], errors="coerce")
    return df

def _clip_numbers(df: pd.DataFrame, cfg: Dict[str, Any]) -> pd.DataFrame:
    to_clip = cfg.get("clip", {})
    for col, bounds in to_clip.items():
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors="coerce")
            lo = bounds.get("min", None)
            hi = bounds.get("max", None)
            df[col] = df[col].clip(lower=lo, upper=hi)
    return df

def _validate(df: pd.DataFrame, cfg: Dict[str, Any]) -> None:
    allowed_sets = cfg.get("allowed_sets", {})
    for col, allowed in allowed_sets.items():
        if col in df.columns:
            invalid = df[~df[col].isin(allowed)]
            if not invalid.empty:
                logging.warning(f"{len(invalid)} row(s) with {col} not in allowed set")

def process_file(path: Path, out_dir: Path, cfg: CleanerConfig) -> None:
    logging.info(f"Processing {path.name} ...")
    # Read
    if path.suffix.lower() in {".xlsx", ".xls"}:
        df = pd.read_excel(path, engine="openpyxl")
    else:
        df = pd.read_csv(path)

    # Pipeline (order matters)
    df = _rename_columns(df, cfg.rename_map)
    _ensure_required(df, cfg.required_columns)
    df = _cast_types(df, cfg.dtypes)
    df = _standardize_strings(df, cfg.standardize)
    df = _parse_dates(df, cfg.dates)
    df = _null_handling(df, cfg.nulls)
    df = _clip_numbers(df, cfg.numbers)
    df = _dedupe(df, cfg.dedupe)
    _validate(df, cfg.validate)

    # Save
    out_dir.mkdir(parents=True, exist_ok=True)
    out_path = out_dir / f"{path.stem}_clean.csv"
    df.to_csv(out_path, index=False)
    logging.info(f"Saved {len(df)} clean row(s) -> {out_path}")

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--input", required=True, help="Folder with CSV/Excel files")
    parser.add_argument("--output", required=True, help="Folder to write cleaned files")
    parser.add_argument("--config", help="Optional YAML config path")
    parser.add_argument("--logs", default="./logs", help="Logs directory")
    args = parser.parse_args()

    setup_logging(Path(args.logs))
    cfg = load_config(Path(args.config) if args.config else None)

    in_dir = Path(args.input)
    files = [p for p in in_dir.glob("*") if p.suffix.lower() in {".csv", ".xlsx", ".xls"}]
    if not files:
        logging.warning("No input files found.")
        return

    for f in files:
        try:
            process_file(f, Path(args.output), cfg)
        except Exception as e:
            logging.exception(f"Failed to process {f.name}: {e}")

if __name__ == "__main__":
    main()
