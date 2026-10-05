#!/usr/bin/env python3
"""
Short, standalone, read-only evidence-gathering script.

Purpose
-------
Extract and profile the raw TRAIN rows for the single entity identified in
entity_key_feasibility_stratified_report.json as the overall max-count
composite entity (5,009 transactions): card1=15885, card2=545, card3=185,
card5=138, addr1 missing. This exists to let a human inspect whether that
entity looks like one consistent real-world actor or an implausible mixture
-- it does not decide that question itself, and it makes no recommendation
about the locked composite key, the locked null-placeholder values, or any
production code.

Scope
-----
- TRAIN only, via this project's own locked TransactionDT boundaries
  (feature_contract.md §A), matching the scope the feasibility report was
  generated under -- so the row count here is directly comparable to that
  report's 5,009 figure.
- addr1 missingness is checked with pandas' nullable-aware .isna(), not a
  sentinel-value comparison, so it reflects the raw data's actual
  missingness rather than any placeholder substitution.
"""

from __future__ import annotations

import os
import sys

import pandas as pd

# ---------------------------------------------------------------------
# TRAIN split boundary -- feature_contract.md §A. Not re-derived here.
# ---------------------------------------------------------------------
TRAIN_DT_MIN = 86_400
TRAIN_DT_MAX = 7_306_520

# The specific entity under inspection, per
# entity_key_feasibility_stratified_report.json's "max_entity.overall" entry.
TARGET_CARD1 = 15885
TARGET_CARD2 = 545
TARGET_CARD3 = 185
TARGET_CARD5 = 138
# addr1 is checked for nullness directly, not compared to the -4 placeholder.

EXPECTED_ROW_COUNT = 5009

REQUIRED_COLUMNS = [
    "TransactionID",
    "TransactionDT",
    "TransactionAmt",
    "ProductCD",
    "card1",
    "card2",
    "card3",
    "card5",
    "addr1",
    "card4",
    "card6",
    "P_emaildomain",
    "isFraud",
]

PROFILE_COLUMNS = [
    "TransactionID",
    "TransactionDT",
    "TransactionAmt",
    "ProductCD",
    "card4",
    "card6",
    "P_emaildomain",
    "isFraud",
]

OUTPUT_CSV = "experiments/max_entity_15885_profile.csv"


def check_required_columns(path: str) -> None:
    try:
        header_df = pd.read_csv(path, nrows=0)
    except Exception as exc:  # surfaced as-is, not swallowed
        print(f"ERROR: could not read '{path}': {exc}", file=sys.stderr)
        sys.exit(1)

    missing = [c for c in REQUIRED_COLUMNS if c not in header_df.columns]
    if missing:
        print(
            "ERROR: the supplied CSV is missing required column(s): " + ", ".join(missing),
            file=sys.stderr,
        )
        sys.exit(1)


def load_entity_rows(path: str) -> pd.DataFrame:
    dtype_map = {
        "TransactionID": "Int64",
        "TransactionDT": "Int64",
        "TransactionAmt": "float64",
        "ProductCD": "string",
        "card1": "Int64",
        "card2": "Int64",
        "card3": "Int64",
        "card5": "Int64",
        "addr1": "Int64",
        "card4": "string",
        "card6": "string",
        "P_emaildomain": "string",
        "isFraud": "Int64",
    }

    df = pd.read_csv(path, usecols=REQUIRED_COLUMNS, dtype=dtype_map) # type: ignore

    if df["TransactionDT"].isna().any():
        print(
            "ERROR: encountered null TransactionDT value(s); TransactionDT is "
            "required/non-nullable per the inter-service data contract. Aborting.",
            file=sys.stderr,
        )
        sys.exit(1)

    in_train = (df["TransactionDT"] >= TRAIN_DT_MIN) & (df["TransactionDT"] <= TRAIN_DT_MAX)
    train_df = df.loc[in_train]

    entity_mask = (
        (train_df["card1"] == TARGET_CARD1)
        & (train_df["card2"] == TARGET_CARD2)
        & (train_df["card3"] == TARGET_CARD3)
        & (train_df["card5"] == TARGET_CARD5)
        & (train_df["addr1"].isna())
    )
    entity_rows = train_df.loc[entity_mask].copy()
    entity_rows = entity_rows.sort_values("TransactionDT", kind="stable").reset_index(drop=True)
    return entity_rows


def print_summary(df: pd.DataFrame) -> None:
    total_rows = len(df)
    fraud_count = int(df["isFraud"].sum(skipna=True))
    fraud_rate = fraud_count / total_rows if total_rows else float("nan")

    print(f"Total rows:              {total_rows}")
    print(f"Fraud count:             {fraud_count}")
    print(f"Fraud rate:              {fraud_rate:.6f}")
    print()

    print(f"Unique TransactionAmt values: {df['TransactionAmt'].nunique(dropna=True)}")
    print()

    print(f"Unique ProductCD values: {df['ProductCD'].nunique(dropna=True)}")
    print(f"  Values: {sorted(df['ProductCD'].dropna().unique().tolist())}")
    print()

    print(f"Unique card4 values: {df['card4'].nunique(dropna=True)}")
    print(f"  Values: {sorted(df['card4'].dropna().unique().tolist())}")
    print()

    print(f"Unique card6 values: {df['card6'].nunique(dropna=True)}")
    print(f"  Values: {sorted(df['card6'].dropna().unique().tolist())}")
    print()

    print(f"Unique P_emaildomain values: {df['P_emaildomain'].nunique(dropna=True)}")
    print()

    print("TransactionAmt descriptive statistics:")
    print(df["TransactionAmt"].describe())


def main() -> None:
    if len(sys.argv) != 2:
        print("Usage: python max_entity_15885_profile.py <path-to-train_transaction.csv>", file=sys.stderr)
        sys.exit(1)

    csv_path = sys.argv[1]
    check_required_columns(csv_path)

    entity_rows = load_entity_rows(csv_path)

    assert len(entity_rows) == EXPECTED_ROW_COUNT, (
        f"Expected exactly {EXPECTED_ROW_COUNT} rows for this entity (per "
        f"entity_key_feasibility_stratified_report.json), but found "
        f"{len(entity_rows)}. The extracted entity does not match the "
        f"feasibility report -- do not trust the profile below until this "
        f"is resolved."
    )

    print_summary(entity_rows)

    output_dir = os.path.dirname(OUTPUT_CSV)
    if output_dir:
        os.makedirs(output_dir, exist_ok=True)
    entity_rows[PROFILE_COLUMNS].to_csv(OUTPUT_CSV, index=False)
    print(f"\nWrote {len(entity_rows)} rows to {OUTPUT_CSV}", file=sys.stderr)


if __name__ == "__main__":
    main()