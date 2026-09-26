#!/usr/bin/env python3
"""
profile_entity_key_nullable_fields.py

Offline, standalone data-profiling script.

Purpose
-------
Determine, from the real IEEE-CIS transaction CSV, whether negative
integer values fall inside or outside the *observed* domain of the four
nullable entity-key component fields (card2, card3, card5, addr1), within
the project's existing TRAIN/VALIDATION temporal split.

This script makes NO decision about placeholder/sentinel values. It only
reports what is present in the data so that decision can be made
elsewhere, against real evidence.

Scope discipline
-----------------
- Only TRAIN and VALIDATION rows (per feature_contract.md \u00a7A, LOCKED)
  are profiled. FINAL HOLDOUT rows are dropped from each chunk
  immediately after it is read, before any aggregation step, and are
  never accumulated, inspected, or reported on. (A plain CSV has no
  index to skip rows by value ahead of time, so the file is still read
  from disk in full -- but no statistic derived from a FINAL-HOLDOUT-
  range row is ever computed or printed.)
- card2/card3/card5/addr1 and TransactionDT are read with pandas'
  nullable "Int64" dtype rather than left to the default behavior of
  silently upcasting an integer column with missing values to float64.
  This keeps missingness explicit (pandas NA, not NaN folded into a
  float column) and preserves integer values -- including any negative
  ones, should they exist -- exactly, rather than passing them through
  floating-point representation.
- This script reports only what is observed. It does not choose,
  propose, or imply a sentinel/placeholder value.
"""

from __future__ import annotations

import argparse
import sys

import pandas as pd

# ---------------------------------------------------------------------
# TRAIN / VALIDATION split boundaries.
#
# Sourced verbatim from feature_contract.md \u00a7A ("Temporal Splits --
# LOCKED"). Not re-derived, not adjusted here. FINAL_HOLDOUT_DT_MIN is
# included only as a documentation boundary / sanity reference -- it is
# never used to include anything, only to make explicit where
# TRAIN/VALIDATION end and FINAL HOLDOUT begins.
# ---------------------------------------------------------------------
TRAIN_DT_MIN = 86_400
TRAIN_DT_MAX = 7_306_520
VALIDATION_DT_MIN = 7_306_535
VALIDATION_DT_MAX = 11_246_605
FINAL_HOLDOUT_DT_MIN = 11_246_665  # never loaded/inspected by this script

EXPECTED_TRAIN_ROWS = 295_270
EXPECTED_VALIDATION_ROWS = 147_635

REQUIRED_COLUMNS = ["TransactionDT", "card2", "card3", "card5", "addr1"]
ENTITY_KEY_NULLABLE_FIELDS = ["card2", "card3", "card5", "addr1"]

CHUNK_SIZE = 100_000


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Profile card2/card3/card5/addr1 in TRAIN and VALIDATION "
            "(per feature_contract.md \u00a7A) to check whether negative "
            "integer values already occur in the real data."
        )
    )
    parser.add_argument(
        "--transaction-csv",
        required=True,
        help="Path to the IEEE-CIS transaction CSV (e.g. train_transaction.csv).",
    )
    return parser.parse_args()


def check_required_columns(path: str) -> None:
    """Fail clearly and immediately if a required column is absent, before
    any chunked read is attempted."""
    try:
        header_df = pd.read_csv(path, nrows=0)
    except Exception as exc:  # surfaced to the user as-is, not swallowed
        print(f"ERROR: could not read '{path}': {exc}", file=sys.stderr)
        sys.exit(1)

    missing = [c for c in REQUIRED_COLUMNS if c not in header_df.columns]
    if missing:
        print(
            "ERROR: the supplied CSV is missing required column(s): "
            + ", ".join(missing),
            file=sys.stderr,
        )
        print(f"Required columns: {', '.join(REQUIRED_COLUMNS)}", file=sys.stderr)
        sys.exit(1)


def load_train_and_validation(path: str) -> pd.DataFrame:
    """Read the CSV in chunks, keeping only rows whose TransactionDT falls
    at or before VALIDATION_DT_MAX (TRAIN, VALIDATION, or the small
    unassigned gap between them). FINAL HOLDOUT rows are dropped within
    each chunk immediately after read and are never concatenated,
    profiled, or printed."""
    dtype_map = {
        "TransactionDT": "Int64",
        "card2": "Int64",
        "card3": "Int64",
        "card5": "Int64",
        "addr1": "Int64",
    }

    kept_chunks = []
    reader = pd.read_csv(path,
        usecols=REQUIRED_COLUMNS,
        dtype=dtype_map, # type: ignore
        chunksize=CHUNK_SIZE,
    ) # type: ignore
    for chunk in reader:
        if chunk["TransactionDT"].isna().any():
            print(
                "ERROR: encountered null TransactionDT value(s); "
                "TransactionDT is required/non-nullable per the "
                "inter-service data contract. Aborting.",
                file=sys.stderr,
            )
            sys.exit(1)
        in_scope = chunk["TransactionDT"] <= VALIDATION_DT_MAX
        kept_chunks.append(chunk.loc[in_scope])

    if not kept_chunks:
        print("ERROR: no rows read from the supplied CSV.", file=sys.stderr)
        sys.exit(1)

    return pd.concat(kept_chunks, ignore_index=True)


def split_train_validation(df: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame]:
    train_mask = (df["TransactionDT"] >= TRAIN_DT_MIN) & (df["TransactionDT"] <= TRAIN_DT_MAX)
    validation_mask = (df["TransactionDT"] >= VALIDATION_DT_MIN) & (df["TransactionDT"] <= VALIDATION_DT_MAX)
    return df.loc[train_mask].copy(), df.loc[validation_mask].copy()


def profile_field(df: pd.DataFrame, field: str) -> dict:
    col = df[field]
    non_null = col.dropna()
    return {
        "dtype": str(col.dtype),
        "non_null_count": int(non_null.shape[0]),
        "missing_count": int(col.isna().sum()),
        "min_non_null": (non_null.min() if len(non_null) else None),
        "max_non_null": (non_null.max() if len(non_null) else None),
        "negative_non_null_count": int((non_null < 0).sum()) if len(non_null) else 0,
        "zero_count": int((non_null == 0).sum()) if len(non_null) else 0,
        "distinct_non_null_count": int(non_null.nunique()),
    }


def print_split_summary(
    name: str, df: pd.DataFrame, expected_dt_min: int, expected_dt_max: int, expected_rows: int
) -> None:
    print(f"\n=== {name} ===")
    print(f"Configured TransactionDT range (feature_contract.md \u00a7A): [{expected_dt_min}, {expected_dt_max}]")
    if len(df):
        observed_min = int(df["TransactionDT"].min())
        observed_max = int(df["TransactionDT"].max())
    else:
        observed_min = observed_max = None
    print(f"Observed TransactionDT range in this run:            [{observed_min}, {observed_max}]")
    print(f"Row count -- expected (contract): {expected_rows}")
    print(f"Row count -- observed (this run): {len(df)}")
    if len(df) != expected_rows:
        print(
            "NOTE: observed row count does not match the contract's documented "
            "figure. Verify the supplied CSV is the same population the "
            "contract's TRAIN/VALIDATION split was computed against before "
            "trusting the field-level stats below."
        )


def print_field_profile(split_name: str, field: str, stats: dict) -> None:
    print(f"\n[{split_name}] {field}")
    print(f"  dtype:                          {stats['dtype']}")
    print(f"  non-null observations:          {stats['non_null_count']}")
    print(f"  missing (NaN/null) values:      {stats['missing_count']}")
    print(f"  min non-null value:             {stats['min_non_null']}")
    print(f"  max non-null value:             {stats['max_non_null']}")
    print(f"  negative non-null observations: {stats['negative_non_null_count']}")
    print(f"  zero values:                    {stats['zero_count']}")
    print(f"  distinct non-null values:       {stats['distinct_non_null_count']}")


def main() -> None:
    args = parse_args()
    check_required_columns(args.transaction_csv)

    in_scope_df = load_train_and_validation(args.transaction_csv)
    train_df, validation_df = split_train_validation(in_scope_df)

    print_split_summary("TRAIN", train_df, TRAIN_DT_MIN, TRAIN_DT_MAX, EXPECTED_TRAIN_ROWS)
    print_split_summary("VALIDATION", validation_df, VALIDATION_DT_MIN, VALIDATION_DT_MAX, EXPECTED_VALIDATION_ROWS)

    results = {}
    for split_name, split_df in (("TRAIN", train_df), ("VALIDATION", validation_df)):
        for field in ENTITY_KEY_NULLABLE_FIELDS:
            stats = profile_field(split_df, field)
            results[(split_name, field)] = stats
            print_field_profile(split_name, field, stats)

    print("\n=== Negative-value determination (per field, per split) ===")
    for field in ENTITY_KEY_NULLABLE_FIELDS:
        for split_name in ("TRAIN", "VALIDATION"):
            neg_count = results[(split_name, field)]["negative_non_null_count"]
            verdict = "YES" if neg_count > 0 else "NO"
            print(
                f"{field} / {split_name}: negative non-null values observed? "
                f"{verdict} (count={neg_count})"
            )


if __name__ == "__main__":
    main()