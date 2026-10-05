#!/usr/bin/env python3
"""
Offline, standalone, read-only evidence-gathering script.

Purpose
-------
Construct the locked composite proxy entity key (card1 + card2 + card3 +
card5 + addr1, with the locked per-field null placeholders) against the
real IEEE-CIS TRAIN population, and report entity-key cardinality /
collision-risk metrics -- split separately by
entity_key_has_missing_component (True vs. False), per
feature_contract.md's requirement that this stratification not be pooled.

This script measures and reports. It does not recommend, propose, or imply
any change to the locked entity-key composition or the locked
null-placeholder values. It does not modify the C++ implementation, the
feature contract, or any production code.

Scope
-----
- TRAIN only, via this project's own locked TransactionDT boundaries
  (feature_contract.md \u00a7A). VALIDATION and FINAL HOLDOUT are never
  loaded, filtered in, or reported on.
- Locked null placeholders only: card2 -> -1, card3 -> -2, card5 -> -3,
  addr1 -> -4. No additional placeholder (e.g. -5) is introduced for any
  field, including card1, which has no locked placeholder because it is
  required/non-null per the inter-service data contract -- see the
  card1-nullity check below.
- The composite key is built as a tuple of five resolved integer columns
  and grouped with pandas' native multi-column groupby, not by
  concatenating values into a string. This avoids the exact collision
  risk string concatenation would introduce (e.g. two differently-missing
  rows both rendering as "...nan..." and appearing to collide, or a
  separator-ambiguous string merge) by construction, not by convention.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import sys
from datetime import datetime, timezone

import pandas as pd

# ---------------------------------------------------------------------
# TRAIN split boundary and locked entity-key constants.
# Sourced verbatim from feature_contract.md \u00a7A / \u00a7D (Revision 1.7).
# Not re-derived, not adjusted here.
# ---------------------------------------------------------------------
TRAIN_DT_MIN = 86_400
TRAIN_DT_MAX = 7_306_520
EXPECTED_TRAIN_ROWS = 295_270

CARD2_NULL_PLACEHOLDER = -1
CARD3_NULL_PLACEHOLDER = -2
CARD5_NULL_PLACEHOLDER = -3
ADDR1_NULL_PLACEHOLDER = -4

REQUIRED_COLUMNS = ["TransactionDT", "card1", "card2", "card3", "card5", "addr1"]
ENTITY_KEY_NULLABLE_FIELDS = ["card2", "card3", "card5", "addr1"]

CHUNK_SIZE = 100_000

COUNT_THRESHOLDS = [2, 10, 100, 500, 1_000, 5_000]


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Generate a missingness-stratified entity-key feasibility report "
            "against the real IEEE-CIS TRAIN population (feature_contract.md "
            "\u00a7A/\u00a7D)."
        )
    )
    parser.add_argument(
        "--transaction-csv",
        required=True,
        help="Path to the IEEE-CIS transaction CSV (e.g. train_transaction.csv).",
    )
    parser.add_argument(
        "--output-json",
        default="experiments/entity_key_feasibility_stratified_report.json",
        help=(
            "Path to write the JSON report to. Parent directories are created "
            "if needed. Ignored if --stdout is given."
        ),
    )
    parser.add_argument(
        "--stdout",
        action="store_true",
        help="Print the JSON report to stdout instead of writing a file.",
    )
    return parser.parse_args()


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
        print(f"Required columns: {', '.join(REQUIRED_COLUMNS)}", file=sys.stderr)
        sys.exit(1)


def sha256_of_file(path: str, chunk_size: int = 1 << 20) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as fh:
        for block in iter(lambda: fh.read(chunk_size), b""):
            digest.update(block)
    return digest.hexdigest()


def load_train(path: str) -> pd.DataFrame:
    """Read the CSV in chunks, keeping only rows whose TransactionDT falls
    within [TRAIN_DT_MIN, TRAIN_DT_MAX] inclusive. VALIDATION and FINAL
    HOLDOUT rows are dropped within each chunk immediately after read and
    are never concatenated, grouped, or reported on."""
    dtype_map = {
        "TransactionDT": "Int64",
        "card1": "Int64",
        "card2": "Int64",
        "card3": "Int64",
        "card5": "Int64",
        "addr1": "Int64",
    }

    kept_chunks = []
    reader = pd.read_csv(
        path,
        usecols=REQUIRED_COLUMNS,
        dtype=dtype_map, # type: ignore
        chunksize=CHUNK_SIZE,
    ) # type: ignore
    for chunk in reader:
        if chunk["TransactionDT"].isna().any():
            print(
                "ERROR: encountered null TransactionDT value(s); TransactionDT "
                "is required/non-nullable per the inter-service data contract. "
                "Aborting.",
                file=sys.stderr,
            )
            sys.exit(1)
        in_train = (chunk["TransactionDT"] >= TRAIN_DT_MIN) & (chunk["TransactionDT"] <= TRAIN_DT_MAX)
        kept_chunks.append(chunk.loc[in_train])

    if not kept_chunks:
        print("ERROR: no rows read from the supplied CSV.", file=sys.stderr)
        sys.exit(1)

    train_df = pd.concat(kept_chunks, ignore_index=True)

    if train_df["card1"].isna().any():
        n_missing = int(train_df["card1"].isna().sum())
        print(
            f"ERROR: {n_missing} row(s) in TRAIN have a null card1. card1 is "
            "required/non-null per the inter-service data contract and has no "
            "locked null-placeholder -- entity-key construction assumes it is "
            "always present (matching the C++ ProxyEntityKey, which takes "
            "card1 as a plain, non-optional int32). Aborting rather than "
            "silently choosing a behavior for a case the contract doesn't "
            "define.",
            file=sys.stderr,
        )
        sys.exit(1)

    return train_df


def build_entity_key_columns(df: pd.DataFrame) -> pd.DataFrame:
    """Adds resolved key-component columns and entity_key_has_missing_component
    to a copy of df. Missingness is computed from the ORIGINAL nullable
    columns (before placeholder substitution), matching
    entity::buildProxyEntityKey's semantics exactly."""
    out = df.copy()

    has_missing = pd.Series(False, index=out.index)
    for field in ENTITY_KEY_NULLABLE_FIELDS:
        has_missing = has_missing | out[field].isna()
    out["entity_key_has_missing_component"] = has_missing

    out["key_card1"] = out["card1"]
    out["key_card2"] = out["card2"].fillna(CARD2_NULL_PLACEHOLDER)
    out["key_card3"] = out["card3"].fillna(CARD3_NULL_PLACEHOLDER)
    out["key_card5"] = out["card5"].fillna(CARD5_NULL_PLACEHOLDER)
    out["key_addr1"] = out["addr1"].fillna(ADDR1_NULL_PLACEHOLDER)

    return out


KEY_COLUMNS = ["key_card1", "key_card2", "key_card3", "key_card5", "key_addr1"]


def entity_sizes(df: pd.DataFrame) -> pd.Series:
    """Transactions per composite entity, as a Series indexed by the
    (key_card1, key_card2, key_card3, key_card5, key_addr1) tuple."""
    return df.groupby(KEY_COLUMNS, sort=True).size()


def cohort_stats(sizes: pd.Series) -> dict:
    n_entities = int(sizes.shape[0])
    if n_entities == 0:
        return {
            "total_transactions": 0,
            "unique_composite_entities": 0,
            "transactions_per_entity_max": None,
            "transactions_per_entity_p99": None,
            "transactions_per_entity_median": None,
            "transactions_per_entity_mean": None,
            "singleton_entity_count": 0,
            "singleton_entity_rate": None,
            "entities_with_2_plus": 0,
            "entities_with_10_plus": 0,
            "entities_with_100_plus": 0,
            "entities_with_500_plus": 0,
            "entities_with_1000_plus": 0,
            "entities_with_5000_plus": 0,
        }

    total_transactions = int(sizes.sum())
    result = {
        "total_transactions": total_transactions,
        "unique_composite_entities": n_entities,
        "transactions_per_entity_max": int(sizes.max()),
        "transactions_per_entity_p99": float(sizes.quantile(0.99)),
        "transactions_per_entity_median": float(sizes.median()),
        "transactions_per_entity_mean": float(sizes.mean()),
        "singleton_entity_count": int((sizes == 1).sum()),
        "singleton_entity_rate": float((sizes == 1).mean()),
    }
    for threshold in COUNT_THRESHOLDS:
        result[f"entities_with_{threshold}_plus"] = int((sizes >= threshold).sum())
    return result


def max_entities(sizes: pd.Series, has_missing_component: bool | None) -> list[dict]:
    """All composite keys tied for the maximum transaction count within
    `sizes` (plural -- ties are possible and are not silently collapsed to
    one). has_missing_component is the cohort label to attach to each
    entry; pass None when `sizes` spans both cohorts (the overall report)."""
    if sizes.shape[0] == 0:
        return []
    max_count = int(sizes.max())
    tied = sizes[sizes == max_count]
    entries = []
    for key_tuple, count in tied.items():
        card1, card2, card3, card5, addr1 = key_tuple # type: ignore
        entry = {
            "card1": int(card1),
            "card2": int(card2),
            "card3": int(card3),
            "card5": int(card5),
            "addr1": int(addr1),
            "transaction_count": int(count),
        }
        if has_missing_component is None:
            entry["entity_key_has_missing_component"] = bool(
                card2 == CARD2_NULL_PLACEHOLDER
                or card3 == CARD3_NULL_PLACEHOLDER
                or card5 == CARD5_NULL_PLACEHOLDER
                or addr1 == ADDR1_NULL_PLACEHOLDER
            )
        else:
            entry["entity_key_has_missing_component"] = has_missing_component
        entries.append(entry)
    entries.sort(key=lambda e: (e["card1"], e["card2"], e["card3"], e["card5"], e["addr1"]))
    return entries


def build_report(df: pd.DataFrame, csv_path: str) -> dict:
    keyed = build_entity_key_columns(df)

    overall_sizes = entity_sizes(keyed)
    false_sizes = entity_sizes(keyed[~keyed["entity_key_has_missing_component"]])
    true_sizes = entity_sizes(keyed[keyed["entity_key_has_missing_component"]])

    report = {
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "script": "entity_key_feasibility_stratified_report.py",
        "purpose": (
            "Evidence-gathering only. Reports observed entity-key cardinality "
            "and collision-risk metrics, stratified by "
            "entity_key_has_missing_component. Makes no recommendation about "
            "the locked composite key or the locked null-placeholder values."
        ),
        "input_csv_path": os.path.abspath(csv_path),
        "input_csv_sha256": sha256_of_file(csv_path),
        "scope": "TRAIN only -- VALIDATION and FINAL HOLDOUT were not loaded.",
        "train_dt_range_configured": [TRAIN_DT_MIN, TRAIN_DT_MAX],
        "train_dt_range_observed": [int(keyed["TransactionDT"].min()), int(keyed["TransactionDT"].max())],
        "train_rows_expected_per_contract": EXPECTED_TRAIN_ROWS,
        "train_rows_observed": int(keyed.shape[0]),
        "entity_key_fields": ["card1", "card2", "card3", "card5", "addr1"],
        "entity_key_null_placeholders": {
            "card2": CARD2_NULL_PLACEHOLDER,
            "card3": CARD3_NULL_PLACEHOLDER,
            "card5": CARD5_NULL_PLACEHOLDER,
            "addr1": ADDR1_NULL_PLACEHOLDER,
        },
        "cohorts": {
            "entity_key_has_missing_component_false": cohort_stats(false_sizes),
            "entity_key_has_missing_component_true": cohort_stats(true_sizes),
        },
        "overall": cohort_stats(overall_sizes),
        "max_entity": {
            "overall": max_entities(overall_sizes, has_missing_component=None),
            "entity_key_has_missing_component_false": max_entities(false_sizes, has_missing_component=False),
            "entity_key_has_missing_component_true": max_entities(true_sizes, has_missing_component=True),
        },
    }

    if report["train_rows_observed"] != EXPECTED_TRAIN_ROWS:
        report["row_count_warning"] = (
            "Observed TRAIN row count does not match feature_contract.md's "
            "documented figure. Verify the supplied CSV is the same "
            "population the contract's TRAIN split was computed against "
            "before trusting the stats above."
        )

    return report


def main() -> None:
    args = parse_args()
    check_required_columns(args.transaction_csv)

    train_df = load_train(args.transaction_csv)
    report = build_report(train_df, args.transaction_csv)

    payload = json.dumps(report, indent=2, sort_keys=False)

    if args.stdout:
        print(payload)
        return

    output_dir = os.path.dirname(args.output_json)
    if output_dir:
        os.makedirs(output_dir, exist_ok=True)
    with open(args.output_json, "w", encoding="utf-8") as fh:
        fh.write(payload)
        fh.write("\n")
    print(f"Wrote report to {args.output_json}", file=sys.stderr)


if __name__ == "__main__":
    main()