"""Strict, streaming loader for the IEEE-CIS transaction CSV (TRAIN + VALIDATION only).

Mirrors the committed Java replay reader (TransactionCsvReader / CsvValues) so the offline builder and the
replay see the same values:

* ``TransactionDT`` is parsed first. A row outside the requested window is counted and dropped without
  parsing or retaining any other field (feature_contract.md section E, split-use controls). FINAL HOLDOUT
  rows are therefore never retained.
* ``isFraud`` is never read. This module has no code path that indexes that column.
* Nothing is coerced: a value parses exactly or the load fails with the offending text.
"""
from __future__ import annotations

import csv
import re
from dataclasses import dataclass
from pathlib import Path
from typing import Dict, List, Optional, Set

TRAIN_DT_MIN = 86_400
TRAIN_DT_MAX = 7_306_520
VALIDATION_DT_MIN = 7_306_535
VALIDATION_DT_MAX = 11_246_605
EXPECTED_TRAIN_ROWS = 295_270
EXPECTED_VALIDATION_ROWS = 147_635

REQUIRED_COLUMNS = ("TransactionID", "TransactionDT", "TransactionAmt", "card1", "card2", "card3",
                    "card4", "card5", "addr1", "addr2")
MAX_REPORTED_ERRORS = 50

_INTEGRAL = re.compile(r"-?[0-9]+(\.0+)?")
_DECIMAL = re.compile(r"-?[0-9]+(\.[0-9]+)?")
_CANONICAL_ID = re.compile(r"0|[1-9][0-9]*")

TRAIN = "TRAIN"
VALIDATION = "VALIDATION"


class LoaderError(Exception):
    pass


@dataclass(frozen=True, slots=True)
class Row:
    csv_record: int
    transaction_id: str
    transaction_dt: int
    transaction_amt: float
    card1: int
    card2: Optional[int]
    card3: Optional[int]
    card5: Optional[int]
    addr1: Optional[int]
    addr2: Optional[int]
    card4: Optional[str]
    identity_info_present: bool
    split: str


@dataclass(frozen=True)
class LoadResult:
    rows: List[Row]
    total_records: int
    outside_window: int


def parse_integral(raw: str, lo: int, hi: int) -> int:
    if raw == "":
        raise ValueError("value is empty")
    if not _INTEGRAL.fullmatch(raw):
        raise ValueError(f"not an integer: {raw!r}")
    v = int(raw.split(".", 1)[0])
    if not (lo <= v <= hi):
        raise ValueError(f"integer out of range [{lo}, {hi}]: {raw!r}")
    return v


def parse_nullable_int32(raw: str) -> Optional[int]:
    return None if raw == "" else parse_integral(raw, -(2 ** 31), 2 ** 31 - 1)


def parse_amount(raw: str) -> float:
    if raw == "":
        raise ValueError("value is empty")
    if not _DECIMAL.fullmatch(raw):
        raise ValueError(f"not a plain decimal number: {raw!r}")
    v = float(raw)
    if v != v or v in (float("inf"), float("-inf")):
        raise ValueError(f"amount is not finite: {raw!r}")
    return v


def parse_transaction_id(raw: str) -> str:
    if not _CANONICAL_ID.fullmatch(raw):
        raise ValueError(f"TransactionID is not a canonical non-negative integer: {raw!r}")
    return raw


def split_of(dt: int) -> Optional[str]:
    if TRAIN_DT_MIN <= dt <= TRAIN_DT_MAX:
        return TRAIN
    if VALIDATION_DT_MIN <= dt <= VALIDATION_DT_MAX:
        return VALIDATION
    return None


def load_identity_ids(path: Path) -> Set[str]:
    """Reads only the TransactionID column of train_identity.csv (membership = identity_info_present)."""
    ids: Set[str] = set()
    with open(path, "r", encoding="utf-8", newline="") as f:
        reader = csv.reader(f)
        header = next(reader, None)
        if header is None or "TransactionID" not in header:
            raise LoaderError(f"{path}: no TransactionID column")
        idx = header.index("TransactionID")
        for n, rec in enumerate(reader, start=1):
            try:
                ids.add(parse_transaction_id(rec[idx]))
            except (ValueError, IndexError) as e:
                raise LoaderError(f"{path}: record {n}: {e}") from None
    return ids


def load_rows(transactions_csv: Path, identity_ids: Set[str], *,
              dt_min: int = TRAIN_DT_MIN, dt_max: int = VALIDATION_DT_MAX) -> LoadResult:
    """Stream the CSV once. In-window rows must validate completely; any failure aborts the load."""
    if dt_max > VALIDATION_DT_MAX:
        raise LoaderError(f"dt_max={dt_max} exceeds the VALIDATION end {VALIDATION_DT_MAX}; "
                          "FINAL HOLDOUT rows are never loaded here")
    rows: List[Row] = []
    errors: List[str] = []
    error_count = 0
    total = outside = 0
    with open(transactions_csv, "r", encoding="utf-8", newline="") as f:
        reader = csv.reader(f)
        header = next(reader, None)
        if header is None:
            raise LoaderError(f"{transactions_csv}: empty file")
        if len(set(header)) != len(header):
            raise LoaderError(f"{transactions_csv}: duplicate header names")
        pos: Dict[str, int] = {}
        for col in REQUIRED_COLUMNS:
            if col not in header:
                raise LoaderError(f"{transactions_csv}: missing required column {col}")
            pos[col] = header.index(col)
        width = len(header)
        for rec in reader:
            total += 1
            n = total
            if len(rec) != width:
                error_count += 1
                if len(errors) < MAX_REPORTED_ERRORS:
                    errors.append(f"record {n}: column count differs from header")
                continue
            raw_id = rec[pos["TransactionID"]]
            try:
                dt = parse_integral(rec[pos["TransactionDT"]], -(2 ** 63), 2 ** 63 - 1)
            except ValueError as e:
                error_count += 1
                if len(errors) < MAX_REPORTED_ERRORS:
                    errors.append(f"record {n} id {raw_id!r}: TransactionDT: {e}")
                continue
            if dt < dt_min or dt > dt_max:
                outside += 1  # no other field of this row is parsed or retained
                continue
            problems: List[str] = []
            split = split_of(dt)
            if split is None:
                problems.append(f"TransactionDT {dt} lies in the gap between TRAIN and VALIDATION")

            def grab(name, fn):
                try:
                    return fn(rec[pos[name]])
                except ValueError as e:
                    problems.append(f"{name}: {e}")
                    return None

            tid = grab("TransactionID", parse_transaction_id)
            amt = grab("TransactionAmt", parse_amount)
            if rec[pos["card1"]] == "":
                problems.append("card1 is missing; the contract requires a non-null card1")
                card1 = None
            else:
                card1 = grab("card1", lambda s: parse_integral(s, -(2 ** 31), 2 ** 31 - 1))
            card2 = grab("card2", parse_nullable_int32)
            card3 = grab("card3", parse_nullable_int32)
            card5 = grab("card5", parse_nullable_int32)
            addr1 = grab("addr1", parse_nullable_int32)
            addr2 = grab("addr2", parse_nullable_int32)
            raw4 = rec[pos["card4"]]
            card4 = None if raw4 == "" else raw4
            if problems:
                error_count += 1
                if len(errors) < MAX_REPORTED_ERRORS:
                    errors.append(f"record {n} id {raw_id!r}: " + "; ".join(problems))
                continue
            rows.append(Row(n, tid, dt, amt, card1, card2, card3, card5, addr1, addr2, card4,
                            tid in identity_ids, split))
    if error_count:
        raise LoaderError(f"{error_count} invalid in-window record(s); first {len(errors)}: " + " | ".join(errors))
    return LoadResult(rows, total, outside)


def order_rows(rows: List[Row], order_key: str) -> List[Row]:
    """Return rows in processing order. Duplicate TransactionIDs are an error.

    ``dt_id``: (TransactionDT ascending, numeric TransactionID ascending) -- the committed simulator rule.
    ``csv``:   file order, which must already be non-decreasing in TransactionDT.
    """
    seen: Set[str] = set()
    for r in rows:
        if r.transaction_id in seen:
            raise LoaderError(f"duplicate TransactionID {r.transaction_id}")
        seen.add(r.transaction_id)
    if order_key == "dt_id":
        return sorted(rows, key=lambda r: (r.transaction_dt, len(r.transaction_id), r.transaction_id))
    if order_key == "csv":
        for a, b in zip(rows, rows[1:]):
            if b.transaction_dt < a.transaction_dt:
                raise LoaderError(f"csv order is not non-decreasing in TransactionDT at record {b.csv_record}")
        return list(rows)
    raise LoaderError(f"unknown order_key {order_key!r}; expected 'dt_id' or 'csv'")
