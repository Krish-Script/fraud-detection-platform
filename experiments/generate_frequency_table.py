#!/usr/bin/env python3
"""Offline generator for the frozen frequency-table artifact (D7).

Reads ``data/raw/ieee-cis/train_transaction.csv``, keeps the TRAIN rows only
(``86400 <= TransactionDT <= 7306520``, exactly 295,270 rows), counts every level of the six
frequency-encoded fields and writes the JSON artifact that the C++ feature engine loads
(``frequency_table_json.hpp``, inter-service contract Draft 3 section 5.7).

Contract this script implements (feature_contract.md section C / revision 1.8,
inter_service_data_contract.md section 5.7):

* TRAIN only. VALIDATION / FINAL HOLDOUT rows are never counted.
* Fields: card1, card2, card3, card5, addr1, addr2.
* A missing value is replaced by the field's locked placeholder BEFORE counting, so the placeholder is
  an ordinary vocabulary entry: card2=-1, card3=-2, card5=-3, addr1=-4, addr2=-5. card1 has no placeholder
  and a missing card1 is an error. (addr2's placeholder is for frequency encoding only; addr2 is not part
  of the composite entity key.)
* The artifact lists EVERY level (k == len(counts), every count >= 1) and every field's counts sum to
  n_train_rows. Nothing is pruned, nothing is silently dropped: any row/value this script cannot
  interpret exactly is a hard error.
* alpha defaults to 1.0. That is a WORKING default, not an empirically validated or locked value.

Output is deterministic (fixed key order, numerically sorted levels, compact ASCII JSON, one trailing
newline, written as bytes so Windows never rewrites line endings). The SHA-256 is computed over the exact
bytes on disk and is NOT stored inside the artifact; it goes to the console and to a separate
``<label>.meta.json`` experiment record (methodology lock 11).

Dependencies: Python >= 3.9, pandas (which brings numpy).   python -m pip install pandas
Run from anywhere; paths are resolved relative to the repository root (the parent of experiments/).
"""
from __future__ import annotations

import argparse
import collections
import datetime
import hashlib
import json
import math
import os
import platform
import re
import subprocess
import sys
import tempfile
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable, Dict, List, Mapping, Optional

# --------------------------------------------------------------------------------------------------
# Contract constants. Change them only together with the contract and the C++ side.
# --------------------------------------------------------------------------------------------------
ARTIFACT_SCHEMA_VERSION = "1.0.0"
# MUST equal feature_engine::transport::kFeatureContractVersion in the C++ build, otherwise the engine
# refuses the artifact at start-up (fatal condition #1).
FEATURE_CONTRACT_VERSION = "1.8"

TRAIN_DT_MIN = 86_400  # inclusive
TRAIN_DT_MAX = 7_306_520  # inclusive
EXPECTED_TRAIN_ROWS = 295_270

FIELDS = ("card1", "card2", "card3", "card5", "addr1", "addr2")
# Locked missing-value placeholders. card1 deliberately absent: it is required and non-null.
PLACEHOLDERS: Mapping[str, int] = {"card2": -1, "card3": -2, "card5": -3, "addr1": -4, "addr2": -5}

DEFAULT_ALPHA = 1.0

# Loader limits (frequency_table_json.hpp). Mirrored here so a bad artifact is never written.
ARTIFACT_SCHEMA_MAJOR = 1
ARTIFACT_SCHEMA_MAX_MINOR = 0
MAX_EXACT_TRAIN_ROWS = 2**53
INT32_MIN, INT32_MAX = -(2**31), 2**31 - 1

DEFAULT_INPUT = Path("data") / "raw" / "ieee-cis" / "train_transaction.csv"
DEFAULT_OUTDIR = Path("experiments") / "frequency_table_artifacts"

_NUMBER_RE = re.compile(r"-?[0-9]+(?:\.0+)?")  # an integer, optionally written "123.0"
_SEMVER_RE = re.compile(r"(0|[1-9][0-9]{0,8})\.(0|[1-9][0-9]{0,8})\.(0|[1-9][0-9]{0,8})")
_LABEL_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,63}")
_COUNT_KEY_RE = re.compile(r"0|-?[1-9][0-9]*")  # canonical decimal integer


class GenerationError(Exception):
    """A contract or data problem. The message says what and where; nothing is written."""


# --------------------------------------------------------------------------------------------------
# Strict parsing
# --------------------------------------------------------------------------------------------------
def parse_integer(text: str, column: str, row_number: int) -> int:
    """Parse '123' or '123.0' exactly. Anything else (1e3, NaN, ' 5', 12.5, ...) is an error."""
    if not _NUMBER_RE.fullmatch(text):
        raise GenerationError(
            f"column {column!r}, data row {row_number}: {text!r} is not an integer "
            f"(accepted forms: 123 or 123.0; the only accepted missing marker is an empty field)"
        )
    return int(text.split(".", 1)[0])


# --------------------------------------------------------------------------------------------------
# Artifact validation: a Python mirror of frequency_table_json.cpp. Applied to the exact bytes on disk.
# --------------------------------------------------------------------------------------------------
def _reject_duplicate_keys(pairs):
    seen = set()
    for key, _ in pairs:
        if key in seen:
            raise GenerationError(f"artifact: duplicate object key {key!r}")
        seen.add(key)
    return dict(pairs)


def _reject_constant(name: str):
    raise GenerationError(f"artifact: non-finite JSON constant {name}")


def _is_int(value: Any) -> bool:
    return type(value) is int  # excludes bool


def validate_artifact_bytes(data: bytes, expected_contract_version: str = FEATURE_CONTRACT_VERSION) -> Dict[str, Any]:
    """Raise GenerationError unless `data` satisfies every invariant the C++ loader enforces."""
    try:
        text = data.decode("ascii")
    except UnicodeDecodeError as e:
        raise GenerationError(f"artifact: not pure ASCII ({e})") from None
    try:
        doc = json.loads(text, object_pairs_hook=_reject_duplicate_keys, parse_constant=_reject_constant)
    except json.JSONDecodeError as e:
        raise GenerationError(f"artifact: not valid JSON ({e})") from None
    if not isinstance(doc, dict):
        raise GenerationError("artifact: top-level value is not an object")

    top = {"artifact_schema_version", "feature_contract_version", "frequency_table_version",
           "n_train_rows", "alpha", "fields"}
    if set(doc) != top:
        raise GenerationError(f"artifact: top-level keys must be exactly {sorted(top)}, got {sorted(doc)}")

    sv = doc["artifact_schema_version"]
    m = _SEMVER_RE.fullmatch(sv) if isinstance(sv, str) else None
    if not m:
        raise GenerationError(f"artifact_schema_version {sv!r} is not a strict MAJOR.MINOR.PATCH string")
    if int(m.group(1)) != ARTIFACT_SCHEMA_MAJOR or int(m.group(2)) > ARTIFACT_SCHEMA_MAX_MINOR:
        raise GenerationError(f"artifact_schema_version {sv!r} is not supported by the loader")

    if doc["feature_contract_version"] != expected_contract_version or not isinstance(doc["feature_contract_version"], str):
        raise GenerationError(
            f"feature_contract_version {doc['feature_contract_version']!r} != expected {expected_contract_version!r}")

    label = doc["frequency_table_version"]
    if not isinstance(label, str) or not _LABEL_RE.fullmatch(label):
        raise GenerationError(f"frequency_table_version {label!r} must be 1..64 chars of [A-Za-z0-9._-], alphanumeric first")

    n = doc["n_train_rows"]
    if not _is_int(n) or not (1 <= n <= MAX_EXACT_TRAIN_ROWS):
        raise GenerationError(f"n_train_rows {n!r} must be an integer in [1, 2^53]")

    alpha = doc["alpha"]
    if type(alpha) not in (int, float) or not math.isfinite(alpha) or not alpha > 0.0:
        raise GenerationError(f"alpha {alpha!r} must be a finite number > 0")

    fields = doc["fields"]
    if not isinstance(fields, dict) or set(fields) != set(FIELDS):
        raise GenerationError(f"fields must be exactly {list(FIELDS)}")
    for name in FIELDS:
        f = fields[name]
        if not isinstance(f, dict) or set(f) != {"k", "counts"}:
            raise GenerationError(f"fields.{name}: keys must be exactly ['k', 'counts']")
        k, counts = f["k"], f["counts"]
        if not _is_int(k) or not (1 <= k <= INT32_MAX):
            raise GenerationError(f"fields.{name}.k {k!r} must be an integer in [1, 2^31-1]")
        if not isinstance(counts, dict):
            raise GenerationError(f"fields.{name}.counts is not an object")
        total = 0
        for key, c in counts.items():
            if not _COUNT_KEY_RE.fullmatch(key) or not (INT32_MIN <= int(key) <= INT32_MAX):
                raise GenerationError(f"fields.{name}.counts key {key!r} is not a canonical decimal int32")
            if not _is_int(c) or c < 1:
                raise GenerationError(f"fields.{name}.counts[{key!r}] = {c!r} must be an integer >= 1")
            total += c
        if total != n:
            raise GenerationError(f"fields.{name}: counts sum to {total} but n_train_rows is {n}")
        if len(counts) != k:
            raise GenerationError(f"fields.{name}: k is {k} but counts lists {len(counts)} levels")
        if not math.isfinite(float(n) + float(alpha) * float(k)):
            raise GenerationError(f"fields.{name}: n_train_rows + alpha*k is not finite")
    return doc


# --------------------------------------------------------------------------------------------------
# Fitting
# --------------------------------------------------------------------------------------------------
@dataclass
class FieldStats:
    k: int
    missing_rows: int  # rows whose value was missing and was mapped to the placeholder
    negative_real_values: int  # non-missing negative values seen (expected 0; reported, not an error)


@dataclass
class FitResult:
    doc: Dict[str, Any]
    label: str
    stats: Dict[str, FieldStats]
    csv_rows_total: int
    rows_below_train: int
    rows_above_train: int
    observed_dt_min: int
    observed_dt_max: int
    train_frame: Any  # pandas.DataFrame of TRAIN rows (strings), kept for the independent cross-check


def _compact_ascii_json(obj: Any) -> bytes:
    return json.dumps(obj, separators=(",", ":"), ensure_ascii=True, allow_nan=False).encode("ascii")


def _alpha_for_label(alpha: float) -> str:
    return format(alpha, "g").replace("+", "")


def fit_from_csv(csv_path: Path, alpha: float, expected_rows: int, log: Callable[[str], None]) -> FitResult:
    try:
        import numpy as np
        import pandas as pd
    except ImportError as e:  # pragma: no cover
        raise GenerationError(f"pandas/numpy are required: python -m pip install pandas ({e})") from None

    if not csv_path.is_file():
        raise GenerationError(f"input CSV not found: {csv_path}")

    needed = ["TransactionID", "TransactionDT", *FIELDS]
    # Raw header via the csv module: pandas silently renames duplicate headers ('card1' -> 'card1.1'),
    # which would hide exactly the ambiguity this check exists to catch.
    import csv
    with open(csv_path, newline="", encoding="utf-8-sig") as fh:
        header = next(csv.reader(fh), [])
    for col in needed:
        if header.count(col) != 1:
            raise GenerationError(f"input CSV must contain column {col!r} exactly once (found {header.count(col)})")

    log(f"reading {csv_path} (columns: {', '.join(needed)}) ...")
    # dtype=str + no NA conversion: every cell arrives exactly as written; only '' means missing.
    df = pd.read_csv(csv_path, usecols=needed, dtype=str, keep_default_na=False, na_filter=False,
                     encoding="utf-8-sig")
    total = len(df)
    log(f"  {total:,} data rows read")

    dts = np.array([parse_integer(s, "TransactionDT", i + 1) for i, s in enumerate(df["TransactionDT"].tolist())],
                   dtype=np.int64)
    mask = (dts >= TRAIN_DT_MIN) & (dts <= TRAIN_DT_MAX)
    train = df.loc[mask]
    n = len(train)
    below, above = int((dts < TRAIN_DT_MIN).sum()), int((dts > TRAIN_DT_MAX).sum())
    log(f"  TRAIN filter {TRAIN_DT_MIN} <= TransactionDT <= {TRAIN_DT_MAX}: {n:,} rows kept; "
        f"excluded {below:,} below and {above:,} above (never counted)")
    if n != expected_rows:
        raise GenerationError(f"TRAIN row count is {n:,}, expected exactly {expected_rows:,}. "
                              f"Refusing to continue: the split or the input file is not the one the contract describes.")
    train_dts = dts[mask]
    obs_min, obs_max = int(train_dts.min()), int(train_dts.max())

    ids = train["TransactionID"].tolist()
    if any(s == "" for s in ids):
        raise GenerationError("TransactionID is empty for at least one TRAIN row")
    if len(set(ids)) != len(ids):
        dup = [k for k, v in collections.Counter(ids).items() if v > 1][:5]
        raise GenerationError(f"duplicate TransactionID among TRAIN rows (e.g. {dup}); counts would double-count")

    fields_doc: Dict[str, Any] = {}
    stats: Dict[str, FieldStats] = {}
    for name in FIELDS:
        placeholder = PLACEHOLDERS.get(name)
        counter: collections.Counter = collections.Counter()
        missing = collisions = negatives = 0
        for i, s in enumerate(train[name].tolist()):
            if s == "":
                if placeholder is None:
                    raise GenerationError(f"{name} is missing in a TRAIN row, but {name} is required and has no placeholder")
                value = placeholder
                missing += 1
            else:
                value = parse_integer(s, name, i + 1)
                if not (INT32_MIN <= value <= INT32_MAX):
                    raise GenerationError(f"{name}: value {value} does not fit in int32")
                if placeholder is not None and value == placeholder:
                    collisions += 1
                if value < 0:
                    negatives += 1
            counter[value] += 1
        if collisions:
            raise GenerationError(
                f"{name}: {collisions:,} real (non-missing) TRAIN rows equal the placeholder {placeholder}; "
                f"the placeholder would be conflated with a real category. The placeholder choice is invalid for this data.")
        if sum(counter.values()) != n:  # cannot happen; kept as a tripwire for future edits
            raise GenerationError(f"{name}: internal count mismatch")
        levels = sorted(counter)
        fields_doc[name] = {"k": len(levels), "counts": {str(v): counter[v] for v in levels}}
        stats[name] = FieldStats(k=len(levels), missing_rows=missing, negative_real_values=negatives)

    # Label: derived from the table content (never from the clock), so identical inputs give an identical
    # label and different tables can never share one. The 12 hex digits are a fingerprint of the content
    # WITHOUT the label -- they are NOT the file's SHA-256.
    body = {"artifact_schema_version": ARTIFACT_SCHEMA_VERSION,
            "feature_contract_version": FEATURE_CONTRACT_VERSION,
            "n_train_rows": n, "alpha": alpha, "fields": fields_doc}
    fingerprint = hashlib.sha256(_compact_ascii_json(body)).hexdigest()[:12]
    label = f"freq-c{FEATURE_CONTRACT_VERSION}-a{_alpha_for_label(alpha)}-{fingerprint}"

    doc = {"artifact_schema_version": ARTIFACT_SCHEMA_VERSION,
           "feature_contract_version": FEATURE_CONTRACT_VERSION,
           "frequency_table_version": label,
           "n_train_rows": n,
           "alpha": alpha,
           "fields": fields_doc}
    return FitResult(doc=doc, label=label, stats=stats, csv_rows_total=total, rows_below_train=below,
                     rows_above_train=above, observed_dt_min=obs_min, observed_dt_max=obs_max, train_frame=train)


def cross_check_with_pandas(artifact: Mapping[str, Any], train_frame: Any) -> None:
    """Recount with pandas' own numeric parser and compare with the artifact, level by level."""
    import pandas as pd

    for name in FIELDS:
        s = pd.to_numeric(train_frame[name].mask(train_frame[name] == ""), errors="raise")
        if name in PLACEHOLDERS:
            s = s.fillna(PLACEHOLDERS[name])
        elif s.isna().any():
            raise GenerationError(f"cross-check: {name} has missing values")
        recount = {str(int(k)): int(v) for k, v in s.astype("int64").value_counts().items()}
        if recount != artifact["fields"][name]["counts"]:
            raise GenerationError(f"cross-check: pandas recount of {name} differs from the artifact")


# --------------------------------------------------------------------------------------------------
# I/O helpers
# --------------------------------------------------------------------------------------------------
def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def write_bytes_atomic(path: Path, data: bytes) -> None:
    """Binary write (no newline translation) via a temp file in the same directory."""
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp = tempfile.mkstemp(dir=str(path.parent), prefix=path.name + ".", suffix=".tmp")
    try:
        with os.fdopen(fd, "wb") as f:
            f.write(data)
        os.replace(tmp, path)
    except BaseException:
        try:
            os.unlink(tmp)
        except OSError:
            pass
        raise


def _git(repo_root: Path, *args: str) -> Optional[str]:
    try:
        out = subprocess.run(["git", *args], cwd=str(repo_root), capture_output=True, text=True, timeout=20)
        return out.stdout.strip() if out.returncode == 0 else None
    except (OSError, subprocess.SubprocessError):
        return None


@dataclass
class GenerationResult:
    artifact_path: Path
    meta_path: Path
    sha256: str
    size_bytes: int
    label: str
    n_train_rows: int
    vocab_sizes: Dict[str, int]
    already_existed: bool


def generate(csv_path: Path, outdir: Path, repo_root: Path, alpha: float = DEFAULT_ALPHA,
             expected_rows: int = EXPECTED_TRAIN_ROWS, log: Callable[[str], None] = print) -> "tuple[GenerationResult, FitResult]":
    if not (isinstance(alpha, float) and math.isfinite(alpha) and alpha > 0.0):
        raise GenerationError(f"alpha must be a finite float > 0, got {alpha!r}")

    fit = fit_from_csv(csv_path, alpha, expected_rows, log)
    data = _compact_ascii_json(fit.doc) + b"\n"
    validate_artifact_bytes(data)  # never write something the loader would reject

    artifact_path = outdir / f"{fit.label}.json"
    existed = artifact_path.exists()
    if existed:
        if artifact_path.read_bytes() != data:
            raise GenerationError(f"{artifact_path} already exists with DIFFERENT bytes; a label must never be reused "
                                  f"for different content. Not overwriting.")
        log(f"  {artifact_path.name} already exists with identical bytes; leaving it unchanged")
    else:
        write_bytes_atomic(artifact_path, data)

    # Verify what is actually on disk, not what we think we wrote.
    on_disk = artifact_path.read_bytes()
    if on_disk != data:
        raise GenerationError("bytes read back from disk differ from the bytes generated")
    digest = hashlib.sha256(on_disk).hexdigest()
    reloaded = validate_artifact_bytes(on_disk)
    cross_check_with_pandas(reloaded, fit.train_frame)

    meta_path = outdir / f"{fit.label}.meta.json"
    script_path = Path(__file__).resolve()
    try:
        rel_script = script_path.relative_to(repo_root.resolve()).as_posix()
    except ValueError:
        rel_script = script_path.name
    meta = {
        "record_type": "frequency_table_fit",
        "note": "Experiment record for the artifact of the same label (methodology lock 11). Not read by the C++ engine.",
        "created_utc": datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "artifact_file": artifact_path.name,
        "artifact_sha256": digest,
        "artifact_bytes": len(on_disk),
        "frequency_table_version": fit.label,
        "artifact_schema_version": ARTIFACT_SCHEMA_VERSION,
        "feature_contract_version": FEATURE_CONTRACT_VERSION,
        "alpha": alpha,
        "alpha_status": "working default 1.0; not empirically validated or locked" if alpha == DEFAULT_ALPHA
                        else "non-default value supplied on the command line; not validated",
        "dataset": {
            "input_file": csv_path.name,
            "input_sha256": sha256_file(csv_path),
            "input_bytes": csv_path.stat().st_size,
            "data_rows_total": fit.csv_rows_total,
        },
        "temporal_split": {
            "split": "TRAIN (W0+W1)",
            "transaction_dt_min_inclusive": TRAIN_DT_MIN,
            "transaction_dt_max_inclusive": TRAIN_DT_MAX,
            "expected_rows": expected_rows,
            "rows_used": fit.doc["n_train_rows"],
            "observed_min_transaction_dt": fit.observed_dt_min,
            "observed_max_transaction_dt": fit.observed_dt_max,
            "rows_excluded_below": fit.rows_below_train,
            "rows_excluded_above_validation_or_holdout": fit.rows_above_train,
        },
        "placeholders": dict(PLACEHOLDERS),
        "fields": {n: {"k": s.k, "rows_mapped_to_placeholder": s.missing_rows,
                       "negative_real_values_seen": s.negative_real_values} for n, s in fit.stats.items()},
        "checks_passed": ["train_row_count", "transaction_id_unique", "card1_non_missing", "placeholder_collision_free",
                          "strict_integer_parsing", "artifact_validator_on_disk_bytes", "pandas_recount_matches"],
        "generator": {
            "script": rel_script,
            "git_commit": _git(repo_root, "rev-parse", "HEAD"),
            "script_has_uncommitted_changes": bool(_git(repo_root, "status", "--porcelain", "--", str(script_path))),
            "python": sys.version.split()[0],
            "platform": platform.platform(),
            "pandas": __import__("pandas").__version__,
            "numpy": __import__("numpy").__version__,
        },
        "random_seed": None,
        "random_seed_note": "no randomness involved",
    }
    if meta_path.exists():
        previous = json.loads(meta_path.read_text(encoding="ascii"))
        if previous.get("artifact_sha256") != digest:
            raise GenerationError(f"{meta_path.name} exists and records a different artifact_sha256")
        log(f"  {meta_path.name} already exists; keeping the original record")
    else:
        write_bytes_atomic(meta_path, (json.dumps(meta, indent=2, ensure_ascii=True, allow_nan=False) + "\n").encode("ascii"))

    return GenerationResult(artifact_path=artifact_path, meta_path=meta_path, sha256=digest, size_bytes=len(on_disk),
                            label=fit.label, n_train_rows=fit.doc["n_train_rows"],
                            vocab_sizes={n: s.k for n, s in fit.stats.items()}, already_existed=existed), fit


def main(argv: Optional[List[str]] = None) -> int:
    repo_root = Path(__file__).resolve().parents[1]
    ap = argparse.ArgumentParser(description="Generate the frozen frequency-table artifact (TRAIN only).")
    ap.add_argument("--input", type=Path, default=DEFAULT_INPUT, help=f"CSV, relative to the repo root (default {DEFAULT_INPUT})")
    ap.add_argument("--outdir", type=Path, default=DEFAULT_OUTDIR, help=f"output directory (default {DEFAULT_OUTDIR})")
    ap.add_argument("--alpha", type=float, default=DEFAULT_ALPHA,
                    help="additive smoothing constant; 1.0 is a working default, not a validated value")
    args = ap.parse_args(argv)

    csv_path = args.input if args.input.is_absolute() else repo_root / args.input
    outdir = args.outdir if args.outdir.is_absolute() else repo_root / args.outdir
    try:
        result, fit = generate(csv_path, outdir, repo_root, alpha=args.alpha)
    except GenerationError as e:
        print(f"\nERROR: {e}", file=sys.stderr)
        return 1

    print("\n=== frequency table generated ===")
    print(f"artifact path           : {result.artifact_path}")
    print(f"experiment record       : {result.meta_path}")
    print(f"frequency_table_version : {result.label}")
    print(f"n_train_rows            : {result.n_train_rows:,}")
    print(f"alpha                   : {args.alpha}  (working default, not validated)")
    print(f"{'field':<8} {'vocab k':>9} {'rows -> placeholder':>20}")
    for name in FIELDS:
        s = fit.stats[name]
        ph = f"{s.missing_rows:,}" + (f" (-> {PLACEHOLDERS[name]})" if name in PLACEHOLDERS else " (n/a, required)")
        print(f"{name:<8} {s.k:>9,} {ph:>20}")
    negs = {n: s.negative_real_values for n, s in fit.stats.items() if s.negative_real_values}
    if negs:
        print(f"WARNING: non-missing negative values present (reported, not an error): {negs}")
    print(f"artifact size           : {result.size_bytes:,} bytes")
    print(f"artifact SHA-256        : {result.sha256}")
    print("\nchecks that ran and passed: TRAIN row count, TransactionID uniqueness, card1 non-missing, placeholder\n"
          "collision-free, strict integer parsing, loader-mirror validation of the bytes on disk, independent pandas\n"
          "recount. Still to run on your side: the real C++ loader (see the delivery notes).")
    return 0


if __name__ == "__main__":
    sys.exit(main())