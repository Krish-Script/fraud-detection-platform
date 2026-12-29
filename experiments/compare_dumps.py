"""Byte-level parity check of two feature.vector dumps written by dump_topic_jsonl.py (M9).

The candidate's N records must equal the reference's first N records byte for byte, after masking the one
wall-clock field, computed_at_utc. Read-only: no Kafka, no MongoDB, no labels. Standard library only.

    python experiments/compare_dumps.py --reference REF.jsonl --reference-sha256 HEX \
        --candidate CAND.jsonl --expected-count N

Exit code: 0 equal, 1 records differ, 2 unusable input.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import re
import sys
from pathlib import Path
from typing import Any, Dict, Iterator, Optional

SCHEMA = "m9-dump-compare/v1"
_COMPUTED_AT = re.compile(rb'"computed_at_utc":"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d{3}Z"')
_MASK = b'"computed_at_utc":"MASKED"'


class InputError(Exception):
    pass


def _lines(path: Path, digest: "hashlib._Hash") -> Iterator[bytes]:
    with open(path, "rb") as f:
        for line in f:
            digest.update(line)
            yield line


def _masked_value(line: bytes, index: int, label: str) -> bytes:
    where = f"{label} line {index + 1}"
    try:
        rec = json.loads(line.decode("utf-8"))
        offset, partition = rec["offset"], rec["partition"]
        value = rec["value"].encode("utf-8")
        length, sha = rec["value_len"], rec["value_sha256"]
    except (ValueError, KeyError, TypeError, AttributeError) as e:
        raise InputError(f"{where}: not a dump record ({type(e).__name__})") from None
    if offset != index or partition != 0:
        raise InputError(f"{where}: expected partition 0 offset {index}, got {partition}/{offset}")
    if len(value) != length or hashlib.sha256(value).hexdigest() != sha:
        raise InputError(f"{where}: value does not match its value_len/value_sha256")
    masked, hits = _COMPUTED_AT.subn(_MASK, value)
    if hits != 1:
        raise InputError(f"{where}: expected exactly one computed_at_utc timestamp, found {hits}")
    return masked


def compare(reference: Path, candidate: Path, expected_count: int, reference_sha256: str) -> Dict[str, Any]:
    if expected_count < 1:
        raise InputError("--expected-count must be positive")
    ref_hash, cand_hash = hashlib.sha256(), hashlib.sha256()
    ref, cand = _lines(Path(reference), ref_hash), _lines(Path(candidate), cand_hash)
    differing, first = 0, []
    for i in range(expected_count):
        r, c = next(ref, None), next(cand, None)
        if r is None or c is None:
            raise InputError(f"{'reference' if r is None else 'candidate'} has only {i} records, "
                             f"expected {expected_count}")
        if _masked_value(r, i, "reference") != _masked_value(c, i, "candidate"):
            differing += 1
            if len(first) < 5:
                first.append(i)
    if next(cand, None) is not None:
        raise InputError(f"candidate has more than {expected_count} records")
    for _ in ref:  # finish hashing the whole reference file
        pass
    if ref_hash.hexdigest() != reference_sha256.lower():
        raise InputError(f"reference sha256 is {ref_hash.hexdigest()}, expected {reference_sha256}")
    return {"schema": SCHEMA, "compared": expected_count, "differing": differing,
            "first_differing_offsets": first, "equal": differing == 0,
            "reference_file": Path(reference).name, "reference_sha256": ref_hash.hexdigest(),
            "candidate_file": Path(candidate).name, "candidate_sha256": cand_hash.hexdigest(),
            "masked_fields": ["computed_at_utc"]}


def main(argv: Optional[list] = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--reference", type=Path, required=True)
    ap.add_argument("--reference-sha256", required=True)
    ap.add_argument("--candidate", type=Path, required=True)
    ap.add_argument("--expected-count", type=int, required=True)
    ap.add_argument("--out", type=Path, help="write the JSON report here too (never overwrites)")
    a = ap.parse_args(argv)
    try:
        report = compare(a.reference, a.candidate, a.expected_count, a.reference_sha256)
        text = json.dumps(report, indent=2, sort_keys=True) + "\n"
        if a.out:
            with open(a.out, "x", encoding="utf-8", newline="\n") as f:
                f.write(text)
    except (InputError, OSError) as e:
        print(f"COMPARE FAILED: {e}", file=sys.stderr)
        return 2
    print(text, end="")
    return 0 if report["equal"] else 1


if __name__ == "__main__":
    sys.exit(main())
