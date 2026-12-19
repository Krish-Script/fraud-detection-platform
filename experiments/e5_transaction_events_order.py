"""E5: read-only check of the record ORDER already stored in the Kafka topic `transaction.events` (DEC-3 (b)).

Question answered: is the order of the existing topic (a) non-decreasing in transaction_dt, (b) ascending in numeric
transaction_id within equal-dt groups, and (c) identical to the committed producer rule
(TransactionDT asc, numeric TransactionID asc; ReplayPlanner) applied to the TRAIN rows of the source CSV? It also
reports whether the topic order equals raw CSV order. It cannot say WHICH rule produced the order when two rules
agree on this data; it reports both comparisons and claims nothing more.

STRICTLY READ-ONLY, and it refuses to run against a broker that is not already up:
  * v2 KafkaReader only: explicit assign(), no consumer-group join, no commits, no topic/group creation.
  * the consumer-group list is read (AdminClient.list_consumer_groups) before and after; the two lists must be equal.
  * the topic is scanned twice; the two kafka-topic-fingerprint/v1 digests and watermarks must be identical.
  * the source CSV is read label-free (features.csv_loader never indexes isFraud) and only TRAIN-window rows are kept.
  * immediately before the tracked JSON report is written, every key and value is scanned recursively; a host path
    or a local username (whole-token match, short names included) refuses the write (exit 2, nothing created).

2026-11-04 fingerprint: only the truncated form db290ebb...a460 was retained, so the missing middle is NEVER guessed.
  --expect-fingerprint <64 hex>        full comparison
  --expect-fingerprint-prefix <hex>    prefix-only comparison (e.g. db290ebb)
  --expect-fingerprint-suffix <hex>    suffix-only comparison (e.g. a460)
The report records the full newly observed digest verbatim and states whether the earlier check was a FULL match,
a PREFIX/SUFFIX match only (not a proof of identity), or a mismatch. pre-scan == post-scan is ALWAYS required.

    python experiments/e5_transaction_events_order.py --transactions <train_transaction.csv> \
        --cap-boundary-ledger experiments/ledger/fit-20261214T145932Z-4e625c3f.json \
        --expect-fingerprint-prefix db290ebb --expect-fingerprint-suffix a460 \
        --report-json experiments/diagnostics/e5_transaction_events_order.json

The report contains base names and SHA-256 values only; no host path.
"""
from __future__ import annotations

import argparse
import datetime
import hashlib
import json
import os
import re
import sys
from collections import Counter
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Sequence

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "services" / "ml-service-python"))
import validate_kafka_replay_v2 as v  # noqa: E402
from features import csv_loader  # noqa: E402
from features.path_hygiene import HygieneError, host_path_findings, local_usernames  # noqa: E402

REPORT_SCHEMA = "e5-transaction-events-order/v1"
TOPIC = "transaction.events"
EXPECTED_TRAIN_ROWS = csv_loader.EXPECTED_TRAIN_ROWS
_HEX = re.compile(r"[0-9a-f]+")
_CANON = re.compile(r"0|[1-9][0-9]*")
CAP = 20  # max ids/offsets listed per finding


class E5Error(Exception):
    pass


def _sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def check_expectation(observed: str, full: Optional[str], prefix: Optional[str], suffix: Optional[str]) -> Dict[str, Any]:
    """Compares the observed digest with the 2026-11-04 expectation, never overstating what was compared."""
    for name, val, lo, hi in (("--expect-fingerprint", full, 64, 64), ("--expect-fingerprint-prefix", prefix, 4, 63),
                              ("--expect-fingerprint-suffix", suffix, 4, 63)):
        if val is not None and not (_HEX.fullmatch(val) and lo <= len(val) <= hi):
            raise E5Error(f"{name} must be lowercase hex of length {lo}..{hi}" if lo != hi else
                          f"{name} must be exactly 64 lowercase hex characters")
    if full is None and prefix is None and suffix is None:
        return {"requested": False, "kind": "none", "matched": None,
                "claim": "no 2026-11-04 expectation supplied; nothing is claimed about the earlier fingerprint"}
    p_ok = None if prefix is None else observed.startswith(prefix)
    s_ok = None if suffix is None else observed.endswith(suffix)
    f_ok = None if full is None else observed == full
    out: Dict[str, Any] = {"requested": True, "full_match": f_ok, "prefix_match": p_ok, "suffix_match": s_ok,
                           "prefix": prefix, "suffix": suffix}
    parts_ok = [x for x in (f_ok, p_ok, s_ok) if x is not None]
    out["matched"] = all(parts_ok)
    if full is not None:
        out["kind"] = "full"
        out["claim"] = ("FULL 64-hex match with the expected fingerprint" if out["matched"] else
                        "MISMATCH with the expected full fingerprint")
    else:
        out["kind"] = "prefix_suffix" if (prefix and suffix) else ("prefix" if prefix else "suffix")
        n = (len(prefix) if prefix else 0) + (len(suffix) if suffix else 0)
        out["claim"] = (f"PARTIAL match only ({n} of 64 hex characters compared); this does not establish that the "
                        f"topic is byte-identical to the 2026-11-04 topic" if out["matched"] else
                        "MISMATCH on the compared prefix/suffix characters")
    return out


def analyze_order(records: Sequence[Sequence[Any]], train_rows: List[Any], cap_ids: Sequence[str]) -> Dict[str, Any]:
    """records: v2 scan tuples (partition, offset, transaction_id, transaction_dt) in offset order."""
    bad = [(r[1]) for r in records if not (v.valid_id(r[2]) and v.is_int(r[3]) and _CANON.fullmatch(str(r[2])))]
    res: Dict[str, Any] = {"records": len(records), "malformed_id_or_dt_offsets": bad[:CAP],
                           "malformed_id_or_dt_count": len(bad)}
    if bad:
        res["analysis_skipped"] = "malformed ids/dt present"
        return res
    seq = [(int(r[3]), int(r[2]), r[2], r[1]) for r in records]      # (dt, numeric id, id string, offset)
    dts = [x[0] for x in seq]
    dt_viol = [seq[i][3] for i in range(1, len(seq)) if dts[i] < dts[i - 1]]
    res["dt_non_decreasing"] = not dt_viol
    res["dt_decreases"] = {"count": len(dt_viol), "first_offsets": dt_viol[:CAP]}
    # tie groups (equal dt, contiguous or not: group by dt value)
    groups: Dict[int, List[Any]] = {}
    for x in seq:
        groups.setdefault(x[0], []).append(x)
    multi = {dt: g for dt, g in groups.items() if len(g) > 1}
    unsorted_groups = [dt for dt, g in multi.items()
                       if any(g[i][1] >= g[i + 1][1] for i in range(len(g) - 1))]
    res["tie_groups"] = {"equal_dt_groups_with_more_than_one_row": len(multi),
                         "rows_in_such_groups": sum(len(g) for g in multi.values()),
                         "largest_group": max((len(g) for g in multi.values()), default=1),
                         "groups_not_strictly_ascending_by_numeric_id": len(unsorted_groups),
                         "first_offending_dt": sorted(unsorted_groups)[:CAP]}
    res["ids_ascending_within_equal_dt_groups"] = not unsorted_groups
    counts = Counter(x[2] for x in seq)
    res["duplicate_ids"] = {"count": sum(1 for c in counts.values() if c > 1),
                            "first": [i for i, c in counts.items() if c > 1][:CAP]}

    expected_dt_id = csv_loader.order_rows(list(train_rows), "dt_id")
    exp_ids = [r.transaction_id for r in expected_dt_id]
    got_ids = [x[2] for x in seq]
    first_diff = next((i for i, (a, b) in enumerate(zip(exp_ids, got_ids)) if a != b), None)
    res["id_set_vs_csv_train"] = {"csv_train_rows": len(exp_ids),
                                  "missing_from_topic": len(set(exp_ids) - set(got_ids)),
                                  "extra_in_topic": len(set(got_ids) - set(exp_ids)),
                                  "missing_first": sorted(set(exp_ids) - set(got_ids), key=int)[:CAP],
                                  "extra_first": sorted(set(got_ids) - set(exp_ids), key=int)[:CAP]}
    res["equals_dt_id_order_of_csv_train"] = (len(exp_ids) == len(got_ids) and first_diff is None
                                              and len(exp_ids) == len(got_ids))
    res["dt_id_order_first_difference"] = (None if res["equals_dt_id_order_of_csv_train"] else
                                           {"position": first_diff if first_diff is not None else min(len(exp_ids), len(got_ids)),
                                            "expected_id": exp_ids[first_diff] if first_diff is not None and first_diff < len(exp_ids) else None,
                                            "observed_id": got_ids[first_diff] if first_diff is not None and first_diff < len(got_ids) else None})
    try:
        csv_ids = [r.transaction_id for r in csv_loader.order_rows(list(train_rows), "csv")]
        res["equals_raw_csv_order"] = csv_ids == got_ids
        res["raw_csv_order_equals_dt_id_order"] = csv_ids == exp_ids
        res["raw_csv_order_error"] = None
    except csv_loader.LoaderError as e:
        res["equals_raw_csv_order"] = None
        res["raw_csv_order_equals_dt_id_order"] = None
        res["raw_csv_order_error"] = str(e)
    res["interpretation_limit"] = (
        "Where raw CSV order and (dt, numeric id) order coincide on this data, equality with both does not show which "
        "rule produced the topic; only that the observed order is consistent with the committed producer rule.")

    pos = {x[2]: (i, x) for i, x in enumerate(seq)}
    cap_rows = []
    for tid in cap_ids:
        if tid not in pos:
            cap_rows.append({"transaction_id": tid, "in_topic": False})
            continue
        i, x = pos[tid]
        g = groups[x[0]]
        cap_rows.append({"transaction_id": tid, "in_topic": True, "offset": x[3],
                         "equal_dt_group_size": len(g),
                         "rank_in_group_by_stream_order": [y[2] for y in g].index(tid),
                         "rank_in_group_by_numeric_id": sorted(y[1] for y in g).index(x[1])})
    res["cap_boundary_train_rows"] = {
        "rows": cap_rows,
        "in_equal_dt_group_of_size_gt_1": sum(1 for r in cap_rows if r.get("equal_dt_group_size", 1) > 1),
        "stream_rank_equals_numeric_rank_for_all": all(r.get("rank_in_group_by_stream_order") ==
                                                       r.get("rank_in_group_by_numeric_id")
                                                       for r in cap_rows if r["in_topic"]),
    }
    return res


def run(reader: Any, list_groups: Callable[[], List[str]], train_rows: List[Any], cap_ids: Sequence[str], *,
        topic: str, expected_count: int, full: Optional[str], prefix: Optional[str],
        suffix: Optional[str]) -> Dict[str, Any]:
    """Returns the report dict. Raises E5Error if the broker is unavailable or the topic cannot be read safely."""
    check_expectation("0" * 64, full, prefix, suffix)            # validate flag formats before touching Kafka
    try:
        groups_before = sorted(list_groups())
    except Exception as e:
        raise E5Error(f"Kafka is not reachable or the consumer-group list is unavailable: {e}") from None
    keys = ("transaction_id", "transaction_dt")
    pre = v.scan_topic(reader, topic, keys)
    if pre.error:
        raise E5Error(f"cannot scan topic: {pre.error}")
    post = v.scan_topic(reader, topic, keys)
    if post.error:
        raise E5Error(f"cannot re-scan topic: {post.error}")
    groups_after = sorted(list_groups())

    def part_summary(ts):
        return {str(p): {"low": ps.lo, "high": ps.hi, "low_after": ps.lo2, "high_after": ps.hi2,
                         "complete": ps.complete, "gaps": ps.gap_total, "null_values": len(ps.null_offsets),
                         "records_beyond_end": len(ps.tail_offsets), "errors": ps.errors[:3]}
                for p, ps in ts.parts.items()}
    complete = (pre.complete and post.complete and pre.fp_valid and post.fp_valid and not pre.bad and not post.bad
                and not any(ps.gap_total or ps.null_offsets or ps.tail_offsets for ps in pre.parts.values())
                and all((ps.lo, ps.hi) == (ps.lo2, ps.hi2) for ps in list(pre.parts.values()) + list(post.parts.values())))
    stable = bool(pre.fingerprint) and pre.fingerprint == post.fingerprint and pre.fp_frames == post.fp_frames
    single = pre.partitions == [0]
    count_ok = single and pre.parts[0].hi - pre.parts[0].lo == expected_count and pre.parts[0].lo == 0
    rep: Dict[str, Any] = {
        "schema": REPORT_SCHEMA, "topic": topic, "expected_count": expected_count,
        "read_only": {"assigned_consumer_no_group_join": True, "commits": False, "topic_or_group_creation": False},
        "consumer_groups": {"before": groups_before, "after": groups_after,
                            "unchanged": groups_before == groups_after},
        "scan": {"partitions": pre.partitions, "pre": part_summary(pre), "post": part_summary(post),
                 "fingerprint_framing": "kafka-topic-fingerprint/v1",
                 "fingerprint_pre_scan": pre.fingerprint, "fingerprint_post_scan": post.fingerprint,
                 "frames": pre.fp_frames, "pre_equals_post": stable, "complete_and_clean": complete,
                 "single_partition": single, "offsets_0_to_expected_count": count_ok},
        "observed_fingerprint_sha256": post.fingerprint,
        "fingerprint_2026_11_04": check_expectation(post.fingerprint or "", full, prefix, suffix),
    }
    ok_scan = complete and stable and single and groups_before == groups_after
    if ok_scan:
        rep["order_analysis"] = analyze_order(pre.records, train_rows, cap_ids)
    else:
        rep["order_analysis"] = {"skipped": "scan incomplete, unstable, not single-partition, or consumer groups changed"}
    oa = rep["order_analysis"]
    expectation = rep["fingerprint_2026_11_04"]
    rep["verdict"] = {
        "scan_valid": bool(ok_scan),
        "count_matches_expected": bool(count_ok),
        "topic_matches_committed_producer_rule": (bool(oa.get("equals_dt_id_order_of_csv_train")) if ok_scan else None),
        "fingerprint_2026_11_04_check": (None if not expectation["requested"] else
                                         ("matched_" + expectation["kind"]) if expectation["matched"] else "mismatch"),
    }
    rep["verdict"]["overall_pass"] = bool(
        ok_scan and count_ok and rep["verdict"]["topic_matches_committed_producer_rule"]
        and (not expectation["requested"] or expectation["matched"]))
    return rep


def load_train_rows(csv_path: Path) -> List[Any]:
    """Label-free: features.csv_loader never indexes isFraud. Identity is irrelevant to ordering (empty set)."""
    result = csv_loader.load_rows(csv_path, set(), dt_min=csv_loader.TRAIN_DT_MIN, dt_max=csv_loader.TRAIN_DT_MAX)
    return [r for r in result.rows if r.split == csv_loader.TRAIN]


def cap_ids_from_fit_ledger(path: Path) -> List[str]:
    doc = json.loads(Path(path).read_text(encoding="utf-8"))
    rows = doc["features"]["diagnostics"]["cap_boundary_rows"]
    return [r["transaction_id"] for r in rows if r.get("split") == "TRAIN"]


def _admin_group_lister(bootstrap: str, timeout: float) -> Callable[[], List[str]]:
    from confluent_kafka.admin import AdminClient

    def lister() -> List[str]:
        admin = AdminClient({"bootstrap.servers": bootstrap})
        res = admin.list_consumer_groups().result(timeout=timeout)
        if res.errors:
            raise RuntimeError(f"list_consumer_groups errors: {res.errors}")
        return sorted(g.group_id for g in res.valid)
    return lister


def main(argv: Optional[Sequence[str]] = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--bootstrap", default="127.0.0.1:9092")
    ap.add_argument("--topic", default=TOPIC)
    ap.add_argument("--transactions", type=Path, required=True, help="train_transaction.csv (read label-free)")
    ap.add_argument("--cap-boundary-ledger", type=Path, default=None,
                    help="fit ledger entry listing the cap-boundary rows (TRAIN ids are reported)")
    ap.add_argument("--expected-count", type=int, default=EXPECTED_TRAIN_ROWS)
    ap.add_argument("--expect-fingerprint", default=None, metavar="HEX64")
    ap.add_argument("--expect-fingerprint-prefix", default=None, metavar="HEX")
    ap.add_argument("--expect-fingerprint-suffix", default=None, metavar="HEX")
    ap.add_argument("--idle-timeout", type=float, default=60.0)
    ap.add_argument("--tail-probe-seconds", type=float, default=5.0)
    ap.add_argument("--metadata-timeout", type=float, default=15.0)
    ap.add_argument("--report-json", type=Path, required=True, help="created with mode 'x'; never overwrites")
    a = ap.parse_args(argv)
    if a.report_json.exists():
        print("refusing: --report-json path already exists", file=sys.stderr)
        return 2
    try:
        import confluent_kafka
    except ImportError:
        print("missing dependency: pip install confluent-kafka (global Python)", file=sys.stderr)
        return 2
    try:
        check_expectation("0" * 64, a.expect_fingerprint, a.expect_fingerprint_prefix, a.expect_fingerprint_suffix)
        train_rows = load_train_rows(a.transactions)
        cap_ids = cap_ids_from_fit_ledger(a.cap_boundary_ledger) if a.cap_boundary_ledger else []
    except (E5Error, csv_loader.LoaderError, OSError, KeyError, ValueError) as e:
        print(f"ABORT: {e}", file=sys.stderr)
        return 2
    reader = v.KafkaReader(a.bootstrap, a.idle_timeout, a.tail_probe_seconds, a.metadata_timeout)
    try:
        rep = run(reader, _admin_group_lister(a.bootstrap, a.metadata_timeout), train_rows, cap_ids, topic=a.topic,
                  expected_count=a.expected_count, full=a.expect_fingerprint, prefix=a.expect_fingerprint_prefix,
                  suffix=a.expect_fingerprint_suffix)
    except (E5Error, v.ReaderError) as e:
        print(f"ABORT (nothing written to Kafka; none was attempted): {e}", file=sys.stderr)
        return 2
    finally:
        reader.close()
    rep["inputs"] = {"transactions_csv_file": a.transactions.name, "transactions_csv_sha256": _sha256_file(a.transactions),
                     "cap_boundary_ledger_file": a.cap_boundary_ledger.name if a.cap_boundary_ledger else None,
                     "cap_boundary_ledger_sha256": _sha256_file(a.cap_boundary_ledger) if a.cap_boundary_ledger else None,
                     "csv_scope": "TRAIN window only; isFraud never read (features.csv_loader)"}
    rep["tool"] = {"script_sha256": _sha256_file(Path(os.path.abspath(__file__))),
                   "confluent_kafka": str(confluent_kafka.version()[0]), "librdkafka": str(confluent_kafka.libversion()[0]),
                   "created_utc": datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")}
    a.report_json.parent.mkdir(parents=True, exist_ok=True)
    try:                                   # last step before the tracked file exists: no host path, no local username
        forbid = local_usernames()
        leaks = host_path_findings(rep, forbid)
    except HygieneError as e:
        leaks, forbid = [str(e)], []
    if leaks:
        print(f"ABORT: report NOT written: host path or local username at {leaks[:5]}. "
              f"The read-only observation itself is unaffected: observed_fingerprint_sha256(v1) = "
              f"{rep.get('observed_fingerprint_sha256')}", file=sys.stderr)
        return 2
    try:
        f = open(a.report_json, "x", encoding="utf-8", newline="\n")   # exclusive create: never overwrites
    except FileExistsError:
        print("refusing: --report-json path appeared during the run; nothing was overwritten", file=sys.stderr)
        return 2
    with f:
        json.dump(rep, f, indent=2, sort_keys=True)
        f.write("\n")
    vd = rep["verdict"]
    print(f"observed_fingerprint_sha256(v1) = {rep['observed_fingerprint_sha256']}")
    print(f"2026-11-04 check: {rep['fingerprint_2026_11_04']['claim']}")
    print(f"verdict: {json.dumps(vd, sort_keys=True)}")
    return 0 if vd["overall_pass"] else 1


if __name__ == "__main__":
    sys.exit(main())
