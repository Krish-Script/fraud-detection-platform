"""Latency and throughput analysis of one M9 benchmark run, and the median across repeated runs.

Read-only: it joins a transaction.events dump, a feature.vector dump (both from dump_topic_jsonl.py), the
scorer's stage-timing CSV and the scorer log. No Kafka, no MongoDB, no labels, no scores. Standard library only.

    python experiments/analyze_latency.py run --condition throughput --events E.jsonl --features F.jsonl \
        --timing-csv T.csv --scorer-log S.log --out run1.json
    python experiments/analyze_latency.py summarize run1.json run2.json run3.json --out summary.json

Clocks: *_ns values are monotonic (one JVM). *_ms values are differences of wall-clock milliseconds, are only
good to about +/-1 ms, can be negative, and are never clamped. Throughput uses commit_elapsed_ns only.
Percentiles are nearest-rank. Runs are never pooled.

Exit code: 0 ok, 2 run or input rejected.
"""
from __future__ import annotations

import argparse
import datetime
import hashlib
import json
import re
import sys
from pathlib import Path
from typing import Any, Dict, List, Optional

RUN_SCHEMA = "m9-latency-run/v1"
SUMMARY_SCHEMA = "m9-latency-summary/v1"
CONDITIONS = ("throughput", "paced50", "paced80")
HEADER = ("offset,record_timestamp_ms,record_timestamp_type,receive_epoch_ms,"
          "lookup_ns,http_ns,persist_ns,commit_ns,total_ns,commit_return_epoch_ms,commit_elapsed_ns")
_INT = re.compile(r"-?[0-9]+")
_TS = re.compile(r"(\d{4})-(\d\d)-(\d\d)T(\d\d):(\d\d):(\d\d)\.(\d{3})Z")
_EPOCH = datetime.datetime(1970, 1, 1, tzinfo=datetime.timezone.utc)
_I64_MIN, _I64_MAX = -(1 << 63), (1 << 63) - 1
_WALL = ("publish_to_engine_ms", "engine_to_record_ms", "queue_wait_ms", "end_to_end_ms")
_STAGES = ("lookup_ns", "http_ns", "persist_ns", "commit_ns", "total_ns")
METRICS = _WALL + _STAGES
_STATS = ("p50", "p95", "p99", "max")


class RunRejected(Exception):
    pass


def wrap_i64(x: int) -> int:
    """Java long arithmetic: the difference of two nanoTime-based values stays right across a wrap."""
    return (x + (1 << 63)) % (1 << 64) - (1 << 63)


def nearest_rank(ordered: List[int], percent: int) -> int:
    return ordered[max(1, (percent * len(ordered) + 99) // 100) - 1]


def _i64(text: str, what: str) -> int:
    if not _INT.fullmatch(text) or not _I64_MIN <= int(text) <= _I64_MAX:
        raise RunRejected(f"{what}: not a signed 64-bit integer: {text!r}")
    return int(text)


def epoch_ms(text: Any, what: str) -> int:
    m = _TS.fullmatch(text) if isinstance(text, str) else None
    if not m:
        raise RunRejected(f"{what}: not a YYYY-MM-DDTHH:MM:SS.sssZ timestamp: {text!r}")
    y, mo, d, h, mi, s, ms = (int(g) for g in m.groups())
    try:
        t = datetime.datetime(y, mo, d, h, mi, s, ms * 1000, tzinfo=datetime.timezone.utc)
    except ValueError as e:
        raise RunRejected(f"{what}: {e}") from None
    return (t - _EPOCH) // datetime.timedelta(milliseconds=1)


def _sha256(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def _values(path: Path, label: str):
    """(offset, decoded value) for each dump line; offsets must run 0, 1, 2, ..."""
    with open(path, "rb") as f:
        for i, line in enumerate(f):
            try:
                rec = json.loads(line.decode("utf-8"))
                offset, value = rec["offset"], json.loads(rec["value"])
                tid = value["transaction_id"]
            except (ValueError, KeyError, TypeError) as e:
                raise RunRejected(f"{label} line {i + 1}: not a usable dump record ({type(e).__name__})") from None
            if offset != i:
                raise RunRejected(f"{label} line {i + 1}: expected offset {i}, got {offset}")
            yield offset, tid, value


def read_timing(path: Path, expected: int) -> List[Dict[str, int]]:
    lines = Path(path).read_text(encoding="utf-8").split("\n")
    if lines and lines[-1] == "":
        lines.pop()
    if not lines or lines[0] != HEADER:
        raise RunRejected("timing CSV: unexpected header")
    if len(lines) - 1 != expected:
        raise RunRejected(f"timing CSV: {len(lines) - 1} rows, expected {expected}")
    names = HEADER.split(",")
    rows = []
    for i, line in enumerate(lines[1:]):
        cells = line.split(",")
        if len(cells) != len(names):
            raise RunRejected(f"timing CSV row {i + 1}: {len(cells)} fields")
        raw = dict(zip(names, cells))
        if raw.pop("record_timestamp_type") != "CREATE_TIME":
            raise RunRejected(f"timing CSV row {i + 1}: record timestamp is not CREATE_TIME")
        row = {k: _i64(v, f"timing CSV row {i + 1} {k}") for k, v in raw.items()}
        if row["offset"] != i:
            raise RunRejected(f"timing CSV row {i + 1}: expected offset {i}, got {row['offset']}")
        if rows and wrap_i64(row["commit_elapsed_ns"] - rows[-1]["commit_elapsed_ns"]) <= 0:
            raise RunRejected(f"timing CSV row {i + 1}: commit_elapsed_ns did not increase")
        rows.append(row)
    return rows


def read_log(path: Path) -> str:
    """Windows PowerShell 5.1 writes Tee-Object/redirect output as UTF-16 with a BOM."""
    data = Path(path).read_bytes()
    if data.startswith((b"\xff\xfe", b"\xfe\xff")):
        return data.decode("utf-16")
    return data.decode("utf-8-sig", errors="replace")


def check_scorer_log(text: str, expected: int) -> None:
    for marker, want in (
        ("scoring summary:", {"consumed": expected, "committed": expected, "fast_path": 0, "skipped_422": 0,
                              "retries": 0, "stop_reason": "none", "exit_code": 0}),
        ("stage timing: rows_written=", {"rows_written": expected, "complete": "yes"}),
    ):
        found = [ln for ln in text.splitlines() if marker in ln]
        if len(found) != 1:
            raise RunRejected(f"scorer log: expected one '{marker}' line, found {len(found)}")
        fields = dict(re.findall(r"(\w+)=(\S+)", found[0][found[0].index(marker):]))
        for key, value in want.items():
            if fields.get(key) != str(value):
                raise RunRejected(f"scorer log: {key}={fields.get(key)}, required {value}")


def analyze_run(events: Path, features: Path, timing_csv: Path, scorer_log: Path, condition: str,
                warmup: int = 5000, measured: int = 20000, saturation_window: int = 5000) -> Dict[str, Any]:
    if condition not in CONDITIONS:
        raise RunRejected(f"unknown condition {condition}")
    if warmup < 1 or measured < 1 or not 1 <= saturation_window <= measured:
        raise RunRejected("need warmup >= 1, measured >= 1 and 1 <= saturation window <= measured")
    total = warmup + measured
    check_scorer_log(read_log(scorer_log), total)
    rows = read_timing(timing_csv, total)

    vectors: List[tuple] = []
    for offset, tid, value in _values(features, "features dump"):
        if offset >= total:
            break
        vectors.append((tid, epoch_ms(value.get("computed_at_utc"), f"features offset {offset} computed_at_utc")))
    if len(vectors) < total:
        raise RunRejected(f"features dump: {len(vectors)} records, need {total}")
    wanted = {tid for tid, _ in vectors}
    if len(wanted) != total:
        raise RunRejected("features dump: duplicate transaction_id")
    published: Dict[Any, int] = {}
    for offset, tid, value in _values(events, "events dump"):
        if tid in wanted:
            if tid in published:
                raise RunRejected(f"events dump: duplicate transaction_id at offset {offset}")
            published[tid] = epoch_ms(value.get("event_published_at_utc"),
                                      f"events offset {offset} event_published_at_utc")
    if len(published) != total:
        raise RunRejected(f"events dump: {total - len(published)} scored transactions have no event")

    series: Dict[str, List[int]] = {name: [] for name in METRICS}
    for row, (tid, computed) in zip(rows[warmup:], vectors[warmup:]):
        series["publish_to_engine_ms"].append(computed - published[tid])
        series["engine_to_record_ms"].append(row["record_timestamp_ms"] - computed)
        series["queue_wait_ms"].append(row["receive_epoch_ms"] - row["record_timestamp_ms"])
        series["end_to_end_ms"].append(row["commit_return_epoch_ms"] - published[tid])
        for name in _STAGES:
            series[name].append(row[name])

    metrics = {}
    for name, values in series.items():
        ordered = sorted(values)
        metrics[name] = {"p50": nearest_rank(ordered, 50), "p95": nearest_rank(ordered, 95),
                         "p99": nearest_rank(ordered, 99), "max": ordered[-1]}
        if name in _WALL:
            metrics[name]["negative_count"] = sum(1 for v in ordered if v < 0)

    elapsed_ns = wrap_i64(rows[total - 1]["commit_elapsed_ns"] - rows[warmup - 1]["commit_elapsed_ns"])
    waits = series["queue_wait_ms"]
    first = nearest_rank(sorted(waits[:saturation_window]), 50)
    last = nearest_rank(sorted(waits[-saturation_window:]), 50)
    return {
        "schema": RUN_SCHEMA, "condition": condition, "warmup": warmup, "measured": measured,
        "window_elapsed_ns": elapsed_ns, "throughput_records_per_sec": measured * 1e9 / elapsed_ns,
        "metrics": metrics,
        "saturation": {"window": saturation_window, "first_median_queue_wait_ms": first,
                       "last_median_queue_wait_ms": last, "saturated": last > 2 * first and last > 50},
        "inputs": {key: {"file": Path(p).name, "sha256": _sha256(p)} for key, p in
                   (("events", events), ("features", features), ("timing_csv", timing_csv),
                    ("scorer_log", scorer_log))},
    }


def summarize(runs: List[Dict[str, Any]], expected_runs: int = 3) -> Dict[str, Any]:
    if expected_runs < 1 or expected_runs % 2 == 0:
        raise RunRejected("--expected-runs must be odd")
    if len(runs) != expected_runs:
        raise RunRejected(f"got {len(runs)} runs, expected {expected_runs}")
    if any(r.get("schema") != RUN_SCHEMA for r in runs):
        raise RunRejected("not a run report")
    for key in ("condition", "warmup", "measured"):
        if len({r[key] for r in runs}) != 1:
            raise RunRejected(f"runs disagree on {key}")
    if len({r["saturation"]["window"] for r in runs}) != 1:
        raise RunRejected("runs disagree on saturation window")
    if len({r["inputs"]["timing_csv"]["sha256"] for r in runs}) != len(runs):
        raise RunRejected("the same timing CSV appears in more than one run")

    def median(values: list):
        return sorted(values)[len(values) // 2]

    rate = median([r["throughput_records_per_sec"] for r in runs])
    out = {
        "schema": SUMMARY_SCHEMA, "condition": runs[0]["condition"], "runs": len(runs),
        "warmup": runs[0]["warmup"], "measured": runs[0]["measured"],
        "throughput_records_per_sec_median": rate,
        "throughput_records_per_sec_per_run": [r["throughput_records_per_sec"] for r in runs],
        "metrics_median_of_runs": {m: {s: median([r["metrics"][m][s] for r in runs]) for s in _STATS}
                                   for m in METRICS},
        "saturated_runs": sum(1 for r in runs if r["saturation"]["saturated"]),
    }
    if out["condition"] == "throughput":
        out["paced_rates_records_per_sec"] = {"paced50": int(rate * 5 // 10), "paced80": int(rate * 8 // 10)}
    return out


def _emit(report: Dict[str, Any], out: Path) -> None:
    text = json.dumps(report, indent=2, sort_keys=True) + "\n"
    with open(out, "x", encoding="utf-8", newline="\n") as f:  # never overwrites a recorded result
        f.write(text)
    print(text, end="")


def main(argv: Optional[list] = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="command", required=True)
    run = sub.add_parser("run")
    run.add_argument("--condition", choices=CONDITIONS, required=True)
    for name in ("--events", "--features", "--timing-csv", "--scorer-log", "--out"):
        run.add_argument(name, type=Path, required=True)
    run.add_argument("--warmup", type=int, default=5000)
    run.add_argument("--measured", type=int, default=20000)
    run.add_argument("--saturation-window", type=int, default=5000)
    total = sub.add_parser("summarize")
    total.add_argument("reports", type=Path, nargs="+")
    total.add_argument("--out", type=Path, required=True)
    total.add_argument("--expected-runs", type=int, default=3)
    a = ap.parse_args(argv)
    try:
        if a.command == "run":
            report = analyze_run(a.events, a.features, a.timing_csv, a.scorer_log, a.condition,
                                 a.warmup, a.measured, a.saturation_window)
        else:
            report = summarize([json.loads(p.read_text(encoding="utf-8")) for p in a.reports], a.expected_runs)
        _emit(report, a.out)
    except (RunRejected, OSError, ValueError, KeyError, TypeError) as e:
        print(f"REJECTED: {type(e).__name__}: {e}", file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main())
