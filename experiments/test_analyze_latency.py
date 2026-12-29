"""Tests for analyze_latency.py on synthetic inputs.

    python -B -m unittest experiments/test_analyze_latency.py -v      (from the repo root)
"""
from __future__ import annotations

import contextlib
import datetime
import importlib.util
import io
import json
import re
import tempfile
import unittest
from pathlib import Path

_SPEC = importlib.util.spec_from_file_location("al", Path(__file__).with_name("analyze_latency.py"))
al = importlib.util.module_from_spec(_SPEC)
_SPEC.loader.exec_module(al)  # type: ignore[union-attr]

BASE_MS = 1_790_000_000_000
WARMUP, MEASURED, WINDOW = 2, 8, 4
TOTAL = WARMUP + MEASURED


def stamp(ms):
    t = datetime.datetime(1970, 1, 1) + datetime.timedelta(milliseconds=ms)
    return t.strftime("%Y-%m-%dT%H:%M:%S.") + f"{ms % 1000:03d}Z"


def dump(path, values):
    path.write_text("".join(json.dumps({"offset": i, "partition": 0, "value": json.dumps(v)}) + "\n"
                            for i, v in enumerate(values)), encoding="utf-8")


def log_text(**override):
    f = dict(consumed=TOTAL, committed=TOTAL, fast_path=0, skipped_422=0, retries=0, stop_reason="none",
             exit_code=0, rows_written=TOTAL, complete="yes")
    f.update(override)
    return ("INFO x : scoring summary: consumed={consumed} scored={consumed} inserted={consumed} "
            "fast_path={fast_path} skipped_422={skipped_422} retries={retries} committed={committed} "
            "stop_reason={stop_reason} exit_code={exit_code}\n"
            "INFO y : stage timing: rows_written={rows_written} complete={complete}\n").format(**f)


class AnalyzeLatencyTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.dir = Path(tmp.name)
        self.events = self.dir / "events.jsonl"
        self.features = self.dir / "features.jsonl"
        self.csv = self.dir / "timing.csv"
        self.log = self.dir / "scorer.log"
        self.log.write_text(log_text(), encoding="utf-8")
        dump(self.events, [{"transaction_id": 100 + i, "event_published_at_utc": stamp(BASE_MS + i)}
                           for i in range(TOTAL)])
        dump(self.features, [{"transaction_id": 100 + i, "computed_at_utc": stamp(BASE_MS + i + 3)}
                             for i in range(TOTAL)])
        self.rows = []
        for i in range(TOTAL):
            record = BASE_MS + i + 2  # one ms BEFORE computed_at: a real quantisation effect, kept as -1
            self.rows.append({"offset": i, "record_timestamp_ms": record, "record_timestamp_type": "CREATE_TIME",
                              "receive_epoch_ms": record + 10, "lookup_ns": 1, "http_ns": 100 + i,
                              "persist_ns": 3, "commit_ns": 4, "total_ns": 200 + i,
                              # wall clock deliberately jumps backwards; throughput must not notice
                              "commit_return_epoch_ms": BASE_MS + 1000 - i * 7,
                              "commit_elapsed_ns": 1_000_000 * (i + 1)})

    def analyze(self, **kw):
        names = al.HEADER.split(",")
        self.csv.write_text(al.HEADER + "\n" + "".join(
            ",".join(str(r[n]) for n in names) + "\n" for r in self.rows), encoding="utf-8")
        args = dict(condition="throughput", warmup=WARMUP, measured=MEASURED, saturation_window=WINDOW)
        args.update(kw)
        return al.analyze_run(self.events, self.features, self.csv, self.log, **args)

    def test_header_matches_the_java_writer(self):
        java = (Path(__file__).resolve().parents[1] / "services/transaction-gateway-java/src/main/java/com/"
                "frauddetection/gateway/timing/StageTiming.java").read_text(encoding="utf-8")
        declared = re.search(r"String HEADER =(.*?);", java, re.S).group(1)
        self.assertEqual("".join(re.findall(r'"([^"]*)"', declared)), al.HEADER)

    def test_nearest_rank(self):
        values = list(range(1, 201))
        self.assertEqual([al.nearest_rank(values, p) for p in (50, 95, 99)], [100, 190, 198])
        self.assertEqual(al.nearest_rank([7], 50), 7)
        self.assertEqual(al.nearest_rank([1, 2, 3], 50), 2)

    def test_throughput_metrics_and_negative_deltas(self):
        report = self.analyze()
        self.assertEqual(report["window_elapsed_ns"], 8_000_000)
        self.assertAlmostEqual(report["throughput_records_per_sec"], 1000.0)
        m = report["metrics"]
        self.assertEqual(m["engine_to_record_ms"],
                         {"p50": -1, "p95": -1, "p99": -1, "max": -1, "negative_count": MEASURED})
        self.assertEqual(m["publish_to_engine_ms"]["max"], 3)
        self.assertEqual(m["queue_wait_ms"]["p50"], 10)
        self.assertEqual(m["http_ns"], {"p50": 105, "p95": 109, "p99": 109, "max": 109})  # warm-up excluded
        self.assertNotIn(str(self.dir), json.dumps(report))

    def test_commit_elapsed_across_signed_64_bit_wrap(self):
        for i, row in enumerate(self.rows):
            row["commit_elapsed_ns"] = al.wrap_i64((1 << 63) - 3_000_000 + 1_000_000 * i)
        self.assertLess(self.rows[-1]["commit_elapsed_ns"], 0)
        self.assertEqual(self.analyze()["window_elapsed_ns"], 8_000_000)

    def test_saturation_flag_keeps_the_run(self):
        for row in self.rows[-WINDOW:]:
            row["receive_epoch_ms"] += 500
        s = self.analyze()["saturation"]
        self.assertEqual((s["first_median_queue_wait_ms"], s["last_median_queue_wait_ms"], s["saturated"]),
                         (10, 510, True))

    def test_growth_below_50_ms_is_not_saturation(self):
        for row in self.rows[-WINDOW:]:
            row["receive_epoch_ms"] += 30
        self.assertFalse(self.analyze()["saturation"]["saturated"])

    def test_utf16_log_from_windows_powershell(self):
        self.log.write_bytes(log_text().replace("\n", "\r\n").encode("utf-16"))
        self.assertEqual(self.analyze()["measured"], MEASURED)

    def test_bad_scorer_logs_are_rejected(self):
        for override in ({"complete": "no"}, {"rows_written": TOTAL - 1}, {"committed": TOTAL + 1},
                         {"retries": 1}, {"skipped_422": 1}, {"fast_path": 1}, {"stop_reason": "x"},
                         {"exit_code": 1}):
            with self.subTest(override):
                self.log.write_text(log_text(**override), encoding="utf-8")
                with self.assertRaises(al.RunRejected):
                    self.analyze()

    def test_bad_timing_rows_are_rejected(self):
        for key, bad in (("record_timestamp_type", "LOG_APPEND_TIME"), ("lookup_ns", ""), ("offset", 7),
                         ("commit_elapsed_ns", 1), ("total_ns", 1 << 63), ("http_ns", "1.5")):
            with self.subTest(key):
                saved = self.rows[3][key]
                self.rows[3][key] = bad
                with self.assertRaises(al.RunRejected):
                    self.analyze()
                self.rows[3][key] = saved

    def test_missing_event_is_rejected(self):
        dump(self.events, [{"transaction_id": 100 + i, "event_published_at_utc": stamp(BASE_MS)}
                           for i in range(TOTAL - 1)])
        with self.assertRaisesRegex(al.RunRejected, "no event"):
            self.analyze()

    def test_summary_takes_medians_and_derives_paced_rates(self):
        runs = []
        for step, extra in ((1_000_000, 0), (2_000_000, 50), (4_000_000, 20)):
            for i, row in enumerate(self.rows):
                row["commit_elapsed_ns"] = step * (i + 1)
                row["http_ns"] = 100 + i + extra
            runs.append(self.analyze())
        s = al.summarize(runs)
        self.assertAlmostEqual(s["throughput_records_per_sec_median"], 500.0)
        self.assertEqual(s["paced_rates_records_per_sec"], {"paced50": 250, "paced80": 400})
        self.assertEqual(s["metrics_median_of_runs"]["http_ns"]["max"], 129)
        for bad in (runs[:2], [runs[0]] * 3, [runs[0], runs[1], dict(runs[2], condition="paced50")]):
            with self.assertRaises(al.RunRejected):
                al.summarize(bad)

    def test_cli_never_overwrites_a_result(self):
        self.analyze()
        out = self.dir / "run.json"
        args = ["run", "--condition", "throughput", "--events", str(self.events), "--features",
                str(self.features), "--timing-csv", str(self.csv), "--scorer-log", str(self.log),
                "--out", str(out), "--warmup", "2", "--measured", "8", "--saturation-window", "4"]
        with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
            self.assertEqual(al.main(args), 0)
            self.assertEqual(al.main(args), 2)


if __name__ == "__main__":
    unittest.main()
