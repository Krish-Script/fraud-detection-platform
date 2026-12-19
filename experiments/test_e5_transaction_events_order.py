"""Logic tests for e5_transaction_events_order.py with a fake reader and a SYNTHETIC CSV (no Kafka needed).

    python -B -m unittest experiments/test_e5_transaction_events_order.py -v      (from the repo root)
"""
from __future__ import annotations

import csv
import hashlib
import importlib.util
import json
import re
import struct
import sys
import tempfile
import unittest
from unittest import mock
from pathlib import Path

HERE = Path(__file__).resolve().parent


def _load(name, fname):
    spec = importlib.util.spec_from_file_location(name, HERE / fname)
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


e5 = _load("e5", "e5_transaction_events_order.py")
dtj_test = _load("dtj_test_helpers", "test_dump_topic_jsonl.py")       # reuse FakeReader/host_path_hits
v = e5.v
FakeReader, topic_of, host_path_hits, enc = dtj_test.FakeReader, dtj_test.topic_of, dtj_test.host_path_hits, dtj_test.enc

HEADER = ["TransactionID", "TransactionDT", "TransactionAmt", "card1", "card2", "card3", "card4", "card5",
          "addr1", "addr2"]
T0 = 86_400


def csv_row(tid, dt):
    return [tid, dt, "10.0", "1000", "", "", "visa", "", "", ""]


def write_csv(path, rows, header=HEADER):
    with open(path, "w", encoding="utf-8", newline="") as f:
        w = csv.writer(f)
        w.writerow(header)
        w.writerows(rows)


def ev(tid, dt):
    return enc({"transaction_id": str(tid), "transaction_dt": dt})


# (id, dt): ties at dt=T0+10 (ids 50, 7, 300) and T0+20 (9, 10); csv order is already (dt, id)
ROWS = [(5, T0), (7, T0 + 10), (50, T0 + 10), (300, T0 + 10), (9, T0 + 20), (10, T0 + 20), (3, T0 + 30)]


def groups_const(names):
    return lambda: list(names)


class Base(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.dir = Path(self.tmp.name)
        self.csv = self.dir / "train_transaction.csv"
        write_csv(self.csv, [csv_row(t, d) for t, d in ROWS])

    def tearDown(self):
        self.tmp.cleanup()

    def go(self, stream=None, cap=(), groups=None, full=None, prefix=None, suffix=None, expected=7, csv_rows=None):
        stream = ROWS if stream is None else stream
        rd = FakeReader({"transaction.events": topic_of([ev(t, d) for t, d in stream])})
        rows = e5.load_train_rows(self.csv) if csv_rows is None else csv_rows
        rep = e5.run(rd, groups or groups_const(["g1"]), rows, list(cap), topic="transaction.events",
                     expected_count=expected, full=full, prefix=prefix, suffix=suffix)
        return rep, rd


def fp(stream, topic="transaction.events"):
    h = hashlib.sha256(b"kafka-topic-fingerprint/v1\n" + topic.encode() + b"\n")
    for i, (t, d) in enumerate(stream):
        val = ev(t, d)
        h.update(struct.pack(">iqI", 0, i, len(val)) + val)
    h.update(b"END" + struct.pack(">q", len(stream)))
    return h.hexdigest()


class OrderTests(Base):
    def test_matching_order_passes_and_reports_everything(self):
        rep, rd = self.go(cap=["7", "50", "300", "9"])
        oa = rep["order_analysis"]
        self.assertTrue(oa["dt_non_decreasing"] and oa["ids_ascending_within_equal_dt_groups"])
        self.assertTrue(oa["equals_dt_id_order_of_csv_train"] and oa["equals_raw_csv_order"])
        self.assertEqual(oa["tie_groups"]["equal_dt_groups_with_more_than_one_row"], 2)
        self.assertEqual(oa["tie_groups"]["largest_group"], 3)
        cap = {r["transaction_id"]: r for r in oa["cap_boundary_train_rows"]["rows"]}
        self.assertEqual((cap["50"]["equal_dt_group_size"], cap["50"]["rank_in_group_by_stream_order"],
                          cap["50"]["rank_in_group_by_numeric_id"]), (3, 1, 1))
        self.assertTrue(oa["cap_boundary_train_rows"]["stream_rank_equals_numeric_rank_for_all"])
        self.assertTrue(rep["verdict"]["overall_pass"])
        self.assertEqual(rep["observed_fingerprint_sha256"], fp(ROWS))
        self.assertEqual(rep["scan"]["fingerprint_pre_scan"], rep["scan"]["fingerprint_post_scan"])
        self.assertLessEqual(set(rd.calls), {"partitions", "watermarks", "read"})

    def test_tie_order_violation_detected(self):
        stream = [ROWS[0], ROWS[1], ROWS[3], ROWS[2]] + ROWS[4:]           # 300 before 50 inside one dt group
        rep, _ = self.go(stream=stream, cap=["50", "300"])
        oa = rep["order_analysis"]
        self.assertTrue(oa["dt_non_decreasing"])
        self.assertFalse(oa["ids_ascending_within_equal_dt_groups"])
        self.assertFalse(oa["equals_dt_id_order_of_csv_train"])
        self.assertEqual(oa["dt_id_order_first_difference"]["position"], 2)
        self.assertFalse(oa["cap_boundary_train_rows"]["stream_rank_equals_numeric_rank_for_all"])
        self.assertFalse(rep["verdict"]["overall_pass"])

    def test_dt_decrease_detected(self):
        stream = ROWS[:3] + [ROWS[4], ROWS[3]] + ROWS[5:]
        rep, _ = self.go(stream=stream)
        oa = rep["order_analysis"]
        self.assertFalse(oa["dt_non_decreasing"])
        self.assertEqual(oa["dt_decreases"]["count"], 1)
        self.assertFalse(rep["verdict"]["overall_pass"])

    def test_csv_order_differing_from_dt_id_is_reported_separately(self):
        write_csv(self.csv, [csv_row(t, d) for t, d in [ROWS[0], ROWS[1], ROWS[3], ROWS[2]] + ROWS[4:]])  # csv: 300 before 50
        rep, _ = self.go()                                                  # topic is (dt, id) order
        oa = rep["order_analysis"]
        self.assertTrue(oa["equals_dt_id_order_of_csv_train"])
        self.assertFalse(oa["equals_raw_csv_order"])
        self.assertFalse(oa["raw_csv_order_equals_dt_id_order"])
        self.assertTrue(rep["verdict"]["overall_pass"])

    def test_csv_not_dt_sorted_is_reported_not_crashed(self):
        write_csv(self.csv, [csv_row(t, d) for t, d in reversed(ROWS)])
        rep, _ = self.go()
        oa = rep["order_analysis"]
        self.assertIsNone(oa["equals_raw_csv_order"])
        self.assertIn("non-decreasing", oa["raw_csv_order_error"])

    def test_missing_extra_and_duplicate_ids(self):
        rep, _ = self.go(stream=ROWS[:-1] + [(999, T0 + 40)], expected=7)
        s = rep["order_analysis"]["id_set_vs_csv_train"]
        self.assertEqual((s["missing_from_topic"], s["extra_in_topic"], s["missing_first"], s["extra_first"]),
                         (1, 1, ["3"], ["999"]))
        self.assertFalse(rep["verdict"]["overall_pass"])
        rep, _ = self.go(stream=ROWS + [ROWS[-1]], expected=8)
        self.assertEqual(rep["order_analysis"]["duplicate_ids"]["count"], 1)
        self.assertFalse(rep["verdict"]["overall_pass"])

    def test_count_mismatch_fails_verdict(self):
        rep, _ = self.go(expected=8)
        self.assertFalse(rep["verdict"]["count_matches_expected"])
        self.assertFalse(rep["verdict"]["overall_pass"])

    def test_malformed_records_skip_analysis(self):
        for bad in ({"transaction_id": "007", "transaction_dt": 5}, {"transaction_id": "1", "transaction_dt": "5"},
                    {"transaction_id": "1"}):
            with self.subTest(bad=bad):
                rd = FakeReader({"transaction.events": topic_of([enc(bad)])})
                rep = e5.run(rd, groups_const([]), e5.load_train_rows(self.csv), [], topic="transaction.events",
                             expected_count=1, full=None, prefix=None, suffix=None)
                self.assertFalse(rep["verdict"]["overall_pass"])
                self.assertEqual(rep["order_analysis"]["malformed_id_or_dt_count"], 1)

    def test_unavailable_broker_or_topic_stops(self):
        def boom():
            raise RuntimeError("timed out")
        rd = FakeReader({"transaction.events": topic_of([ev(*ROWS[0])])})
        with self.assertRaisesRegex(e5.E5Error, "not reachable"):
            e5.run(rd, boom, e5.load_train_rows(self.csv), [], topic="transaction.events", expected_count=1,
                   full=None, prefix=None, suffix=None)
        self.assertEqual(rd.calls, [])                                     # nothing was read
        with self.assertRaisesRegex(e5.E5Error, "cannot scan"):
            e5.run(FakeReader({}), groups_const([]), e5.load_train_rows(self.csv), [], topic="transaction.events",
                   expected_count=1, full=None, prefix=None, suffix=None)

    def test_consumer_group_list_change_invalidates_scan(self):
        seq = iter([["a"], ["a", "validate-kafka-replay-v2-ro-xyz"]])
        rep, _ = self.go(groups=lambda: next(seq))
        self.assertFalse(rep["consumer_groups"]["unchanged"])
        self.assertFalse(rep["verdict"]["scan_valid"])
        self.assertIn("skipped", rep["order_analysis"])
        self.assertFalse(rep["verdict"]["overall_pass"])

    def test_unstable_topic_between_scans_invalidates(self):
        topics = {"transaction.events": topic_of([ev(t, d) for t, d in ROWS])}
        reads = {"n": 0}

        def mutate(n):
            reads["n"] = n
            if n == 2:
                recs = list(topics["transaction.events"][0]["recs"])
                recs[1] = (1, ev(7, T0 + 11))
                topics["transaction.events"][0]["recs"] = recs
        rd = FakeReader(topics, on_read=mutate)
        rep = e5.run(rd, groups_const([]), e5.load_train_rows(self.csv), [], topic="transaction.events",
                     expected_count=7, full=None, prefix=None, suffix=None)
        self.assertFalse(rep["scan"]["pre_equals_post"])
        self.assertFalse(rep["verdict"]["scan_valid"])
        self.assertFalse(rep["verdict"]["overall_pass"])

    def test_multi_partition_topic_not_analysed(self):
        t = topic_of([ev(*r) for r in ROWS])
        rd = FakeReader({"transaction.events": {0: t[0], 1: t[0]}})
        rep = e5.run(rd, groups_const([]), e5.load_train_rows(self.csv), [], topic="transaction.events",
                     expected_count=7, full=None, prefix=None, suffix=None)
        self.assertFalse(rep["verdict"]["scan_valid"])


class FingerprintExpectationTests(Base):
    def test_full_match_and_mismatch(self):
        want = fp(ROWS)
        rep, _ = self.go(full=want)
        c = rep["fingerprint_2026_11_04"]
        self.assertEqual((c["kind"], c["full_match"], c["matched"]), ("full", True, True))
        self.assertIn("FULL 64-hex match", c["claim"])
        self.assertTrue(rep["verdict"]["overall_pass"])
        rep, _ = self.go(full="0" * 64)
        self.assertFalse(rep["fingerprint_2026_11_04"]["matched"])
        self.assertFalse(rep["verdict"]["overall_pass"])
        self.assertEqual(rep["verdict"]["fingerprint_2026_11_04_check"], "mismatch")

    def test_prefix_suffix_match_is_labelled_partial_never_full(self):
        want = fp(ROWS)
        rep, _ = self.go(prefix=want[:8], suffix=want[-4:])
        c = rep["fingerprint_2026_11_04"]
        self.assertEqual((c["kind"], c["matched"], c["prefix_match"], c["suffix_match"]),
                         ("prefix_suffix", True, True, True))
        self.assertIsNone(c["full_match"])
        self.assertIn("PARTIAL match only (12 of 64", c["claim"])
        self.assertIn("does not establish", c["claim"])
        self.assertEqual(rep["verdict"]["fingerprint_2026_11_04_check"], "matched_prefix_suffix")
        self.assertEqual(rep["observed_fingerprint_sha256"], want)         # the full digest is always recorded

    def test_prefix_only_suffix_only_and_partial_mismatch(self):
        want = fp(ROWS)
        self.assertEqual(self.go(prefix=want[:8])[0]["fingerprint_2026_11_04"]["kind"], "prefix")
        self.assertEqual(self.go(suffix=want[-4:])[0]["fingerprint_2026_11_04"]["kind"], "suffix")
        bad_suffix = "0000" if not want.endswith("0000") else "1111"
        rep, _ = self.go(prefix=want[:8], suffix=bad_suffix)
        c = rep["fingerprint_2026_11_04"]
        self.assertEqual((c["prefix_match"], c["suffix_match"], c["matched"]), (True, False, False))
        self.assertFalse(rep["verdict"]["overall_pass"])

    def test_prefix_mismatch_alone_is_a_mismatch_even_when_the_suffix_matches(self):
        want = fp(ROWS)
        bad_prefix = "00000000" if not want.startswith("00000000") else "11111111"
        rep, _ = self.go(prefix=bad_prefix, suffix=want[-4:])
        c = rep["fingerprint_2026_11_04"]
        self.assertEqual((c["prefix_match"], c["suffix_match"], c["matched"]), (False, True, False))
        self.assertFalse(rep["verdict"]["overall_pass"])
        self.assertEqual(rep["verdict"]["fingerprint_2026_11_04_check"], "mismatch")

    def test_no_expectation_claims_nothing(self):
        rep, _ = self.go()
        c = rep["fingerprint_2026_11_04"]
        self.assertFalse(c["requested"])
        self.assertIn("nothing is claimed", c["claim"])
        self.assertIsNone(rep["verdict"]["fingerprint_2026_11_04_check"])

    def test_bad_flag_formats_rejected_before_any_kafka_call(self):
        for kw in ({"full": "ab" * 31}, {"full": "AB" * 32}, {"full": "db290ebb"}, {"prefix": "xyz1"},
                   {"prefix": "abc"}, {"suffix": "A460"}, {"suffix": "a" * 64}):
            with self.subTest(kw=kw):
                rd = FakeReader({"transaction.events": topic_of([ev(*ROWS[0])])})
                with self.assertRaises(e5.E5Error):
                    e5.run(rd, groups_const([]), e5.load_train_rows(self.csv), [], topic="transaction.events",
                           expected_count=1, full=kw.get("full"), prefix=kw.get("prefix"), suffix=kw.get("suffix"))
                self.assertEqual(rd.calls, [])

    def test_the_known_truncated_form_is_accepted_but_cannot_become_a_full_match(self):
        rep, _ = self.go(prefix="db290ebb", suffix="a460")                  # observed digest will not match; no guessing
        c = rep["fingerprint_2026_11_04"]
        self.assertEqual(c["kind"], "prefix_suffix")
        self.assertIsNone(c["full_match"])
        self.assertFalse(c["matched"])


class HygieneTests(Base):
    def test_csv_is_read_label_free(self):
        # no isFraud column at all, and a poisoned one: both load identically and never raise on the label
        write_csv(self.csv, [csv_row(t, d) for t, d in ROWS], header=HEADER)
        a = [r.transaction_id for r in e5.load_train_rows(self.csv)]
        write_csv(self.csv, [csv_row(t, d) + ["POISON-NOT-A-LABEL"] for t, d in ROWS], header=HEADER + ["isFraud"])
        b = [r.transaction_id for r in e5.load_train_rows(self.csv)]
        self.assertEqual(a, b)
        src = (HERE / "e5_transaction_events_order.py").read_text(encoding="utf-8")
        mentions = [ln for ln in src.splitlines() if "isFraud" in ln]
        self.assertTrue(mentions)
        self.assertTrue(all("never" in ln or "label-free" in ln for ln in mentions), mentions)   # prose only
        self.assertNotIn("DictReader", src)
        self.assertIsNone(re.search(r"^\s*import csv\s*$", src, re.M))   # the only CSV access is features.csv_loader

    def test_validation_and_holdout_rows_are_never_kept(self):
        rows = [csv_row(t, d) for t, d in ROWS] + [csv_row(8000001, 7_306_535), csv_row(8000002, 11_246_700)]
        write_csv(self.csv, rows)
        self.assertEqual(len(e5.load_train_rows(self.csv)), len(ROWS))

    def test_cap_ids_come_from_train_entries_only(self):
        led = self.dir / "fit.json"
        led.write_text(json.dumps({"features": {"diagnostics": {"cap_boundary_rows": [
            {"split": "TRAIN", "transaction_id": "7", "value_sensitive": True},
            {"split": "VALIDATION", "transaction_id": "3293164", "value_sensitive": True}]}}}), encoding="utf-8")
        self.assertEqual(e5.cap_ids_from_fit_ledger(led), ["7"])

    def test_report_json_has_no_host_paths_recursively(self):
        led = self.dir / "fit.json"
        led.write_text("{}", encoding="utf-8")
        rep, _ = self.go(cap=["7"], prefix="db290ebb", suffix="a460")
        rep["inputs"] = {"transactions_csv_file": self.csv.name, "cap_boundary_ledger_file": led.name,
                         "transactions_csv_sha256": e5._sha256_file(self.csv)}
        self.assertEqual(host_path_hits(rep, extra=(str(self.dir), self.dir.name)), [])

    def _stub_kafka(self, run_impl):
        """Replace everything that would touch a broker; main() must then behave purely from its own logic."""
        import types
        fake = types.ModuleType("confluent_kafka")
        fake.version = lambda: ("0.0.0", 0)
        fake.libversion = lambda: ("0.0.0", 0)

        class NoBroker:
            def __init__(self, *a, **k):
                pass

            def close(self):
                pass
        patches = [mock.patch.dict(sys.modules, {"confluent_kafka": fake}),
                   mock.patch.object(e5, "local_usernames", lambda: ["unit-test-user"]),
                   mock.patch.object(e5.v, "KafkaReader", NoBroker),
                   mock.patch.object(e5, "_admin_group_lister", lambda *a, **k: (lambda: [])),
                   mock.patch.object(e5, "run", run_impl)]
        for p in patches:
            p.start()
            self.addCleanup(p.stop)

    def test_main_refuses_an_existing_report_before_touching_kafka(self):
        def boom(*a, **k):
            raise AssertionError("must not reach Kafka when the report path already exists")
        self._stub_kafka(boom)
        out = self.dir / "r.json"
        out.write_text("keep", encoding="utf-8")
        self.assertEqual(e5.main(["--transactions", str(self.csv), "--report-json", str(out)]), 2)
        self.assertEqual(out.read_text(encoding="utf-8"), "keep")

    def test_main_never_overwrites_a_report_that_appears_during_the_run(self):
        out = self.dir / "r2.json"

        def run_and_race(*a, **k):
            out.write_text("SENTINEL", encoding="utf-8")           # created after main's own existence check
            return {"verdict": {"overall_pass": True}, "observed_fingerprint_sha256": "0" * 64,
                    "fingerprint_2026_11_04": {"claim": "x"}}
        self._stub_kafka(run_and_race)
        self.assertEqual(e5.main(["--transactions", str(self.csv), "--report-json", str(out)]), 2)
        self.assertEqual(out.read_text(encoding="utf-8"), "SENTINEL")

    def _main_with_report(self, extra, *, usernames=("unit-test-user",), raises=None, name="leak.json"):
        """Run main() with a stubbed broker whose report contains `extra`; returns (exit_code, report_path, stderr)."""
        import contextlib
        import io
        out = self.dir / name
        rep = {"verdict": {"overall_pass": True}, "observed_fingerprint_sha256": "ab" * 32,
               "fingerprint_2026_11_04": {"claim": "x"}, **extra}
        self._stub_kafka(lambda *a, **k: rep)

        def names():
            if raises:
                raise raises
            return list(usernames)
        err = io.StringIO()
        with mock.patch.object(e5, "local_usernames", names), contextlib.redirect_stderr(err), \
                contextlib.redirect_stdout(io.StringIO()):
            code = e5.main(["--transactions", str(self.csv), "--report-json", str(out)])
        return code, out, err.getvalue()

    def test_report_with_a_host_path_in_a_value_is_not_written(self):
        for i, bad in enumerate(["C:\\Users\\someone\\data\\x.csv", "D:/work/x", "\\\\server\\share\\x",
                                 "/home/someone/x", "/Users/someone/x", "/tmp/scratch/x", "see /var/log/x for details"]):
            with self.subTest(bad):
                code, out, err = self._main_with_report({"note": bad}, name=f"p{i}.json")
                self.assertEqual(code, 2)
                self.assertFalse(out.exists())
                self.assertIn("report NOT written", err)

    def test_report_with_a_host_path_in_a_key_or_nested_is_not_written(self):
        for i, extra in enumerate([{"C:\\Users\\someone": 1}, {"a": {"b": [1, {"c": "/home/someone/y"}]}},
                                   {"a": [["x", "D:\\z"]]}]):
            with self.subTest(i):
                code, out, _ = self._main_with_report(extra, name=f"n{i}.json")
                self.assertEqual(code, 2)
                self.assertFalse(out.exists())

    def test_report_with_the_local_username_is_not_written_including_short_names(self):
        for user, bad in [("zq-user", "run by zq-user today"), ("al", "owner: al"), ("AL", "path al/x"),
                          ("al", "(al)"), ("jo", "jo")]:
            with self.subTest((user, bad)):
                code, out, err = self._main_with_report({"note": bad}, usernames=[user], name=f"u{user}{len(bad)}.json")
                self.assertEqual(code, 2)
                self.assertFalse(out.exists())
                self.assertNotIn(bad, err)                 # the matched text is never echoed
        code, out, _ = self._main_with_report({"al": 1}, usernames=["al"], name="key.json")   # username as a KEY
        self.assertEqual(code, 2)
        self.assertFalse(out.exists())

    def test_username_matching_is_bounded_so_ordinary_words_do_not_refuse_the_write(self):
        code, out, _ = self._main_with_report({"note": "alphabet algorithm final", "k": "balance"}, usernames=["al"],
                                              name="ok.json")
        self.assertEqual(code, 0)
        self.assertTrue(out.exists())

    def test_a_username_that_cannot_be_determined_refuses_the_write(self):
        code, out, err = self._main_with_report({}, raises=e5.HygieneError("cannot determine the local username"),
                                                name="nouser.json")
        self.assertEqual(code, 2)
        self.assertFalse(out.exists())
        self.assertIn("report NOT written", err)

    def test_the_check_runs_on_the_final_report_including_the_inputs_block_main_adds(self):
        # main() adds inputs/tool after run(); a username hidden in the CSV's base name must still be caught
        import contextlib
        import io
        csv_named = self.dir / "train_transaction_zq-user.csv"
        csv_named.write_bytes(self.csv.read_bytes())
        out = self.dir / "late.json"
        self._stub_kafka(lambda *a, **k: {"verdict": {"overall_pass": True}, "observed_fingerprint_sha256": "ab" * 32,
                                          "fingerprint_2026_11_04": {"claim": "x"}})
        with mock.patch.object(e5, "local_usernames", lambda: ["zq-user"]), contextlib.redirect_stderr(io.StringIO()):
            code = e5.main(["--transactions", str(csv_named), "--report-json", str(out)])
        self.assertEqual(code, 2)
        self.assertFalse(out.exists())

    def test_main_writes_the_report_when_the_path_is_free(self):
        out = self.dir / "fresh" / "r3.json"
        self._stub_kafka(lambda *a, **k: {"verdict": {"overall_pass": True}, "observed_fingerprint_sha256": "0" * 64,
                                          "fingerprint_2026_11_04": {"claim": "x"}})
        self.assertEqual(e5.main(["--transactions", str(self.csv), "--report-json", str(out)]), 0)
        rep = json.loads(out.read_text(encoding="utf-8"))
        self.assertEqual(rep["inputs"]["transactions_csv_file"], self.csv.name)
        self.assertEqual(host_path_hits(rep, extra=(str(self.dir), self.dir.name)), [])


if __name__ == "__main__":
    unittest.main()
