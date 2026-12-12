"""Logic tests for validate_kafka_replay_v2.py using a fake reader (no Kafka needed).
Run:  python -B -m unittest test_validate_kafka_replay_v2 -v
These test the CHECK LOGIC and the fingerprint framing. They do NOT test the real Kafka
read path (KafkaReader) against a broker.
"""
import copy
import hashlib
import json
import os
import struct
import tempfile
import types
import unittest

import validate_kafka_replay_v2 as v


def wb(path, data):
    with open(path, "wb") as f:
        f.write(data)


def rb(path):
    with open(path, "rb") as f:
        return f.read()

N = 50
FTV = "freq-test-1"


def ev_in(i, dt=None, ident=None):
    return {"schema_version": "1.0.0", "event_id": "e%d" % i, "transaction_id": str(1000 + i),
            "transaction_dt": 100000 + i * 10 if dt is None else dt,
            "event_published_at_utc": "2026-01-01T00:00:00Z", "transaction_amt": 1.5, "card1": 1,
            "card2": None, "card3": None, "card5": None, "addr1": None, "addr2": None, "card4": None,
            "identity_metadata_present": (i % 3 == 0) if ident is None else ident}


def ev_out(i, ident=None):
    return {"schema_version": "1.0.0", "feature_contract_version": "1.8", "frequency_table_version": FTV,
            "transaction_id": str(1000 + i), "transaction_dt": 100000 + i * 10, "computed_at_utc": "x",
            "identity_info_present": (i % 3 == 0) if ident is None else ident}


def enc(o):
    return json.dumps(o, separators=(",", ":")).encode()


class FakeReader:
    def __init__(self, topics):
        self.t = topics  # topic -> {p: dict(lo, hi, hi2, lo2, recs=[(off, bytes|None)], fail=str|None)}

    def partitions(self, topic):
        if topic not in self.t:
            raise v.ReaderError("unknown topic")
        return sorted(self.t[topic])

    def watermarks(self, topic, p):
        d = self.t[topic][p]
        d["calls"] = d.get("calls", 0) + 1
        if d["calls"] == 1:
            return d["lo"], d["hi"]
        return d.get("lo2", d["lo"]), d.get("hi2", d["hi"])

    def read(self, topic, p, lo, hi):
        d = self.t[topic][p]
        for off, val in d["recs"]:
            yield off, val
        if d.get("fail"):
            raise v.ReaderError(d["fail"])


def part(records, **kw):
    recs = [(i, r) for i, r in enumerate(records)]
    d = {"lo": 0, "hi": len(recs), "recs": recs}
    d.update(kw)
    return {0: d}


class Base(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.art = os.path.join(self.tmp.name, "freq-test-1.json")
        self.meta = os.path.join(self.tmp.name, "freq-test-1.meta.json")
        self.art_obj = {"artifact_schema_version": "1.0.0", "feature_contract_version": "1.8",
                        "frequency_table_version": FTV, "n_train_rows": 1, "alpha": 1.0, "fields": {}}
        raw = enc(self.art_obj)
        wb(self.art, raw)
        self.sha = hashlib.sha256(raw).hexdigest()
        self.meta_obj = {"artifact_sha256": self.sha, "artifact_bytes": len(raw), "feature_contract_version": "1.8",
                         "frequency_table_version": FTV}
        wb(self.meta, enc(self.meta_obj))
        self._old = v.EXPECTED_ARTIFACT_SHA256
        v.EXPECTED_ARTIFACT_SHA256 = self.sha
        self.args = types.SimpleNamespace(
            input_topic="in", output_topic="out", expected_count=N, artifact=self.art, meta=self.meta,
            fingerprint_only=False, expect_fingerprint_input=None, expect_fingerprint_output=None, max_report=10)

    def tearDown(self):
        v.EXPECTED_ARTIFACT_SHA256 = self._old
        self.tmp.cleanup()

    def build(self, ins=None, outs=None, in_part=None, out_part=None):
        ins = ins if ins is not None else [enc(ev_in(i)) for i in range(N)]
        outs = outs if outs is not None else [enc(ev_out(i)) for i in range(N)]
        return FakeReader({"in": in_part or part(ins), "out": out_part or part(outs)})

    def go(self, reader, args=None):
        _, sin, sout, results = v.run(reader, args or self.args)
        return sin, sout, {r.code: r for r in results}

    def failing(self, res):
        return {i for i, ok, _ in res.items if not ok}


class Tests(Base):
    def test_all_pass(self):
        sin, sout, r = self.go(self.build())
        for code, res in r.items():
            self.assertTrue(res.ok, (code, [i for i in res.items if not i[1]]))

    def test_fingerprint_matches_independent_framing(self):
        sin, sout, _ = self.go(self.build())
        h = hashlib.sha256(b"kafka-topic-fingerprint/v1\n" + b"in\n")
        for i in range(N):
            val = enc(ev_in(i))
            h.update(struct.pack(">iqI", 0, i, len(val)) + val)
        h.update(b"END" + struct.pack(">q", N))
        self.assertEqual(sin.fingerprint, h.hexdigest())

    def test_fingerprint_changes_with_one_byte_and_is_repeatable(self):
        a = self.go(self.build())[0].fingerprint
        b = self.go(self.build())[0].fingerprint
        ins = [enc(ev_in(i)) for i in range(N)]
        ins[7] = ins[7].replace(b"1.5", b"1.6")
        c = self.go(self.build(ins=ins))[0].fingerprint
        self.assertEqual(a, b)
        self.assertNotEqual(a, c)

    def test_expected_fingerprint_item(self):
        fp = self.go(self.build())[0].fingerprint
        args = copy.copy(self.args)
        args.expect_fingerprint_input = fp
        args.expect_fingerprint_output = "0" * 64
        _, _, r = self.go(self.build(), args)
        self.assertEqual(self.failing(r["A"]), {"A10[out]"})

    def test_input_gap(self):
        ins = [enc(ev_in(i)) for i in range(N)]
        recs = [(i, x) for i, x in enumerate(ins) if i != 20]
        sin, sout, r = self.go(self.build(in_part={0: {"lo": 0, "hi": N, "recs": recs}}))
        self.assertTrue({"A5[in]", "A6[in]"} <= self.failing(r["A"]))

    def test_extra_record_beyond_end_offset(self):
        outs = [enc(ev_out(i)) for i in range(N)]
        recs = [(i, x) for i, x in enumerate(outs)] + [(N, enc(ev_out(1)))]
        _, _, r = self.go(self.build(out_part={0: {"lo": 0, "hi": N, "recs": recs}}))
        self.assertIn("A7[out]", self.failing(r["A"]))

    def test_watermark_moves_during_read(self):
        outs = [enc(ev_out(i)) for i in range(N)]
        _, _, r = self.go(self.build(out_part=part(outs, hi2=N + 1)))
        self.assertIn("A3[out]", self.failing(r["A"]))

    def test_nonzero_earliest(self):
        ins = [enc(ev_in(i)) for i in range(N)]
        recs = [(i + 5, x) for i, x in enumerate(ins)]
        _, _, r = self.go(self.build(in_part={0: {"lo": 5, "hi": N + 5, "recs": recs}}))
        self.assertIn("A2[in]", self.failing(r["A"]))

    def test_two_partitions_fails_a1(self):
        ip = part([enc(ev_in(i)) for i in range(N)])
        ip[1] = {"lo": 0, "hi": 0, "recs": []}
        _, _, r = self.go(self.build(in_part=ip))
        self.assertIn("A1[in]", self.failing(r["A"]))

    def test_output_has_more_than_expected(self):
        outs = [enc(ev_out(i)) for i in range(N)] + [enc(ev_out(3))]
        _, _, r = self.go(self.build(outs=outs))
        f = self.failing(r["A"])
        self.assertTrue({"A4[out]", "A5[out]"} <= f)
        self.assertIn("B4", self.failing(r["B"]))
        self.assertIn("B7", self.failing(r["B"]))

    def test_null_value(self):
        ins = [enc(ev_in(i)) for i in range(N)]
        ins[4] = None
        sin, _, r = self.go(self.build(ins=ins))
        self.assertIn("A6[in]", self.failing(r["A"]))
        self.assertIsNone(sin.fingerprint)

    def test_read_error_marks_incomplete(self):
        d = part([enc(ev_in(i)) for i in range(10)], hi=N, fail="timeout")
        sin, _, r = self.go(self.build(in_part=d))
        self.assertIn("A8[in]", self.failing(r["A"]))
        self.assertIn("B0", self.failing(r["B"]))
        self.assertIsNone(sin.fingerprint)

    def test_unreadable_topic_fails_not_skips(self):
        rd = FakeReader({"in": part([enc(ev_in(i)) for i in range(N)])})
        _, _, r = self.go(rd)
        self.assertFalse(r["A"].ok)
        self.assertFalse(r["B"].ok)
        self.assertFalse(r["D"].ok)
        self.assertFalse(r["F"].ok)

    def test_bad_json_and_dup_key_and_nan(self):
        for bad in (b"{not json", b'{"transaction_id":"1","transaction_id":"2"}', b'{"x": NaN}', b"\xff\xfe", b"[1]"):
            ins = [enc(ev_in(i)) for i in range(N)]
            ins[3] = bad
            sin, _, r = self.go(self.build(ins=ins))
            self.assertIn("A9[in]", self.failing(r["A"]), bad)

    def test_duplicate_input_id(self):
        ins = [enc(ev_in(i)) for i in range(N)]
        d = ev_in(5)
        d["transaction_id"] = "1004"
        ins[5] = enc(d)
        _, _, r = self.go(self.build(ins=ins))
        f = self.failing(r["B"])
        self.assertTrue({"B2", "B6", "B7"} <= f and "B5" not in f, f)  # 1005 now has no input -> unexpected

    def test_missing_and_unexpected_output_ids(self):
        outs = [enc(ev_out(i)) for i in range(N)]
        d = ev_out(9)
        d["transaction_id"] = "999999"
        outs[9] = enc(d)
        _, _, r = self.go(self.build(outs=outs))
        f = self.failing(r["B"])
        self.assertTrue({"B5", "B6", "B7"} <= f, f)
        self.assertEqual(r["B"].lists["missing"], ["1009"])
        self.assertEqual(r["B"].lists["unexpected"], ["999999"])

    def test_numeric_transaction_id_rejected(self):
        ins = [enc(ev_in(i)) for i in range(N)]
        d = ev_in(2)
        d["transaction_id"] = 1002
        ins[2] = enc(d)
        _, _, r = self.go(self.build(ins=ins))
        self.assertIn("B1", self.failing(r["B"]))

    def test_out_of_order_reports_offset_and_values(self):
        ins = [enc(ev_in(i)) for i in range(N)]
        ins[10] = enc(ev_in(10, dt=5))
        _, _, r = self.go(self.build(ins=ins))
        self.assertEqual(self.failing(r["C"]), {"C2"})
        text = [t for i, ok, t in r["C"].items if i == "C2"][0]
        self.assertIn("10: 9 100090 -> 5", text)

    def test_equal_dt_allowed(self):
        ins = [enc(ev_in(i)) for i in range(N)]
        ins[11] = enc(ev_in(11, dt=100000 + 10 * 10))
        _, _, r = self.go(self.build(ins=ins))
        self.assertTrue(r["C"].ok)

    def test_dt_types(self):
        for bad in (True, 1.5, "100"):
            ins = [enc(ev_in(i)) for i in range(N)]
            ins[3] = enc(ev_in(3, dt=bad))
            _, _, r = self.go(self.build(ins=ins))
            self.assertIn("C1", self.failing(r["C"]), bad)

    def test_identity_mismatch(self):
        outs = [enc(ev_out(i)) for i in range(N)]
        outs[6] = enc(ev_out(6, ident=not (6 % 3 == 0)))
        _, _, r = self.go(self.build(outs=outs))
        self.assertEqual(self.failing(r["D"]), {"D3"})

    def test_identity_wrong_source_or_type(self):
        ins = [enc(ev_in(i)) for i in range(N)]
        d = ev_in(1)
        del d["identity_metadata_present"]
        d["identity_info_present"] = True  # wrong-name field must NOT be accepted
        ins[1] = enc(d)
        _, _, r = self.go(self.build(ins=ins))
        self.assertIn("D1", self.failing(r["D"]))
        outs = [enc(ev_out(i)) for i in range(N)]
        outs[2] = enc(ev_out(2, ident=1))
        _, _, r = self.go(self.build(outs=outs))
        self.assertIn("D2", self.failing(r["D"]))

    def test_artifact_hash_mismatch_and_crlf(self):
        raw = rb(self.art) + b"\r\n"
        wb(self.art, raw)
        _, _, r = self.go(self.build())
        self.assertIn("E2", self.failing(r["E"]))
        self.assertIn("E4", self.failing(r["E"]))
        self.assertIn("F0", self.failing(r["F"]))
        txt = [t for i, ok, t in r["E"].items if i == "E2"][0]
        self.assertIn("CR_count=1", txt)

    def test_hash_is_of_raw_bytes_not_reserialised(self):
        raw = b'{ "artifact_schema_version" : "1.0.0",\n "feature_contract_version":"1.8","frequency_table_version":"freq-test-1"}'
        wb(self.art, raw)
        v.EXPECTED_ARTIFACT_SHA256 = hashlib.sha256(enc(json.loads(raw))).hexdigest()  # hash of re-serialised JSON
        _, _, r = self.go(self.build())
        self.assertIn("E2", self.failing(r["E"]))

    def test_missing_artifact_and_meta_fail(self):
        os.remove(self.art)
        os.remove(self.meta)
        _, _, r = self.go(self.build())
        self.assertTrue({"E1", "E2", "E3", "E4"} <= self.failing(r["E"]))
        self.assertFalse(r["F"].ok)

    def test_version_mismatches(self):
        outs = [enc(ev_out(i)) for i in range(N)]
        d = ev_out(8)
        d["frequency_table_version"] = "other"
        outs[8] = enc(d)
        d = ev_out(9)
        d["feature_contract_version"] = "1.7"
        outs[9] = enc(d)
        d = ev_out(10)
        d["schema_version"] = "2.0.0"
        outs[10] = enc(d)
        _, _, r = self.go(self.build(outs=outs))
        self.assertEqual(self.failing(r["F"]), {"F6", "F7", "F8"})

    def test_meta_version_disagrees(self):
        self.meta_obj["frequency_table_version"] = "different"
        wb(self.meta, enc(self.meta_obj))
        _, _, r = self.go(self.build())
        self.assertEqual(self.failing(r["F"]), {"F5"})

    def test_fingerprint_only_runs_a_only(self):
        args = copy.copy(self.args)
        args.fingerprint_only = True
        _, _, r = self.go(self.build(), args)
        self.assertEqual(list(r), ["A"])


if __name__ == "__main__":
    unittest.main()
