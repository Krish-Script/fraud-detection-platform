"""Logic tests for dump_topic_jsonl.py using a fake reader (no Kafka, no confluent-kafka needed).

    python -B -m unittest experiments/test_dump_topic_jsonl.py -v      (from the repo root)

These test the capture LOGIC (three-pass agreement, exclusive creation, read-only call surface, no host paths).
They do NOT exercise the real KafkaReader against a broker.
"""
from __future__ import annotations

import hashlib
import importlib.util
import json
import re
import struct
import sys
import tempfile
import unittest
from pathlib import Path

_SPEC = importlib.util.spec_from_file_location("dtj", Path(__file__).with_name("dump_topic_jsonl.py"))
dtj = importlib.util.module_from_spec(_SPEC)
sys.modules["dtj"] = dtj
_SPEC.loader.exec_module(dtj)  # type: ignore[union-attr]
v = dtj.v

HOST_PATH = re.compile(r"(?:^|[\s\"'=(])(?:[A-Za-z]:[\\/]|/(?:home|Users|tmp|var|mnt|root|opt|etc|private)/|\\\\)")


def host_path_hits(obj, extra=()):
    """Every string anywhere in a JSON tree (keys included) that looks like a host path or contains `extra`."""
    hits = []

    def walk(o):
        if isinstance(o, dict):
            for k, x in o.items():
                walk(k)
                walk(x)
        elif isinstance(o, list):
            for x in o:
                walk(x)
        elif isinstance(o, str):
            if HOST_PATH.search(o) or any(e and e in o for e in extra):
                hits.append(o)
    walk(obj)
    return hits


def enc(o):
    return json.dumps(o, separators=(",", ":")).encode()


class FakeReader:
    """Exposes ONLY partitions/watermarks/read, so any other call (commit, subscribe, create...) is an AttributeError."""

    def __init__(self, topics, on_read=None):
        self.t = topics          # topic -> {p: {"lo": int, "hi": int, "recs": [(off, bytes|None)]}}
        self.calls = []
        self.reads = 0
        self.on_read = on_read   # called with the read ordinal before each read

    def partitions(self, topic):
        self.calls.append("partitions")
        if topic not in self.t:
            raise v.ReaderError("unknown topic")
        return sorted(self.t[topic])

    def watermarks(self, topic, p):
        self.calls.append("watermarks")
        d = self.t[topic][p]
        return d["lo"], d["hi"]

    def read(self, topic, p, lo, hi):
        self.calls.append("read")
        self.reads += 1
        if self.on_read:
            self.on_read(self.reads)
        for off, val in self.t[topic][p]["recs"]:
            yield off, val


def topic_of(values, lo=0):
    recs = [(lo + i, x) for i, x in enumerate(values)]
    return {0: {"lo": lo, "hi": lo + len(recs), "recs": recs}}


def values(n):
    return [enc({"transaction_id": str(1000 + i), "transaction_dt": 100 + i, "x": "é" if i % 2 else "a"})
            for i in range(n)]


def independent_fp(topic, vals, lo=0):
    h = hashlib.sha256()
    h.update(b"kafka-topic-fingerprint/v1\n" + topic.encode() + b"\n")
    for i, val in enumerate(vals):
        h.update(struct.pack(">iqI", 0, lo + i, len(val)) + val)
    h.update(b"END" + struct.pack(">q", len(vals)))
    return h.hexdigest()


class Base(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.dir = Path(self.tmp.name)
        self.out = self.dir / "sub" / "events.jsonl"

    def tearDown(self):
        self.tmp.cleanup()


class CaptureTests(Base):
    def test_happy_path_bytes_fingerprints_meta(self):
        vals = values(30)
        rd = FakeReader({"t": topic_of(vals)})
        meta = dtj.capture(rd, "t", self.out, 30, script_sha256="s" * 64, client_versions={"confluent_kafka": "9"})
        lines = [json.loads(x) for x in self.out.read_text(encoding="utf-8").splitlines()]
        self.assertEqual(len(lines), 30)
        for i, (ln, raw) in enumerate(zip(lines, vals)):
            self.assertEqual(ln["offset"], i)
            self.assertEqual(ln["partition"], 0)
            self.assertEqual(ln["value"].encode("utf-8"), raw)           # exact bytes round-trip
            self.assertEqual(ln["value_len"], len(raw))
            self.assertEqual(ln["value_sha256"], hashlib.sha256(raw).hexdigest())
        fp = independent_fp("t", vals)
        self.assertEqual({meta["fingerprint_pre_scan"], meta["fingerprint_dump_pass"], meta["fingerprint_post_scan"]},
                         {fp})
        self.assertEqual(meta["dump_file_sha256"], hashlib.sha256(self.out.read_bytes()).hexdigest())
        on_disk = json.loads(dtj.meta_path_for(self.out).read_text(encoding="utf-8"))
        self.assertEqual(on_disk, meta)
        self.assertEqual((meta["low_watermark"], meta["high_watermark"], meta["record_count"]), (0, 30, 30))
        self.assertEqual(meta["dump_file"], "events.jsonl")
        self.assertEqual(rd.reads, 3)                                      # pre-scan, dump, post-scan

    def test_read_only_call_surface(self):
        rd = FakeReader({"t": topic_of(values(5))})
        dtj.capture(rd, "t", self.out, 5)
        self.assertLessEqual(set(rd.calls), {"partitions", "watermarks", "read"})

    def test_exclusive_creation_never_overwrites(self):
        vals = values(4)
        dtj.capture(FakeReader({"t": topic_of(vals)}), "t", self.out, 4)
        before = (self.out.read_bytes(), dtj.meta_path_for(self.out).read_bytes())
        rd = FakeReader({"t": topic_of(vals)})
        with self.assertRaises(dtj.CaptureError):
            dtj.capture(rd, "t", self.out, 4)
        self.assertEqual(rd.reads, 0)                                       # refused before touching Kafka
        self.assertEqual((self.out.read_bytes(), dtj.meta_path_for(self.out).read_bytes()), before)
        # an existing meta alone also blocks
        other = self.dir / "other.jsonl"
        dtj.meta_path_for(other).write_text("{}", encoding="utf-8")
        with self.assertRaises(dtj.CaptureError):
            dtj.capture(FakeReader({"t": topic_of(vals)}), "t", other, 4)
        self.assertFalse(other.exists())

    def test_failed_prescan_creates_no_files(self):
        for name, topics, n in [
            ("count", {"t": topic_of(values(5))}, 6),
            ("two partitions", {"t": {0: topic_of(values(2))[0], 1: topic_of(values(2))[0]}}, 4),
            ("null value", {"t": topic_of([enc({"a": 1}), None, enc({"a": 2})])}, 3),
            ("non json", {"t": topic_of([enc({"a": 1}), b"not json"])}, 2),
            ("json not object", {"t": topic_of([enc({"a": 1}), b"[1,2]"])}, 2),
            ("duplicate key", {"t": topic_of([b'{"a":1,"a":2}'])}, 1),
            ("unknown topic", {}, 1),
        ]:
            with self.subTest(name):
                out = self.dir / (name.replace(" ", "_") + ".jsonl")
                with self.assertRaises(dtj.CaptureError):
                    dtj.capture(FakeReader(topics), "t", out, n)
                self.assertFalse(out.exists())
                self.assertFalse(dtj.meta_path_for(out).exists())

    def test_gap_in_offsets_refused(self):
        vals = values(4)
        recs = [(0, vals[0]), (1, vals[1]), (3, vals[3]), (4, vals[2])]
        rd = FakeReader({"t": {0: {"lo": 0, "hi": 4, "recs": recs}}})
        with self.assertRaises(dtj.CaptureError):
            dtj.capture(rd, "t", self.out, 4)

    def test_nonzero_low_watermark_is_recorded_not_assumed(self):
        vals = values(4)
        meta = dtj.capture(FakeReader({"t": topic_of(vals, lo=7)}), "t", self.out, 4)
        self.assertEqual((meta["low_watermark"], meta["high_watermark"]), (7, 11))
        self.assertEqual(meta["fingerprint_dump_pass"], independent_fp("t", vals, lo=7))

    def test_content_changing_between_passes_is_detected(self):
        vals = values(6)
        topics = {"t": topic_of(vals)}

        def mutate(n):
            if n == 3:   # the post-scan sees a different byte
                recs = list(topics["t"][0]["recs"])
                recs[2] = (2, vals[2].replace(b"1002", b"9999"))
                topics["t"][0]["recs"] = recs
        with self.assertRaisesRegex(dtj.CaptureError, "fingerprints disagree"):
            dtj.capture(FakeReader(topics, on_read=mutate), "t", self.out, 6)
        self.assertFalse(dtj.meta_path_for(self.out).exists())             # no meta => comparator refuses the dump

    def test_dump_pass_differing_from_prescan_is_detected(self):
        vals = values(6)
        topics = {"t": topic_of(vals)}

        def mutate(n):
            if n == 2:   # only the dump pass sees different bytes; post-scan sees the original again
                topics["t"][0]["recs"] = [(i, x if i != 1 else x.replace(b"1001", b"7777")) for i, x in
                                          topics["t"][0]["recs"]]
            if n == 3:
                topics["t"][0]["recs"] = [(i, x) for i, x in enumerate(vals)]
        with self.assertRaisesRegex(dtj.CaptureError, "fingerprints disagree"):
            dtj.capture(FakeReader(topics, on_read=mutate), "t", self.out, 6)

    def test_watermark_growth_after_dump_is_detected(self):
        vals = values(5)
        topics = {"t": topic_of(vals)}

        def grow(n):
            if n == 3:
                recs = topics["t"][0]["recs"] + [(5, enc({"late": 1}))]
                topics["t"][0].update(recs=recs, hi=6)
        with self.assertRaises(dtj.CaptureError):
            dtj.capture(FakeReader(topics, on_read=grow), "t", self.out, 5)

    def test_record_beyond_verified_end_in_dump_pass_refused(self):
        vals = values(3)
        topics = {"t": topic_of(vals)}

        def extra(n):
            if n == 2:
                topics["t"][0]["recs"] = topics["t"][0]["recs"] + [(3, enc({"x": 1}))]
        with self.assertRaises(dtj.CaptureError):
            dtj.capture(FakeReader(topics, on_read=extra), "t", self.out, 3)

    def test_more_than_one_partition_refused(self):
        vals = values(3)
        topics = {"t": {**topic_of(vals), 1: {"lo": 0, "hi": 0, "recs": []}}}
        with self.assertRaisesRegex(dtj.CaptureError, "exactly one partition"):
            dtj.capture(FakeReader(topics), "t", self.out, 3)
        self.assertFalse(self.out.exists())

    def _dump_pass_sees(self, n_records, edit):
        """Only the dump pass (2nd read) sees `edit(recs)`; the post-scan sees the original again."""
        vals = values(n_records)
        topics = {"t": topic_of(vals)}
        orig = list(topics["t"][0]["recs"])

        def hook(n):
            if n == 2:
                topics["t"][0]["recs"] = edit(list(orig))
            elif n == 3:
                topics["t"][0]["recs"] = list(orig)
        return topics, hook

    def test_offset_gap_that_appears_only_in_the_dump_pass_is_named(self):
        topics, hook = self._dump_pass_sees(6, lambda r: r[:2] + [(3, r[2][1])] + r[3:])
        with self.assertRaisesRegex(dtj.CaptureError, "offset gap"):
            dtj.capture(FakeReader(topics, on_read=hook), "t", self.out, 6)

    def test_null_value_that_appears_only_in_the_dump_pass_is_named(self):
        topics, hook = self._dump_pass_sees(6, lambda r: r[:2] + [(2, None)] + r[3:])
        with self.assertRaisesRegex(dtj.CaptureError, "null value"):
            dtj.capture(FakeReader(topics, on_read=hook), "t", self.out, 6)

    def test_non_object_json_that_appears_only_in_the_dump_pass_is_named(self):
        topics, hook = self._dump_pass_sees(6, lambda r: r[:2] + [(2, b"[1,2]")] + r[3:])
        with self.assertRaisesRegex(dtj.CaptureError, "not a JSON object"):
            dtj.capture(FakeReader(topics, on_read=hook), "t", self.out, 6)

    def test_a_dump_file_created_after_the_existence_check_is_not_overwritten(self):
        vals = values(3)

        def race(n):
            if n == 1:                                    # a concurrent writer wins the race during the pre-scan
                self.out.parent.mkdir(parents=True, exist_ok=True)
                self.out.write_text("SENTINEL", encoding="utf-8")
        with self.assertRaisesRegex(dtj.CaptureError, "refusing to overwrite"):
            dtj.capture(FakeReader({"t": topic_of(vals)}, on_read=race), "t", self.out, 3)
        self.assertEqual(self.out.read_text(encoding="utf-8"), "SENTINEL")

    def test_a_meta_file_created_after_the_existence_check_is_not_overwritten(self):
        vals = values(3)
        meta = dtj.meta_path_for(self.out)

        def race(n):
            if n == 3:                                    # appears during the post-scan, before meta is written
                meta.write_text("SENTINEL", encoding="utf-8")
        with self.assertRaisesRegex(dtj.CaptureError, "refusing to overwrite"):
            dtj.capture(FakeReader({"t": topic_of(vals)}, on_read=race), "t", self.out, 3)
        self.assertEqual(meta.read_text(encoding="utf-8"), "SENTINEL")

    def test_emitted_json_contains_no_host_paths(self):
        # the output location itself is an absolute host path; it must not leak into either file
        meta = dtj.capture(FakeReader({"t": topic_of(values(3))}), "t", self.out, 3, script_sha256="a" * 64)
        on_disk = json.loads(dtj.meta_path_for(self.out).read_text(encoding="utf-8"))
        self.assertEqual(host_path_hits(meta, extra=(str(self.dir), self.dir.name)), [])
        self.assertEqual(host_path_hits(on_disk, extra=(str(self.dir), self.dir.name)), [])
        self.assertNotIn(str(self.dir), self.out.read_text(encoding="utf-8"))

    def test_host_path_detector_itself_catches_paths(self):
        for bad in ("C:\\Users\\x\\a.json", "D:/data/x", "/Users/me/x", "/home/claude/x", "see /tmp/x.json",
                    "\\\\server\\share", "path=/home/u"):
            self.assertTrue(host_path_hits({"k": [{"n": bad}]}), bad)
        self.assertEqual(host_path_hits({"a": "events.jsonl", "b": "kafka-topic-fingerprint/v1", "c": 3}), [])


if __name__ == "__main__":
    unittest.main()
