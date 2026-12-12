#!/usr/bin/env python3
"""validate_kafka_replay_v2.py - READ-ONLY evidence checks for the Kafka replay.

Separate from validate_kafka_replay.py (which it does not import, read or modify).

What it does to Kafka: metadata + ListOffsets + Fetch requests, via an explicitly
ASSIGNED consumer (no subscribe, no group join, no offset commit). It never produces,
never creates/alters/deletes topics, never touches consumer-group state.
What it does to the filesystem: reads the artifact + metadata files; writes ONLY the
optional --report-json file, created with mode "x" (refuses to overwrite).

Checks (every item prints PASS/FAIL; a check passes only if ALL its items pass; an item
whose evidence is unavailable FAILS - nothing is skipped silently):

  A  Topic bounds and counts   (per topic)
     A1 exactly 1 partition (inter-service contract 5.1)
     A2 earliest offset == 0 on every partition
     A3 earliest/latest offsets identical before and after the read
     A4 end offset (latest) == expected count
     A5 readable non-null records == expected count
     A6 offsets contiguous: no gaps, no repeats, no null values, readable == latest - earliest
     A7 no record at offset >= the verified end offset during the tail probe
     A8 read finished without error/timeout
     A9 every value is a strict-JSON object (UTF-8, no duplicate keys, no NaN/Infinity)
     A10 (only if --expect-fingerprint-* given) fingerprint equals the supplied value
  B  transaction_id uniqueness and coverage
     B1 every input id is a non-empty JSON string        B2 no duplicate input ids
     B3 every output id is a non-empty JSON string       B4 no duplicate output ids
     B5 no input id missing from output                  B6 no unexpected output id
     B7 each input id appears exactly once in output (= B2 and B4 and B5 and B6)
  C  Ordering of the input stream
     C1 every transaction_dt is a JSON integer (not bool/float/str)
     C2 transaction_dt non-decreasing in offset order (equal values allowed, contract 5.3)
  D  Identity pass-through (contract 3 / feature contract B.3:
     feature.vector.identity_info_present == transaction.events.identity_metadata_present)
     D1 input key identity_metadata_present present and boolean on every record
     D2 output key identity_info_present present and boolean on every record
     D3 for every transaction_id present in both, the two booleans are equal
  E  Artifact integrity (raw bytes, never re-serialised JSON)
     E1 artifact file readable   E2 SHA-256(raw bytes) == pinned constant
     E3 metadata file's artifact_sha256 == pinned constant   E4 byte length == metadata artifact_bytes
  F  Version consistency
     F0 E2 passed (the versions compared are those of the pinned bytes)
     F1 artifact parses strictly and carries string artifact/contract/table versions
     F2 artifact feature_contract_version == "1.8"   F3 artifact_schema_version == "1.0.0"
     F4 metadata feature_contract_version == artifact's   F5 metadata frequency_table_version == artifact's
     F6 every output record feature_contract_version == "1.8"
     F7 every output record frequency_table_version == artifact's label
     F8 schema_version == "1.0.0" on every record of both topics

Exit code: 0 all PASS, 1 any FAIL, 2 usage/dependency error.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import platform
import struct
import sys
import time
import uuid
from collections import Counter
from datetime import datetime, timezone

# ---------------------------------------------------------------- pinned expectations
EXPECTED_COUNT = 295_270
EXPECTED_ARTIFACT_SHA256 = "809ad0ef58cfc314284d692867ef24f4237b93d948da7a5a43b22c6f917b28bd"
EXPECTED_SCHEMA_VERSION = "1.0.0"
EXPECTED_FEATURE_CONTRACT_VERSION = "1.8"
EXPECTED_ARTIFACT_SCHEMA_VERSION = "1.0.0"
TRAIN_DT_MIN, TRAIN_DT_MAX = 86_400, 7_306_520  # feature_contract.md section A (info only)
INPUT_TOPIC = "transaction.events"
OUTPUT_TOPIC = "feature.vector"
DEFAULT_ARTIFACT = "experiments/frequency_table_artifacts/freq-c1.8-a1-dd3be4cac0ce.json"

# Fingerprint framing (documented in the response; any change must bump the version string).
FP_MAGIC = b"kafka-topic-fingerprint/v1\n"

MISSING = object()

# Record tuple layouts: (partition, offset, <fields...>)
IN_KEYS = ("transaction_id", "transaction_dt", "identity_metadata_present", "schema_version")
OUT_KEYS = ("transaction_id", "transaction_dt", "identity_info_present", "schema_version",
            "feature_contract_version", "frequency_table_version")
P, OFF = 0, 1
I_TID, I_DT, I_ID, I_SV = 2, 3, 4, 5
O_TID, O_DT, O_ID, O_SV, O_FCV, O_FTV = 2, 3, 4, 5, 6, 7


class ReaderError(Exception):
    pass


# ---------------------------------------------------------------- strict JSON
def _no_dup_pairs(pairs):
    d = {}
    for k, v in pairs:
        if k in d:
            raise ValueError("duplicate key")
        d[k] = v
    return d


def _bad_constant(name):
    raise ValueError("non-finite JSON constant")


def strict_json(raw: bytes):
    """UTF-8 strict, rejects duplicate keys and NaN/Infinity. Raises ValueError."""
    try:
        text = raw.decode("utf-8")
    except UnicodeDecodeError as e:
        raise ValueError("not valid UTF-8") from e
    return json.loads(text, object_pairs_hook=_no_dup_pairs, parse_constant=_bad_constant)


def is_int(v) -> bool:
    return isinstance(v, int) and not isinstance(v, bool)


def valid_id(v) -> bool:
    return isinstance(v, str) and len(v) > 0


# ---------------------------------------------------------------- reading
class KafkaReader:
    """Explicit-assignment, read-only reader on confluent-kafka."""

    def __init__(self, bootstrap: str, idle_timeout: float, tail_seconds: float, meta_timeout: float):
        from confluent_kafka import Consumer
        self.idle = idle_timeout
        self.tail = tail_seconds
        self.meta_timeout = meta_timeout
        self.last_error = None
        # group.id is mandatory for librdkafka consumers; it is never joined (assign(), not
        # subscribe()) and is unique per run so it cannot collide with the engine's group.
        self._c = Consumer({
            "bootstrap.servers": bootstrap,
            "group.id": "validate-kafka-replay-v2-ro-" + uuid.uuid4().hex[:12],
            "client.id": "validate-kafka-replay-v2",
            "enable.auto.commit": False,
            "enable.auto.offset.store": False,
            "enable.partition.eof": False,
            "allow.auto.create.topics": False,
            "auto.offset.reset": "error",
            "isolation.level": "read_uncommitted",
            "reconnect.backoff.ms": 500,
            "reconnect.backoff.max.ms": 2000,
        })

    def partitions(self, topic):
        md = self._c.list_topics(topic, timeout=self.meta_timeout)
        t = md.topics.get(topic)
        if t is None or t.error is not None:
            raise ReaderError("topic %r not available (%s)" % (topic, t.error if t else "absent"))
        return sorted(t.partitions.keys())

    def watermarks(self, topic, p):
        from confluent_kafka import TopicPartition
        try:
            lo, hi = self._c.get_watermark_offsets(TopicPartition(topic, p), timeout=self.meta_timeout, cached=False)
        except Exception as e:  # KafkaException
            raise ReaderError("watermark query failed: %s" % e) from e
        return lo, hi

    def read(self, topic, p, lo, hi):
        """Yield (offset, value_bytes_or_None) from lo; keeps polling for the tail window
        after offset hi-1 so records at offset >= hi (if any) are yielded too."""
        from confluent_kafka import KafkaError, TopicPartition
        self._c.assign([TopicPartition(topic, p, lo)])
        try:
            last_progress = time.monotonic()
            tail_deadline = time.monotonic() + self.tail if lo >= hi else None
            while True:
                if tail_deadline is not None and time.monotonic() >= tail_deadline:
                    return
                msg = self._c.poll(1.0)
                now = time.monotonic()
                if msg is None:
                    if tail_deadline is None and now - last_progress > self.idle:
                        raise ReaderError("no data for %.0fs before reaching end offset %d%s" % (
                            self.idle, hi, "; last client error: %s" % self.last_error if self.last_error else ""))
                    continue
                err = msg.error()
                if err is not None:
                    if err.code() == KafkaError._PARTITION_EOF:
                        continue
                    self.last_error = str(err)
                    if err.fatal():
                        raise ReaderError("fatal consumer error: %s" % err)
                    continue  # non-fatal: bounded by the idle timeout above
                last_progress = now
                off = msg.offset()
                yield off, msg.value()
                if tail_deadline is None and off >= hi - 1:
                    tail_deadline = time.monotonic() + self.tail
        finally:
            try:
                self._c.unassign()
            except Exception:
                pass

    def close(self):
        try:
            self._c.close()
        except Exception:
            pass


class PartScan:
    def __init__(self, p):
        self.p = p
        self.lo = self.hi = self.lo2 = self.hi2 = None
        self.read_count = 0          # records returned in [lo, hi), incl. null values
        self.null_offsets = []
        self.gaps = []               # (expected_offset, got_offset_or_end)
        self.gap_total = 0
        self.tail_offsets = []
        self.errors = []
        self.complete = False


class TopicScan:
    def __init__(self, topic):
        self.topic = topic
        self.error = None
        self.partitions = []
        self.parts = {}
        self.records = []
        self.bad = []                # (partition, offset, reason)
        self.fingerprint = None
        self.fp_frames = 0
        self.fp_valid = False

    @property
    def complete(self):
        return self.error is None and bool(self.parts) and all(ps.complete for ps in self.parts.values())

    def readable(self):
        return sum(ps.read_count - len(ps.null_offsets) for ps in self.parts.values())


def scan_topic(reader, topic, keys) -> TopicScan:
    ts = TopicScan(topic)
    try:
        ts.partitions = list(reader.partitions(topic))
    except Exception as e:
        ts.error = str(e)
        return ts
    h = hashlib.sha256()
    h.update(FP_MAGIC)
    h.update(topic.encode("utf-8") + b"\n")
    fp_ok = True
    frames = 0
    for p in sorted(ts.partitions):
        ps = PartScan(p)
        ts.parts[p] = ps
        try:
            ps.lo, ps.hi = reader.watermarks(topic, p)
        except Exception as e:
            ps.errors.append(str(e))
            fp_ok = False
            continue
        expected = ps.lo
        try:
            for off, value in reader.read(topic, p, ps.lo, ps.hi):
                if off >= ps.hi:
                    ps.tail_offsets.append(off)
                    continue
                if off != expected:
                    ps.gap_total += 1
                    if len(ps.gaps) < 50:
                        ps.gaps.append((expected, off))
                expected = off + 1
                ps.read_count += 1
                if value is None:
                    ps.null_offsets.append(off)
                    fp_ok = False
                    continue
                h.update(struct.pack(">iqI", p, off, len(value)))
                h.update(value)
                frames += 1
                try:
                    obj = strict_json(value)
                    if not isinstance(obj, dict):
                        raise ValueError("JSON value is not an object")
                    ts.records.append((p, off) + tuple(obj.get(k, MISSING) for k in keys))
                except ValueError as e:
                    ts.bad.append((p, off, str(e)))
            ps.complete = True
        except Exception as e:
            ps.errors.append(str(e))
            fp_ok = False
        if expected < ps.hi and ps.complete:  # stream ended before the verified end offset
            ps.gap_total += 1
            if len(ps.gaps) < 50:
                ps.gaps.append((expected, ps.hi))
        try:
            ps.lo2, ps.hi2 = reader.watermarks(topic, p)
        except Exception as e:
            ps.errors.append("post-read watermark query failed: %s" % e)
    h.update(b"END" + struct.pack(">q", frames))
    ts.fp_frames = frames
    ts.fp_valid = fp_ok and ts.complete
    ts.fingerprint = h.hexdigest() if ts.fp_valid else None
    return ts


# ---------------------------------------------------------------- result plumbing
class Result:
    def __init__(self, code, title):
        self.code, self.title = code, title
        self.items, self.notes = [], []

    def item(self, iid, ok, text):
        self.items.append((iid, bool(ok), text))

    def note(self, text):
        self.notes.append(text)

    @property
    def ok(self):
        return bool(self.items) and all(ok for _, ok, _ in self.items)


def _show(vals, cap):
    vals = list(vals)
    s = ", ".join(str(v) for v in vals[:cap])
    return s + (" ... (+%d more)" % (len(vals) - cap) if len(vals) > cap else "")


def _sorted_ids(ids):
    return sorted(ids, key=lambda s: (len(s), s))


# ---------------------------------------------------------------- A
def check_a(sin, sout, expected, expect_fp, cap):
    r = Result("A", "Topic bounds and counts")
    for tag, ts, key in (("in", sin, "input"), ("out", sout, "output")):
        n = "%s(%s)" % (ts.topic, key)
        if ts.error:
            r.item("A1[%s]" % tag, False, "%s: topic metadata unavailable: %s" % (n, ts.error))
            continue
        parts = ts.partitions
        r.item("A1[%s]" % tag, parts == [0], "%s: partitions=%s (required exactly [0])" % (n, parts))
        ps_list = [ts.parts[p] for p in sorted(ts.parts)]
        got = {ps.p: (ps.lo, ps.hi) for ps in ps_list}
        r.item("A2[%s]" % tag, bool(ps_list) and all(ps.lo == 0 for ps in ps_list),
               "%s: earliest/latest per partition=%s (earliest must be 0)" % (n, got))
        r.item("A3[%s]" % tag, bool(ps_list) and all((ps.lo2, ps.hi2) == (ps.lo, ps.hi) for ps in ps_list),
               "%s: after-read watermarks=%s (must equal before-read)" % (
                   n, {ps.p: (ps.lo2, ps.hi2) for ps in ps_list}))
        span = sum(ps.hi - ps.lo for ps in ps_list if ps.hi is not None and ps.lo is not None)
        r.item("A4[%s]" % tag, bool(ps_list) and span == expected,
               "%s: latest-earliest=%d (expected %d)" % (n, span, expected))
        r.item("A5[%s]" % tag, ts.readable() == expected,
               "%s: readable non-null records=%d (expected %d)" % (n, ts.readable(), expected))
        gaps_ok = bool(ps_list) and all(
            ps.gap_total == 0 and not ps.null_offsets and ps.read_count == ps.hi - ps.lo for ps in ps_list)
        detail = "; ".join("p%d: read=%d span=%d gaps=%d first_gaps(expected->got)=%s nulls=%d" % (
            ps.p, ps.read_count, (ps.hi or 0) - (ps.lo or 0), ps.gap_total,
            _show(["%d->%d" % g for g in ps.gaps], cap) or "-", len(ps.null_offsets)) for ps in ps_list)
        r.item("A6[%s]" % tag, gaps_ok, "%s: contiguity: %s" % (n, detail or "no partition read"))
        tail = [(ps.p, o) for ps in ps_list for o in ps.tail_offsets]
        r.item("A7[%s]" % tag, bool(ps_list) and not tail,
               "%s: records at offset >= verified end during tail probe: %s" % (n, _show(tail, cap) or "none"))
        errs = [e for ps in ps_list for e in ps.errors]
        r.item("A8[%s]" % tag, ts.complete and not errs,
               "%s: read %s%s" % (n, "completed" if ts.complete else "DID NOT complete",
                                  "; errors: " + _show(errs, cap) if errs else ""))
        r.item("A9[%s]" % tag, not ts.bad,
               "%s: %d value(s) failed strict-JSON-object parse%s" % (
                   n, len(ts.bad), ": " + _show(["p%d@%d:%s" % b for b in ts.bad], cap) if ts.bad else ""))
        want = expect_fp.get(tag)
        if want:
            r.item("A10[%s]" % tag, ts.fingerprint is not None and ts.fingerprint == want.lower(),
                   "%s: fingerprint %s vs supplied %s" % (n, ts.fingerprint, want.lower()))
    return r


# ---------------------------------------------------------------- B
def _offsets_of(records, idx, wanted):
    out = {}
    for rec in records:
        v = rec[idx]
        if isinstance(v, str) and v in wanted:
            out.setdefault(v, []).append(rec[OFF])
    return out


def check_b(sin, sout, cap):
    r = Result("B", "transaction_id uniqueness and coverage")
    if not (sin.complete and sout.complete):
        r.item("B0", False, "evidence incomplete (input complete=%s, output complete=%s): read A8 first" % (
            sin.complete, sout.complete))
    bad_in = [rec[OFF] for rec in sin.records if not valid_id(rec[I_TID])]
    bad_out = [rec[OFF] for rec in sout.records if not valid_id(rec[O_TID])]
    r.item("B1", not bad_in and bool(sin.records), "input: %d record(s) with missing/non-string/empty transaction_id%s" % (
        len(bad_in), " at offsets " + _show(bad_in, cap) if bad_in else ""))
    r.item("B3", not bad_out and bool(sout.records), "output: %d record(s) with missing/non-string/empty transaction_id%s" % (
        len(bad_out), " at offsets " + _show(bad_out, cap) if bad_out else ""))
    cin = Counter(rec[I_TID] for rec in sin.records if valid_id(rec[I_TID]))
    cout = Counter(rec[O_TID] for rec in sout.records if valid_id(rec[O_TID]))
    dup_in = _sorted_ids(i for i, c in cin.items() if c > 1)
    dup_out = _sorted_ids(i for i, c in cout.items() if c > 1)
    missing = _sorted_ids(set(cin) - set(cout))
    unexpected = _sorted_ids(set(cout) - set(cin))
    shown = set(dup_in[:cap])
    offs = _offsets_of(sin.records, I_TID, shown)
    r.item("B2", not dup_in, "input: %d duplicated id(s) (distinct ids=%d, records=%d)%s" % (
        len(dup_in), len(cin), len(sin.records),
        "; first: " + _show(["%s@%s" % (i, offs.get(i)) for i in dup_in[:cap]], cap) if dup_in else ""))
    shown = set(dup_out[:cap])
    offs = _offsets_of(sout.records, O_TID, shown)
    r.item("B4", not dup_out, "output: %d duplicated id(s) (distinct ids=%d, records=%d)%s" % (
        len(dup_out), len(cout), len(sout.records),
        "; first: " + _show(["%s@%s" % (i, offs.get(i)) for i in dup_out[:cap]], cap) if dup_out else ""))
    r.item("B5", not missing, "%d input id(s) missing from output%s" % (
        len(missing), "; first: " + _show(missing, cap) if missing else ""))
    shown = set(unexpected[:cap])
    offs = _offsets_of(sout.records, O_TID, shown)
    r.item("B6", not unexpected, "%d unexpected output id(s) not present in input%s" % (
        len(unexpected), "; first: " + _show(["%s@%s" % (i, offs.get(i)) for i in unexpected[:cap]], cap)
        if unexpected else ""))
    exactly_once = not dup_in and not dup_out and not missing and not unexpected and bool(cin) and cin.keys() == cout.keys()
    r.item("B7", exactly_once, "every input id appears exactly once in output: %s" % ("yes" if exactly_once else "no"))
    r.lists = {"missing": missing, "unexpected": unexpected, "dup_in": dup_in, "dup_out": dup_out}
    return r


# ---------------------------------------------------------------- C
def check_c(sin, cap):
    r = Result("C", "Input ordering (transaction_dt in offset order)")
    if not sin.complete:
        r.item("C0", False, "evidence incomplete: input read did not complete (see A8)")
    bad = [rec[OFF] for rec in sin.records if not is_int(rec[I_DT])]
    r.item("C1", not bad and bool(sin.records), "%d record(s) whose transaction_dt is missing or not a JSON integer%s" % (
        len(bad), " at offsets " + _show(bad, cap) if bad else ""))
    viol, equal, prev = [], 0, None   # prev = (partition, offset, dt)
    lo = hi = None
    for rec in sin.records:
        dt = rec[I_DT]
        if not is_int(dt):
            continue
        lo = dt if lo is None else min(lo, dt)
        hi = dt if hi is None else max(hi, dt)
        if prev is not None and prev[0] == rec[P]:
            if dt < prev[2]:
                viol.append((rec[OFF], prev[1], prev[2], dt))
            elif dt == prev[2]:
                equal += 1
        prev = (rec[P], rec[OFF], dt)
    r.item("C2", not viol, "%d ordering violation(s) (dt strictly less than the previous record's)%s" % (
        len(viol), "; first (offset: prev_offset prev_dt -> dt): " + _show(
            ["%d: %d %d -> %d" % v for v in viol[:cap]], cap) if viol else ""))
    r.note("info: adjacent equal transaction_dt pairs=%d (allowed, contract 5.3); min=%s max=%s; "
           "feature_contract section A TRAIN window=[%d, %d]%s" % (
               equal, lo, hi, TRAIN_DT_MIN, TRAIN_DT_MAX,
               "" if lo is None or (lo >= TRAIN_DT_MIN and hi <= TRAIN_DT_MAX) else "  ** outside TRAIN window **"))
    return r


# ---------------------------------------------------------------- D
def check_d(sin, sout, cap):
    r = Result("D", "Identity pass-through (identity_metadata_present -> identity_info_present)")
    if not (sin.complete and sout.complete):
        r.item("D0", False, "evidence incomplete (input complete=%s, output complete=%s)" % (sin.complete, sout.complete))
    nin = [rec[OFF] for rec in sin.records if not isinstance(rec[I_ID], bool)]
    nout = [rec[OFF] for rec in sout.records if not isinstance(rec[O_ID], bool)]
    r.item("D1", not nin and bool(sin.records),
           "input: %d record(s) where identity_metadata_present is missing or not a JSON boolean%s" % (
               len(nin), " at offsets " + _show(nin, cap) if nin else ""))
    r.item("D2", not nout and bool(sout.records),
           "output: %d record(s) where identity_info_present is missing or not a JSON boolean%s" % (
               len(nout), " at offsets " + _show(nout, cap) if nout else ""))
    src = {}
    for rec in sin.records:
        if valid_id(rec[I_TID]) and isinstance(rec[I_ID], bool):
            src.setdefault(rec[I_TID], rec)
    joined = mism = 0
    first = []
    for rec in sout.records:
        s = src.get(rec[O_TID]) if valid_id(rec[O_TID]) else None
        if s is None or not isinstance(rec[O_ID], bool):
            continue
        joined += 1
        if s[I_ID] != rec[O_ID]:
            mism += 1
            if len(first) < cap:
                first.append("id=%s in@%d=%s out@%d=%s" % (rec[O_TID], s[OFF], s[I_ID], rec[OFF], rec[O_ID]))
    r.item("D3", joined > 0 and mism == 0 and joined == len(src),
           "joined %d output record(s) to input ids (input ids usable=%d); %d mismatch(es)%s" % (
               joined, len(src), mism, "; first: " + _show(first, cap) if first else ""))
    ti = sum(1 for rec in sin.records if rec[I_ID] is True)
    to = sum(1 for rec in sout.records if rec[O_ID] is True)
    r.note("info: input identity_metadata_present true=%d/%d; output identity_info_present true=%d/%d "
           "(a rate of exactly 0%% or 100%% would suggest the replay join never matched; "
           "this script cannot check the join against train_identity.csv)" % (
               ti, len(sin.records), to, len(sout.records)))
    return r


# ---------------------------------------------------------------- E / F
def load_artifact_evidence(artifact_path, meta_path):
    ev = {"artifact_bytes": None, "sha": None, "meta": None, "artifact_obj": None,
          "artifact_err": None, "meta_err": None, "diag": ""}
    try:
        with open(artifact_path, "rb") as f:
            raw = f.read()
        ev["artifact_bytes"] = raw
        ev["sha"] = hashlib.sha256(raw).hexdigest()
        ev["diag"] = "bytes=%d CR_count=%d trailing_LF=%s UTF8_BOM=%s" % (
            len(raw), raw.count(b"\r"), raw.endswith(b"\n"), raw.startswith(b"\xef\xbb\xbf"))
        try:
            ev["artifact_obj"] = strict_json(raw)
        except ValueError as e:
            ev["artifact_err"] = str(e)
    except OSError as e:
        ev["artifact_err"] = "cannot read %s: %s" % (artifact_path, e)
    try:
        with open(meta_path, "rb") as f:
            ev["meta"] = strict_json(f.read())
    except (OSError, ValueError) as e:
        ev["meta_err"] = "cannot read/parse %s: %s" % (meta_path, e)
    return ev


def check_e(ev, artifact_path, meta_path):
    r = Result("E", "Artifact integrity (SHA-256 of raw file bytes)")
    r.item("E1", ev["artifact_bytes"] is not None, "artifact file %s readable" % artifact_path)
    r.item("E2", ev["sha"] == EXPECTED_ARTIFACT_SHA256,
           "computed %s vs pinned %s%s" % (ev["sha"], EXPECTED_ARTIFACT_SHA256,
                                           " [" + ev["diag"] + "]" if ev["diag"] else ""))
    meta = ev["meta"]
    r.item("E3", isinstance(meta, dict) and meta.get("artifact_sha256") == EXPECTED_ARTIFACT_SHA256,
           "metadata %s artifact_sha256=%s" % (meta_path, meta.get("artifact_sha256") if isinstance(meta, dict)
                                               else "UNAVAILABLE (%s)" % ev["meta_err"]))
    mb = meta.get("artifact_bytes") if isinstance(meta, dict) else None
    r.item("E4", ev["artifact_bytes"] is not None and is_int(mb) and len(ev["artifact_bytes"]) == mb,
           "byte length %s vs metadata artifact_bytes=%s" % (
               len(ev["artifact_bytes"]) if ev["artifact_bytes"] is not None else "UNAVAILABLE", mb))
    return r


def check_f(ev, sin, sout, e_ok, artifact_path, cap):
    r = Result("F", "Version consistency")
    r.item("F0", e_ok, "artifact bytes verified by E2 (versions below are those of the pinned artifact)")
    a = ev["artifact_obj"]
    keys = ("artifact_schema_version", "feature_contract_version", "frequency_table_version")
    ok1 = isinstance(a, dict) and all(isinstance(a.get(k), str) and a.get(k) for k in keys)
    r.item("F1", ok1, "artifact strict-parse + string version keys: %s" % (
        {k: a.get(k) for k in keys} if isinstance(a, dict) else "UNAVAILABLE (%s)" % ev["artifact_err"]))
    afc = a.get("feature_contract_version") if ok1 else None
    aft = a.get("frequency_table_version") if ok1 else None
    r.item("F2", afc == EXPECTED_FEATURE_CONTRACT_VERSION, "artifact feature_contract_version=%r (required %r)" % (
        afc, EXPECTED_FEATURE_CONTRACT_VERSION))
    asv = a.get("artifact_schema_version") if ok1 else None
    r.item("F3", asv == EXPECTED_ARTIFACT_SCHEMA_VERSION, "artifact_schema_version=%r (required %r)" % (
        asv, EXPECTED_ARTIFACT_SCHEMA_VERSION))
    m = ev["meta"] if isinstance(ev["meta"], dict) else None
    r.item("F4", m is not None and ok1 and m.get("feature_contract_version") == afc,
           "metadata feature_contract_version=%r vs artifact %r" % (m.get("feature_contract_version") if m else "UNAVAILABLE", afc))
    r.item("F5", m is not None and ok1 and m.get("frequency_table_version") == aft,
           "metadata frequency_table_version=%r vs artifact %r" % (m.get("frequency_table_version") if m else "UNAVAILABLE", aft))
    fcv = Counter(rec[O_FCV] if isinstance(rec[O_FCV], str) else "<missing/non-string>" for rec in sout.records)
    ftv = Counter(rec[O_FTV] if isinstance(rec[O_FTV], str) else "<missing/non-string>" for rec in sout.records)
    r.item("F6", bool(sout.records) and set(fcv) == {EXPECTED_FEATURE_CONTRACT_VERSION},
           "output feature_contract_version values=%s (required only %r)" % (dict(fcv), EXPECTED_FEATURE_CONTRACT_VERSION))
    r.item("F7", bool(sout.records) and ok1 and set(ftv) == {aft},
           "output frequency_table_version values=%s (required only %r)" % (dict(ftv), aft))
    sv_in = Counter(rec[I_SV] if isinstance(rec[I_SV], str) else "<missing/non-string>" for rec in sin.records)
    sv_out = Counter(rec[O_SV] if isinstance(rec[O_SV], str) else "<missing/non-string>" for rec in sout.records)
    r.item("F8", bool(sin.records) and bool(sout.records) and set(sv_in) == {EXPECTED_SCHEMA_VERSION}
           and set(sv_out) == {EXPECTED_SCHEMA_VERSION},
           "schema_version input=%s output=%s (required only %r)" % (dict(sv_in), dict(sv_out), EXPECTED_SCHEMA_VERSION))
    stem = os.path.basename(artifact_path)
    stem = stem[:-5] if stem.endswith(".json") else stem
    r.note("info (convention only, not contract-required): artifact file stem %r %s the frequency_table_version %r" % (
        stem, "equals" if stem == aft else "DIFFERS from", aft))
    return r


# ---------------------------------------------------------------- driver
def _ver(x):
    return x[0] if isinstance(x, tuple) else x


def print_result(r):
    print("")
    print("=== %s. %s: %s ===" % (r.code, r.title, "PASS" if r.ok else "FAIL"))
    for iid, ok, text in r.items:
        print("  [%s] %-8s %s" % ("PASS" if ok else "FAIL", iid, text))
    for n in r.notes:
        print("  [info]   %s" % n)


def run(reader, args, ev=None):
    started = datetime.now(timezone.utc)
    sin = scan_topic(reader, args.input_topic, IN_KEYS)
    sout = scan_topic(reader, args.output_topic, OUT_KEYS)
    results = [check_a(sin, sout, args.expected_count,
                       {"in": args.expect_fingerprint_input, "out": args.expect_fingerprint_output}, args.max_report)]
    if not args.fingerprint_only:
        results.append(check_b(sin, sout, args.max_report))
        results.append(check_c(sin, args.max_report))
        results.append(check_d(sin, sout, args.max_report))
        ev = ev if ev is not None else load_artifact_evidence(args.artifact, args.meta)
        e = check_e(ev, args.artifact, args.meta)
        results.append(e)
        results.append(check_f(ev, sin, sout, any(i[0] == "E2" and i[1] for i in e.items), args.artifact, args.max_report))
    return started, sin, sout, results


def main(argv=None):
    ap = argparse.ArgumentParser(description="Read-only validation of the Kafka replay (v2).")
    ap.add_argument("--bootstrap", default="127.0.0.1:9092")
    ap.add_argument("--input-topic", default=INPUT_TOPIC)
    ap.add_argument("--output-topic", default=OUTPUT_TOPIC)
    ap.add_argument("--expected-count", type=int, default=EXPECTED_COUNT)
    ap.add_argument("--artifact", default=DEFAULT_ARTIFACT)
    ap.add_argument("--meta", default=None, help="default: artifact path with .json -> .meta.json")
    ap.add_argument("--fingerprint-only", action="store_true", help="run check A + fingerprints only (Tier 0)")
    ap.add_argument("--expect-fingerprint-input", default=None)
    ap.add_argument("--expect-fingerprint-output", default=None)
    ap.add_argument("--idle-timeout", type=float, default=60.0)
    ap.add_argument("--tail-probe-seconds", type=float, default=5.0)
    ap.add_argument("--metadata-timeout", type=float, default=15.0)
    ap.add_argument("--max-report", type=int, default=10, help="max ids/offsets listed per finding")
    ap.add_argument("--report-json", default=None, help="write a JSON report here (created with mode 'x'; never overwrites)")
    args = ap.parse_args(argv)
    if args.meta is None:
        args.meta = (args.artifact[:-5] if args.artifact.endswith(".json") else args.artifact) + ".meta.json"
    if args.report_json and os.path.exists(args.report_json):
        print("refusing: --report-json path already exists", file=sys.stderr)
        return 2
    try:
        import confluent_kafka  # noqa: F401
    except ImportError:
        print("missing dependency: pip install confluent-kafka", file=sys.stderr)
        return 2

    print("validate_kafka_replay_v2  utc=%s  python=%s  confluent-kafka=%s librdkafka=%s" % (
        datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"), platform.python_version(),
        _ver(confluent_kafka.version()), _ver(confluent_kafka.libversion())))
    with open(os.path.abspath(__file__), "rb") as f:
        script_sha = hashlib.sha256(f.read()).hexdigest()
    print("script_sha256=%s  bootstrap=%s  mode=%s" % (script_sha, args.bootstrap,
                                                      "fingerprint-only" if args.fingerprint_only else "full"))
    reader = KafkaReader(args.bootstrap, args.idle_timeout, args.tail_probe_seconds, args.metadata_timeout)
    try:
        started, sin, sout, results = run(reader, args)
    finally:
        reader.close()

    for ts, tag in ((sin, "input"), (sout, "output")):
        print("")
        print("topic %s (%s): partitions=%s offsets=%s readable=%d" % (
            ts.topic, tag, ts.partitions, {p: (ps.lo, ps.hi) for p, ps in ts.parts.items()}, ts.readable()))
        print("  fingerprint_sha256(v1, frames=%d) = %s" % (
            ts.fp_frames, ts.fingerprint or "INVALID (incomplete read, null value, or read error)"))
    for r in results:
        print_result(r)
    all_ok = all(r.ok for r in results)
    print("")
    print("OVERALL: %s  (%s)" % ("PASS" if all_ok else "FAIL",
                                 ", ".join("%s=%s" % (r.code, "PASS" if r.ok else "FAIL") for r in results)))
    if args.report_json:
        cap = 1000
        rep = {
            "tool": "validate_kafka_replay_v2", "script_sha256": script_sha,
            "started_utc": started.strftime("%Y-%m-%dT%H:%M:%SZ"), "args": vars(args),
            "python": platform.python_version(), "confluent_kafka": _ver(confluent_kafka.version()),
            "librdkafka": _ver(confluent_kafka.libversion()), "fingerprint_framing": "v1",
            "topics": {ts.topic: {"partitions": ts.partitions,
                                  "offsets": {str(p): [ps.lo, ps.hi, ps.lo2, ps.hi2] for p, ps in ts.parts.items()},
                                  "readable": ts.readable(), "fingerprint_sha256": ts.fingerprint,
                                  "frames": ts.fp_frames} for ts in (sin, sout)},
            "results": {r.code: {"pass": r.ok, "items": [{"id": i, "pass": o, "text": t} for i, o, t in r.items],
                                 "notes": r.notes} for r in results},
            "overall_pass": all_ok,
        }
        for r in results:
            if r.code == "B":
                rep["results"]["B"]["id_lists_capped"] = {k: v[:cap] for k, v in r.lists.items()}
        with open(args.report_json, "x", encoding="utf-8") as f:
            json.dump(rep, f, indent=2, sort_keys=True)
        print("report written: %s" % args.report_json)
    return 0 if all_ok else 1


if __name__ == "__main__":
    sys.exit(main())
