"""Read-only capture of one single-partition Kafka topic into a JSONL file (Milestone 6 stream-parity, C-CAP).

Why this exists: the stream-parity comparator (services/ml-service-python/features/stream_parity.py) must run in
the pinned repo-root .venv, which deliberately does NOT contain confluent-kafka. This script runs in a separate
(global) Python that has confluent-kafka, captures the topic bytes exactly, and hands the comparator plain files.

Read-only by construction: it uses the v2 validator's KafkaReader (explicit partition assign(), no consumer-group
join, no offset commits, no topic/group creation, auto.create.topics off). It only ever calls
partitions() / watermarks() / read().

Three passes over the same topic, all of which must agree before anything is declared captured:
  1. pre-scan  (v2 scan_topic)  -> kafka-topic-fingerprint/v1 + watermarks
  2. dump pass                  -> writes the JSONL; recomputes the same v1 fingerprint inline
  3. post-scan (v2 scan_topic)  -> fingerprint + watermarks
Pre == dump == post fingerprint and identical watermarks are required, and the topic must be exactly one
partition, offsets contiguous from the low watermark, no null values, every value a strict-JSON object.

Outputs (both created with mode 'x'; an existing file is never overwritten):
  <out>             one line per record: {"offset","partition","value","value_len","value_sha256"}
                    ("value" is the exact UTF-8 text of the Kafka value; value_len/sha256 are of its bytes)
  <out>.meta.json   topic, counts, watermarks, the three fingerprints, sha256 of <out>, framing version.
Only base names are recorded; no host path is written into either file.

    python experiments/dump_topic_jsonl.py --topic m6scratch-events-r01 --expected-count 442905 \
        --out data/derived/m6_parity/r01/events.jsonl
"""
from __future__ import annotations

import argparse
import datetime
import hashlib
import json
import os
import struct
import sys
from pathlib import Path
from typing import Any, Dict, Optional

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import validate_kafka_replay_v2 as v  # noqa: E402  (confluent_kafka is imported lazily inside KafkaReader)

META_SCHEMA = "m6-topic-dump-meta/v1"
JSONL_SCHEMA = "m6-topic-dump-jsonl/v1"


class CaptureError(Exception):
    pass


def _sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def meta_path_for(out: Path) -> Path:
    return out.with_name(out.name + ".meta.json")


def _require_clean_scan(ts, label: str, expected_count: int) -> None:
    if ts.error:
        raise CaptureError(f"{label}-scan: {ts.error}")
    if ts.partitions != [0]:
        raise CaptureError(f"{label}-scan: topic must have exactly one partition (0); found {ts.partitions}")
    ps = ts.parts[0]
    if ps.errors:
        raise CaptureError(f"{label}-scan: read errors: {ps.errors[:3]}")
    if not ps.complete:
        raise CaptureError(f"{label}-scan: partition read did not complete")
    if ps.gap_total or ps.null_offsets or ts.bad or ps.tail_offsets:
        raise CaptureError(f"{label}-scan: gaps={ps.gap_total} null_values={len(ps.null_offsets)} "
                           f"non_json_object={len(ts.bad)} records_beyond_end_offset={len(ps.tail_offsets)}")
    if (ps.lo, ps.hi) != (ps.lo2, ps.hi2):
        raise CaptureError(f"{label}-scan: watermarks moved during the read: {(ps.lo, ps.hi)} -> {(ps.lo2, ps.hi2)}")
    if ps.hi - ps.lo != expected_count or ts.fp_frames != expected_count:
        raise CaptureError(f"{label}-scan: expected {expected_count} records, offsets [{ps.lo},{ps.hi}) "
                           f"frames={ts.fp_frames}")
    if not ts.fp_valid or not ts.fingerprint:
        raise CaptureError(f"{label}-scan: fingerprint invalid")


def capture(reader: Any, topic: str, out: Path, expected_count: int, *, script_sha256: Optional[str] = None,
            client_versions: Optional[Dict[str, str]] = None) -> Dict[str, Any]:
    out = Path(out)
    meta_out = meta_path_for(out)
    for p in (out, meta_out):
        if p.exists():
            raise CaptureError(f"refusing to overwrite existing {p.name}")

    pre = v.scan_topic(reader, topic, ())
    _require_clean_scan(pre, "pre", expected_count)
    lo, hi = pre.parts[0].lo, pre.parts[0].hi

    h = hashlib.sha256()
    h.update(v.FP_MAGIC)
    h.update(topic.encode("utf-8") + b"\n")
    frames = 0
    expected_off = lo
    out.parent.mkdir(parents=True, exist_ok=True)
    try:
        f = open(out, "x", encoding="utf-8", newline="\n")  # exclusive create: never overwrites (also closes the check/create race)
    except FileExistsError:
        raise CaptureError(f"refusing to overwrite existing {out.name}") from None
    with f:
        for off, value in reader.read(topic, 0, lo, hi):
            if off >= hi:
                raise CaptureError(f"dump: record at offset {off} beyond the verified end offset {hi}")
            if off != expected_off:
                raise CaptureError(f"dump: offset gap: expected {expected_off}, got {off}")
            if value is None:
                raise CaptureError(f"dump: null value at offset {off}")
            try:
                text = value.decode("utf-8")
                obj = v.strict_json(value)
            except ValueError as e:
                raise CaptureError(f"dump: offset {off}: {e}") from None
            if not isinstance(obj, dict):
                raise CaptureError(f"dump: offset {off}: value is not a JSON object")
            h.update(struct.pack(">iqI", 0, off, len(value)))
            h.update(value)
            frames += 1
            expected_off = off + 1
            f.write(json.dumps({"offset": off, "partition": 0, "value": text, "value_len": len(value),
                                "value_sha256": hashlib.sha256(value).hexdigest()},
                               sort_keys=True, separators=(",", ":"), ensure_ascii=True) + "\n")
    if expected_off != hi:
        raise CaptureError(f"dump: stream ended at offset {expected_off}, verified end offset is {hi}")
    h.update(b"END" + struct.pack(">q", frames))
    dump_fp = h.hexdigest()

    post = v.scan_topic(reader, topic, ())
    _require_clean_scan(post, "post", expected_count)
    if not (pre.fingerprint == dump_fp == post.fingerprint):
        raise CaptureError(f"fingerprints disagree: pre={pre.fingerprint} dump={dump_fp} post={post.fingerprint}")
    if (post.parts[0].lo, post.parts[0].hi) != (lo, hi):
        raise CaptureError("watermarks differ between pre-scan and post-scan")

    meta = {
        "schema": META_SCHEMA, "jsonl_schema": JSONL_SCHEMA,
        "topic": topic, "partition_count": 1, "partition": 0,
        "low_watermark": lo, "high_watermark": hi, "record_count": frames, "expected_count": expected_count,
        "fingerprint_framing": "kafka-topic-fingerprint/v1",
        "fingerprint_pre_scan": pre.fingerprint, "fingerprint_dump_pass": dump_fp,
        "fingerprint_post_scan": post.fingerprint,
        "dump_file": out.name, "dump_file_sha256": _sha256_file(out),
        "captured_utc": datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "capture_script_sha256": script_sha256, "client_versions": client_versions or {},
        "read_only": "assigned consumer (no group join), no commits, no topic or group creation",
    }
    try:
        f = open(meta_out, "x", encoding="utf-8", newline="\n")
    except FileExistsError:
        raise CaptureError(f"refusing to overwrite existing {meta_out.name}") from None
    with f:
        json.dump(meta, f, indent=2, sort_keys=True)
        f.write("\n")
    return meta


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--bootstrap", default="127.0.0.1:9092")
    ap.add_argument("--topic", required=True)
    ap.add_argument("--out", type=Path, required=True)
    ap.add_argument("--expected-count", type=int, required=True)
    ap.add_argument("--idle-timeout", type=float, default=60.0)
    ap.add_argument("--tail-probe-seconds", type=float, default=5.0)
    ap.add_argument("--metadata-timeout", type=float, default=15.0)
    a = ap.parse_args(argv)
    try:
        import confluent_kafka
    except ImportError:
        print("missing dependency: pip install confluent-kafka (global Python, not the pinned .venv)", file=sys.stderr)
        return 2
    versions = {"confluent_kafka": str(confluent_kafka.version()[0]), "librdkafka": str(confluent_kafka.libversion()[0])}
    script_sha = _sha256_file(Path(os.path.abspath(__file__)))
    reader = v.KafkaReader(a.bootstrap, a.idle_timeout, a.tail_probe_seconds, a.metadata_timeout)
    try:
        meta = capture(reader, a.topic, a.out, a.expected_count, script_sha256=script_sha, client_versions=versions)
    except (CaptureError, v.ReaderError) as e:
        print(f"CAPTURE FAILED: {e}", file=sys.stderr)
        return 1
    finally:
        reader.close()
    print(f"captured {meta['record_count']} records from {meta['topic']} offsets "
          f"[{meta['low_watermark']},{meta['high_watermark']})")
    print(f"fingerprint_sha256(v1) pre=dump=post = {meta['fingerprint_dump_pass']}")
    print(f"{a.out.name} sha256 = {meta['dump_file_sha256']}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
