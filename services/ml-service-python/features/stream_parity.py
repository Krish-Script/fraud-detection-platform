"""Milestone 6 stream-parity comparator (DEC-5 gate producer).

Question answered: did the C++ engine, consuming a scratch copy of the replay stream, produce feature vectors that
are (Tier-1) bit-identical to the Python mirror M and identical to the offline matrix the baseline is trained and
evaluated on? A PASS is the only thing that lets ``features.label_gate`` open VALIDATION labels (besides a written
waiver); the gate record this module writes points at the parity ledger entry and carries its LF-normalized SHA-256,
and the gate re-verifies both (kind, status, matrix hash, content hash).

This module is pure Python for the pinned repo-root .venv: it never imports confluent-kafka and never talks to
Kafka. It consumes files only:
  events dump + meta, features dump + meta   (experiments/dump_topic_jsonl.py, run in a separate global Python)
  features.npz + builder report               (features.build_offline_features; matrix hash is pinned)
  frozen frequency table                      (SHA-256 pinned)
  train_transaction.csv + train_identity.csv  (LABEL-FREE: features.csv_loader never indexes isFraud; this module
                                               never imports features.label_gate)
  engine.log                                  (only parsed values and the file's SHA-256 are recorded)
  build record JSON                           (docs/validation/m6_engine_build_record.md describes the schema)

Rules applied (feature contract section E, decision register DEC-3/DEC-4/DEC-5), with NO new tolerance anywhere:
  * every float is compared as its IEEE-754 bit pattern (sign of zero included); ints, bools, strings exactly.
  * engine vs mirror M, all fields, all rows, in the order the engine consumed the events (Tier-1).
  * engine vs offline matrix, every field the matrix holds, all rows, EXCEPT TRAIN freq_*: the matrix uses the
    expanding-count definition (contract section C) while the engine serves the frozen table. TRAIN freq_* is
    therefore claimed only as engine == M(frozen table). The two-part proof: (1) M(frozen table) reproduces the
    matrix's VALIDATION freq_* bit for bit on every VALIDATION row, (2) M(frozen table) differs from the matrix's
    TRAIN freq_* on at least one row (the zero-prior row is NaN in the matrix), so the two definitions are shown to
    be distinct and the TRAIN comparison is not silently vacuous.
  * the emitted stream must equal the committed producer rule (TransactionDT asc, numeric TransactionID asc) over
    the CSV rows; every one of the cap-boundary rows (K_HIST tie groups) is explicitly classified
    ``verified_parity`` or ``parity_not_claimable_pending_DEC-3``. DEC-3 stays OPEN: a pass here covers the scratch
    topic produced by that rule, and says nothing about the existing transaction.events topic (that is E5).

Evidence bound into the entry (all gating): kafka-topics --describe output for each scratch topic (1 partition,
retention.ms=-1, retention.bytes=-1; every supplied capture is parsed and its SHA-256 recorded) and the Java simulator
evidence file (repository commit, simulator-directory tree hash, ReplayPlanner.java blob == the pinned one, simulator
sources src/ and pom.xml clean, same run and events topic). Each cap-boundary row also carries its D.1 bit patterns (engine, mirror M,
matrix) as evidence; classification and gating do not depend on that extra block.

Output: parity ledger entry (kind ``m6_stream_parity``) created exclusively, and, only on pass, the gate record.
No host-specific path and no local username is ever written (base names and SHA-256 values only). Every key and value of
the entry and of the gate record is scanned immediately before writing (features.path_hygiene); a finding, or a local
username that cannot be determined, refuses the write.
"""
from __future__ import annotations

import argparse
import datetime
import hashlib
import importlib.util
import json
import re
import struct
import sys
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence, Tuple

import numpy as np

from .build_offline_features import git_commit
from .csv_loader import (TRAIN, VALIDATION, LoaderError, load_identity_ids, load_rows, order_rows)
from .offline_builder import FEATURE_CONTRACT_VERSION, FREQ_FIELDS, FrozenTable, load_frozen_table
from .path_hygiene import HOST_PATH, HygieneError, host_leaks, host_path_findings, local_usernames, scrub  # noqa: F401
from training.inputs import load_verified_matrix
from training.ledger import check_environment, environment_record, sha256_file_lf_normalized, write_entry

KIND = "m6_stream_parity"
EXPECTED_REPLAY_PLANNER_BLOB = "70eb03909660f435cd37639617c80170dd5fbb3f"   # ReplayPlanner.java (DEC-3 (a) producer rule)
SPEC_REF = "services/ml-service-python/features/stream_parity.py (module docstring); docs/validation/m6_engine_build_record.md"
EXPECTED_SCHEMA_VERSION = "1.0.0"
EXPECTED_MIRROR_BLOB_SHA1 = "5c9c70b0d65d350d534fd4356272d7de3255cbe8"   # corrected M (patch 01, ce6c4824)
FP_MAGIC = b"kafka-topic-fingerprint/v1\n"
DUMP_META_SCHEMA = "m6-topic-dump-meta/v1"
BUILD_RECORD_SCHEMA = "m6-engine-build-record/v1"
CAP = 20  # max examples listed per finding

OUT_KEYS = frozenset({
    "schema_version", "feature_contract_version", "frequency_table_version", "transaction_id", "transaction_dt",
    "computed_at_utc", "freq_card1", "freq_card2", "freq_card3", "freq_card5", "freq_addr1", "freq_addr2",
    "transaction_amt", "card4", "identity_info_present", "entity_key_has_missing_component",
    "amount_zscore_vs_entity_history", "entity_amount_history_sufficient", "txn_count_1h", "txn_count_24h",
    "entity_has_prior_txn", "time_since_entity_last_txn_seconds"})
FREQ_COLS = tuple(f"freq_{f}" for f in FREQ_FIELDS)
FLOAT_COLS = FREQ_COLS + ("transaction_amt", "amount_zscore_vs_entity_history")
INT_COLS = ("transaction_dt", "txn_count_1h", "txn_count_24h", "time_since_entity_last_txn_seconds")
BOOL_COLS = ("identity_info_present", "entity_key_has_missing_component", "entity_amount_history_sufficient",
             "entity_has_prior_txn")
IN_INT_NULLABLE = ("card2", "card3", "card5", "addr1", "addr2")
D1_COLS = ("amount_zscore_vs_entity_history", "entity_amount_history_sufficient")
D1_FLOAT = ("amount_zscore_vs_entity_history",)

_HEX64 = re.compile(r"[0-9a-f]{64}")
_HEX40 = re.compile(r"[0-9a-f]{40}")


class ParityError(Exception):
    pass


class _JF(float):
    """A JSON number that was written as a float literal (so -0.0 and 3.0 keep their type)."""


def _reject(name):
    raise ValueError("non-finite JSON constant")


def _nodup(pairs):
    d = {}
    for k, v in pairs:
        if k in d:
            raise ValueError(f"duplicate key {k!r}")
        d[k] = v
    return d


def strict_loads(text: str):
    return json.loads(text, object_pairs_hook=_nodup, parse_float=_JF, parse_constant=_reject)


def sha256_bytes(b: bytes) -> str:
    return hashlib.sha256(b).hexdigest()


def sha256_file(p: Path) -> str:
    h = hashlib.sha256()
    with open(p, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def sha256_lf(p: Path) -> str:
    return sha256_bytes(Path(p).read_bytes().replace(b"\r\n", b"\n"))


def hexbits(x: float) -> str:
    return "0x%016x" % struct.unpack("<Q", struct.pack("<d", float(x)))[0]


def _bits(a) -> np.ndarray:
    return np.ascontiguousarray(np.asarray(a, dtype="<f8")).view(np.uint64)


# ------------------------------------------------------------------------------------------------ checks
class Checks:
    def __init__(self):
        self.items: List[Dict[str, Any]] = []

    def add(self, cid: str, name: str, ok: bool, detail: Any = None, gating: bool = True) -> bool:
        self.items.append({"id": cid, "name": name, "passed": bool(ok), "gating": gating,
                           "detail": scrub(detail) if isinstance(detail, str) else detail})
        return bool(ok)

    @property
    def passed(self) -> bool:
        return all(i["passed"] for i in self.items if i["gating"])

    def failed_ids(self) -> List[str]:
        return [i["id"] for i in self.items if i["gating"] and not i["passed"]]


# ------------------------------------------------------------------------------------------------ dumps
def read_dump(jsonl: Path, meta_path: Path, *, expected_rows: int, role: str, ck: Checks
              ) -> Optional[Tuple[List[str], Dict[str, Any]]]:
    """Verifies a dump_topic_jsonl.py capture and returns (value texts in offset order, meta) or None."""
    tag = f"S0.{role}"
    try:
        meta = json.loads(Path(meta_path).read_text(encoding="utf-8"))
    except (OSError, ValueError) as e:
        ck.add(f"{tag}.meta", f"{role} dump meta readable", False, f"{type(e).__name__}")
        return None
    fps = [meta.get("fingerprint_pre_scan"), meta.get("fingerprint_dump_pass"), meta.get("fingerprint_post_scan")]
    ok = (meta.get("schema") == DUMP_META_SCHEMA and meta.get("partition_count") == 1 and meta.get("partition") == 0
          and meta.get("low_watermark") == 0 and meta.get("high_watermark") == expected_rows
          and meta.get("record_count") == expected_rows and meta.get("expected_count") == expected_rows
          and meta.get("fingerprint_framing") == "kafka-topic-fingerprint/v1"
          and all(isinstance(x, str) and _HEX64.fullmatch(x) for x in fps) and len(set(fps)) == 1
          and meta.get("dump_file") == Path(jsonl).name)
    ck.add(f"{tag}.meta", f"{role}: single partition, offsets [0,{expected_rows}), pre==dump==post fingerprint",
           ok, {k: meta.get(k) for k in ("topic", "partition_count", "low_watermark", "high_watermark",
                                          "record_count")})
    if not ok:
        return None
    file_sha = sha256_file(jsonl)
    if not ck.add(f"{tag}.file_sha", f"{role}: dump file SHA-256 equals the meta", file_sha == meta.get("dump_file_sha256")):
        return None
    topic = meta.get("topic")
    h = hashlib.sha256(FP_MAGIC + str(topic).encode("utf-8") + b"\n")
    values: List[str] = []
    problem = None
    with open(jsonl, "r", encoding="utf-8", newline="") as f:
        for i, line in enumerate(f):
            try:
                o = json.loads(line, object_pairs_hook=_nodup)
                if set(o) != {"offset", "partition", "value", "value_len", "value_sha256"}:
                    raise ValueError("line keys")
                vb = o["value"].encode("utf-8")
                if (o["offset"] != i or o["partition"] != 0 or o["value_len"] != len(vb)
                        or o["value_sha256"] != sha256_bytes(vb)):
                    raise ValueError("offset/len/sha")
            except (ValueError, AttributeError, TypeError) as e:
                problem = f"line {i}: {e}"
                break
            h.update(struct.pack(">iqI", 0, i, len(vb)) + vb)
            values.append(o["value"])
    if problem is None:
        h.update(b"END" + struct.pack(">q", len(values)))
    ok = problem is None and len(values) == expected_rows and h.hexdigest() == fps[0]
    ck.add(f"{tag}.content", f"{role}: every line self-consistent and the recomputed v1 fingerprint equals the meta",
           ok, problem or {"lines": len(values)})
    return (values, meta) if ok else None


# ------------------------------------------------------------------------------------------------ engine log
_RE_START = re.compile(r"^feature_engine_service: frequency_table_version=(\S+) frequency_table_sha256=([0-9a-f]{64}) "
                       r"sha256_pinned=(yes|no) feature_contract_version=(\S+) input=(\S+) output=(\S+) "
                       r"replay_from=(\d+) exit_on_eof=(yes|no)$")
_RE_SUM = re.compile(r"^summary: seen=(\d+) produced=(\d+) delivered=(\d+) skipped=(\d+) \(decode_failed=(\d+) "
                     r"duplicate=(\d+) out_of_order=(\d+) redelivered_offset=(\d+) pipeline_rejected=(\d+)\) "
                     r"reached_end=(yes|no)$")


def decode_log(raw: bytes) -> str:
    if raw.startswith(b"\xff\xfe") or raw.startswith(b"\xfe\xff"):
        return raw.decode("utf-16")                 # Windows PowerShell 5.1 redirection
    return raw.decode("utf-8-sig", errors="replace")


def parse_engine_log(raw: bytes) -> Dict[str, Any]:
    lines = [ln.strip() for ln in decode_log(raw).replace("\r\n", "\n").replace("\r", "\n").split("\n")]
    starts = [m for m in (_RE_START.match(ln) for ln in lines) if m]
    sums = [m for m in (_RE_SUM.match(ln) for ln in lines) if m]
    out: Dict[str, Any] = {"log_sha256": sha256_bytes(raw), "startup_lines": len(starts), "summary_lines": len(sums),
                           "fatal_lines": sum(1 for ln in lines if "FATAL" in ln),
                           "other_nonempty_lines": sum(1 for ln in lines if ln) - len(starts) - len(sums)}
    if len(starts) == 1:
        g = starts[0].groups()
        out["startup"] = {"frequency_table_version": g[0], "frequency_table_sha256": g[1], "sha256_pinned": g[2],
                          "feature_contract_version": g[3], "input_topic": g[4], "output_topic": g[5],
                          "replay_from": int(g[6]), "exit_on_eof": g[7]}
    if len(sums) == 1:
        g = sums[0].groups()
        out["summary"] = {"seen": int(g[0]), "produced": int(g[1]), "delivered": int(g[2]), "skipped": int(g[3]),
                          "decode_failed": int(g[4]), "duplicate": int(g[5]), "out_of_order": int(g[6]),
                          "redelivered_offset": int(g[7]), "pipeline_rejected": int(g[8]), "reached_end": g[9]}
    return out


# ------------------------------------------------------------------------------------------------ build record
FORBIDDEN_FLAG_TOKENS = ("-ffast-math", "-Ofast", "-mfma", "-mavx2", "-mavx512f", "-march=native", "-mtune=native",
                         "-ffp-contract=fast", "-funsafe-math-optimizations", "-fassociative-math")


def validate_build_record(rec: Any) -> List[str]:
    """Returns the list of problems (empty == the record supports the audited-binary claim)."""
    p: List[str] = []
    if not isinstance(rec, dict) or rec.get("schema") != BUILD_RECORD_SCHEMA:
        return [f"schema must be {BUILD_RECORD_SCHEMA!r}"]
    if not (isinstance(rec.get("source_git_commit"), str) and _HEX40.fullmatch(rec["source_git_commit"])):
        p.append("source_git_commit must be 40 lowercase hex")
    if rec.get("source_tree_clean") is not True:
        p.append("source_tree_clean must be true")
    if rec.get("build_dir_name") != "build-parity":
        p.append("build_dir_name must be 'build-parity'")
    c = rec.get("compiler") if isinstance(rec.get("compiler"), dict) else {}
    if c.get("version") != "16.2.0" or "16.2.0" not in str(c.get("banner", "")) or "MSYS2" not in str(c.get("banner", "")):
        p.append("compiler must be the MSYS2 GCC 16.2.0 (version '16.2.0' and the banner must say so)")
    cm = rec.get("cmake") if isinstance(rec.get("cmake"), dict) else {}
    if cm.get("build_type") != "Release" or not cm.get("version"):
        p.append("cmake.build_type must be 'Release' and cmake.version recorded")
    fl = rec.get("flags") if isinstance(rec.get("flags"), dict) else {}
    cxx = str(fl.get("cxx_flags", ""))
    toks = cxx.split()
    if "-O3" not in toks or "-DNDEBUG" not in toks or not re.search(r"-std=(?:c|gnu)\+\+20\b", cxx):
        p.append("flags.cxx_flags must contain -O3, -DNDEBUG and -std=c++20")
    bad = [t for t in FORBIDDEN_FLAG_TOKENS if t in toks or any(x.startswith(t) for x in toks)]
    if bad:
        p.append(f"flags.cxx_flags contains forbidden flag(s): {bad}")
    if fl.get("default_march") != "nocona" or fl.get("explicit_march") not in (None, "nocona"):
        p.append("target arch must be the MSYS2 default -march=nocona (default_march 'nocona', explicit_march null)")
    ex = rec.get("executable") if isinstance(rec.get("executable"), dict) else {}
    if ex.get("name") != "feature_engine_service.exe" or not _HEX64.fullmatch(str(ex.get("sha256", ""))):
        p.append("executable must be feature_engine_service.exe with a 64-hex sha256")
    fma = rec.get("fma_scan") if isinstance(rec.get("fma_scan"), dict) else {}
    if (fma.get("tool") != "objdump" or fma.get("matches") != 0 or fma.get("scanned_file_sha256") != ex.get("sha256")
            or not fma.get("pattern")):
        p.append("fma_scan must be an objdump scan with matches == 0 of the SAME executable (scanned_file_sha256)")
    ct = rec.get("ctest") if isinstance(rec.get("ctest"), dict) else {}
    if not (isinstance(ct.get("total"), int) and ct.get("total") >= 1 and ct.get("passed") == ct.get("total")
            and ct.get("failed") == 0):
        p.append("ctest must show every test passed (passed == total >= 1, failed == 0)")
    hits = host_path_findings(rec)
    if hits:
        p.append("build record contains a host-specific path; strip it before use")
    return p


# ------------------------------------------------------------------------------------------------ scratch-topic and simulator evidence
_RE_DESC_TOPIC = re.compile(r"\bTopic:\s*(\S+)")
_RE_DESC_PC = re.compile(r"\bPartitionCount:\s*(\d+)")
_RE_DESC_RF = re.compile(r"\bReplicationFactor:\s*(\d+)")
_RE_DESC_CFG = re.compile(r"\bConfigs:\s*(\S*)")
SIM_KEYS = ("run", "events_topic", "git_head", "java_tree", "replay_planner_blob", "java_status_lines")


def parse_topic_describe(raw: bytes) -> Dict[str, Any]:
    """Parse `kafka-topics.sh --describe --topic X` text (UTF-8, UTF-16 or BOM; LF or CRLF). Values that cannot be
    found are None, never guessed."""
    text = decode_log(raw).replace("\r\n", "\n").replace("\r", "\n")
    head = next((ln for ln in text.split("\n") if "PartitionCount:" in ln), "")
    t, pc, rf, cfg = (r.search(head) for r in (_RE_DESC_TOPIC, _RE_DESC_PC, _RE_DESC_RF, _RE_DESC_CFG))
    configs: Dict[str, str] = {}
    if cfg:
        for kv in cfg.group(1).split(","):
            if "=" in kv:
                k, _, v = kv.partition("=")
                configs[k] = v
    return {"sha256": sha256_bytes(raw), "topic": t.group(1) if t else None,
            "partition_count": int(pc.group(1)) if pc else None,
            "replication_factor": int(rf.group(1)) if rf else None,
            "retention_ms": configs.get("retention.ms"), "retention_bytes": configs.get("retention.bytes")}


def describe_problems(parsed: Dict[str, Any], expected_topic: str) -> List[str]:
    p: List[str] = []
    if parsed.get("topic") != expected_topic:
        p.append("describe output is for a different topic than the dumped one")
    if parsed.get("partition_count") != 1:
        p.append(f"PartitionCount must be 1 (found {parsed.get('partition_count')})")
    if parsed.get("retention_ms") != "-1":
        p.append(f"retention.ms must be -1 (found {parsed.get('retention_ms')})")
    if parsed.get("retention_bytes") != "-1":
        p.append(f"retention.bytes must be -1 (found {parsed.get('retention_bytes')})")
    return p


def parse_simulator_evidence(raw: bytes) -> Tuple[Dict[str, str], List[str]]:
    """`key=value` lines; '#' comments and blank lines ignored; unknown or repeated keys are problems."""
    vals: Dict[str, str] = {}
    problems: List[str] = []
    for ln in decode_log(raw).replace("\r\n", "\n").replace("\r", "\n").split("\n"):
        ln = ln.strip()
        if not ln or ln.startswith("#"):
            continue
        k, eq, v = ln.partition("=")
        k, v = k.strip(), v.strip()
        if not eq or k not in SIM_KEYS:
            problems.append("unrecognised line (expected key=value with keys " + ", ".join(SIM_KEYS) + ")")
        elif k in vals:
            problems.append(f"key {k} repeated")
        else:
            vals[k] = v
    problems += [f"missing key {k}" for k in SIM_KEYS if k not in vals]
    for k in ("git_head", "java_tree", "replay_planner_blob"):
        if k in vals and not _HEX40.fullmatch(vals[k]):
            problems.append(f"{k} must be 40 lowercase hex")
    if "java_status_lines" in vals and not re.fullmatch(r"\d+", vals["java_status_lines"]):
        problems.append("java_status_lines must be a non-negative integer")
    return vals, problems


# ------------------------------------------------------------------------------------------------ mirror M
def mirror_path() -> Path:
    return (Path(__file__).resolve().parents[3] / "services" / "feature-engine-cpp" / "experiments"
            / "amount_zscore" / "reference" / "feature_reference_engine.py")


def load_mirror(path: Optional[Path] = None):
    path = Path(path) if path else mirror_path()
    name = "feature_reference_engine_stream_parity"
    spec = importlib.util.spec_from_file_location(name, path)
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    lf = path.read_bytes().replace(b"\r\n", b"\n")
    prov = {"file": path.name, "sha256_lf_normalized": sha256_bytes(lf),
            "git_blob_sha1_lf_normalized": hashlib.sha1(b"blob %d\0" % len(lf) + lf).hexdigest(),
            "note": "LF-normalized hashes; the blob SHA-1 equals the committed git blob when the repository stores LF"}
    return mod, prov


def mirror_table(M, t: FrozenTable):
    mk = lambda f: M.FieldFrequencyTable(k=t.k[f], counts=dict(t.counts[f]))
    return M.FrequencyTable(frequency_table_version=t.version, n_train_rows=t.n_train_rows, alpha=t.alpha,
                            card1=mk("card1"), card2=mk("card2"), card3=mk("card3"), card5=mk("card5"),
                            addr1=mk("addr1"), addr2=mk("addr2"))


# ------------------------------------------------------------------------------------------------ typed parse
def parse_events(values: List[str], ck: Checks) -> Optional[List[Dict[str, Any]]]:
    out, bad = [], []
    for i, text in enumerate(values):
        try:
            o = strict_loads(text)
            if not isinstance(o, dict):
                raise ValueError("not an object")
            tid, dt = o["transaction_id"], o["transaction_dt"]
            amt = o["transaction_amt"]
            if not (isinstance(tid, str) and tid and type(dt) is int and type(amt) in (int, _JF) and type(o["card1"]) is int
                    and type(o["identity_metadata_present"]) is bool
                    and all(o[k] is None or type(o[k]) is int for k in IN_INT_NULLABLE)
                    and (o["card4"] is None or isinstance(o["card4"], str))):
                raise ValueError("field types")
            out.append({"transaction_id": tid, "transaction_dt": dt, "transaction_amt": float(amt),
                        "card1": o["card1"], **{k: o[k] for k in IN_INT_NULLABLE}, "card4": o["card4"],
                        "identity_metadata_present": o["identity_metadata_present"]})
        except (ValueError, KeyError, TypeError) as e:
            bad.append((i, str(e)))
    ck.add("S1.events_parse", "every input event is a strict-JSON object with the expected field types", not bad,
           {"bad_count": len(bad), "first": bad[:CAP]})
    return None if bad else out


def parse_features(values: List[str], ck: Checks) -> Optional[List[Dict[str, Any]]]:
    out, bad = [], []
    for i, text in enumerate(values):
        try:
            o = strict_loads(text)
            if not isinstance(o, dict) or set(o) != OUT_KEYS:
                raise ValueError("key set differs from the 22 expected output keys")
            for k in FLOAT_COLS:
                if type(o[k]) is not _JF:
                    raise ValueError(f"{k} is not a JSON float literal")
            for k in INT_COLS:
                if type(o[k]) is not int:
                    raise ValueError(f"{k} is not a JSON integer")
            for k in BOOL_COLS:
                if type(o[k]) is not bool:
                    raise ValueError(f"{k} is not a JSON boolean")
            for k in ("schema_version", "feature_contract_version", "frequency_table_version", "transaction_id",
                      "computed_at_utc"):
                if not isinstance(o[k], str) or not o[k]:
                    raise ValueError(f"{k} is not a non-empty string")
            if o["card4"] is not None and not isinstance(o["card4"], str):
                raise ValueError("card4 is neither null nor a string")
            out.append(o)
        except (ValueError, KeyError, TypeError) as e:
            bad.append((i, str(e)))
    ck.add("S2.features_parse", "every engine output is a strict-JSON object: exactly the 22 keys, exact JSON types "
           "(float fields written as float literals)", not bad, {"bad_count": len(bad), "first": bad[:CAP]})
    return None if bad else out


# ------------------------------------------------------------------------------------------------ comparison
def _mismatch_rows(a, b) -> np.ndarray:
    return np.nonzero(a != b)[0]


def _d1_evidence(i: int, Ef, Mf, feats, vectors, mat_f, mc, ix) -> Dict[str, Any]:
    """Per-row D.1 evidence (amount z-score and its sufficiency flag): the raw IEEE-754 bit pattern from the engine, from
    mirror M and from the offline matrix, and the three pairwise equalities. Evidence only; classification and gating
    are decided elsewhere and are unchanged."""
    c = D1_FLOAT[0]
    eb, mb, xb = hexbits(Ef[c][i]), hexbits(Mf[c][i]), hexbits(mat_f[c][i])
    es, ms = bool(feats[i]["entity_amount_history_sufficient"]), bool(vectors[i].entity_amount_history_sufficient)
    xs = bool(mc["entity_amount_history_sufficient"][int(ix[i])])
    return {c: {"engine": eb, "mirror_M": mb, "matrix": xb, "engine_equals_M": eb == mb, "engine_equals_matrix": eb == xb},
            "entity_amount_history_sufficient": {"engine": es, "mirror_M": ms, "matrix": xs,
                                                 "engine_equals_M": es == ms, "engine_equals_matrix": es == xs}}


def _examples(pos, ids, field, got, want, fmt) -> List[Dict[str, Any]]:
    return [{"position": int(p), "transaction_id": ids[int(p)], "field": field, "engine": fmt(got[int(p)]),
             "expected": fmt(want[int(p)])} for p in pos[:CAP]]


def run_parity(*, events_dump: Path, events_meta: Path, features_dump: Path, features_meta: Path, matrix_path: Path,
               matrix_sha256: str, builder_report: Path, frequency_table: Path, frequency_table_sha256: str,
               transactions_csv: Path, identity_csv: Path, engine_log: Path, build_record: Path, run: str,
               expected_rows: int, events_describe: Sequence[Path], features_describe: Sequence[Path],
               simulator_evidence: Path, expected_mirror_blob_sha1: str = EXPECTED_MIRROR_BLOB_SHA1,
               expected_replay_planner_blob: str = EXPECTED_REPLAY_PLANNER_BLOB, mirror: Optional[Path] = None,
               ) -> Dict[str, Any]:
    ck = Checks()
    entry: Dict[str, Any] = {
        "kind": KIND, "run_id": f"parity-{run}", "run": run, "spec": SPEC_REF,
        "created_utc": datetime.datetime.now(datetime.timezone.utc).isoformat(),
        "feature_contract_version": FEATURE_CONTRACT_VERSION, "labels_loaded": False,
        "arithmetic_rules": {"floats": "IEEE-754 bit patterns, sign of zero included", "tolerances": "none",
                             "ints_bools_strings": "exact"},
        "dec3": {"status": "OPEN",
                 "scope": "This entry covers the scratch topic produced by the committed ReplayPlanner rule "
                          "(TransactionDT asc, numeric TransactionID asc). It makes no statement about the order in "
                          "the existing transaction.events topic; that is the separate E5 report."},
    }
    try:
        matrix, report = load_verified_matrix(matrix_path, builder_report, matrix_sha256=matrix_sha256)
    except Exception as e:  # InputError, ValueError, OSError
        ck.add("S0.matrix", "matrix + builder report verified (hash-pinned, label-free)", False, f"{type(e).__name__}: {e}")
        return _finish(entry, ck, matrix_sha256)
    ck.add("S0.matrix", "matrix + builder report verified (hash-pinned, label-free)", True,
           {"matrix_sha256": report["matrix_sha256"]})
    n_tr, n_val = report["rows"]["train"], report["rows"]["validation"]
    ck.add("S0.rows", "builder report rows == expected row count", n_tr + n_val == expected_rows,
           {"train": n_tr, "validation": n_val, "expected_total": expected_rows})
    entry.update({"matrix_sha256": report["matrix_sha256"], "matrix_file_sha256": report["matrix_file_sha256"],
                  "builder_report_sha256": sha256_file(builder_report),
                  "builder_git_commit": report.get("builder_git_commit"),
                  "rows": {"train": n_tr, "validation": n_val, "total": expected_rows}})
    ck.add("S0.order_key", "matrix was built in the committed producer order (dt_id)", report.get("order_key") == "dt_id",
           {"order_key": report.get("order_key")})

    # frozen table
    try:
        table = load_frozen_table(frequency_table, expected_sha256=frequency_table_sha256)
        ok = (report.get("frequency_table_sha256") == frequency_table_sha256.lower()
              and report.get("frequency_table_version") == table.version and table.n_train_rows == n_tr)
        ck.add("S0.table", "frozen frequency table is SHA-pinned and is the table the matrix was built with", ok,
               {"frequency_table_version": table.version, "sha256": frequency_table_sha256.lower()})
    except Exception as e:
        ck.add("S0.table", "frozen frequency table is SHA-pinned and is the table the matrix was built with", False,
               f"{type(e).__name__}: {e}")
        return _finish(entry, ck, matrix_sha256)

    # inputs (label-free CSV load)
    try:
        ident = load_identity_ids(identity_csv)
        loaded = load_rows(transactions_csv, ident)
    except (LoaderError, OSError) as e:
        ck.add("S0.csv", "source CSV loads label-free and validates", False, f"{type(e).__name__}: {e}")
        return _finish(entry, ck, matrix_sha256)
    rows = loaded.rows
    ck.add("S0.csv", "source CSV loads label-free (isFraud never read) and row counts match the builder report",
           (sum(r.split == TRAIN for r in rows), sum(r.split == VALIDATION for r in rows)) == (n_tr, n_val),
           {"rows": len(rows), "outside_window_not_retained": loaded.outside_window})
    ins = report.get("inputs_sha256", {})
    ck.add("S0.csv_sha", "CSV files are the ones the matrix was built from",
           ins.get("transactions_csv") == sha256_file(transactions_csv) and ins.get("identity_csv") == sha256_file(identity_csv))

    # build record
    try:
        rec = json.loads(Path(build_record).read_text(encoding="utf-8"))
        problems = validate_build_record(rec)
    except (OSError, ValueError) as e:
        rec, problems = None, [f"unreadable: {type(e).__name__}"]
    ck.add("S0.build_record", "engine build record supports the audited-binary claim (GCC 16.2.0 MSYS2, Release "
           "flags, -march=nocona, zero FMA, CTest all passed)", not problems, problems or "ok")
    if rec is not None and not problems:
        entry["engine_build"] = rec

    # mirror
    try:
        M, prov = load_mirror(mirror)
        entry["mirror_M"] = prov
        ck.add("S0.mirror", "mirror M is the pinned corrected file",
               prov["git_blob_sha1_lf_normalized"] == expected_mirror_blob_sha1,
               {"git_blob_sha1_lf_normalized": prov["git_blob_sha1_lf_normalized"], "expected": expected_mirror_blob_sha1})
    except Exception as e:
        ck.add("S0.mirror", "mirror M loads", False, f"{type(e).__name__}: {e}")
        return _finish(entry, ck, matrix_sha256)

    # dumps
    ev = read_dump(events_dump, events_meta, expected_rows=expected_rows, role="events", ck=ck)
    ft = read_dump(features_dump, features_meta, expected_rows=expected_rows, role="features", ck=ck)
    if ev is None or ft is None:
        return _finish(entry, ck, matrix_sha256)
    ev_values, ev_meta = ev
    ft_values, ft_meta = ft
    ck.add("S0.topics_distinct", "input and output topics are different topics", ev_meta["topic"] != ft_meta["topic"])
    entry["topics"] = {"events": {k: ev_meta.get(k) for k in ("topic", "low_watermark", "high_watermark",
                                                              "fingerprint_dump_pass", "dump_file", "dump_file_sha256")},
                       "features": {k: ft_meta.get(k) for k in ("topic", "low_watermark", "high_watermark",
                                                                "fingerprint_dump_pass", "dump_file", "dump_file_sha256")}}

    # scratch-topic retention + simulator evidence, bound into the entry by SHA-256 and parsed values
    ev_ok, ev_rec = True, {}
    for role, files, meta in (("events", events_describe, ev_meta), ("features", features_describe, ft_meta)):
        recs, probs = [], []
        if not files:
            probs.append("no describe output supplied")
        for f in files:
            try:
                parsed = parse_topic_describe(Path(f).read_bytes())
            except OSError as e:
                probs.append(f"{Path(f).name}: unreadable ({type(e).__name__})")
                continue
            probs += [f"{Path(f).name}: {x}" for x in describe_problems(parsed, meta["topic"])]
            recs.append({"file": Path(f).name, **parsed})
        ev_rec[f"{role}_topic_describe"] = recs
        ev_ok &= ck.add(f"S0.retention_{role}", f"{role} scratch topic: 1 partition, retention.ms=-1 and retention.bytes=-1 "
                        "in every supplied kafka-topics --describe output (file SHA-256 recorded)", not probs, probs or "ok")
    try:
        sim_raw = Path(simulator_evidence).read_bytes()
        sim, sprobs = parse_simulator_evidence(sim_raw)
        sim_sha = sha256_bytes(sim_raw)
    except OSError as e:
        sim, sprobs, sim_sha = {}, [f"unreadable ({type(e).__name__})"], None
    if not sprobs:
        if sim["events_topic"] != ev_meta["topic"]:
            sprobs.append("events_topic differs from the dumped events topic")
        if sim["run"] != run:
            sprobs.append("run differs from --run")
        if sim["replay_planner_blob"] != expected_replay_planner_blob.lower():
            sprobs.append("ReplayPlanner.java blob is not the pinned one (DEC-3 (a) producer rule)")
        if sim["java_status_lines"] != "0":
            sprobs.append("the Java simulator sources (src/ and pom.xml) had uncommitted changes when the replay was run")
    ck.add("S0.simulator", "Java simulator provenance: repository commit, simulator-directory tree hash and ReplayPlanner "
           "blob recorded; ReplayPlanner is the pinned blob; simulator sources (src/, pom.xml) were clean; evidence is for this run and "
           "this events topic", not sprobs, sprobs or "ok")
    entry["scratch_evidence"] = {**ev_rec, "simulator": {"values": sim, "sha256": sim_sha},
                                 "expected_replay_planner_blob": expected_replay_planner_blob.lower(),
                                 "note": "evidence files are text captured by the operator's commands; the entry binds "
                                         "their SHA-256 and the parsed values, it cannot prove the commands were run "
                                         "against the topics named in them"}

    # engine log
    raw = Path(engine_log).read_bytes()
    lg = parse_engine_log(raw)
    st, sm = lg.get("startup"), lg.get("summary")
    ck.add("S0.log_shape", "engine log: exactly one startup line, exactly one summary line, no FATAL",
           lg["startup_lines"] == 1 and lg["summary_lines"] == 1 and lg["fatal_lines"] == 0,
           {k: lg[k] for k in ("startup_lines", "summary_lines", "fatal_lines", "other_nonempty_lines")})
    if st:
        ck.add("S0.log_startup", "engine started on the scratch topics with the pinned table, contract 1.8, "
               "from offset 0, exit-on-eof",
               st["frequency_table_sha256"] == frequency_table_sha256.lower() and st["sha256_pinned"] == "yes"
               and st["feature_contract_version"] == FEATURE_CONTRACT_VERSION
               and st["frequency_table_version"] == table.version and st["input_topic"] == ev_meta["topic"]
               and st["output_topic"] == ft_meta["topic"] and st["replay_from"] == 0 and st["exit_on_eof"] == "yes", st)
    else:
        ck.add("S0.log_startup", "engine startup line present", False)
    if sm:
        ck.add("S0.log_summary", f"engine accounting: seen == produced == delivered == {expected_rows}, skipped 0 "
               "(decode_failed, duplicate, out_of_order, redelivered_offset, pipeline_rejected all 0), end of log reached",
               sm["seen"] == sm["produced"] == sm["delivered"] == expected_rows and all(
                   sm[k] == 0 for k in ("skipped", "decode_failed", "duplicate", "out_of_order", "redelivered_offset",
                                        "pipeline_rejected")) and sm["reached_end"] == "yes", sm)
    else:
        ck.add("S0.log_summary", "engine summary line present", False)
    entry["engine_log"] = {k: v for k, v in lg.items()}

    # parse streams
    events = parse_events(ev_values, ck)
    feats = parse_features(ft_values, ck)
    if events is None or feats is None:
        return _finish(entry, ck, matrix_sha256)

    # ---- S1: input stream
    ids = [e["transaction_id"] for e in events]
    expected_order = order_rows(list(rows), "dt_id")
    exp_ids = [r.transaction_id for r in expected_order]
    ck.add("S1.no_duplicates", "no TransactionID appears twice in the input stream", len(set(ids)) == len(ids))
    ck.add("S1.id_set", "input stream id set == CSV TRAIN+VALIDATION id set (no FINAL HOLDOUT, none missing)",
           set(ids) == set(exp_ids) and len(ids) == len(exp_ids),
           {"stream": len(ids), "csv": len(exp_ids), "missing": len(set(exp_ids) - set(ids)),
            "extra": len(set(ids) - set(exp_ids))})
    dts = [e["transaction_dt"] for e in events]
    ck.add("S1.dt_non_decreasing", "input stream is non-decreasing in TransactionDT",
           all(dts[i] <= dts[i + 1] for i in range(len(dts) - 1)))
    first = next((i for i, (a, b) in enumerate(zip(ids, exp_ids)) if a != b), None)
    order_ok = ids == exp_ids
    ck.add("S1.order", "input stream order == committed producer rule (TransactionDT asc, numeric TransactionID asc) "
           "over the CSV rows", order_ok, None if order_ok else {"first_difference_position": first})
    entry["order"] = {"stream_equals_dt_id_rule": order_ok}
    if not (set(ids) == set(exp_ids) and len(ids) == len(exp_ids)):
        return _finish(entry, ck, matrix_sha256)
    by_id = {r.transaction_id: r for r in rows}
    fidelity: Dict[str, int] = {}
    for e in events:
        r = by_id[e["transaction_id"]]
        pairs = {"transaction_dt": (e["transaction_dt"], r.transaction_dt),
                 "transaction_amt": (hexbits(e["transaction_amt"]), hexbits(r.transaction_amt)),
                 "card1": (e["card1"], r.card1), "card2": (e["card2"], r.card2), "card3": (e["card3"], r.card3),
                 "card5": (e["card5"], r.card5), "addr1": (e["addr1"], r.addr1), "addr2": (e["addr2"], r.addr2),
                 "card4": (e["card4"], r.card4),
                 "identity_metadata_present": (e["identity_metadata_present"], r.identity_info_present)}
        for k, (a, b) in pairs.items():
            if a != b:
                fidelity[k] = fidelity.get(k, 0) + 1
    ck.add("S1.fidelity", "every input event field equals its CSV row (so M and the matrix saw what the engine saw)",
           not fidelity, fidelity or "ok")

    # ---- S2: output stream vs input stream
    fids = [f["transaction_id"] for f in feats]
    ck.add("S2.order", "output stream is 1:1 with the input stream: same ids, same order", fids == ids,
           None if fids == ids else {"first_difference_position": next((i for i, (a, b) in enumerate(zip(fids, ids)) if a != b), None)})
    ck.add("S2.dt", "output transaction_dt == input transaction_dt at every position",
           [f["transaction_dt"] for f in feats] == dts)
    ck.add("S2.versions", "every output carries schema_version 1.0.0, feature_contract_version 1.8 and the pinned "
           "frequency_table_version",
           all(f["schema_version"] == EXPECTED_SCHEMA_VERSION and f["feature_contract_version"] == FEATURE_CONTRACT_VERSION
               and f["frequency_table_version"] == table.version for f in feats))
    if fids != ids:
        return _finish(entry, ck, matrix_sha256)

    # ---- S3a: Tier-1, engine vs mirror M (same inputs, same order, frozen table)
    try:
        txns = [M.Transaction(e["transaction_id"], e["transaction_dt"], e["transaction_amt"], e["card1"], e["card2"],
                              e["card3"], e["card5"], e["addr1"], e["addr2"]) for e in events]
        vectors = M.run_sequence(mirror_table(M, table), txns)
    except Exception as e:
        ck.add("S3a.mirror_run", "mirror M processes the stream", False, f"{type(e).__name__}: {e}")
        return _finish(entry, ck, matrix_sha256)
    n = len(events)
    ck.add("S3a.mirror_run", "mirror M processes the stream", len(vectors) == n, {"vectors": len(vectors)})
    Mf = {c: np.array([getattr(v, c) for v in vectors], dtype="<f8") for c in FREQ_COLS + ("amount_zscore_vs_entity_history",)}
    Ef = {c: np.array([float(f[c]) for f in feats], dtype="<f8") for c in FLOAT_COLS}
    Ef_amt_in = np.array([e["transaction_amt"] for e in events], dtype="<f8")
    tier1: Dict[str, Any] = {}

    def record(name, bad, examples):
        tier1[name] = {"mismatches": int(len(bad)), "examples": examples}

    for c in FREQ_COLS + ("amount_zscore_vs_entity_history",):
        bad = _mismatch_rows(_bits(Ef[c]), _bits(Mf[c]))
        record(c, bad, _examples(bad, ids, c, Ef[c], Mf[c], hexbits))
    bad = _mismatch_rows(_bits(Ef["transaction_amt"]), _bits(Ef_amt_in))
    record("transaction_amt(echo of event)", bad, _examples(bad, ids, "transaction_amt", Ef["transaction_amt"], Ef_amt_in, hexbits))
    m_int = {"txn_count_1h": [v.txn_count_1h for v in vectors], "txn_count_24h": [v.txn_count_24h for v in vectors],
             "time_since_entity_last_txn_seconds": [v.time_since_entity_last_txn_seconds for v in vectors]}
    m_bool = {"entity_key_has_missing_component": [v.entity_key_has_missing_component for v in vectors],
              "entity_has_prior_txn": [v.entity_has_prior_txn for v in vectors],
              "entity_amount_history_sufficient": [v.entity_amount_history_sufficient for v in vectors]}
    for c, want in {**m_int, **m_bool}.items():
        got = [f[c] for f in feats]
        bad = np.array([i for i in range(n) if got[i] != want[i]], dtype=np.int64)
        record(c, bad, _examples(bad, ids, c, got, want, str))
    got = [f["identity_info_present"] for f in feats]
    want = [e["identity_metadata_present"] for e in events]
    bad = np.array([i for i in range(n) if got[i] != want[i]], dtype=np.int64)
    record("identity_info_present(echo of event)", bad, _examples(bad, ids, "identity_info_present", got, want, str))
    got = [f["card4"] for f in feats]
    want = [e["card4"] for e in events]
    bad = np.array([i for i in range(n) if got[i] != want[i]], dtype=np.int64)
    record("card4(echo of event)", bad, _examples(bad, ids, "card4", got, want, str))
    total_t1 = sum(v["mismatches"] for v in tier1.values())
    ck.add("S3a.tier1_engine_vs_M", "Tier-1: engine == mirror M, every field, every row, bit for bit", total_t1 == 0,
           {"rows": n, "fields_compared": len(tier1), "total_mismatches": total_t1})
    entry["tier1_engine_vs_M"] = {"rows": n, "per_field": tier1}
    m_row_bad = np.zeros(n, dtype=bool)
    for c in FREQ_COLS + ("amount_zscore_vs_entity_history",):
        m_row_bad |= _bits(Ef[c]) != _bits(Mf[c])
    m_row_bad |= _bits(Ef["transaction_amt"]) != _bits(Ef_amt_in)
    for c, want in {**m_int, **m_bool}.items():
        m_row_bad |= np.array([f[c] != w for f, w in zip(feats, want)])
    m_row_bad |= np.array([f["identity_info_present"] != e["identity_metadata_present"] for f, e in zip(feats, events)])
    m_row_bad |= np.array([f["card4"] != e["card4"] for f, e in zip(feats, events)])

    # ---- S3b: engine vs offline matrix
    mc = matrix.columns
    mat_ids = [str(int(x)) for x in mc["transaction_id"]]
    ck.add("S3b.matrix_ids", "matrix ids and order == the dt_id order of the CSV rows", mat_ids == exp_ids)
    row_of = {t: i for i, t in enumerate(mat_ids)}
    if len(row_of) != len(mat_ids) or any(t not in row_of for t in ids):
        ck.add("S3b.align", "every stream id is a matrix row", False)
        return _finish(entry, ck, matrix_sha256)
    ix = np.array([row_of[t] for t in ids], dtype=np.int64)
    is_val = mc["split_is_validation"][ix].astype(bool)
    mat_f = {c: mc[c][ix] for c in FREQ_COLS + D1_FLOAT}     # one fancy-index copy per column, reused below
    npz: Dict[str, Any] = {}
    npz_row_bad = np.zeros(n, dtype=bool)         # any non-order-sensitive field differs
    npz_d1_bad = np.zeros(n, dtype=bool)          # D.1 fields differ
    for c in FREQ_COLS:
        d = (_bits(Ef[c]) != _bits(mat_f[c])) & is_val          # VALIDATION only; TRAIN freq_* is a different definition
        npz[c + "(VALIDATION rows)"] = {"mismatches": int(d.sum()), "examples": _examples(np.nonzero(d)[0], ids, c, Ef[c], mat_f[c], hexbits)}
        npz_row_bad |= d
    for c in ("transaction_amt", "amount_zscore_vs_entity_history"):
        col = mat_f[c] if c in mat_f else mc[c][ix]
        d = _bits(Ef[c]) != _bits(col)
        npz[c] = {"mismatches": int(d.sum()), "examples": _examples(np.nonzero(d)[0], ids, c, Ef[c], col, hexbits)}
        if c in D1_COLS:
            npz_d1_bad |= d
        else:
            npz_row_bad |= d
    for c in ("txn_count_1h", "txn_count_24h", "time_since_entity_last_txn_seconds", "entity_key_has_missing_component",
              "entity_has_prior_txn", "entity_amount_history_sufficient", "identity_info_present"):
        want = mc[c][ix]
        got = np.array([f[c] for f in feats], dtype=want.dtype)
        d = got != want
        npz[c] = {"mismatches": int(d.sum()), "examples": _examples(np.nonzero(d)[0], ids, c, got, want, str)}
        if c in D1_COLS:
            npz_d1_bad |= d
        else:
            npz_row_bad |= d
    mat_card4 = mc["card4"][ix]
    d = np.array([f["card4"] != w for f, w in zip(feats, mat_card4)])
    npz["card4"] = {"mismatches": int(d.sum()), "examples": _examples(np.nonzero(d)[0], ids, "card4", [f["card4"] for f in feats], mat_card4, str)}
    npz_row_bad |= d
    total_npz = sum(v["mismatches"] for v in npz.values())
    ck.add("S3b.engine_vs_matrix", "engine == offline matrix on every field the matrix holds, every row (TRAIN freq_* "
           "excluded: different definition, see the two-part proof)", total_npz == 0,
           {"rows": n, "total_mismatches": total_npz})
    entry["engine_vs_matrix"] = {"rows": n, "per_field": npz,
                                 "train_freq_excluded": "matrix TRAIN freq_* are expanding counts (contract section C); "
                                                        "the engine serves the frozen table. Claimed only as engine == M(frozen)."}

    # ---- S3c: two-part frozen-table proof for TRAIN freq_*
    part1_bad = 0
    part2_diff_rows = np.zeros(n, dtype=bool)
    for c in FREQ_COLS:
        mat = mat_f[c]
        part1_bad += int(((_bits(Mf[c]) != _bits(mat)) & is_val).sum())
        part2_diff_rows |= (_bits(Mf[c]) != _bits(mat)) & ~is_val
    nan_rows = ~is_val & np.logical_and.reduce([np.isnan(mat_f[c]) for c in FREQ_COLS])
    zero_prior_finite = bool(all(np.isfinite(Mf[c][nan_rows]).all() for c in FREQ_COLS)) if nan_rows.any() else True
    ck.add("S3c.part1", "two-part proof (1): M(frozen table) reproduces the matrix's VALIDATION freq_* bit for bit on "
           "every VALIDATION row", part1_bad == 0, {"validation_rows": int(is_val.sum()), "mismatches": part1_bad})
    ck.add("S3c.part2", "two-part proof (2): M(frozen table) differs from the matrix's TRAIN freq_* on at least one "
           "TRAIN row (zero-prior rows are NaN in the matrix, finite in M)", bool(part2_diff_rows.any()) and zero_prior_finite,
           {"train_rows_where_definitions_differ": int(part2_diff_rows.sum()), "train_zero_prior_nan_rows": int(nan_rows.sum()),
            "train_rows": int((~is_val).sum())})
    entry["train_freq_claim"] = ("TRAIN freq_* parity is claimed as engine == M(frozen table) only (Tier-1 check S3a), "
                                 "not as engine == matrix; the matrix definition is the expanding count")

    # ---- S4: cap-boundary rows (K_HIST tie groups)
    cap = report.get("diagnostics", {}).get("cap_boundary_rows")
    if not isinstance(cap, list):
        ck.add("S4.cap_rows_listed", "builder report lists the cap-boundary rows", False)
        return _finish(entry, ck, matrix_sha256)
    pos_of = {t: i for i, t in enumerate(ids)}
    classified = []
    for c in cap:
        tid = c["transaction_id"]
        i = pos_of.get(tid)
        if i is None:
            classified.append({**c, "classification": "parity_not_claimable_pending_DEC-3", "reason": "not in the stream"})
            continue
        reasons = []
        if not order_ok:
            reasons.append("stream order differs from the dt_id rule")
        if m_row_bad[i]:
            reasons.append("engine differs from M")
        if npz_row_bad[i] or npz_d1_bad[i]:
            reasons.append("engine differs from the matrix")
        classified.append({"transaction_id": tid, "split": c["split"], "value_sensitive": bool(c["value_sensitive"]),
                           "stream_position": i, "d1": _d1_evidence(i, Ef, Mf, feats, vectors, mat_f, mc, ix),
                           "classification": "verified_parity" if not reasons else "parity_not_claimable_pending_DEC-3",
                           "reason": "; ".join(reasons) if reasons else None})
    nv = sum(1 for c in classified if c["classification"] == "verified_parity")
    diag = report.get("diagnostics", {})
    ck.add("S4.cap_rows_complete", "cap-boundary list matches the builder diagnostics (total and value-sensitive)",
           len(classified) == diag.get("cap_boundary_rows_total")
           and sum(1 for c in classified if c["value_sensitive"]) == diag.get("cap_boundary_value_sensitive_total"),
           {"listed": len(classified), "value_sensitive": sum(1 for c in classified if c["value_sensitive"])})
    ck.add("S4.cap_rows_classified", "every cap-boundary row is classified verified_parity (bit-exact vs M and vs the "
           "matrix, on an emitted order equal to the dt_id rule)", nv == len(classified),
           {"verified_parity": nv, "parity_not_claimable_pending_DEC-3": len(classified) - nv})
    entry["cap_boundary_rows"] = {
        "total": len(classified), "value_sensitive": sum(1 for c in classified if c["value_sensitive"]),
        "verified_parity": nv, "parity_not_claimable_pending_DEC-3": len(classified) - nv,
        "by_split": {s: {"total": sum(1 for c in classified if c["split"] == s),
                         "value_sensitive": sum(1 for c in classified if c["split"] == s and c["value_sensitive"])}
                     for s in (TRAIN, VALIDATION)},
        "rows": classified,
        "note": "B_row / 2*B_row stay PROVISIONAL and non-gating; this classification is about equality of values, "
                "not about a bound."}
    train_eq = ~is_val & np.logical_and.reduce([_bits(Ef[c]) == _bits(mat_f[c]) for c in FREQ_COLS])
    entry["descriptive"] = {"train_rows_where_engine_equals_matrix_freq_all_six": int(train_eq.sum()),
        "note": "descriptive only; not a parity claim (different definitions)"}
    return _finish(entry, ck, matrix_sha256)


def _finish(entry: Dict[str, Any], ck: Checks, matrix_sha256: str) -> Dict[str, Any]:
    entry.setdefault("matrix_sha256", str(matrix_sha256).lower())
    entry["checks"] = ck.items
    entry["status"] = "passed" if ck.passed else "failed"
    entry["failed_gating_checks"] = ck.failed_ids()
    return entry


# ------------------------------------------------------------------------------------------------ CLI
def main(argv: Optional[Sequence[str]] = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--run", required=True, help="run id, e.g. r01 (ledger entry parity-<run>)")
    ap.add_argument("--events-dump", type=Path, required=True)
    ap.add_argument("--events-meta", type=Path, default=None, help="default: <events-dump>.meta.json")
    ap.add_argument("--features-dump", type=Path, required=True)
    ap.add_argument("--features-meta", type=Path, default=None)
    ap.add_argument("--matrix", type=Path, required=True)
    ap.add_argument("--matrix-sha256", required=True)
    ap.add_argument("--builder-report", type=Path, required=True)
    ap.add_argument("--frequency-table", type=Path, required=True)
    ap.add_argument("--frequency-table-sha256", required=True)
    ap.add_argument("--transactions", type=Path, required=True, help="train_transaction.csv (read label-free)")
    ap.add_argument("--identity", type=Path, required=True)
    ap.add_argument("--engine-log", type=Path, required=True)
    ap.add_argument("--build-record", type=Path, required=True)
    ap.add_argument("--expected-rows", type=int, default=442_905)
    ap.add_argument("--events-describe", type=Path, nargs="+", required=True,
                    help="kafka-topics.sh --describe output for the scratch events topic (one or more captures)")
    ap.add_argument("--features-describe", type=Path, nargs="+", required=True,
                    help="kafka-topics.sh --describe output for the scratch features topic")
    ap.add_argument("--simulator-evidence", type=Path, required=True,
                    help="key=value text: run, events_topic, git_head, java_tree, replay_planner_blob, java_status_lines")
    ap.add_argument("--expected-replay-planner-blob", default=EXPECTED_REPLAY_PLANNER_BLOB)
    ap.add_argument("--expected-mirror-blob-sha1", default=EXPECTED_MIRROR_BLOB_SHA1)
    ap.add_argument("--lockfile", type=Path, required=True)
    ap.add_argument("--expected-python", default="3.11.7")
    ap.add_argument("--ledger-dir", type=Path, required=True)
    a = ap.parse_args(argv)
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._\-]*", a.run) or ".." in a.run:
        print("ABORT: unsafe --run", file=sys.stderr)
        return 2
    run_id, gate_id = f"parity-{a.run}", f"gate-stream-parity-{a.run}"
    for rid in (run_id, gate_id):
        if (a.ledger_dir / f"{rid}.json").exists():
            print(f"ABORT: {rid}.json already exists; refusing to overwrite", file=sys.stderr)
            return 2
    problems = check_environment(a.lockfile, a.expected_python)
    if problems:
        print("ABORT: environment does not match the lockfile:\n  " + "\n  ".join(problems), file=sys.stderr)
        return 2
    em = a.events_meta or a.events_dump.with_name(a.events_dump.name + ".meta.json")
    fm = a.features_meta or a.features_dump.with_name(a.features_dump.name + ".meta.json")
    entry = run_parity(events_dump=a.events_dump, events_meta=em, features_dump=a.features_dump, features_meta=fm,
                       matrix_path=a.matrix, matrix_sha256=a.matrix_sha256, builder_report=a.builder_report,
                       frequency_table=a.frequency_table, frequency_table_sha256=a.frequency_table_sha256,
                       transactions_csv=a.transactions, identity_csv=a.identity, engine_log=a.engine_log,
                       build_record=a.build_record, run=a.run, expected_rows=a.expected_rows,
                       events_describe=a.events_describe, features_describe=a.features_describe,
                       simulator_evidence=a.simulator_evidence, expected_mirror_blob_sha1=a.expected_mirror_blob_sha1,
                       expected_replay_planner_blob=a.expected_replay_planner_blob)
    entry["environment"] = environment_record(a.lockfile, a.expected_python)
    entry["inputs"] = {
        "events_dump": {"file": a.events_dump.name, "sha256": sha256_file(a.events_dump)},
        "events_meta": {"file": em.name, "sha256": sha256_file(em)},
        "features_dump": {"file": a.features_dump.name, "sha256": sha256_file(a.features_dump)},
        "features_meta": {"file": fm.name, "sha256": sha256_file(fm)},
        "matrix_file": {"file": a.matrix.name, "sha256": sha256_file(a.matrix)},
        "builder_report": {"file": a.builder_report.name, "sha256": sha256_file(a.builder_report)},
        "frequency_table": {"file": a.frequency_table.name, "sha256": sha256_file(a.frequency_table)},
        "transactions_csv": {"file": a.transactions.name, "sha256": sha256_file(a.transactions)},
        "identity_csv": {"file": a.identity.name, "sha256": sha256_file(a.identity)},
        "engine_log": {"file": a.engine_log.name, "sha256": sha256_file(a.engine_log)},
        "build_record": {"file": a.build_record.name, "sha256": sha256_file(a.build_record)},
        "events_describe": [{"file": f.name, "sha256": sha256_file(f)} for f in a.events_describe],
        "features_describe": [{"file": f.name, "sha256": sha256_file(f)} for f in a.features_describe],
        "simulator_evidence": {"file": a.simulator_evidence.name, "sha256": sha256_file(a.simulator_evidence)},
        "lockfile": {"file": a.lockfile.name, "sha256_raw_bytes": sha256_file(a.lockfile)}}
    entry["args"] = {"run": a.run, "expected_rows": a.expected_rows, "expected_mirror_blob_sha1": a.expected_mirror_blob_sha1,
                     "frequency_table_sha256": a.frequency_table_sha256.lower()}
    entry["harness"] = {"module_sha256_lf_normalized": sha256_lf(Path(__file__)), "git_commit": git_commit()}
    try:
        forbid = local_usernames()
    except HygieneError as e:
        print(f"ABORT: {e}", file=sys.stderr)
        return 2
    leaks = host_path_findings(entry, forbid)
    if leaks:
        print(f"ABORT: refusing to write a ledger entry containing a host path or local username at: {leaks[:5]}",
              file=sys.stderr)
        return 2
    path = write_entry(a.ledger_dir, run_id, entry)
    print(f"ledger entry: {path.name}  status={entry['status']}")
    for c in entry["checks"]:
        if c["gating"] and not c["passed"]:
            print(f"  FAILED {c['id']}: {c['name']}")
    if entry["status"] != "passed":
        print("NO gate record written (status is not 'passed').")
        return 1
    gate = {"gate": "stream_parity", "status": "passed", "ledger_entry": run_id,
            "ledger_entry_sha256_lf": sha256_file_lf_normalized(path)}
    if host_path_findings(gate, forbid):
        print("ABORT: gate record would contain a host path or local username; not written", file=sys.stderr)
        return 2
    gpath = write_entry(a.ledger_dir, gate_id, gate)
    print(f"gate record: {gpath.name}  ledger_entry_sha256_lf={gate['ledger_entry_sha256_lf']}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
