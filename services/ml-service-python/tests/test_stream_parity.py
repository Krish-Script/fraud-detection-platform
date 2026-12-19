"""Tests for features/stream_parity.py on a SYNTHETIC world (no Kafka, no C++ engine, no real data).

The "engine" under test is mirror M itself, serialised the way the C++ codec serialises (JSON float literals, 22
keys). That makes the happy path a real end-to-end run of the comparator, and lets every mutation test change ONE
thing and assert that exactly the responsible check fails. Nothing here proves anything about the real C++ binary.
"""
import copy
import csv
import hashlib
import importlib.util
import json
import platform
import re
import struct
import subprocess
import sys
from importlib import metadata
from pathlib import Path

import numpy as np
import pytest

pytest.importorskip("sklearn")

from features import label_gate, stream_parity as sp
from features.csv_loader import TRAIN, VALIDATION
from features.offline_builder import FREQ_FIELDS, FeatureMatrix, build_features
from tests.helpers import frozen_table_from, load_mirror, synthetic_rows
from training import ledger

M = load_mirror()
PY = platform.python_version()
SVC = Path(__file__).resolve().parents[1]
REPO = Path(__file__).resolve().parents[3]
EVENTS_TOPIC, FEATURES_TOPIC = "m6scratch-events-t", "m6scratch-features-t"


def enc(o):
    return json.dumps(o, separators=(",", ":")).encode("utf-8")


def sha(p):
    return hashlib.sha256(Path(p).read_bytes()).hexdigest()


def fmt_amt(x):
    return repr(float(x))


# ------------------------------------------------------------------------------------------------ the world
@pytest.fixture(scope="module")
def world(tmp_path_factory):
    d = tmp_path_factory.mktemp("parity_world")
    rows = synthetic_rows(n_train=1100, n_val=400)                 # (dt, numeric id) order
    table = frozen_table_from(rows)
    matrix = build_features(rows, table)
    # --- files the builder would have consumed / produced
    tcsv, icsv = d / "train_transaction.csv", d / "train_identity.csv"
    with open(tcsv, "w", encoding="utf-8", newline="") as f:
        w = csv.writer(f)
        w.writerow(["TransactionID", "isFraud", "TransactionDT", "TransactionAmt", "card1", "card2", "card3", "card4",
                    "card5", "addr1", "addr2"])
        for r in rows:
            nn = lambda x: "" if x is None else str(x)
            w.writerow([r.transaction_id, "POISON-NOT-A-LABEL", r.transaction_dt, fmt_amt(r.transaction_amt), r.card1,
                        nn(r.card2), nn(r.card3), "" if r.card4 is None else r.card4, nn(r.card5), nn(r.addr1),
                        nn(r.addr2)])
    with open(icsv, "w", encoding="utf-8", newline="") as f:
        w = csv.writer(f)
        w.writerow(["TransactionID", "id_01"])
        for r in rows:
            if r.identity_info_present:
                w.writerow([r.transaction_id, "1"])
    tpath = d / "freq-test.json"
    doc = {"artifact_schema_version": "1.0.0", "feature_contract_version": "1.8", "frequency_table_version": table.version,
           "n_train_rows": table.n_train_rows, "alpha": table.alpha,
           "fields": {f: {"k": table.k[f], "counts": {str(k): v for k, v in sorted(table.counts[f].items())}}
                      for f in FREQ_FIELDS}}
    tpath.write_text(json.dumps(doc, sort_keys=True), encoding="ascii")
    return dict(dir=d, rows=rows, table=table, matrix=matrix, tcsv=tcsv, icsv=icsv, tpath=tpath, tsha=sha(tpath))


def write_matrix(dirpath, matrix, world, name="features"):
    npz = dirpath / f"{name}.npz"
    matrix.save_npz(npz)
    n_tr = int((~matrix.columns["split_is_validation"]).sum())
    report = {"kind": "m6_offline_feature_matrix", "labels_loaded": False, "feature_contract_version": "1.8",
              "feature_contract_document_commit": "22d76b71ff0bde7cfe375d56c080b9ed089a6947",
              "builder_git_commit": "test", "order_key": "dt_id", "k_hist": 500, "alpha": 1.0,
              "frequency_table_version": world["table"].version, "frequency_table_sha256": world["tsha"],
              "inputs_sha256": {"transactions_csv": sha(world["tcsv"]), "identity_csv": sha(world["icsv"])},
              "rows": {"train": n_tr, "validation": len(matrix) - n_tr, "outside_window_not_retained": 0},
              "matrix_sha256": matrix.sha256(), "matrix_file_sha256": sha(npz),
              "diagnostics": copy.deepcopy(world["matrix"].diagnostics)}
    rp = dirpath / f"{name}.report.json"
    rp.write_text(json.dumps(report), encoding="utf-8")
    return npz, rp, report["matrix_sha256"]


def event_objs(rows):
    return [{"schema_version": "1.0.0", "event_id": f"e{i}", "transaction_id": r.transaction_id,
             "transaction_dt": r.transaction_dt, "event_published_at_utc": "2026-01-01T00:00:00Z",
             "transaction_amt": r.transaction_amt, "card1": r.card1, "card2": r.card2, "card3": r.card3,
             "card5": r.card5, "addr1": r.addr1, "addr2": r.addr2, "card4": r.card4,
             "identity_metadata_present": r.identity_info_present} for i, r in enumerate(rows)]


def engine_objs(events, table):
    """What a correct engine emits for these events in this order (mirror M, serialised like the C++ codec)."""
    txns = [M.Transaction(e["transaction_id"], e["transaction_dt"], e["transaction_amt"], e["card1"], e["card2"],
                          e["card3"], e["card5"], e["addr1"], e["addr2"]) for e in events]
    from features.stream_parity import mirror_table
    out = []
    for v, e in zip(M.run_sequence(mirror_table(M, table), txns), events):
        out.append({"schema_version": "1.0.0", "feature_contract_version": "1.8", "frequency_table_version": table.version,
                    "transaction_id": v.transaction_id, "transaction_dt": v.transaction_dt,
                    "computed_at_utc": "2026-01-01T00:00:00.000Z",
                    "freq_card1": v.freq_card1, "freq_card2": v.freq_card2, "freq_card3": v.freq_card3,
                    "freq_card5": v.freq_card5, "freq_addr1": v.freq_addr1, "freq_addr2": v.freq_addr2,
                    "transaction_amt": e["transaction_amt"], "card4": e["card4"],
                    "identity_info_present": e["identity_metadata_present"],
                    "entity_key_has_missing_component": v.entity_key_has_missing_component,
                    "amount_zscore_vs_entity_history": v.amount_zscore_vs_entity_history,
                    "entity_amount_history_sufficient": v.entity_amount_history_sufficient,
                    "txn_count_1h": v.txn_count_1h, "txn_count_24h": v.txn_count_24h,
                    "entity_has_prior_txn": v.entity_has_prior_txn,
                    "time_since_entity_last_txn_seconds": v.time_since_entity_last_txn_seconds})
    return out


def write_dump(dirpath, name, topic, values, *, meta_over=None, line_over=None):
    """values: list of bytes. Writes <name>.jsonl and <name>.jsonl.meta.json in the dump_topic_jsonl.py format."""
    jp = dirpath / f"{name}.jsonl"
    h = hashlib.sha256(b"kafka-topic-fingerprint/v1\n" + topic.encode() + b"\n")
    with open(jp, "w", encoding="utf-8", newline="\n") as f:
        for i, vb in enumerate(values):
            line = {"offset": i, "partition": 0, "value": vb.decode("utf-8"), "value_len": len(vb),
                    "value_sha256": hashlib.sha256(vb).hexdigest()}
            if line_over and i in line_over:
                line.update(line_over[i])
            f.write(json.dumps(line, sort_keys=True, separators=(",", ":")) + "\n")
            h.update(struct.pack(">iqI", 0, i, len(vb)) + vb)
    h.update(b"END" + struct.pack(">q", len(values)))
    fp = h.hexdigest()
    meta = {"schema": "m6-topic-dump-meta/v1", "jsonl_schema": "m6-topic-dump-jsonl/v1", "topic": topic,
            "partition_count": 1, "partition": 0, "low_watermark": 0, "high_watermark": len(values),
            "record_count": len(values), "expected_count": len(values), "fingerprint_framing": "kafka-topic-fingerprint/v1",
            "fingerprint_pre_scan": fp, "fingerprint_dump_pass": fp, "fingerprint_post_scan": fp,
            "dump_file": jp.name, "dump_file_sha256": sha(jp)}
    if meta_over:
        meta.update(meta_over)
    mp = dirpath / f"{name}.jsonl.meta.json"
    mp.write_text(json.dumps(meta), encoding="utf-8")
    return jp, mp


def good_log(n, world, **over):
    st = {"ftv": world["table"].version, "sha": world["tsha"], "pinned": "yes", "fcv": "1.8", "inp": EVENTS_TOPIC,
          "out": FEATURES_TOPIC, "rf": "0", "eof": "yes"}
    sm = {"seen": n, "produced": n, "delivered": n, "skipped": 0, "df": 0, "dup": 0, "ooo": 0, "red": 0, "rej": 0, "end": "yes"}
    for k, v in over.items():
        (st if k in st else sm)[k] = v
    return (f"feature_engine_service: frequency_table_version={st['ftv']} frequency_table_sha256={st['sha']} "
            f"sha256_pinned={st['pinned']} feature_contract_version={st['fcv']} input={st['inp']} output={st['out']} "
            f"replay_from={st['rf']} exit_on_eof={st['eof']}\n"
            f"summary: seen={sm['seen']} produced={sm['produced']} delivered={sm['delivered']} skipped={sm['skipped']} "
            f"(decode_failed={sm['df']} duplicate={sm['dup']} out_of_order={sm['ooo']} redelivered_offset={sm['red']} "
            f"pipeline_rejected={sm['rej']}) reached_end={sm['end']}\n")


def good_build_record():
    exe = "ab" * 32
    return {"schema": "m6-engine-build-record/v1", "source_git_commit": "f" * 40, "source_tree_clean": True,
            "build_dir_name": "build-parity",
            "compiler": {"banner": "g++.exe (Rev4, Built by MSYS2 project) 16.2.0", "version": "16.2.0"},
            "cmake": {"version": "3.31.0", "generator": "Ninja", "build_type": "Release"},
            "flags": {"cxx_flags": "-O3 -DNDEBUG -std=c++20", "default_march": "nocona", "explicit_march": None},
            "fma_scan": {"tool": "objdump", "pattern": "vfmadd|vfmsub|vfnmadd|vfnmsub", "scanned_file": "feature_engine_service.exe",
                         "scanned_file_sha256": exe, "matches": 0},
            "ctest": {"total": 12, "passed": 12, "failed": 0},
            "executable": {"name": "feature_engine_service.exe", "sha256": exe}}


def good_describe(topic, *, pc=1, ms="-1", by="-1", eol="\n", cfg=True):
    c = f"Configs: retention.ms={ms},retention.bytes={by}" if cfg else "Configs: "
    return (f"Topic: {topic}\tTopicId: AbCdEfGhIjKlMnOpQrStUv\tPartitionCount: {pc}\tReplicationFactor: 1\t{c}{eol}"
            f"\tTopic: {topic}\tPartition: 0\tLeader: 1\tReplicas: 1\tIsr: 1{eol}")


PLANNER_BLOB = "70eb03909660f435cd37639617c80170dd5fbb3f"


def good_sim(**over):
    v = {"run": "t01", "events_topic": EVENTS_TOPIC, "git_head": "a" * 40, "java_tree": "b" * 40,
         "replay_planner_blob": PLANNER_BLOB, "java_status_lines": "0"}
    v.update(over)
    return "".join(f"{k}={x}\n" for k, x in v.items() if x is not None)


class Case:
    """One comparator run. Every part can be replaced before .run()."""

    def __init__(self, world, tmp_path):
        self.w, self.dir = world, tmp_path
        self.rows = world["rows"]
        self.events = event_objs(self.rows)
        self.feats = None                      # None -> engine_objs(events)
        self.feature_texts = None              # list[str] overriding the encoded features
        self.matrix = world["matrix"]
        self.log = None
        self.build_record = good_build_record()
        self.expect_blob = sp.EXPECTED_MIRROR_BLOB_SHA1
        self.tsha = world["tsha"]
        self.matrix_sha_override = None
        self.event_meta_over = self.feature_meta_over = None
        self.event_line_over = None
        self.csv = world["tcsv"]
        self.expected_rows = len(self.rows)
        self.events_describe = [good_describe(EVENTS_TOPIC)]       # texts (str) or bytes, one file each
        self.features_describe = [good_describe(FEATURES_TOPIC)]
        self.sim = good_sim()

    def kwargs(self):
        w, d = self.w, self.dir
        npz, rp, msha = write_matrix(d, self.matrix, w)
        ev_bytes = [enc(e) for e in self.events]
        feats = self.feats if self.feats is not None else engine_objs(self.events, w["table"])
        ft_bytes = [t.encode() for t in self.feature_texts] if self.feature_texts is not None else [enc(f) for f in feats]
        ejp, emp = write_dump(d, "events", EVENTS_TOPIC, ev_bytes, meta_over=self.event_meta_over, line_over=self.event_line_over)
        fjp, fmp = write_dump(d, "features", FEATURES_TOPIC, ft_bytes, meta_over=self.feature_meta_over)
        lp = d / "engine.log"
        lp.write_text(self.log if self.log is not None else good_log(len(self.events), w), encoding="utf-8")
        bp = d / "build_record.json"
        bp.write_text(json.dumps(self.build_record), encoding="utf-8")

        def put(name, texts):
            out = []
            for k, t in enumerate(texts):
                f = d / f"{name}_{k}.txt"
                f.write_bytes(t if isinstance(t, bytes) else t.encode("utf-8"))
                out.append(f)
            return out
        sp_ = d / "simulator_evidence.txt"
        sp_.write_bytes(self.sim if isinstance(self.sim, bytes) else self.sim.encode("utf-8"))
        return dict(events_dump=ejp, events_meta=emp, features_dump=fjp, features_meta=fmp, matrix_path=npz,
                    matrix_sha256=self.matrix_sha_override or msha, builder_report=rp, frequency_table=w["tpath"],
                    frequency_table_sha256=self.tsha, transactions_csv=self.csv, identity_csv=w["icsv"], engine_log=lp,
                    build_record=bp, run="t01", expected_rows=self.expected_rows,
                    expected_mirror_blob_sha1=self.expect_blob,
                    events_describe=put("events_describe", self.events_describe),
                    features_describe=put("features_describe", self.features_describe), simulator_evidence=sp_)

    def run(self):
        return sp.run_parity(**self.kwargs())


def failed(entry):
    return set(entry["failed_gating_checks"])


@pytest.fixture
def case(world, tmp_path):
    return Case(world, tmp_path)


# ================================================================================================ happy path
def test_happy_path_passes_every_check_and_covers_all_fields(case):
    e = case.run()
    assert e["status"] == "passed", e["failed_gating_checks"]
    assert all(c["passed"] for c in e["checks"] if c["gating"])
    assert e["kind"] == "m6_stream_parity" and e["run_id"] == "parity-t01" and e["labels_loaded"] is False
    n = len(case.rows)
    assert e["tier1_engine_vs_M"]["rows"] == n
    t1 = e["tier1_engine_vs_M"]["per_field"]
    for c in (*sp.FREQ_COLS, "amount_zscore_vs_entity_history", "txn_count_1h", "txn_count_24h",
              "time_since_entity_last_txn_seconds", "entity_key_has_missing_component", "entity_has_prior_txn",
              "entity_amount_history_sufficient"):
        assert t1[c]["mismatches"] == 0, c
    assert {"transaction_amt(echo of event)", "identity_info_present(echo of event)", "card4(echo of event)"} <= set(t1)
    mat = e["engine_vs_matrix"]["per_field"]
    assert all(mat[c + "(VALIDATION rows)"]["mismatches"] == 0 for c in sp.FREQ_COLS)
    assert not any(k in mat for k in sp.FREQ_COLS)            # TRAIN freq_* is never compared to the matrix
    assert e["dec3"]["status"] == "OPEN" and "E5" in e["dec3"]["scope"]
    assert e["order"]["stream_equals_dt_id_rule"] is True


def test_cap_boundary_rows_are_all_explicitly_classified(case, world):
    e = case.run()
    cb = e["cap_boundary_rows"]
    diag = world["matrix"].diagnostics
    assert cb["total"] == diag["cap_boundary_rows_total"] >= 1
    assert cb["value_sensitive"] == diag["cap_boundary_value_sensitive_total"] >= 1
    assert cb["verified_parity"] == cb["total"] and cb["parity_not_claimable_pending_DEC-3"] == 0
    assert {r["classification"] for r in cb["rows"]} == {"verified_parity"}
    assert set(cb["by_split"]) == {"TRAIN", "VALIDATION"}


def bits_hex(x):
    return "0x%016x" % struct.unpack("<Q", struct.pack("<d", float(x)))[0]


# ------------------------------------------------------------------------------------------------ per-row D.1 evidence
def test_every_cap_boundary_row_carries_independently_computed_d1_bit_patterns(case, world):
    e = case.run()
    rows = e["cap_boundary_rows"]["rows"]
    assert len(rows) == world["matrix"].diagnostics["cap_boundary_rows_total"] >= 1
    feats = engine_objs(case.events, world["table"])
    mat = world["matrix"].columns
    mat_pos = {str(int(t)): i for i, t in enumerate(mat["transaction_id"])}
    txns = [M.Transaction(x["transaction_id"], x["transaction_dt"], x["transaction_amt"], x["card1"], x["card2"],
                          x["card3"], x["card5"], x["addr1"], x["addr2"]) for x in case.events]
    mv = M.run_sequence(sp.mirror_table(M, world["table"]), txns)
    for r in rows:
        i = r["stream_position"]
        assert case.events[i]["transaction_id"] == r["transaction_id"]
        z = r["d1"]["amount_zscore_vs_entity_history"]
        assert z["engine"] == bits_hex(feats[i]["amount_zscore_vs_entity_history"])
        assert z["mirror_M"] == bits_hex(mv[i].amount_zscore_vs_entity_history)
        assert z["matrix"] == bits_hex(mat["amount_zscore_vs_entity_history"][mat_pos[r["transaction_id"]]])
        assert re.fullmatch(r"0x[0-9a-f]{16}", z["engine"]) and z["engine_equals_M"] is True and z["engine_equals_matrix"] is True
        f = r["d1"]["entity_amount_history_sufficient"]
        assert f["engine"] is feats[i]["entity_amount_history_sufficient"]
        assert f["mirror_M"] is mv[i].entity_amount_history_sufficient
        assert f["matrix"] is bool(mat["entity_amount_history_sufficient"][mat_pos[r["transaction_id"]]])
        assert f["engine_equals_M"] is True and f["engine_equals_matrix"] is True
        assert r["classification"] == "verified_parity"       # evidence added; classification unchanged


def test_d1_evidence_shows_the_exact_differing_bits_when_the_engine_is_one_ulp_off_on_a_cap_row(case, world):
    cap = case.w["matrix"].diagnostics["cap_boundary_rows"][0]["transaction_id"]
    idx = [x["transaction_id"] for x in case.events].index(cap)
    feats = engine_objs(case.events, world["table"])
    good = feats[idx]["amount_zscore_vs_entity_history"]
    mutate_feature(case, world, idx, "amount_zscore_vs_entity_history", ulp_up)
    e = case.run()
    row = next(r for r in e["cap_boundary_rows"]["rows"] if r["transaction_id"] == cap)
    z = row["d1"]["amount_zscore_vs_entity_history"]
    assert z["engine"] == bits_hex(ulp_up(good)) and z["mirror_M"] == bits_hex(good) == z["matrix"]
    assert z["engine_equals_M"] is False and z["engine_equals_matrix"] is False
    assert row["classification"] == "parity_not_claimable_pending_DEC-3"       # classification/gating unchanged
    assert {"S3a.tier1_engine_vs_M", "S3b.engine_vs_matrix", "S4.cap_rows_classified"} <= failed(e)


def test_d1_evidence_shows_the_matrix_bits_when_only_the_matrix_differs(case, world):
    m = world["matrix"]
    cap = m.diagnostics["cap_boundary_rows"][0]["transaction_id"]
    cols = {k: v.copy() for k, v in m.columns.items()}
    j = [str(int(t)) for t in cols["transaction_id"]].index(cap)
    good = float(cols["amount_zscore_vs_entity_history"][j])
    cols["amount_zscore_vs_entity_history"][j] = ulp_up(good)
    case.matrix = FeatureMatrix(cols, m.diagnostics)
    e = case.run()
    row = next(r for r in e["cap_boundary_rows"]["rows"] if r["transaction_id"] == cap)
    z = row["d1"]["amount_zscore_vs_entity_history"]
    assert z["engine"] == z["mirror_M"] == bits_hex(good) and z["matrix"] == bits_hex(ulp_up(good))
    assert z["engine_equals_M"] is True and z["engine_equals_matrix"] is False
    assert row["classification"] == "parity_not_claimable_pending_DEC-3" and "matrix" in row["reason"]


def test_d1_sufficiency_flag_difference_is_recorded_per_row(case, world):
    cap = case.w["matrix"].diagnostics["cap_boundary_rows"][0]["transaction_id"]
    idx = [x["transaction_id"] for x in case.events].index(cap)
    mutate_feature(case, world, idx, "entity_amount_history_sufficient", lambda b: not b)
    e = case.run()
    f = next(r for r in e["cap_boundary_rows"]["rows"] if r["transaction_id"] == cap)["d1"]["entity_amount_history_sufficient"]
    assert f["engine_equals_M"] is False and f["engine_equals_matrix"] is False and f["mirror_M"] == f["matrix"]


def test_d1_evidence_for_a_cap_row_missing_from_the_stream_is_absent_not_invented(case, world):
    e = case.run()
    # rows present in the stream all have it; the not-in-stream branch carries no d1 (nothing was emitted to compare)
    assert all("d1" in r for r in e["cap_boundary_rows"]["rows"] if r.get("stream_position") is not None)


# ------------------------------------------------------------------------------------------------ vectorised TRAIN-row loops
class _CountingColumns(dict):
    def __init__(self, d):
        super().__init__(d)
        self.reads = 0

    def __getitem__(self, k):
        self.reads += 1
        return super().__getitem__(k)


def test_train_row_aggregates_do_not_index_the_matrix_once_per_row(case, world, monkeypatch):
    """The real run has 295,270 TRAIN rows; indexing a column (a full-array copy) inside a per-row loop is O(n^2)."""
    real = sp.load_verified_matrix
    box = {}

    def spy(*a, **k):
        m, rep = real(*a, **k)
        box["cols"] = _CountingColumns(m.columns)
        m.columns = box["cols"]
        return m, rep
    monkeypatch.setattr(sp, "load_verified_matrix", spy)
    e = case.run()
    n_train = e["rows"]["train"]
    assert e["status"] == "passed" and n_train >= 1000
    assert box["cols"].reads < 200, box["cols"].reads        # a per-TRAIN-row loop would read >= n_train times


EQ_ROWS = 37


def test_vectorised_train_aggregates_equal_a_slow_per_row_reference(case, world):
    # make a known number of TRAIN rows agree with the engine on all six freq_* (the synthetic matrix has none)
    m = world["matrix"]
    cols = {k: v.copy() for k, v in m.columns.items()}
    ids0 = [x["transaction_id"] for x in case.events]
    pos0 = {str(int(t)): i for i, t in enumerate(cols["transaction_id"])}
    feats0 = engine_objs(case.events, world["table"])
    chosen = [k for k, tid in enumerate(ids0) if not bool(cols["split_is_validation"][pos0[tid]])][100:100 + EQ_ROWS]
    for k in chosen:
        for c in sp.FREQ_COLS:
            cols[c][pos0[ids0[k]]] = feats0[k][c]
    partial = [k for k, tid in enumerate(ids0) if not bool(cols["split_is_validation"][pos0[tid]])][300:303]
    for k in partial:                                                        # some, but not all, six freq_* are NaN
        cols["freq_card1"][pos0[ids0[k]]] = np.nan
    val_rows = [k for k, tid in enumerate(ids0) if bool(cols["split_is_validation"][pos0[tid]])][:2]
    for k in val_rows:                                                       # all six NaN, but on VALIDATION rows
        for c in sp.FREQ_COLS:
            cols[c][pos0[ids0[k]]] = np.nan
    case.matrix = FeatureMatrix(cols, m.diagnostics)
    e = case.run()
    mc = cols
    mat_pos = {str(int(t)): i for i, t in enumerate(mc["transaction_id"])}
    ids = [x["transaction_id"] for x in case.events]
    feats = engine_objs(case.events, world["table"])
    slow_eq = slow_nan = 0
    for k, tid in enumerate(ids):
        j = mat_pos[tid]
        if bool(mc["split_is_validation"][j]):
            continue
        cols = ["freq_" + f for f in FREQ_FIELDS]
        if all(bits_hex(feats[k][c]) == bits_hex(mc[c][j]) for c in cols):
            slow_eq += 1
        if all(np.isnan(mc[c][j]) for c in cols):
            slow_nan += 1
    assert e["descriptive"]["train_rows_where_engine_equals_matrix_freq_all_six"] == slow_eq
    part2 = next(c for c in e["checks"] if c["id"] == "S3c.part2")
    assert part2["detail"]["train_zero_prior_nan_rows"] == slow_nan >= 1
    assert slow_eq == EQ_ROWS      # non-vacuous: the matrix was edited so exactly these TRAIN rows agree with the engine


# ------------------------------------------------------------------------------------------------ scratch-topic and simulator evidence
def test_happy_entry_binds_describe_files_and_simulator_evidence_by_hash_and_value(case):
    kw = case.kwargs()
    e = sp.run_parity(**kw)
    assert e["status"] == "passed", e["failed_gating_checks"]
    ev = e["scratch_evidence"]
    for role, key in (("events", "events_describe"), ("features", "features_describe")):
        rec = ev[f"{role}_topic_describe"]
        assert [r["file"] for r in rec] == [f.name for f in kw[key]]
        assert [r["sha256"] for r in rec] == [sha(f) for f in kw[key]]
        assert (rec[0]["partition_count"], rec[0]["retention_ms"], rec[0]["retention_bytes"]) == (1, "-1", "-1")
        assert rec[0]["topic"] == (EVENTS_TOPIC if role == "events" else FEATURES_TOPIC)
    sim = ev["simulator"]
    assert sim["sha256"] == sha(kw["simulator_evidence"])
    assert sim["values"] == {"run": "t01", "events_topic": EVENTS_TOPIC, "git_head": "a" * 40, "java_tree": "b" * 40,
                             "replay_planner_blob": PLANNER_BLOB, "java_status_lines": "0"}
    assert ev["expected_replay_planner_blob"] == PLANNER_BLOB
    ids = {c["id"] for c in e["checks"] if c["gating"]}
    assert {"S0.retention_events", "S0.retention_features", "S0.simulator"} <= ids


def test_two_describe_captures_per_topic_are_each_checked_and_each_hashed(case):
    case.events_describe = [good_describe(EVENTS_TOPIC), good_describe(EVENTS_TOPIC, eol="\r\n")]
    e = case.run()
    assert e["status"] == "passed" and len(e["scratch_evidence"]["events_topic_describe"]) == 2
    assert len({r["sha256"] for r in e["scratch_evidence"]["events_topic_describe"]}) == 2
    case.events_describe = [good_describe(EVENTS_TOPIC), good_describe(EVENTS_TOPIC, ms="604800000")]
    e = case.run()
    assert failed(e) == {"S0.retention_events"} and "events_describe_1.txt" in json.dumps(e["checks"])


@pytest.mark.parametrize("kind,text", [
    ("retention_ms_default_7_days", good_describe(EVENTS_TOPIC, ms="604800000")),
    ("retention_bytes_limited", good_describe(EVENTS_TOPIC, by="1073741824")),
    ("no_config_overrides_shown", good_describe(EVENTS_TOPIC, cfg=False)),
    ("two_partitions", good_describe(EVENTS_TOPIC, pc=2)),
    ("other_topic", good_describe("transaction.events")),
    ("empty_file", ""),
    ("not_a_describe_output", "hello\n"),
])
def test_bad_events_describe_fails_only_the_events_retention_check(case, kind, text):
    case.events_describe = [text]
    e = case.run()
    assert e["status"] == "failed" and failed(e) == {"S0.retention_events"}, kind


def test_bad_features_describe_fails_only_the_features_retention_check(case):
    case.features_describe = [good_describe(FEATURES_TOPIC, ms="86400000")]
    assert failed(case.run()) == {"S0.retention_features"}


def test_missing_describe_evidence_fails(case):
    case.events_describe = []
    assert failed(case.run()) == {"S0.retention_events"}


def test_windows_powershell_utf16_describe_output_is_accepted(case):
    txt = good_describe(EVENTS_TOPIC, eol="\r\n")
    case.events_describe = [b"\xff\xfe" + txt.encode("utf-16-le")]
    e = case.run()
    assert e["status"] == "passed", e["failed_gating_checks"]
    assert e["scratch_evidence"]["events_topic_describe"][0]["retention_ms"] == "-1"


@pytest.mark.parametrize("kind,over,drop", [
    ("wrong_planner_blob", {"replay_planner_blob": "c" * 40}, None),
    ("dirty_simulator_dir", {"java_status_lines": "2"}, None),
    ("other_events_topic", {"events_topic": "transaction.events"}, None),
    ("other_run", {"run": "r99"}, None),
    ("bad_hex_head", {"git_head": "xyz"}, None),
    ("short_tree", {"java_tree": "b" * 39}, None),
    ("non_numeric_status", {"java_status_lines": "none"}, None),
    ("missing_key", {"git_head": None}, "git_head"),
])
def test_simulator_evidence_problems_fail_only_the_simulator_check(case, kind, over, drop):
    case.sim = good_sim(**over)
    e = case.run()
    assert failed(e) == {"S0.simulator"}, kind


def test_simulator_evidence_with_unknown_repeated_or_missing_file_fails(case):
    case.sim = good_sim() + "extra=1\n"
    assert failed(case.run()) == {"S0.simulator"}
    case.sim = good_sim() + "git_head=" + "d" * 40 + "\n"
    assert failed(case.run()) == {"S0.simulator"}
    kw = case.kwargs()
    kw["simulator_evidence"] = kw["simulator_evidence"].with_name("absent.txt")
    assert "S0.simulator" in failed(sp.run_parity(**kw))


def test_simulator_evidence_accepts_comments_blank_lines_crlf_and_utf16(case):
    case.sim = "# produced by the run commands\r\n\r\n" + good_sim().replace("\n", "\r\n")
    assert case.run()["status"] == "passed"
    case.sim = b"\xff\xfe" + good_sim().encode("utf-16-le")
    assert case.run()["status"] == "passed"


def test_expected_replay_planner_blob_can_be_overridden_explicitly(case):
    case.sim = good_sim(replay_planner_blob="c" * 40)
    kw = case.kwargs()
    assert sp.run_parity(**kw, expected_replay_planner_blob="c" * 40)["status"] == "passed"


def test_cli_requires_the_evidence_arguments_and_records_their_files_without_paths(case, world, tmp_path):
    led = tmp_path / "ledger"
    assert sp.main(cli_args(case, led, lockfile(tmp_path))) == 0
    entry = json.loads((led / "parity-t01.json").read_text())
    assert entry["inputs"]["simulator_evidence"]["file"] == "simulator_evidence.txt"
    assert [x["file"] for x in entry["inputs"]["events_describe"]] == ["events_describe_0.txt"]
    assert host_hits(entry, (str(tmp_path), tmp_path.name)) == []
    args = cli_args(case, tmp_path / "l2", lockfile(tmp_path))
    i = args.index("--simulator-evidence")
    with pytest.raises(SystemExit):
        sp.main(args[:i] + args[i + 2:])


def test_two_part_frozen_table_proof_is_reported(case):
    e = case.run()
    c = {x["id"]: x for x in e["checks"]}
    assert c["S3c.part1"]["passed"] and c["S3c.part1"]["detail"]["mismatches"] == 0
    assert c["S3c.part2"]["passed"] and c["S3c.part2"]["detail"]["train_zero_prior_nan_rows"] >= 1
    assert c["S3c.part2"]["detail"]["train_rows_where_definitions_differ"] >= 1
    assert "engine == M(frozen table) only" in e["train_freq_claim"]


# ================================================================================================ mutation: Tier-1 fields
def mutate_feature(case, world, idx, key, fn):
    feats = engine_objs(case.events, world["table"])
    feats[idx][key] = fn(feats[idx][key])
    case.feats = feats


def ulp_up(x):
    return struct.unpack("<d", struct.pack("<Q", struct.unpack("<Q", struct.pack("<d", x))[0] + 1))[0]


def first_index(case, pred):
    return next(i for i, r in enumerate(case.rows) if pred(r))


@pytest.mark.parametrize("col", sp.FREQ_COLS)
def test_one_ulp_in_any_freq_field_on_a_validation_row_fails_both_comparisons(case, world, col):
    i = first_index(case, lambda r: r.split == VALIDATION)
    mutate_feature(case, world, i, col, ulp_up)
    e = case.run()
    assert e["status"] == "failed"
    assert {"S3a.tier1_engine_vs_M", "S3b.engine_vs_matrix", "S4.cap_rows_classified"} & failed(e) >= {"S3a.tier1_engine_vs_M", "S3b.engine_vs_matrix"}
    assert e["tier1_engine_vs_M"]["per_field"][col]["mismatches"] == 1


@pytest.mark.parametrize("col", sp.FREQ_COLS)
def test_one_ulp_in_any_freq_field_on_a_TRAIN_row_is_caught_by_M_not_the_matrix(case, world, col):
    i = first_index(case, lambda r: r.split == TRAIN) + 5
    mutate_feature(case, world, i, col, ulp_up)
    e = case.run()
    assert failed(e) == {"S3a.tier1_engine_vs_M"}
    assert e["tier1_engine_vs_M"]["per_field"][col]["mismatches"] == 1


def test_no_tolerance_one_ulp_in_zscore_fails(case, world):
    i = next(i for i, f in enumerate(engine_objs(case.events, world["table"])) if f["entity_amount_history_sufficient"])
    mutate_feature(case, world, i, "amount_zscore_vs_entity_history", ulp_up)
    e = case.run()
    assert {"S3a.tier1_engine_vs_M", "S3b.engine_vs_matrix"} <= failed(e)


def test_sign_of_zero_is_compared(case, world):
    feats = engine_objs(case.events, world["table"])
    i = next(i for i, f in enumerate(feats) if f["amount_zscore_vs_entity_history"] == 0.0)
    assert not np.signbit(feats[i]["amount_zscore_vs_entity_history"])
    texts = [json.dumps(f, separators=(",", ":")) for f in feats]
    assert '"amount_zscore_vs_entity_history":0.0' in texts[i]
    texts[i] = texts[i].replace('"amount_zscore_vs_entity_history":0.0', '"amount_zscore_vs_entity_history":-0.0')
    case.feature_texts = texts
    e = case.run()
    assert {"S3a.tier1_engine_vs_M", "S3b.engine_vs_matrix"} <= failed(e)
    assert e["tier1_engine_vs_M"]["per_field"]["amount_zscore_vs_entity_history"]["examples"][0]["engine"] == "0x8000000000000000"


def test_float_field_written_as_integer_literal_is_refused(case, world):
    feats = engine_objs(case.events, world["table"])
    i = next(i for i, f in enumerate(feats) if f["amount_zscore_vs_entity_history"] == 0.0)
    texts = [json.dumps(f, separators=(",", ":")) for f in feats]
    texts[i] = texts[i].replace('"amount_zscore_vs_entity_history":0.0', '"amount_zscore_vs_entity_history":0')
    case.feature_texts = texts
    assert "S2.features_parse" in failed(case.run())


@pytest.mark.parametrize("key,fn", [
    ("txn_count_1h", lambda x: x + 1), ("txn_count_24h", lambda x: x + 1),
    ("time_since_entity_last_txn_seconds", lambda x: x + 1), ("entity_has_prior_txn", lambda x: not x),
    ("entity_key_has_missing_component", lambda x: not x), ("entity_amount_history_sufficient", lambda x: not x),
    ("identity_info_present", lambda x: not x), ("card4", lambda x: "zzz" if x is None else None),
    ("transaction_amt", ulp_up)])
def test_any_single_discrete_or_echo_field_mismatch_fails(case, world, key, fn):
    mutate_feature(case, world, 700, key, fn)
    e = case.run()
    assert e["status"] == "failed" and "S3a.tier1_engine_vs_M" in failed(e)
    assert "S3b.engine_vs_matrix" in failed(e)


def test_computed_at_utc_is_not_compared_but_must_be_a_string(case, world):
    feats = engine_objs(case.events, world["table"])
    for i, f in enumerate(feats):
        f["computed_at_utc"] = f"2026-01-01T00:00:{i % 60:02d}.000Z"          # differs on every row: fine
    case.feats = feats
    assert case.run()["status"] == "passed"
    feats[3]["computed_at_utc"] = 12345
    case.feats = feats
    assert "S2.features_parse" in failed(case.run())


# ================================================================================================ mutation: stream shape
def test_missing_extra_and_misspelled_output_keys_are_refused(case, world):
    for mut in (lambda f: f.pop("txn_count_1h"), lambda f: f.update(extra=1),
                lambda f: f.update({"txn_count_1H": f.pop("txn_count_1h")})):
        feats = engine_objs(case.events, world["table"])
        mut(feats[10])
        case.feats = feats
        assert "S2.features_parse" in failed(case.run())


def test_dropped_duplicated_or_swapped_output_records_fail(case, world):
    base = engine_objs(case.events, world["table"])
    case.expected_rows = len(base)
    dropped = base[:50] + base[51:]
    case.feats = dropped
    assert case.run()["status"] == "failed"                                   # count no longer matches the dump meta
    dup = base[:50] + [base[50]] + base[50:-1]
    case.feats = dup
    e = case.run()
    assert "S2.order" in failed(e)
    swapped = list(base)
    swapped[20], swapped[21] = swapped[21], swapped[20]
    case.feats = swapped
    assert "S2.order" in failed(case.run())


def test_wrong_versions_in_outputs_fail(case, world):
    for key, val in (("schema_version", "2.0.0"), ("feature_contract_version", "1.7"), ("frequency_table_version", "other")):
        feats = engine_objs(case.events, world["table"])
        feats[0][key] = val
        case.feats = feats
        assert "S2.versions" in failed(case.run()), key


def test_output_dt_must_equal_input_dt(case, world):
    feats = engine_objs(case.events, world["table"])
    feats[5]["transaction_dt"] += 1
    case.feats = feats
    assert "S2.dt" in failed(case.run())


# ================================================================================================ mutation: input stream
def test_event_missing_extra_or_holdout_row_fails_id_set(case):
    case.events = case.events[:-1]
    case.expected_rows = len(case.events)
    assert "S1.id_set" in failed(case.run())


def test_event_with_holdout_dt_fails(case):
    ev = list(case.events)
    ev[-1] = dict(ev[-1], transaction_id="99999999", transaction_dt=11_246_700)
    case.events = ev
    assert "S1.id_set" in failed(case.run())


def test_event_field_differing_from_csv_fails_fidelity(case):
    ev = list(case.events)
    ev[40] = dict(ev[40], transaction_amt=ulp_up(ev[40]["transaction_amt"]))
    ev[41] = dict(ev[41], card3=999)
    case.events = ev
    e = case.run()
    assert "S1.fidelity" in failed(e)
    detail = {c["id"]: c for c in e["checks"]}["S1.fidelity"]["detail"]
    assert detail["transaction_amt"] == 1 and detail["card3"] == 1


def test_duplicate_event_id_fails(case):
    ev = list(case.events)
    ev[60] = dict(ev[60], transaction_id=ev[59]["transaction_id"])
    case.events = ev
    assert "S1.no_duplicates" in failed(case.run())


def test_dt_decrease_fails(case, world):
    case.feats = engine_objs(case.events, world["table"])       # the fake engine cannot process a dt decrease itself
    ev = list(case.events)
    ev[100], ev[300] = ev[300], ev[100]
    case.events = ev
    e = case.run()
    assert "S1.dt_non_decreasing" in failed(e) and "S1.order" in failed(e)


def swap_cap_tie_group(case):
    """Swap two same-dt, same-entity rows (different amounts) straddling the K_HIST boundary of the cap row."""
    cap = [c for c in case.w["matrix"].diagnostics["cap_boundary_rows"] if c["value_sensitive"]][0]
    ids = [r.transaction_id for r in case.rows]
    ci = ids.index(cap["transaction_id"])
    cr = case.rows[ci]
    key = lambda r: (r.card1, r.card2, r.card3, r.card5, r.addr1)
    priors = [j for j in range(ci) if key(case.rows[j]) == key(cr) and case.rows[j].transaction_dt < cr.transaction_dt]
    m = len(priors)
    a, b = priors[m - 500 - 1], priors[m - 500]
    assert case.rows[a].transaction_dt == case.rows[b].transaction_dt
    assert case.rows[a].transaction_amt != case.rows[b].transaction_amt
    ev = list(case.events)
    ev[a], ev[b] = ev[b], ev[a]
    case.events = ev
    return cap["transaction_id"]


def test_tie_order_differing_from_the_producer_rule_fails_and_the_cap_row_is_not_claimable(case):
    cap_id = swap_cap_tie_group(case)           # engine == M on this order, but the order is not the dt_id rule
    e = case.run()
    assert e["status"] == "failed"
    assert {"S1.order", "S3b.engine_vs_matrix", "S4.cap_rows_classified"} <= failed(e)
    assert "S3a.tier1_engine_vs_M" not in failed(e)                        # the engine is right about ITS input
    row = next(r for r in e["cap_boundary_rows"]["rows"] if r["transaction_id"] == cap_id)
    assert row["classification"] == "parity_not_claimable_pending_DEC-3"
    assert "order" in row["reason"]
    assert e["cap_boundary_rows"]["parity_not_claimable_pending_DEC-3"] >= 1


def test_cap_row_value_differing_in_the_engine_is_not_claimable(case, world):
    cap = world["matrix"].diagnostics["cap_boundary_rows"][0]["transaction_id"]
    i = [r.transaction_id for r in case.rows].index(cap)
    mutate_feature(case, world, i, "amount_zscore_vs_entity_history", ulp_up)
    e = case.run()
    row = next(r for r in e["cap_boundary_rows"]["rows"] if r["transaction_id"] == cap)
    assert row["classification"] == "parity_not_claimable_pending_DEC-3"
    assert e["status"] == "failed"


def _cap_row_position(case, world):
    cap = world["matrix"].diagnostics["cap_boundary_rows"][0]["transaction_id"]
    return cap, [r.transaction_id for r in case.rows].index(cap)


def test_cap_row_reason_names_each_cause_separately_engine_vs_M_only(case, world):
    cap, i = _cap_row_position(case, world)
    key = "amount_zscore_vs_entity_history"
    feats = engine_objs(case.events, world["table"])
    feats[i][key] = ulp_up(feats[i][key])                       # engine value differs from M ...
    case.feats = feats
    m = world["matrix"]
    cols = {k: v.copy() for k, v in m.columns.items()}
    cols[key][i] = feats[i][key]                                # ... but the matrix holds the same (wrong) value
    case.matrix = FeatureMatrix(cols, m.diagnostics)
    e = case.run()
    row = next(r for r in e["cap_boundary_rows"]["rows"] if r["transaction_id"] == cap)
    assert row["classification"] == "parity_not_claimable_pending_DEC-3"
    assert row["reason"] == "engine differs from M"


def test_cap_row_reason_names_each_cause_separately_engine_vs_matrix_only(case, world):
    cap, i = _cap_row_position(case, world)
    key = "amount_zscore_vs_entity_history"
    m = world["matrix"]
    cols = {k: v.copy() for k, v in m.columns.items()}
    cols[key][i] = ulp_up(float(cols[key][i]))                  # matrix differs; engine == M untouched
    case.matrix = FeatureMatrix(cols, m.diagnostics)
    e = case.run()
    row = next(r for r in e["cap_boundary_rows"]["rows"] if r["transaction_id"] == cap)
    assert row["classification"] == "parity_not_claimable_pending_DEC-3"
    assert row["reason"] == "engine differs from the matrix"
    assert "S3a.tier1_engine_vs_M" not in failed(e)


# ================================================================================================ mutation: matrix side
def test_matrix_validation_freq_off_by_one_ulp_fails_part1(case, world):
    m = world["matrix"]
    cols = {k: v.copy() for k, v in m.columns.items()}
    j = int(np.nonzero(cols["split_is_validation"])[0][3])
    cols["freq_card1"][j] = ulp_up(float(cols["freq_card1"][j]))
    case.matrix = FeatureMatrix(cols, m.diagnostics)
    e = case.run()
    assert {"S3c.part1", "S3b.engine_vs_matrix"} <= failed(e)


def test_matrix_train_freq_equal_to_frozen_definition_fails_part2(case, world):
    m = world["matrix"]
    cols = {k: v.copy() for k, v in m.columns.items()}
    ev = case.events
    feats = engine_objs(ev, world["table"])
    for i, f in enumerate(feats):                      # make the matrix's TRAIN freq_* the frozen-table values
        if not cols["split_is_validation"][i]:
            for fld in FREQ_FIELDS:
                cols[f"freq_{fld}"][i] = f[f"freq_{fld}"]
    case.matrix = FeatureMatrix(cols, m.diagnostics)
    assert "S3c.part2" in failed(case.run())


def test_matrix_d1_value_differing_from_engine_fails(case, world):
    m = world["matrix"]
    cols = {k: v.copy() for k, v in m.columns.items()}
    cols["amount_zscore_vs_entity_history"][900] = ulp_up(float(cols["amount_zscore_vs_entity_history"][900]))
    case.matrix = FeatureMatrix(cols, m.diagnostics)
    assert "S3b.engine_vs_matrix" in failed(case.run())


def test_matrix_not_in_dt_id_order_fails(case, world):
    m = world["matrix"]
    perm = np.arange(len(m)); perm[[10, 11]] = perm[[11, 10]]
    cols = {k: v[perm] for k, v in m.columns.items()}
    case.matrix = FeatureMatrix(cols, m.diagnostics)
    assert "S3b.matrix_ids" in failed(case.run())


def test_wrong_matrix_pin_or_table_pin_stops_early(case):
    case.matrix_sha_override = "0" * 64
    e = case.run()
    assert failed(e) == {"S0.matrix"} and e["status"] == "failed"
    c2 = Case(case.w, case.dir / "x"); (case.dir / "x").mkdir()
    c2.tsha = "1" * 64
    assert "S0.table" in failed(c2.run())


def test_csv_that_is_not_the_builders_csv_fails(case, world, tmp_path):
    other = tmp_path / "other.csv"
    other.write_text(world["tcsv"].read_text(encoding="utf-8").replace("POISON-NOT-A-LABEL", "POISON-2", 1),
                     encoding="utf-8")                      # still loads; only the byte pin can notice
    case.csv = other
    e = case.run()
    assert failed(e) == {"S0.csv_sha"}


def test_mirror_pin_mismatch_fails(case):
    case.expect_blob = "0" * 40
    assert "S0.mirror" in failed(case.run())


def test_row_count_expectation_mismatch_fails(case):
    case.expected_rows = len(case.rows) + 1
    assert "S0.rows" in failed(case.run())


# ================================================================================================ dumps
def test_tampered_dump_line_dump_meta_and_file_hash_are_detected(case):
    case.event_line_over = {7: {"value_sha256": "0" * 64}}
    assert "S0.events.content" in failed(case.run())
    case.event_line_over = {7: {"offset": 8}}
    assert "S0.events.content" in failed(case.run())
    case.event_line_over = None
    case.event_meta_over = {"high_watermark": 5}
    assert "S0.events.meta" in failed(case.run())
    case.event_meta_over = {"dump_file_sha256": "0" * 64}
    assert "S0.events.file_sha" in failed(case.run())
    case.event_meta_over = {"fingerprint_post_scan": "0" * 64}
    assert "S0.events.meta" in failed(case.run())
    case.event_meta_over = {"partition_count": 2}
    assert "S0.events.meta" in failed(case.run())
    case.event_meta_over = {"low_watermark": 1}
    assert "S0.events.meta" in failed(case.run())
    case.event_meta_over = {"fingerprint_pre_scan": "f" * 64, "fingerprint_dump_pass": "f" * 64, "fingerprint_post_scan": "f" * 64}
    assert "S0.events.content" in failed(case.run())      # equal fingerprints, but not the file's real fingerprint


def test_dump_meta_counts_must_each_equal_the_expected_row_count(case):
    for over in ({"record_count": 5}, {"expected_count": 5}, {"high_watermark": 5}):
        case.event_meta_over = over
        assert "S0.events.meta" in failed(case.run()), over
    case.event_meta_over = None
    case.feature_meta_over = {"record_count": 5}
    assert "S0.features.meta" in failed(case.run())


def test_value_whose_text_differs_from_its_recorded_bytes_is_detected(case):
    case.feature_meta_over = {"topic": "some-other-topic"}                 # fingerprint framing includes the topic
    assert "S0.features.content" in failed(case.run())


def test_events_and_features_must_be_different_topics(world, tmp_path):
    c = Case(world, tmp_path)
    kw = c.kwargs()
    kw["features_dump"], kw["features_meta"] = write_dump(tmp_path, "f2", EVENTS_TOPIC, [enc(f) for f in engine_objs(c.events, world["table"])])
    assert "S0.topics_distinct" in failed(sp.run_parity(**kw))


# ================================================================================================ engine log
@pytest.mark.parametrize("over,check", [
    ({"seen": 1499}, "S0.log_summary"), ({"produced": 1499}, "S0.log_summary"), ({"delivered": 1499}, "S0.log_summary"),
    ({"skipped": 1}, "S0.log_summary"), ({"df": 1}, "S0.log_summary"), ({"dup": 1}, "S0.log_summary"),
    ({"ooo": 1}, "S0.log_summary"), ({"red": 1}, "S0.log_summary"), ({"rej": 1}, "S0.log_summary"),
    ({"end": "no"}, "S0.log_summary"),
    ({"pinned": "no"}, "S0.log_startup"), ({"sha": "2" * 64}, "S0.log_startup"), ({"fcv": "1.7"}, "S0.log_startup"),
    ({"inp": "transaction.events"}, "S0.log_startup"), ({"out": "feature.vector"}, "S0.log_startup"),
    ({"rf": "5"}, "S0.log_startup"), ({"eof": "no"}, "S0.log_startup"), ({"ftv": "other"}, "S0.log_startup")])
def test_engine_log_variants_fail(case, world, over, check):
    case.log = good_log(len(case.rows), world, **over)
    assert check in failed(case.run())


def test_engine_log_shape_problems(case, world):
    good = good_log(len(case.rows), world)
    for text in (good + good.splitlines()[1] + "\n", good + "feature_engine_service: FATAL: boom\n", "", good.splitlines()[0] + "\n"):
        case.log = text
        assert "S0.log_shape" in failed(case.run()) or "S0.log_summary" in failed(case.run())


def test_engine_log_decodes_utf16_and_crlf_and_records_only_parsed_values(world):
    text = good_log(10, world)
    for raw in (text.encode("utf-16"), text.replace("\n", "\r\n").encode("utf-8"), b"\xef\xbb\xbf" + text.encode()):
        lg = sp.parse_engine_log(raw)
        assert lg["startup"]["frequency_table_sha256"] == world["tsha"] and lg["summary"]["seen"] == 10
        assert lg["log_sha256"] == hashlib.sha256(raw).hexdigest()
    noisy = sp.parse_engine_log((text + "C:\\Users\\someone\\x some rdkafka warning\n").encode())
    assert noisy["other_nonempty_lines"] == 1 and "someone" not in json.dumps(noisy)


# ================================================================================================ build record
@pytest.mark.parametrize("mutate", [
    lambda r: r["compiler"].update(version="15.2.0"), lambda r: r["compiler"].update(banner="g++ 16.2.0 (Debian)"),
    lambda r: r["cmake"].update(build_type="Debug"), lambda r: r["flags"].update(cxx_flags="-O2 -DNDEBUG -std=c++20"),
    lambda r: r["flags"].update(cxx_flags="-O3 -std=c++20"), lambda r: r["flags"].update(cxx_flags="-O3 -DNDEBUG"),
    lambda r: r["flags"].update(cxx_flags="-O3 -DNDEBUG -std=c++20 -ffast-math"),
    lambda r: r["flags"].update(cxx_flags="-O3 -DNDEBUG -std=c++20 -mfma"),
    lambda r: r["flags"].update(cxx_flags="-O3 -DNDEBUG -std=c++20 -march=native"),
    lambda r: r["flags"].update(cxx_flags="-O3 -DNDEBUG -std=c++20 -ffp-contract=fast"),
    lambda r: r["flags"].update(default_march="skylake"), lambda r: r["flags"].update(explicit_march="haswell"),
    lambda r: r["fma_scan"].update(matches=3), lambda r: r["fma_scan"].update(scanned_file_sha256="cd" * 32),
    lambda r: r["fma_scan"].update(tool="grep"), lambda r: r["ctest"].update(passed=11, failed=1),
    lambda r: r["ctest"].update(total=0, passed=0), lambda r: r.update(source_tree_clean=False),
    lambda r: r.update(build_dir_name="build-kafka"), lambda r: r.update(source_git_commit="abc"),
    lambda r: r["executable"].update(name="other.exe"), lambda r: r["executable"].update(sha256="short"),
    lambda r: r.update(schema="v0"), lambda r: r["cmake"].update(generator="C:\\Program Files\\CMake\\ninja.exe"),
    lambda r: r.update(note="/home/someone/build-parity")])
def test_invalid_build_records_fail(case, mutate):
    mutate(case.build_record)
    assert "S0.build_record" in failed(case.run())


def test_a_valid_build_record_is_accepted_and_embedded(case):
    e = case.run()
    assert sp.validate_build_record(case.build_record) == []
    assert e["engine_build"]["executable"]["name"] == "feature_engine_service.exe"


# ================================================================================================ label-free
def test_transactions_csv_isFraud_column_is_never_accessed(case, monkeypatch):
    from features import csv_loader
    hdr = next(csv.reader(open(case.csv, encoding="utf-8")))
    label_idx = hdr.index("isFraud")
    touched, seen_rows = {}, {}

    class Row(list):
        def __init__(self, rec, name):
            super().__init__(rec)
            self.name = name

        def __getitem__(self, i):
            touched.setdefault(self.name, set()).add(i)
            return super().__getitem__(i)

        def __iter__(self):
            touched.setdefault(self.name, set()).update(range(len(self)))
            return super().__iter__()

    class Shim:
        def __getattr__(self, name):
            return getattr(csv, name)

        @staticmethod
        def reader(f, *a, **k):
            name = Path(f.name).name
            for n, rec in enumerate(csv.reader(f, *a, **k)):
                if n == 0:
                    yield rec                                   # header: not tracked
                else:
                    seen_rows[name] = seen_rows.get(name, 0) + 1
                    yield Row(rec, name)
    monkeypatch.setattr(csv_loader, "csv", Shim())
    spy = []
    monkeypatch.setattr(label_gate, "_read_labels", lambda *a: spy.append(a) or {})
    e = case.run()
    assert e["status"] == "passed"
    tx = case.csv.name
    assert seen_rows[tx] == len(case.rows) and touched[tx]                      # the spy really saw every data row read
    assert label_idx not in touched[tx]                                         # ...and the label column never
    assert spy == []                                                            # label_gate was never used


def test_poisoned_or_absent_isFraud_does_not_matter(case, world, tmp_path):
    absent = tmp_path / "no_label.csv"
    with open(world["tcsv"], encoding="utf-8", newline="") as f, open(absent, "w", encoding="utf-8", newline="") as g:
        rd, wr = csv.reader(f), csv.writer(g)
        hdr = next(rd)
        k = hdr.index("isFraud")
        wr.writerow(hdr[:k] + hdr[k + 1:])
        for rec in rd:
            wr.writerow(rec[:k] + rec[k + 1:])
    case.csv = absent                                  # different bytes -> the builder's CSV hash no longer matches
    e = case.run()
    assert "S0.csv_sha" in failed(e) and "S0.csv" not in failed(e)           # loads fine without the column; only the pin fails
    assert "POISON" not in json.dumps(e)


def test_module_does_not_import_the_label_gate_and_never_mentions_isFraud_in_code():
    out = subprocess.run([sys.executable, "-c",
                          "import features.stream_parity, sys; assert 'features.label_gate' not in sys.modules; print('ok')"],
                         cwd=SVC, capture_output=True, text=True, env={"PYTHONPATH": str(SVC), "PATH": ""})
    assert out.returncode == 0 and out.stdout.strip() == "ok", out.stderr
    src = (SVC / "features" / "stream_parity.py").read_text(encoding="utf-8")
    code_lines = [ln for ln in src.splitlines() if "isFraud" in ln]
    assert all("never" in ln or "label" in ln.lower() for ln in code_lines), code_lines
    assert not re.search(r"^\s*(from|import)\s+\S*label_gate", src, re.M)
    assert not re.search(r"^\s*import csv\b", src, re.M) and "DictReader" not in src   # CSV access only via csv_loader


# ================================================================================================ no host paths
def host_hits(obj, extra=()):
    return sp.host_path_findings(obj, extra)


def lockfile(d):
    p = d / "requirements.lock.txt"
    p.write_text("\n".join(f"{n}=={metadata.version(n)}" for n in ledger.DIRECT_PINS) + "\n", encoding="utf-8")
    return p


def cli_args(case, led, lock):
    kw = case.kwargs()
    return ["--run", "t01", "--events-dump", str(kw["events_dump"]), "--features-dump", str(kw["features_dump"]),
            "--matrix", str(kw["matrix_path"]), "--matrix-sha256", kw["matrix_sha256"],
            "--builder-report", str(kw["builder_report"]), "--frequency-table", str(kw["frequency_table"]),
            "--frequency-table-sha256", kw["frequency_table_sha256"], "--transactions", str(kw["transactions_csv"]),
            "--identity", str(kw["identity_csv"]), "--engine-log", str(kw["engine_log"]),
            "--build-record", str(kw["build_record"]), "--expected-rows", str(kw["expected_rows"]),
            "--events-describe", *map(str, kw["events_describe"]), "--features-describe", *map(str, kw["features_describe"]),
            "--simulator-evidence", str(kw["simulator_evidence"]),
            "--lockfile", str(lock), "--expected-python", PY, "--ledger-dir", str(led)]


def test_main_writes_entry_and_gate_that_the_label_gate_accepts_and_no_host_path_anywhere(case, world, tmp_path):
    led = tmp_path / "ledger"
    assert sp.main(cli_args(case, led, lockfile(tmp_path))) == 0
    entry_p, gate_p = led / "parity-t01.json", led / "gate-stream-parity-t01.json"
    entry, gate = json.loads(entry_p.read_text()), json.loads(gate_p.read_text())
    assert entry["status"] == "passed"
    assert gate == {"gate": "stream_parity", "status": "passed", "ledger_entry": "parity-t01",
                    "ledger_entry_sha256_lf": ledger.sha256_file_lf_normalized(entry_p)}
    # the C-G1 gate accepts it, for THIS matrix only
    rec = label_gate._check_gate_record(gate_p, ledger_dir=led, expected_matrix_sha256=entry["matrix_sha256"])
    assert rec["status"] == "passed"
    with pytest.raises(label_gate.LabelGateError):
        label_gate._check_gate_record(gate_p, ledger_dir=led, expected_matrix_sha256="0" * 64)
    # recursive no-host-path hygiene over every emitted JSON tree
    forbid = (str(tmp_path), tmp_path.name, str(case.dir), Path.home().name if len(Path.home().name) >= 4 else "")
    for doc in (entry, gate):
        assert host_hits(doc, forbid) == []
    raw = entry_p.read_text() + gate_p.read_text()
    assert str(tmp_path) not in raw and "\\\\" not in raw.replace("\\\\n", "")
    assert entry["inputs"]["engine_log"]["file"] == "engine.log" and "args" in entry
    # exclusive: a second run with the same id refuses and changes nothing
    before = (entry_p.read_bytes(), gate_p.read_bytes())
    assert sp.main(cli_args(case, led, lockfile(tmp_path))) == 2
    assert (entry_p.read_bytes(), gate_p.read_bytes()) == before


def test_failed_run_writes_a_failed_entry_and_no_gate_record(case, world, tmp_path):
    mutate_feature(case, world, 5, "txn_count_1h", lambda x: x + 1)
    led = tmp_path / "ledger"
    assert sp.main(cli_args(case, led, lockfile(tmp_path))) == 1
    entry = json.loads((led / "parity-t01.json").read_text())
    assert entry["status"] == "failed" and "S3a.tier1_engine_vs_M" in entry["failed_gating_checks"]
    assert not (led / "gate-stream-parity-t01.json").exists()
    assert host_hits(entry, (str(tmp_path), tmp_path.name)) == []
    # and the label gate refuses a gate pointing at a failed entry
    g = tmp_path / "g.json"
    g.write_text(json.dumps({"gate": "stream_parity", "status": "passed", "ledger_entry": "parity-t01",
                             "ledger_entry_sha256_lf": ledger.sha256_file_lf_normalized(led / "parity-t01.json")}))
    with pytest.raises(label_gate.LabelGateError, match="status"):
        label_gate._check_gate_record(g, ledger_dir=led, expected_matrix_sha256=entry["matrix_sha256"])


def test_error_messages_containing_paths_are_scrubbed_from_the_entry(case, world, tmp_path):
    kw = case.kwargs()
    kw["matrix_path"] = tmp_path / "does" / "not" / "exist.npz"
    e = sp.run_parity(**kw)
    text = json.dumps(e)
    assert e["status"] == "failed" and str(tmp_path) not in text and host_hits(e, (str(tmp_path),)) == []
    assert "<path>" in text or "exist.npz" not in text


def test_main_refuses_to_write_if_a_host_path_would_leak(case, world, tmp_path, monkeypatch):
    real = sp.run_parity

    def leaky(**kw):
        e = real(**kw)
        e["note"] = "built in C:\\Users\\someone\\repo"
        return e
    monkeypatch.setattr(sp, "run_parity", leaky)
    led = tmp_path / "ledger"
    assert sp.main(cli_args(case, led, lockfile(tmp_path))) == 2
    assert not led.exists() or not list(led.glob("*.json"))


def test_main_refuses_when_the_local_username_would_leak_even_a_short_one(case, tmp_path, monkeypatch):
    led = tmp_path / "ledger"
    monkeypatch.setattr(sp, "local_usernames", lambda: ["t01"])          # 3 characters: must NOT be skipped
    assert sp.main(cli_args(case, led, lockfile(tmp_path))) == 2
    assert not led.exists() or not list(led.glob("*.json"))


def test_username_match_is_bounded_so_a_longer_token_does_not_refuse(case, tmp_path, monkeypatch):
    led = tmp_path / "ledger"
    monkeypatch.setattr(sp, "local_usernames", lambda: ["t0", "r0", "al"])   # "t0" is a prefix of "t01", not a token
    assert sp.main(cli_args(case, led, lockfile(tmp_path))) == 0


def test_main_refuses_when_no_local_username_can_be_determined(case, tmp_path, monkeypatch):
    def none():
        raise sp.HygieneError("cannot determine the local username")
    monkeypatch.setattr(sp, "local_usernames", none)
    led = tmp_path / "ledger"
    assert sp.main(cli_args(case, led, lockfile(tmp_path))) == 2
    assert not led.exists() or not list(led.glob("*.json"))


def test_the_leak_refusal_names_locations_never_the_matched_text(case, tmp_path, monkeypatch, capsys):
    monkeypatch.setattr(sp, "local_usernames", lambda: ["parity-t01"])
    assert sp.main(cli_args(case, tmp_path / "ledger", lockfile(tmp_path))) == 2
    err = capsys.readouterr().err
    assert "host path or local username at" in err and "(username)" in err and "parity-t01 " not in err.replace("ABORT", "")


def test_a_leak_that_appears_only_in_the_gate_record_is_refused_and_no_gate_is_written(case, tmp_path, monkeypatch):
    monkeypatch.setattr(sp, "sha256_file_lf_normalized", lambda p: "C:\\Users\\someone\\x")   # used only for the gate
    led = tmp_path / "ledger"
    assert sp.main(cli_args(case, led, lockfile(tmp_path))) == 2
    assert (led / "parity-t01.json").exists() and not (led / "gate-stream-parity-t01.json").exists()


def test_main_refuses_unsafe_run_id_and_bad_environment(case, tmp_path):
    led = tmp_path / "ledger"
    args = cli_args(case, led, lockfile(tmp_path))
    args[args.index("--run") + 1] = "../x"
    assert sp.main(args) == 2
    args = cli_args(case, led, lockfile(tmp_path))
    args[args.index("--expected-python") + 1] = "0.0.0"
    assert sp.main(args) == 2 and not led.exists()


def test_host_path_detector_and_scrub():
    for bad in ("C:\\Users\\x\\a", "D:/data/x", "/Users/me/x", "/home/claude/x", "see /tmp/x", "\\\\srv\\share", "p=/var/x"):
        assert host_hits({"k": [bad]}), bad
        assert "<path>" in sp.scrub(bad) or not sp.HOST_PATH.search(sp.scrub(bad))
    assert host_hits({"a": "events.jsonl", "b": "kafka-topic-fingerprint/v1", "c": "g++.exe (Rev4) 16.2.0"}) == []
    assert host_hits({"user": "krishna"}, ("krishna",)) and not host_hits({"user": "krishnaswamy"}, ("krishna",))


# ================================================================================================ compat with the real capture tool
def test_accepts_the_real_dump_topic_jsonl_output(case, world, tmp_path):
    spec = importlib.util.spec_from_file_location("dtj_real", REPO / "experiments" / "dump_topic_jsonl.py")
    dtj = importlib.util.module_from_spec(spec)
    sys.modules["dtj_real"] = dtj
    spec.loader.exec_module(dtj)

    class Fake:
        def __init__(self, vals):
            self.vals = vals

        def partitions(self, topic):
            return [0]

        def watermarks(self, topic, p):
            return 0, len(self.vals)

        def read(self, topic, p, lo, hi):
            for i, v in enumerate(self.vals):
                yield i, v
    kw = case.kwargs()
    ev = [enc(e) for e in case.events]
    ft = [enc(f) for f in engine_objs(case.events, world["table"])]
    out = tmp_path / "cap"
    out.mkdir()
    dtj.capture(Fake(ev), EVENTS_TOPIC, out / "events.jsonl", len(ev))
    dtj.capture(Fake(ft), FEATURES_TOPIC, out / "features.jsonl", len(ft))
    kw.update(events_dump=out / "events.jsonl", events_meta=out / "events.jsonl.meta.json",
              features_dump=out / "features.jsonl", features_meta=out / "features.jsonl.meta.json")
    e = sp.run_parity(**kw)
    assert e["status"] == "passed", e["failed_gating_checks"]


# ================================================================================================ small units
def test_strict_json_rejects_duplicates_nan_and_keeps_float_literals():
    for bad in ('{"a":1,"a":2}', '{"a":NaN}', '{"a":Infinity}'):
        with pytest.raises(ValueError):
            sp.strict_loads(bad)
    o = sp.strict_loads('{"a":-0.0,"b":3.0,"c":1e-05,"d":7,"e":-0}')
    assert type(o["a"]) is sp._JF and type(o["b"]) is sp._JF and type(o["c"]) is sp._JF
    assert type(o["d"]) is int and type(o["e"]) is int
    assert sp.hexbits(o["a"]) == "0x8000000000000000" and sp.hexbits(0.0) == "0x0000000000000000"


def test_checks_collector_gating_semantics():
    ck = sp.Checks()
    ck.add("a", "x", True)
    ck.add("b", "y", False, gating=False)
    assert ck.passed and ck.failed_ids() == []
    ck.add("c", "z", False)
    assert not ck.passed and ck.failed_ids() == ["c"]
