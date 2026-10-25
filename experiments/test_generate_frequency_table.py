"""Tests for generate_frequency_table.py. They use tiny SYNTHETIC CSV files built in a temp directory; they
say nothing about the real IEEE-CIS file (that is what the generator's own checks are for at run time).

    python -m unittest experiments/test_generate_frequency_table.py -v     (from the repo root)
"""
from __future__ import annotations

import collections
import csv
import hashlib
import importlib.util
import json
import random
import sys
import tempfile
import unittest
from pathlib import Path

_SPEC = importlib.util.spec_from_file_location("gft", Path(__file__).with_name("generate_frequency_table.py"))
gft = importlib.util.module_from_spec(_SPEC)
sys.modules["gft"] = gft  # dataclasses (with string annotations) look the module up by name
_SPEC.loader.exec_module(gft)  # type: ignore[union-attr]

HEADER = ["TransactionID", "isFraud", "TransactionDT", "card1", "card2", "card3", "card5", "addr1", "addr2", "extra"]
N = 40  # TRAIN rows in the small fixtures (passed as expected_rows)


def f(x):  # the way the real file writes numbers
    return "" if x is None else f"{float(x):.1f}"


def train_rows():
    """40 deterministic TRAIN rows with missing values in every nullable field."""
    rows = []
    for i in range(N):
        rows.append({
            "TransactionID": str(1000 + i), "isFraud": "0", "TransactionDT": str(86400 + i * 1000),
            "card1": str(1000 + i % 5),
            "card2": f(None if i % 4 == 0 else 100 + i % 3),
            "card3": f(None if i % 10 == 0 else 150 + i % 2),
            "card5": f(None if i % 8 == 0 else 200 + i % 4),
            "addr1": f(None if i % 5 == 0 else 300 + i % 6),
            "addr2": f(None if i % 3 == 0 else 80 + i % 2),
            "extra": "x",
        })
    return rows


def expected_counts(rows):
    out = {}
    for name in gft.FIELDS:
        c = collections.Counter()
        for r in rows:
            c[gft.PLACEHOLDERS[name] if (r[name] == "" and name in gft.PLACEHOLDERS) else int(float(r[name]))] += 1
        out[name] = {str(k): c[k] for k in sorted(c)}
    return out


def write_csv(path: Path, rows, header=HEADER):
    with open(path, "w", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=header, extrasaction="ignore")
        w.writeheader()
        w.writerows(rows)


class Base(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.tmp = Path(self._tmp.name)
        self.addCleanup(self._tmp.cleanup)

    def run_gen(self, rows, *, expected=N, alpha=1.0, outdir=None, header=HEADER, name="in.csv"):
        csv_path = self.tmp / name
        write_csv(csv_path, rows, header)
        return gft.generate(csv_path, outdir or self.tmp / "out", self.tmp, alpha=alpha, expected_rows=expected,
                            log=lambda s: None)

    def assert_rejects(self, rows, needle, **kw):
        with self.assertRaises(gft.GenerationError) as cm:
            self.run_gen(rows, **kw)
        self.assertIn(needle, str(cm.exception))


class GenerationHappyPath(Base):
    def test_counts_placeholders_and_invariants(self):
        rows = train_rows()
        res, fit = self.run_gen(rows)
        doc = json.loads(res.artifact_path.read_bytes())
        exp = expected_counts(rows)
        for name in gft.FIELDS:
            self.assertEqual(doc["fields"][name]["counts"], exp[name], name)
            self.assertEqual(doc["fields"][name]["k"], len(exp[name]))
            self.assertEqual(sum(doc["fields"][name]["counts"].values()), N)
        # placeholders really applied, including addr2 -> -5, and card1 has none
        self.assertIn("-1", doc["fields"]["card2"]["counts"])
        self.assertIn("-2", doc["fields"]["card3"]["counts"])
        self.assertIn("-3", doc["fields"]["card5"]["counts"])
        self.assertIn("-4", doc["fields"]["addr1"]["counts"])
        self.assertIn("-5", doc["fields"]["addr2"]["counts"])
        self.assertTrue(all(int(k) > 0 for k in doc["fields"]["card1"]["counts"]))
        self.assertEqual(doc["n_train_rows"], N)
        self.assertEqual(doc["feature_contract_version"], "1.8")
        self.assertEqual(doc["artifact_schema_version"], "1.0.0")
        self.assertEqual(list(doc), ["artifact_schema_version", "feature_contract_version", "frequency_table_version",
                                     "n_train_rows", "alpha", "fields"])
        self.assertEqual(list(doc["fields"]), list(gft.FIELDS))
        keys = [int(k) for k in doc["fields"]["card2"]["counts"]]
        self.assertEqual(keys, sorted(keys))  # numerically sorted levels

    def test_file_bytes_and_digest(self):
        res, _ = self.run_gen(train_rows())
        data = res.artifact_path.read_bytes()
        self.assertTrue(data.endswith(b"}\n"))
        self.assertNotIn(b"\r", data)
        data.decode("ascii")
        self.assertEqual(res.sha256, hashlib.sha256(data).hexdigest())
        meta = json.loads(res.meta_path.read_text())
        self.assertEqual(meta["artifact_sha256"], res.sha256)
        self.assertNotIn(res.sha256, data.decode())  # the digest is not embedded in the artifact
        self.assertEqual(meta["feature_contract_version"], "1.8")

    def test_deterministic_and_row_order_independent(self):
        rows = train_rows()
        a, _ = self.run_gen(rows, outdir=self.tmp / "a")
        shuffled = rows[:]
        random.Random(3).shuffle(shuffled)
        b, _ = self.run_gen(shuffled, outdir=self.tmp / "b", name="shuffled.csv")
        self.assertEqual(a.artifact_path.read_bytes(), b.artifact_path.read_bytes())
        self.assertEqual(a.label, b.label)

    def test_rerun_is_idempotent_but_never_overwrites_different_bytes(self):
        res, _ = self.run_gen(train_rows())
        res2, _ = self.run_gen(train_rows())
        self.assertTrue(res2.already_existed)
        self.assertEqual(res.sha256, res2.sha256)
        res.artifact_path.write_bytes(res.artifact_path.read_bytes() + b" ")
        with self.assertRaises(gft.GenerationError) as cm:
            self.run_gen(train_rows())
        self.assertIn("DIFFERENT bytes", str(cm.exception))

    def test_label_depends_on_content_and_alpha(self):
        a, _ = self.run_gen(train_rows(), outdir=self.tmp / "a")
        b, _ = self.run_gen(train_rows(), alpha=0.5, outdir=self.tmp / "b")
        rows = train_rows()
        rows[0]["card1"] = "9999"
        c, _ = self.run_gen(rows, outdir=self.tmp / "c", name="c.csv")
        self.assertEqual(len({a.label, b.label, c.label}), 3)
        for r in (a, b, c):
            self.assertRegex(r.label, r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")


class TrainFiltering(Base):
    def test_inclusive_boundaries_and_exclusion_of_other_splits(self):
        rows = train_rows()[:-2]  # 38 rows
        edge = lambda dt, tid, c1: {"TransactionID": tid, "TransactionDT": str(dt), "card1": c1, "card2": "100.0",
                                    "card3": "150.0", "card5": "200.0", "addr1": "300.0", "addr2": "80.0"}
        rows += [edge(86400, "e1", "5001"), edge(7306520, "e2", "5002")]  # inclusive ends: counted
        outside = [edge(86399, "o1", "7001"), edge(7306521, "o2", "7002"), edge(7306535, "o3", "7003"),
                   edge(15811131, "o4", "7004")]
        res, _ = self.run_gen(rows + outside, expected=40)
        card1 = json.loads(res.artifact_path.read_bytes())["fields"]["card1"]["counts"]
        self.assertIn("5001", card1)
        self.assertIn("5002", card1)
        for leaked in ("7001", "7002", "7003", "7004"):
            self.assertNotIn(leaked, card1)

    def test_artifact_unchanged_by_non_train_rows(self):
        base, _ = self.run_gen(train_rows(), outdir=self.tmp / "a")
        extra = train_rows() + [{"TransactionID": "v1", "TransactionDT": "9000000", "card1": "1", "card2": "",
                                 "card3": "", "card5": "", "addr1": "", "addr2": ""}]
        with_val, _ = self.run_gen(extra, outdir=self.tmp / "b", name="b.csv")
        self.assertEqual(base.artifact_path.read_bytes(), with_val.artifact_path.read_bytes())

    def test_row_count_must_match_exactly(self):
        self.assert_rejects(train_rows(), "expected exactly 41", expected=41)
        self.assert_rejects(train_rows()[:-1], "expected exactly 40")

    def test_default_expected_rows_is_the_contract_value(self):
        self.assertEqual(gft.EXPECTED_TRAIN_ROWS, 295_270)
        self.assertEqual((gft.TRAIN_DT_MIN, gft.TRAIN_DT_MAX), (86_400, 7_306_520))


class DataProblemsAreHardErrors(Base):
    def test_card1_missing(self):
        rows = train_rows()
        rows[3]["card1"] = ""
        self.assert_rejects(rows, "card1 is missing")

    def test_placeholder_collision_in_every_placeholder_field(self):
        for name, ph in gft.PLACEHOLDERS.items():
            rows = train_rows()
            rows[1][name] = f(ph)  # a REAL (non-missing) value equal to the placeholder
            with self.subTest(field=name):
                self.assert_rejects(rows, f"{name}: 1 real")

    def test_unparseable_numbers(self):
        for bad in ("1e3", "abc", "12.5", "NaN", "nan", " 5", "5 ", "5.0.0", "+5", "0x10", "1,000", "--1"):
            rows = train_rows()
            rows[2]["card2"] = bad
            with self.subTest(value=bad):
                self.assert_rejects(rows, "is not an integer")
        rows = train_rows()
        rows[2]["TransactionDT"] = "1e5"
        self.assert_rejects(rows, "TransactionDT")

    def test_int32_overflow(self):
        rows = train_rows()
        rows[2]["card1"] = str(2**31)
        self.assert_rejects(rows, "does not fit in int32")

    def test_duplicate_transaction_id(self):
        rows = train_rows()
        rows[5]["TransactionID"] = rows[4]["TransactionID"]
        self.assert_rejects(rows, "duplicate TransactionID")

    def test_empty_transaction_id(self):
        rows = train_rows()
        rows[5]["TransactionID"] = ""
        self.assert_rejects(rows, "TransactionID is empty")

    def test_missing_and_duplicated_columns(self):
        self.assert_rejects(train_rows(), "column 'addr2'", header=[h for h in HEADER if h != "addr2"])
        self.assert_rejects(train_rows(), "exactly once", header=HEADER + ["card1"])

    def test_missing_input_file(self):
        with self.assertRaises(gft.GenerationError):
            gft.generate(self.tmp / "nope.csv", self.tmp / "o", self.tmp, expected_rows=N, log=lambda s: None)

    def test_alpha_must_be_finite_positive_float(self):
        for bad in (0.0, -1.0, float("inf"), float("nan")):
            with self.subTest(alpha=bad):
                self.assert_rejects(train_rows(), "alpha", alpha=bad)


class ArtifactValidatorMirrorsTheLoader(Base):
    def setUp(self):
        super().setUp()
        res, _ = self.run_gen(train_rows())
        self.good = res.artifact_path.read_bytes()
        self.doc = json.loads(self.good)

    def reject(self, mutated, needle):
        data = mutated if isinstance(mutated, bytes) else json.dumps(mutated, separators=(",", ":")).encode()
        with self.assertRaises(gft.GenerationError) as cm:
            gft.validate_artifact_bytes(data)
        self.assertIn(needle, str(cm.exception))

    def mutate(self, fn):
        d = json.loads(self.good)
        fn(d)
        return d

    def test_accepts_the_generated_file(self):
        gft.validate_artifact_bytes(self.good)

    def test_duplicate_keys_anywhere(self):
        self.reject(self.good.replace(b'"alpha":1.0', b'"alpha":1.0,"alpha":2.0'), "duplicate object key 'alpha'")
        k = next(iter(self.doc["fields"]["card1"]["counts"]))
        self.reject(self.good.replace(f'"{k}":'.encode(), f'"{k}":1,"{k}":'.encode(), 1), f"duplicate object key '{k}'")

    def test_structure(self):
        self.reject(self.mutate(lambda d: d.update(extra=1)), "top-level keys")
        self.reject(self.mutate(lambda d: d.pop("alpha")), "top-level keys")
        self.reject(self.mutate(lambda d: d["fields"].pop("addr2")), "fields must be exactly")
        self.reject(self.mutate(lambda d: d["fields"]["card1"].update(extra=1)), "keys must be exactly")
        self.reject(b'[1]', "not an object")
        self.reject(b'{"a":NaN}', "non-finite")

    def test_versions(self):
        for v in ("1.0", "1", "1.0.0.0", "v1.0.0", "01.0.0", "1.0.0-rc1", "1.x.0", " 1.0.0", ""):
            self.reject(self.mutate(lambda d, v=v: d.update(artifact_schema_version=v)), "strict MAJOR.MINOR.PATCH")
        self.reject(self.mutate(lambda d: d.update(artifact_schema_version="2.0.0")), "not supported")
        self.reject(self.mutate(lambda d: d.update(artifact_schema_version="1.1.0")), "not supported")
        self.reject(self.mutate(lambda d: d.update(feature_contract_version="1.7")), "feature_contract_version")
        for lab in ("", " a", "a b", "-a", "a/b", "x" * 65):
            self.reject(self.mutate(lambda d, lab=lab: d.update(frequency_table_version=lab)), "frequency_table_version")

    def test_numbers_and_types(self):
        self.reject(self.mutate(lambda d: d.update(n_train_rows=True)), "n_train_rows")
        self.reject(self.mutate(lambda d: d.update(n_train_rows=float(N))), "n_train_rows")
        self.reject(self.mutate(lambda d: d.update(n_train_rows=2**53 + 1)), "n_train_rows")
        self.reject(self.mutate(lambda d: d.update(alpha=0.0)), "alpha")
        self.reject(self.mutate(lambda d: d.update(alpha=True)), "alpha")
        self.reject(self.good.replace(b'"alpha":1.0', b'"alpha":1e999'), "alpha")

    def test_field_invariants(self):
        self.reject(self.mutate(lambda d: d["fields"]["card1"].update(k=d["fields"]["card1"]["k"] + 1)), "k is")
        self.reject(self.mutate(lambda d: d["fields"]["card1"].update(k=True)), "fields.card1.k")

        def zero(d):
            c = d["fields"]["card2"]["counts"]
            k = next(iter(c))
            c[next(iter(c))] += c.pop(k) - 0  # keep sum but remove one level...
        # explicit cases below are clearer than clever mutation
        d = json.loads(self.good)
        c = d["fields"]["card3"]["counts"]
        first, second = list(c)[:2]
        c[second] += c[first]
        c[first] = 0
        self.reject(d, "must be an integer >= 1")

        d = json.loads(self.good)  # pruned level: k reduced to match, sum no longer n
        c = d["fields"]["card5"]["counts"]
        del c[list(c)[-1]]
        d["fields"]["card5"]["k"] -= 1
        self.reject(d, "counts sum to")

        d = json.loads(self.good)  # one row short / long
        c = d["fields"]["addr1"]["counts"]
        c[list(c)[0]] += 1
        self.reject(d, "counts sum to")

        for key in ("01", "+3", "-0", "1.5", "abc", "", str(2**31)):
            d = json.loads(self.good)
            d["fields"]["addr2"]["counts"] = {key: N}
            d["fields"]["addr2"]["k"] = 1
            self.reject(d, "canonical decimal int32")

        d = json.loads(self.good)
        d["fields"]["addr2"]["counts"] = {"5": 1.5 * 0 + N + 0.0}  # float count
        d["fields"]["addr2"]["k"] = 1
        self.reject(d, "must be an integer >= 1")

    def test_non_ascii_rejected(self):
        self.reject(self.good.replace(b'"alpha"', '"alphä"'.encode("utf-8")), "ASCII")


if __name__ == "__main__":
    unittest.main()