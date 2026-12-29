"""Tests for compare_dumps.py.

    python -B -m unittest experiments/test_compare_dumps.py -v      (from the repo root)
"""
from __future__ import annotations

import contextlib
import hashlib
import importlib.util
import io
import json
import tempfile
import unittest
from pathlib import Path

_SPEC = importlib.util.spec_from_file_location("cmpd", Path(__file__).with_name("compare_dumps.py"))
cmpd = importlib.util.module_from_spec(_SPEC)
_SPEC.loader.exec_module(cmpd)  # type: ignore[union-attr]


def value(i, at="2026-01-01T00:00:00.000Z", amount="1.5"):
    return f'{{"transaction_id":{i},"computed_at_utc":"{at}","amt":{amount}}}'


def line(offset, text):
    raw = text.encode("utf-8")
    return json.dumps({"offset": offset, "partition": 0, "value": text, "value_len": len(raw),
                       "value_sha256": hashlib.sha256(raw).hexdigest()}) + "\n"


class CompareDumpsTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.dir = Path(tmp.name)
        self.ref = self.write("ref.jsonl", [line(i, value(i)) for i in range(5)])
        self.sha = hashlib.sha256(self.ref.read_bytes()).hexdigest()

    def write(self, name, lines):
        path = self.dir / name
        path.write_bytes("".join(lines).encode("utf-8"))
        return path

    def candidate(self, values):
        return self.write("cand.jsonl", [line(i, v) for i, v in enumerate(values)])

    def test_only_computed_at_differs_is_equal_against_a_reference_prefix(self):
        cand = self.candidate([value(i, at="2027-05-05T05:05:05.555Z") for i in range(3)])
        report = cmpd.compare(self.ref, cand, 3, self.sha)
        self.assertTrue(report["equal"])
        self.assertEqual((report["compared"], report["differing"]), (3, 0))
        self.assertNotIn(str(self.dir), json.dumps(report))

    def test_textual_number_difference_is_reported(self):
        cand = self.candidate([value(0), value(1, amount="1.50"), value(2)])
        report = cmpd.compare(self.ref, cand, 3, self.sha)
        self.assertFalse(report["equal"])
        self.assertEqual(report["first_differing_offsets"], [1])

    def test_unusable_inputs_are_errors(self):
        good = [value(i) for i in range(3)]
        cases = {
            "wrong reference hash": (self.candidate(good), 3, "0" * 64),
            "expected": (self.candidate(good), 4, self.sha),
            "more than": (self.candidate(good), 2, self.sha),
            "computed_at_utc": (self.candidate(['{"computed_at_utc":"yesterday"}']), 1, self.sha),
        }
        for name, (cand, count, sha) in cases.items():
            with self.subTest(name), self.assertRaises(cmpd.InputError):
                cmpd.compare(self.ref, cand, count, sha)

    def test_tampered_value_hash_is_an_error(self):
        bad = self.write("bad.jsonl", [line(0, value(0)).replace("1.5", "1.6")])
        with self.assertRaisesRegex(cmpd.InputError, "value_sha256"):
            cmpd.compare(self.ref, bad, 1, self.sha)

    def test_exit_codes_and_report_is_never_overwritten(self):
        out = self.dir / "report.json"
        args = ["--reference", str(self.ref), "--reference-sha256", self.sha, "--expected-count", "1",
                "--candidate", str(self.candidate([value(0, amount="2")]))]
        with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
            self.assertEqual(cmpd.main(args + ["--out", str(out)]), 1)
            first = out.read_bytes()
            self.assertEqual(cmpd.main(args + ["--out", str(out)]), 2)
        self.assertEqual(out.read_bytes(), first)


if __name__ == "__main__":
    unittest.main()
