#!/usr/bin/env python3
"""Generate the shared parity fixture for `amount_zscore_vs_entity_history` (feature_contract.md §E).

Usage:
    python3 generate_amount_zscore_parity_fixture.py [output.csv]

What it does, in order:
  1. Runs independent self-checks of the oracle against closed-form values and (if available)
     NumPy with ddof=0.
  2. Builds deterministic scenarios (fixed seed), replays each through the naive oracle
     (read-before-record), and writes one row per transaction with the expected result.
  3. Cross-checks every expected z-score against NumPy on an independently selected prior set.

Fixture columns:  case,entity,dt,amount,expected_z,expected_sufficient
  * Rows of one case are replayed in file order on a FRESH store; dt is nondecreasing.
  * Floats are written with repr() (shortest round-trip), so C++ strtod recovers the exact double.
  * expected_sufficient is 1/0.

Fixture identity: record the SHA-256 printed at the end alongside the experiment metadata
(methodology principle 11).
"""

from __future__ import annotations

import csv
import hashlib
import math
import random
import sys
from pathlib import Path
from typing import List, Tuple

from amount_zscore_vs_entity_history_reference import (
    K_HIST,
    ReferenceAmountHistory,
    amount_zscore,
)

SEED = 20261003
Event = Tuple[int, int, float]  # (entity, dt, amount)


def _selfcheck_oracle() -> None:
    # [10,20,30] vs 40: mean 20, pop var 200/3, z = 20 / sqrt(200/3) = sqrt(6)
    r = amount_zscore([10.0, 20.0, 30.0], 40.0)
    assert r.history_sufficient and math.isclose(r.zscore, math.sqrt(6.0), rel_tol=1e-15), r
    # [1,2] vs 3: mean 1.5, pop std 0.5, z = 3 (sample std would give ~2.12 -> proves ddof=0)
    r = amount_zscore([1.0, 2.0], 3.0)
    assert r.history_sufficient and math.isclose(r.zscore, 3.0, rel_tol=1e-15), r
    # Fallbacks
    for priors in ([], [5.0], [5.0, 5.0, 5.0]):
        r = amount_zscore(priors, 9.0)
        assert (r.zscore, r.history_sufficient) == (0.0, False), (priors, r)
    # 0.1 * 500: sum/n is not exactly 0.1 on every platform; exact min==max must still fall back.
    r = amount_zscore([0.1] * 500, 7.0)
    assert (r.zscore, r.history_sufficient) == (0.0, False), r
    # Rollover: 1..501 -> keep 2..501 -> mean 251.5, pop var (500^2 - 1)/12
    hist = ReferenceAmountHistory()
    for i in range(1, 502):
        hist.record(1, i, float(i))
    assert hist.prior_amounts(1, 502) == [float(i) for i in range(2, 502)]
    r = amount_zscore(hist.prior_amounts(1, 502), 1000.0)
    expected = (1000.0 - 251.5) / math.sqrt((500 ** 2 - 1) / 12)
    assert math.isclose(r.zscore, expected, rel_tol=1e-12), (r, expected)
    # Strict PIT: a tied transaction is not a prior.
    hist = ReferenceAmountHistory()
    hist.record(1, 100, 10.0)
    assert hist.prior_amounts(1, 100) == []
    assert hist.prior_amounts(1, 101) == [10.0]


def _amount(rng: random.Random) -> float:
    return round(rng.lognormvariate(3.5, 1.0), 2)  # currency-like, 2 dp


def build_scenarios() -> List[Tuple[str, List[Event]]]:
    rng = random.Random(SEED)
    sc: List[Tuple[str, List[Event]]] = []

    sc.append(("first_txn_no_history", [(1, 100, 50.0)]))
    sc.append(("exactly_one_prior", [(1, 100, 50.0), (1, 200, 75.0)]))
    sc.append(("two_priors_known_z3", [(1, 1, 1.0), (1, 2, 2.0), (1, 3, 3.0)]))
    sc.append(("known_variance_sqrt6", [(1, 1, 10.0), (1, 2, 20.0), (1, 3, 30.0), (1, 4, 40.0)]))
    sc.append(("zero_variance_then_recovery",
               [(1, 1, 5.0), (1, 2, 5.0), (1, 3, 5.0), (1, 4, 5.0), (1, 5, 7.0), (1, 6, 6.0)]))
    sc.append(("zero_variance_0p1_x500",
               [(1, i, 0.1) for i in range(1, 501)] + [(1, 501, 7.0), (1, 502, 0.1)]))

    sc.append(("rollover_501_priors",
               [(1, i, float(i)) for i in range(1, 502)] + [(1, 502, 1000.0)]))
    sc.append(("rollover_600_random",
               [(1, i, _amount(rng)) for i in range(1, 601)] + [(1, 601, _amount(rng))]))

    sc.append(("ties_small",
               [(1, 1, 10.0), (1, 1, 20.0), (1, 1, 30.0), (1, 2, 40.0), (1, 2, 50.0), (1, 3, 60.0)]))
    # A tie run longer than K_HIST: retention must not let ties evict valid strict priors.
    sc.append(("ties_run_700_at_one_dt",
               [(1, 10, _amount(rng)) for _ in range(700)] + [(1, 10, 123.45), (1, 11, 99.0), (1, 11, 5.0)]))
    sc.append(("ties_run_after_full_history",
               [(1, i, _amount(rng)) for i in range(1, 501)]
               + [(1, 1000, _amount(rng)) for _ in range(300)] + [(1, 1001, 42.0)]))

    # Multiple entities, interleaved, with many ties. dt is nondecreasing globally.
    events: List[Event] = []
    dt = 1000
    for _ in range(3000):
        dt += rng.choice([0, 0, 1, 2, 3])
        events.append((rng.choice([1, 2, 3]), dt, _amount(rng)))
    sc.append(("multi_entity_interleaved_ties", events))

    # Another entity's history must never leak in.
    sc.append(("entity_isolation",
               [(1, 1, 100.0), (1, 2, 200.0), (2, 3, 1.0), (2, 4, 2.0), (2, 5, 3.0), (1, 6, 300.0)]))
    return sc


def _numpy_crosscheck(rows) -> None:
    try:
        import numpy as np
    except ImportError:
        print("numpy not available: skipping cross-check", file=sys.stderr)
        return
    by_case = {}
    for case, entity, dt, amount, z, ok in rows:
        by_case.setdefault(case, []).append((entity, dt, amount, z, ok))
    checked = 0
    for case, evs in by_case.items():
        for i, (entity, dt, amount, z, ok) in enumerate(evs):
            # Independent selection: same entity, strictly earlier dt, last K_HIST by arrival.
            priors = [a for (e, d, a, _, _) in evs[:i] if e == entity and d < dt][-K_HIST:]
            arr = np.asarray(priors, dtype=np.float64)
            if len(arr) < 2 or arr.min() == arr.max():
                assert (z, ok) == (0.0, False), (case, i)
            else:
                expect = (amount - arr.mean()) / arr.std(ddof=0)
                assert ok and math.isclose(z, expect, rel_tol=1e-9, abs_tol=1e-12), (case, i, z, expect)
            checked += 1
    print(f"numpy cross-check passed on {checked} rows")


def main() -> None:
    out = Path(sys.argv[1]) if len(sys.argv) > 1 else Path("amount_zscore_parity_cases.csv")
    _selfcheck_oracle()
    print("oracle self-checks passed")

    rows = []
    for case, events in build_scenarios():
        store = ReferenceAmountHistory()
        for entity, dt, amount in events:
            res = store.process(entity, dt, amount)
            rows.append((case, entity, dt, amount, res.zscore, int(res.history_sufficient)))

    with out.open("w", newline="") as fh:
        w = csv.writer(fh, lineterminator="\n")
        w.writerow(["case", "entity", "dt", "amount", "expected_z", "expected_sufficient"])
        for case, entity, dt, amount, z, ok in rows:
            w.writerow([case, entity, dt, repr(float(amount)), repr(float(z)), ok])

    _numpy_crosscheck(rows)
    digest = hashlib.sha256(out.read_bytes()).hexdigest()
    print(f"wrote {len(rows)} rows to {out}  K_HIST={K_HIST} seed={SEED}  sha256={digest}")


if __name__ == "__main__":
    main()