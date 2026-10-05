"""Python reference ("oracle") for `amount_zscore_vs_entity_history`.

This module is the source of truth for the feature's numerical behavior. The C++
implementation (EntityAmountHistory + AmountZscoreVsEntityHistory) must match it on the
shared parity fixture (feature_contract.md §E).

CONTRACT (feature_contract.md §D.1, plus the std clarification locked by the project owner)
------------------------------------------------------------------------------------------
For a transaction at time T with amount A for entity E:

  prior set   = amounts of transactions of the SAME entity with dt_prior < T (strict),
                keeping only the K_HIST most recent of them (ordered by arrival).
                The current transaction is never part of its own prior set.
  mean        = sum(prior) / n                          (sequential, oldest -> newest)
  pop_std     = sqrt( sum((x - mean)^2) / n )           (population std, ddof = 0)
  z           = (A - mean) / pop_std

  Fallback (value = 0.0, entity_amount_history_sufficient = False) when:
    * fewer than 2 eligible priors, OR
    * zero variance.
  Otherwise entity_amount_history_sufficient = True.
  No epsilon / near-zero clamp.

IMPLEMENTATION ASSUMPTIONS (explicit; identical in the C++ code)
----------------------------------------------------------------
A1. Zero variance is detected by an EXACT `min(prior) == max(prior)` test, not by comparing
    a computed std to 0. Reason: sum/n of identical doubles can differ from the value by an
    ulp, which would give a tiny nonzero std and a huge spurious z. This is an exact test on
    the inputs, not an epsilon.
A2. Defensive guard: if min != max but the computed std is not strictly positive (possible only
    through floating-point underflow of squared deviations, e.g. values ~1e-200 apart), the
    fallback is used as well. This is the contract's "std == 0" clause applied to the computed
    value, not a tolerance; it prevents division by zero. Unreachable for realistic amounts.
A3. Summation is plain sequential left-to-right in IEEE-754 double, oldest prior first, in two
    passes (mean, then squared deviations). No Kahan/pairwise summation, no fused ops. NumPy's
    mean/std use pairwise summation and therefore may differ from this oracle in the last few
    ulps; any vectorized training-side implementation must be tested against this oracle with
    a tolerance, not exact equality.
A4. Amounts must be finite. Non-finite amounts raise ValueError here (C++ asserts).
A5. "Most recent" means most recently RECORDED. V1 assumes transaction_dt is nondecreasing
    across the whole input sequence (same assumption as EntityHistoryManager). Ties
    (equal dt) are therefore ordered by arrival, and a tied transaction is NOT a strict prior.
"""

from __future__ import annotations

import math
from dataclasses import dataclass, field
from typing import Dict, Hashable, List, Tuple

K_HIST = 500  # DRAFT working default per feature_contract.md; tune only deliberately.


@dataclass(frozen=True)
class AmountZscoreResult:
    zscore: float
    history_sufficient: bool


_FALLBACK = AmountZscoreResult(zscore=0.0, history_sufficient=False)


def amount_zscore(prior_amounts: List[float], current_amount: float) -> AmountZscoreResult:
    """Pure statistic over an already-selected prior population (oldest first).

    `prior_amounts` must already be the eligible, K_HIST-capped population.
    """
    if not math.isfinite(current_amount):
        raise ValueError("current_amount must be finite")
    n = len(prior_amounts)
    if n < 2:
        return _FALLBACK
    for x in prior_amounts:
        if not math.isfinite(x):
            raise ValueError("prior amounts must be finite")

    if min(prior_amounts) == max(prior_amounts):  # A1
        return _FALLBACK

    total = 0.0
    for x in prior_amounts:  # A3: sequential, oldest -> newest
        total += x
    mean = total / n

    sq = 0.0
    for x in prior_amounts:
        d = x - mean
        sq += d * d
    std = math.sqrt(sq / n)  # ddof = 0

    if not (std > 0.0):  # A2
        return _FALLBACK

    return AmountZscoreResult(zscore=(current_amount - mean) / std, history_sufficient=True)


@dataclass
class ReferenceAmountHistory:
    """Deliberately naive oracle store: keeps EVERYTHING, filters at query time.

    No eviction logic, so it cannot share a bug with the optimized C++ retention scheme.
    """

    _events: Dict[Hashable, List[Tuple[int, float]]] = field(default_factory=dict)

    def prior_amounts(self, entity: Hashable, transaction_dt: int) -> List[float]:
        eligible = [a for (dt, a) in self._events.get(entity, []) if dt < transaction_dt]
        return eligible[-K_HIST:]

    def record(self, entity: Hashable, transaction_dt: int, amount: float) -> None:
        if not math.isfinite(amount):
            raise ValueError("amount must be finite")
        events = self._events.setdefault(entity, [])
        if events and transaction_dt < events[-1][0]:
            raise ValueError("V1 requires nondecreasing transaction_dt per entity")
        events.append((transaction_dt, amount))

    def process(self, entity: Hashable, transaction_dt: int, amount: float) -> AmountZscoreResult:
        """Compute the feature for this transaction THEN record it (read-before-record)."""
        result = amount_zscore(self.prior_amounts(entity, transaction_dt), amount)
        self.record(entity, transaction_dt, amount)
        return result