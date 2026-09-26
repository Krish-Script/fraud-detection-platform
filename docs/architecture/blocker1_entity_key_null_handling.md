# Blocker #1 Resolution — Entity-Key Null-Component Handling

**Status:** RESOLVED — approved. Policy 4 (per-field placeholder +
`entity_key_has_missing_component`) is written into `feature_contract.md`
§D ("Entity-key null-component handling — LOCKED"), Revision 1.1. The
concrete literal placeholder values this document called for but did not
itself specify were subsequently fixed via a Stage 2 domain-profiling
experiment; see the Resolution Addendum below and `feature_contract.md`
§D / Changelog Revision 1.7 for the authoritative values and evidence.

**Scope:** this resolves *only* how the composite pseudo-entity key is
constructed when one or more of `card2`, `card3`, `card5`, `addr1` is null. It
does not resolve, and must not be treated as resolving, the separate open
question of whether the proxy key is valid at all (feature contract §D).

---

## 0. Disambiguating the candidate policies before scoring them

As stated, policy 1 and policy 3 collapse into the same behavior *or* diverge
sharply, depending on one implementation detail the prompt doesn't pin down.
I'm scoring them as genuinely different policies:

- **Policy 1 — per-field placeholder:** each missing component is replaced,
  in its own position in the concatenation, by a token specific to that
  field (e.g. `card2` missing → `__MISSING_CARD2__` in the card2 slot only).
  Two transactions that differ only in *which* field is missing never
  collide with each other just because both are "missing something."
- **Policy 3 — whole-key collapse:** *any* missing component causes the
  entire composite key to become one shared value, regardless of what the
  other four components are. Every transaction with any missingness in any
  of the four nullable fields lands in a single mega-entity.

If policy 3 was actually meant as "same idea as policy 1, just using one
placeholder string reused across fields but still per-position" — that's
functionally identical to policy 1 and doesn't need separate scoring. I'm
scoring the whole-key-collapse interpretation because it's the only reading
that makes policy 3 a genuinely different option worth comparing, and it's
worth showing explicitly why that reading loses.

---

## 1. Evaluation

| Criterion | Policy 1 (per-field placeholder) | Policy 2 (drop transaction) | Policy 3 (whole-key collapse) | Policy 4 — proposed alternative |
|---|---|---|---|---|
| Point-in-time correctness | Neutral — key construction happens at ingestion, no future info involved | Neutral, same reasoning | Neutral, same reasoning | Neutral, same reasoning |
| Artificial entity collisions | Bounded — only collides when two entities share every non-missing field *and* miss the same field | None on the entity-history features themselves (nothing gets grouped) | **Severe** — merges every transaction with any missing component, regardless of the other four fields, into one entity | Same bounded risk as Policy 1, but risk is *visible and filterable* downstream via the flag |
| Excessive fragmentation | Small, bounded increase — one extra categorical level per key slot | Not fragmentation, but effectively worse: every dropped row becomes an ungroupable singleton | None — but for the wrong reason (it under-fragments by over-merging) | Same as Policy 1 |
| Usefulness for behavioral fraud features | Full — every transaction gets computed (or attempted) features | Degraded — a real slice of transactions gets no entity-grouped features at all, and *also* stops contributing to others' history | Degraded to meaningless for the merged cohort — velocity/z-score against a mega-entity carries no signal | Full, plus the flag lets you separately model "missingness as a signal" if it turns out to correlate with fraud |
| Offline/online (Python↔C++) parity | Requires one shared, versioned literal per field — easy to test | Requires one shared null-check predicate — arguably simpler | Requires one shared literal — easy but pointless given the collision problem | Same requirement as Policy 1, plus one shared boolean derivation — still simple |
| IEEE-CIS missingness compatibility | [Guessing, not verified against this project's own profiling] `addr1`/`addr2` have non-trivial missingness in the public IEEE-CIS dataset (materially higher than `card2`/`card3`/`card5`). If that holds here, Policy 2 would silently exclude a non-trivial fraction of transactions from entity-grouping — confirm the actual rate against your Stage 1 profiling before trusting this | Directly penalized by whatever `addr1`'s real missingness rate is — worth checking before ruling this out entirely | Same missingness numbers apply, but here they determine how large the meaningless mega-entity becomes | Same as Policy 1 |
| Explainability in an interview | Clean, standard practice — "missing as its own category," well-understood pattern | Requires a good answer to "does missingness correlate with fraud, and did you just throw that signal away?" — a sharp interviewer will ask this | Doesn't survive scrutiny — an interviewer spots the collision problem in one question | Strongest — demonstrates you considered the failure modes of the simpler options and made a documented trade-off, not just picked the easiest one |
| Implementation complexity | Trivial | Trivial-to-moderate (must ensure dropped transactions don't retroactively contribute to others' history either) | Trivial | Trivial + one boolean field threaded through the schema |
| Effect on entity-key feasibility validation | Validation sees the full population but conflates clean and degraded keys unless it stratifies manually | Validation only ever examines "clean" transactions — **produces an artificially optimistic feasibility picture**, since production will face the missingness the validation never saw | Feasibility validation would immediately show catastrophic collision for the merged cohort — informative, but for a policy you shouldn't ship anyway | Validation gets a built-in, zero-extra-work way to stratify clean vs. degraded cohorts and score them separately — this is the strongest argument for it |

---

## 2. Recommendation

**Policy 4 (per-field placeholder + `entity_key_has_missing_component` flag).**

Reasoning, in priority order:

1. It doesn't lose data. Policy 2's silent drop is the one failure mode I'd
   flag hardest — if missingness in `addr1`/`card2`/etc. correlates with
   fraud (plausible: mismatched or incomplete card/address data is a known
   fraud-adjacent pattern), dropping those transactions from entity-grouped
   features throws away exactly the signal the drift narrative depends on,
   and does so silently.
2. It doesn't inflate collision risk beyond what the project has already
   accepted. The proxy key's baseline collision risk is already
   acknowledged and unresolved (feature contract §D). Policy 4 adds no new
   collision mode beyond what Policy 1 already has — it just makes that
   risk queryable instead of hidden.
3. It makes the *next* blocker (entity-key feasibility validation) cheaper
   and more honest to run, by giving it a free stratification variable
   instead of requiring the validation work to reinvent one.

**Main downside:** it still carries Policy 1's baseline collision risk — it
doesn't solve entity-key ambiguity, it makes the ambiguity visible. If you
were hoping this blocker's resolution would also make the proxy key more
trustworthy, it doesn't; that's still an open, separate question. There's
also a minor scope-creep risk in the flag itself: it must stay a plain
boolean (missing / not missing), not grow into a fuzziness score or
per-field breakdown, or it becomes its own unresolved sub-decision.

---

## 3. Proposed Contract Wording

To be inserted into `feature_contract.md`, Section D, immediately after the
existing composite-key open-question paragraph:

> **Entity-key null-component handling — LOCKED.**
>
> When constructing the composite pseudo-entity key (`card1 + card2 + card3
> + card5 + addr1`) for a transaction:
>
> - If a component field is null, substitute a fixed, field-specific
>   placeholder token in that field's position (e.g., a missing `card2`
>   value is replaced by a `card2`-specific placeholder, not a
>   field-agnostic one). Component order and position are otherwise
>   unchanged. Placeholder tokens are literal constants, defined once,
>   identical across the Python reference implementation and the C++
>   implementation, and versioned alongside this contract.
> - Placeholder tokens must be distinct per field, so that two transactions
>   differing only in *which* component is missing are never merged into
>   the same entity solely on that basis.
> - No transaction is dropped from entity-key construction or
>   entity-grouped feature computation on account of a missing key
>   component. Every transaction receives a composite key under this rule.
> - Every transaction additionally carries a boolean attribute,
>   `entity_key_has_missing_component`, true if any of the five key
>   components was null at construction time. This attribute must be
>   available wherever entity-grouped feature values are evaluated,
>   including for cohort-based analysis.
> - Entity-key feasibility validation (open question, this section) must
>   evaluate collision and fragmentation behavior separately for
>   `entity_key_has_missing_component = true` vs. `= false` cohorts, not
>   pooled — the two cohorts have different a priori collision risk under
>   this rule.
> - This rule resolves missingness handling only. It does not resolve, and
>   must not be cited as resolving, the separate open question of overall
>   proxy-key validity stated above. A key constructed under this rule may
>   still fail feasibility validation for reasons unrelated to missingness.

This also requires one addition to the `transaction.events` field table in
the inter-service data contract (§3 of that document): mark whether
`entity_key_has_missing_component` is derived by the C++ engine from the raw
nullable fields it already receives, or computed by the Java gateway and
carried in the event — not yet decided, but it's a small, low-risk decision
compared to the ones already resolved here, so I'd suggest deferring it to
implementation rather than treating it as a blocker.

---

## 4. Resolution Addendum

Section 3's proposed contract wording was approved and written into
`feature_contract.md` §D (Revision 1.1) substantially as drafted above.

This document's own recommendation (§2, §3) established the *policy* —
per-field placeholder + `entity_key_has_missing_component` — but
deliberately did not propose concrete literal values for the placeholder
tokens themselves; that gap persisted, unresolved, through the policy's
approval.

The concrete values were subsequently fixed via a Stage 2 domain-profiling
experiment against the real TRAIN/VALIDATION population (feature contract
§A boundaries): `card2` → `-1`, `card3` → `-2`, `card5` → `-3`, `addr1` →
`-4`. No negative non-null values or zero values were observed for any of
the four fields in either split, confirming these four values do not
collide with the project's observed data. See `feature_contract.md` §D and
Changelog Revision 1.7 for the full evidence note and the authoritative
definition — this document is not the source of truth for the concrete
values and is not updated further if they change.