# Blocker #2 Resolution — `identity_info_present` Production Input

**Status:** DRAFT recommendation, pending approval. Not yet implemented in any service. Resolves only this blocker — device/identity novelty (§D.4) is untouched and remains fully unresolved.

---

## 1. Does a defensible raw signal exist?

**Yes, conditionally** — with one honesty caveat that has to survive into the contract, not get smoothed over.

The IEEE-CIS/Vesta dataset splits each transaction across two files: `train_transaction.csv` (always present) and `train_identity.csv` (present for a subset of transactions). [Likely, not independently verified against this project's own inspection] The identity file represents a *different* data source than the core transaction record — device/browser/network telemetry captured alongside the payment, not derived from it. If that's right, "a matching row exists in `train_identity.csv`" is structurally equivalent to "device/identity telemetry was successfully captured for this transaction," which *is* a coherent, real-time-observable production concept — not merely a Kaggle file-organization artifact.

**The caveat:** I have not verified, and this project has not verified, *why* some transactions lack a matching identity row in the original Vesta data collection — whether it's genuinely "telemetry capture failed/was skipped" (e.g., non-JS client, ad-blocker, API-only integration) or some artifact of how the dataset was curated for public release. This matters, because the entire defensibility of treating presence as a production concept rests on the first explanation. I'm recommending we proceed on it as a **documented, explicit assumption** — not a verified fact — because:

- It's the standard, publicly-understood explanation for this dataset's structure.
- The feature already has strong, independent statistical backing from Stage 1 (large, stable samples in every window, the largest persistent lift swing observed) — that evidence doesn't depend on knowing the exact real-world mechanism.
- This is a portfolio project on a historical-replay simulator, not a live deployment. No real device-capture pipeline is being built or claimed here.

If this assumption is ever falsified (e.g., you find documentation saying the split is purely a release-packaging artifact), the feature's live-pipeline justification weakens and should be revisited — but that's a future, low-probability contingency, not a reason to block on it now.

**Recommendation:** keep the feature in the live scoring contract, under a name and definition that makes the assumption explicit rather than implying verified production realism.

---

## 2. Precise Definition

### 2.1 Three distinct concepts (do not conflate)

| Term | Layer | Definition | Status |
|---|---|---|---|
| `has_identity_info` | Offline / dataset-artifact | `TransactionID` has a matching row in `train_identity.csv`. Stage 1's original definition — unchanged. | Locked (already, from Stage 1) |
| `identity_metadata_present` | `transaction.events` (raw, Java-sourced) | Boolean set by whatever assembles the event, indicating identity/device telemetry was captured for this transaction's submission. For this project, sourced by the replay simulator performing the same lookup as `has_identity_info`, per historical `TransactionID`. | **Newly locked by this resolution** |
| `identity_info_present` | `feature.vector` (C++ output) | Direct pass-through of `identity_metadata_present`. No computation. | **Newly locked by this resolution** |
| Device/identity novelty (§D.4) | Not defined | Whether a device/identity fingerprint has been seen before *for this entity*. Requires field-level inspection of `train_identity.csv` and entity-key feasibility, neither done. | **Untouched — still fully unresolved** |

For every historical transaction replayed in this project, the three boolean values above are numerically identical (they all trace back to the same `TransactionID` → `train_identity.csv` lookup). They are named differently because they mean different things architecturally, and conflating them was exactly the mistake this blocker existed to prevent.

### 2.2 Field-by-field specification

- **Source field(s):** existence of `TransactionID` in `train_identity.csv` (offline); the replay simulator's replication of that same lookup (live/simulated).
- **Null/missing semantics:** none. This is not a field with its own missingness — for every transaction, presence-or-absence of a matching identity row is a fully known historical fact. `identity_metadata_present` and `identity_info_present` are both **required, non-nullable** booleans.
- **Boolean derivation rule:** `true` if a matching `train_identity.csv` row exists for the transaction's `TransactionID`, else `false`. Identical rule offline and in replay — there is no separate "production derivation logic," only a faithful replay of the same lookup.
- **Point-in-time meaning:** trivially satisfied. Unlike rolling/aggregate features, this is an intrinsic property of the transaction event's own submission — it doesn't depend on any prior or future transaction, so there is no window, no ordering risk, and no future-information-leakage surface to reason about.
- **Offline replay derivation:** the replay simulator performs the `TransactionID` → `train_identity.csv` join once, at the moment it constructs the historical replay event, and sets `identity_metadata_present` on the event it hands to the Java gateway.
- **What Java places on `transaction.events`:** `identity_metadata_present: boolean`, taken as-given from whatever supplied the transaction (the replay simulator in this project; a real identity-capture payload in a hypothetical real deployment). Java performs no derivation logic here — this is a pass-through input, consistent with the gateway's orchestration role, not a computed feature.
- **How C++ derives/propagates `identity_info_present`:** no derivation — copy `identity_metadata_present` from the consumed event directly into `identity_info_present` on the emitted feature vector. If `identity_metadata_present` is ever absent from an event (it shouldn't be, since it's required), this is a schema-validation failure, not a case to silently default to `false` — a missing required field is a different failure mode than a legitimate "not present" signal, and collapsing the two would hide a data-quality bug behind a value that looks like real information.
- **Python/reference implementation parity requirement:** the offline training pipeline continues to compute `has_identity_info` directly via the `train_identity.csv` join (unchanged from Stage 1). The parity requirement here is not numeric-tolerance parity (nothing is computed) — it's an **exact join-consistency check**: for a sample of historical `TransactionID`s, the value produced by replaying that transaction through the simulator → Java → C++ path must exactly equal the value produced by the offline join for the same `TransactionID`. This belongs in the parity test suite (`tests/parity/` in the C++ scaffold, with a matching Python-side test) alongside the numeric feature-parity tests, not folded into the frequency-encoding or behavioral-feature parity work.

---

## 3. Effect on the Synthetic Drift Carrier Plan

None. Synthetic drift injection (feature contract §B.3) operates entirely offline, on `has_identity_info` as already defined by Stage 1 — this resolution doesn't touch that process. What it does confirm is that the *live scoring path* will correctly reproduce this feature at inference time for both the "before" and "after" regime, which the drift demonstration depends on (the deployed model needs a consistent, correctly-computed `identity_info_present` value to actually show degraded performance live, not just in offline evaluation). That's a feasibility confirmation, not a design change to the carrier itself.