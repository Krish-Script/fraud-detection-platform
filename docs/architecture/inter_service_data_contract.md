# Inter-Service Data Schema Contract — Draft 1

**Status:** DRAFT — pending explicit approval. No implementation may proceed against
this document until it is reviewed and signed off.

**Depends on:** `docs/architecture/feature_contract.md` (Draft 1), Stage 1 decision
record (Option B, locked).

**Scope:** the two Kafka-adjacent payloads that cross service boundaries:
`transaction.events` (Java → C++) and `feature.vector` (C++ → Python). This
document does not define Mongo document schemas, REST API contracts, or any
payload used purely within a single service.

---

## 1. `transaction.events` Schema

**Producer:** Java Gateway. **Consumer:** C++ Feature Engine.

**Design principle applied:** this schema carries only (a) identifiers/ordering
fields and (b) raw fields required by a feature the C++ engine is defined to
compute. Per sign-off, it deliberately excludes every field whose only defined role is as an
offline synthetic-drift carrier (`ProductCD`, `card6`/`card_type`) or whose
role is undefined (most `V`/`C`/`D`/`M`/`id_` columns). The C++ engine has no
route to see those fields through this topic.

**Update (entity-key null handling now locked):** `card2`, `card3`, `card5`,
and `addr1` are already present in this schema and already nullable — no new
raw field is required to support the locked null-handling rule (feature
contract §D, "Entity-key null-component handling"). `entity_key_has_missing_component`
is *derived*, not carried through this event: the C++ engine computes it
itself from these four fields, since C++ owns entity-key construction. It
does not belong in `transaction.events` and must not be added here.

```json
{
  "schema_version": "1.0.0",
  "event_id": "c1a9e2f0-....-....-....-............",
  "transaction_id": "3663549",
  "transaction_dt": 7519002,
  "event_published_at_utc": "2026-09-13T14:02:31.114Z",
  "transaction_amt": 128.50,
  "card1": 9633,
  "card2": 452,
  "card3": 150,
  "card5": 226,
  "addr1": 315,
  "addr2": 87,
  "card4": "visa",
  "identity_metadata_present": false
}
```

`identity_signal` from the previous draft is removed — resolved and replaced
by `identity_metadata_present` (see update below).

---

## 2. `feature.vector` Schema

**Producer:** C++ Feature Engine. **Consumer:** Python Inference Service.

**v1 payload (fields the engine can actually populate today):**

```json
{
  "schema_version": "1.0.0",
  "feature_contract_version": "draft-1",
  "frequency_table_version": "freq-table-1",
  "transaction_id": "3663549",
  "transaction_dt": 7519002,
  "computed_at_utc": "2026-09-13T14:02:31.402Z",
  "freq_card1": 0.014221,
  "freq_card2": 0.002983,
  "freq_card3": 0.041007,
  "freq_card5": 0.006654,
  "freq_addr1": 0.000912,
  "freq_addr2": 0.088341,
  "transaction_amt": 128.50,
  "card4": "visa",
  "identity_info_present": false,
  "entity_key_has_missing_component": false,
  "amount_zscore_vs_entity_history": 0.0,
  "entity_amount_history_sufficient": false,
  "txn_count_1h": 0,
  "txn_count_24h": 3,
  "entity_has_prior_txn": true,
  "time_since_entity_last_txn_seconds": 4521
}
```

`frequency_table_version` is a new required field, distinct from
`feature_contract_version`: the latter versions the *rule* (the smoothed-
rate formula, feature contract §C), the former versions the *fitted
artifact* — the specific `N`/`K`/`α`/`count(v)` values used to compute this
particular vector's `freq_*` fields. A model version and its paired
frequency-table version must always travel together (feature contract §C).

All fields currently emitted in this v1 payload — including all six
behavioral fields defined in feature contract §D
(`entity_key_has_missing_component`, `amount_zscore_vs_entity_history`,
`entity_amount_history_sufficient`, `txn_count_1h`, `txn_count_24h`,
`entity_has_prior_txn`, `time_since_entity_last_txn_seconds`) — are defined
and carry real computed values, not placeholder `null`s. There are no
behavioral fields reserved or excluded from this v1 payload; entity-key
feasibility, which previously blocked these fields, is resolved (feature
contract §D, `LOCKED (entity-key FEASIBLE)`).

**Fields explicitly NOT part of this schema, on purpose:**
- `ProductCD` and `card6`/`card_type` — offline synthetic-drift carriers only; they remain excluded from the live inference path.
- Any undefined `V`/`C`/`D`/`M`/`id_` fields whose role is not established in the feature contract.
- Other fields not explicitly approved by the feature contract.

`transaction_amt` and `card4` are explicitly included as locked raw pass-through fields; they are therefore excluded from this list.

---

## 3. Field-by-Field Semantic Definitions

### `transaction.events`

| Field | Type | Required | Nullable | Semantics |
|---|---|---|---|---|
| `schema_version` | string | yes | no | Semantic version of this schema. Consumers must reject unknown major versions rather than guess-parse. |
| `event_id` | string (UUID) | yes | no | Kafka-message-level identity, assigned by the gateway at publish time. Used for producer-side idempotency/tracing. **Not** the business transaction identifier. |
| `transaction_id` | string | yes | no | Maps to the source dataset's `TransactionID`. The join key carried through the entire pipeline (feature vector, prediction, Mongo documents). |
| `transaction_dt` | integer (long) | yes | no | Preserves the source dataset's `TransactionDT` semantics: an elapsed-seconds reference clock (**not** Unix epoch, **not** wall-clock time — confirm this exact meaning is preserved by whatever replay simulator emits it). This is the value that defines "T" for every point-in-time rule in the feature contract. All windowing/ordering logic in the C++ engine must key off this field, never off `event_published_at_utc` or Kafka's own timestamp. |
| `event_published_at_utc` | string (ISO-8601, UTC) | yes | no | Wall-clock time the gateway published the message. For latency measurement and operational logging only. Must never substitute for `transaction_dt` in any feature computation — conflating the two would violate point-in-time correctness even if it looks harmless in testing. |
| `transaction_amt` | number | yes | no | Raw transaction amount. Required input to `amount_zscore_vs_entity_history` (§D.1, locked) and to frequency-encoding-adjacent sanity checks. |
| `card1` | integer | yes | no (per dataset characteristic) | Entity-key component 1 of 5. [Likely, not yet confirmed against this project's own data profiling] `card1` has no missing values in the source dataset — confirm this holds before relying on "required, non-null" here. |
| `card2` | integer | yes | **yes** | Entity-key component 2 of 5. Has real missingness in the source dataset. Null handling is locked — see feature contract §D "Entity-key null-component handling": C++ substitutes a `card2`-specific placeholder token when null (literal value `-1`, feature contract §D, Revision 1.7); the transaction is never dropped. |
| `card3` | integer | yes | **yes** | Entity-key component 3 of 5. Same locked null-handling rule as `card2`, with a distinct `card3`-specific placeholder token (literal value `-2`, feature contract §D, Revision 1.7). |
| `card5` | integer | yes | **yes** | Entity-key component 4 of 5, and input to frequency encoding (§C of feature contract). Same locked null-handling rule, distinct placeholder token (literal value `-3`, feature contract §D, Revision 1.7). |
| `addr1` | integer | yes | **yes** | Entity-key component 5 of 5, and input to frequency encoding. Same locked null-handling rule, distinct placeholder token (literal value `-4`, feature contract §D, Revision 1.7). |
| `addr2` | integer | yes | **yes** | Input to frequency encoding only (§C scope) — **not** part of the entity key. Do not conflate with `addr1`. |
| `card4` | string | yes | **yes** | **Locked, Blocker #4.** Current-event raw field, intrinsic to the transaction being scored — not derived, not historical. Carried unchanged for C++ to pass through into `feature.vector` (below); C++ performs no computation on it. Distinct from `card6`/`ProductCD`, which remain excluded from this schema entirely (offline drift-carrier fields, zero live-knowledge policy). |
| `identity_metadata_present` | boolean | yes | **no** | **Locked.** Whether identity/device telemetry was captured for this transaction's submission. For historical replay, sourced by the replay simulator's `TransactionID` → `train_identity.csv` lookup — the same lookup that defines Stage 1's `has_identity_info`. Not derived by Java; Java carries it as given. See feature contract §B.3, "Production-input derivation." |

### `feature.vector`

| Field | Type | Required | Nullable | Semantics |
|---|---|---|---|---|
| `schema_version` | string | yes | no | Version of this payload schema, independent of `feature_contract_version`. |
| `feature_contract_version` | string | yes | no | Ties this specific vector to the exact draft/version of `feature_contract.md` used to compute it — required by the project's reproducibility principle (contract §E / methodology item 11). Must be bumped whenever a feature definition in the contract changes, not just when this wire schema changes. |
| `frequency_table_version` | string | yes | no | **Locked**, feature contract §C. Versions the fitted frequency-table artifact (`N`, `K`, `α`, every `count(v)`) independently of `feature_contract_version`, which versions only the formula. A model version and its paired table version must always be used together — mixing them is a correctness violation, not a style preference. |
| `transaction_id` | string | yes | no | Join key back to `transaction.events`, and forward to the prediction document. |
| `transaction_dt` | integer (long) | yes | no | Passed through unchanged from `transaction.events`. Needed downstream for delayed-label matching and any point-in-time audit of what the model saw as of T. |
| `computed_at_utc` | string (ISO-8601, UTC) | yes | no | Wall-clock time the C++ engine finished computing this vector. Operational/latency use only, same caveat as `event_published_at_utc` above. |
| `freq_card1`…`freq_addr2` | number (float) | yes | **no** — always a real value | **Locked**, feature contract §C. Smoothed-rate frequency encoding, `(count(v)+α)/(N+α·K)`, fit on TRAIN (W0+W1) only, frozen (not updated online). Unseen categories receive the same formula's zero-count floor, `α/(N+α·K)`, not a separate constant. The per-field missing-value placeholder (§D) is an ordinary vocabulary entry, not a special case. `α`'s specific value remains Draft pending empirical tuning; the formula itself does not. |
| `identity_info_present` | boolean | yes | **no** — always a real `true`/`false` | **Locked**, feature contract §B.3. Direct pass-through of `identity_metadata_present` from `transaction.events` — no computation performed by C++. Distinct from, and must not be conflated with, device/identity novelty (§D.4), which remains fully unresolved. |
| `transaction_amt` | number | yes | no | **Locked, Blocker #4.** Direct pass-through of `transaction_amt` from `transaction.events` — current-event, intrinsic, no computation. Required as raw model input (feature contract §C's `card4` precedent establishes the model consumes some fields directly, not only engineered ones) and as input to `amount_zscore_vs_entity_history` (§D.1, locked — see that field's own row below for its populated value in this payload). |
| `card4` | string | yes | **yes** | **Locked, Blocker #4.** Direct pass-through of `card4` from `transaction.events`. Feature contract §C locks `card4` as "handled as an ordinary categorical feature (direct categorical encoding)" — i.e., the model consumes it directly; C++ performs no encoding. Nullable, mirroring its source nullability; how Python's categorical encoder treats a null value is a Python-side implementation detail, not resolved here. |
| `entity_key_has_missing_component` | boolean | yes | **no** — always a real `true`/`false` | **Locked**, feature contract §D. True if any of `card2`/`card3`/`card5`/`addr1` was null when the C++ engine constructed the composite entity key for this transaction. Computed entirely by the C++ engine (it already receives the four source fields in `transaction.events`); not derived by, or the responsibility of, the Java gateway. Existence of this flag is not evidence that missingness correlates with fraud — that remains an untested hypothesis, not a premise of this field. |
| `amount_zscore_vs_entity_history` | number | yes | no | **Locked**, §D.1. `0.0` when `entity_amount_history_sufficient=false`. Historical population capped at `K_HIST` (Draft default 500) most-recent prior entity transactions. |
| `entity_amount_history_sufficient` | boolean | yes | no | **Locked**, §D.1. `true` only if ≥2 eligible prior transactions with nonzero amount variance. |
| `txn_count_1h` | integer | yes | no | **Locked**, §D.2. Count of strictly-prior same-entity transactions within 3600s, inclusive. |
| `txn_count_24h` | integer | yes | no | **Locked**, §D.2. Count of strictly-prior same-entity transactions within 86400s, inclusive. |
| `entity_has_prior_txn` | boolean | yes | no | **Locked**, §D.3. `false` iff no strictly-prior same-entity transaction exists. |
| `time_since_entity_last_txn_seconds` | integer | yes | no | **Locked**, §D.3. Gap to most recent strictly-prior same-entity transaction; `-1` reserved sentinel when `entity_has_prior_txn=false`. |

---

## 4. Resolved / Remaining Decisions & Blockers

### 4.0 Resolved

1. ~~**Entity-key null handling.**~~ **RESOLVED — see `blocker1_entity_key_null_handling.md`, approved.**
   Per-field placeholder tokens (Policy 4), no transaction dropped, plus a
   `entity_key_has_missing_component` boolean flag, computed by the C++
   engine and carried in `feature.vector` (§2 above). Now locked in
   `feature_contract.md` §D. The concrete literal placeholder values
   themselves (`card2`→`-1`, `card3`→`-2`, `card5`→`-3`, `addr1`→`-4`) were
   a separate, later resolution — fixed via a Stage 2 domain-profiling
   experiment, feature contract §D / Changelog Revision 1.7 — not part of
   this original policy approval. Overall composite entity-key feasibility is
   separately resolved — see item 5 below — this item concerns only
   null-component handling within that key. This resolution does **not**
   establish or assume that missingness correlates with fraud; that stays an
   untested hypothesis, not a design premise.

2. ~~**`identity_info_present` production input.**~~ **RESOLVED — see `blocker2_identity_info_production_input.md`, approved.**
   `identity_metadata_present` (event field, Java-sourced, replay-derived)
   passes through unchanged into `identity_info_present` (feature field).
   Both required, non-nullable booleans, sourced from the same
   `TransactionID` → `train_identity.csv` lookup as Stage 1's
   `has_identity_info`. Now locked in `feature_contract.md` §B.3, with an
   explicit, unverified assumption documented rather than claimed as fact:
   that the dataset's identity/no-identity split reflects a real
   capture-success distinction, not a release-packaging artifact.
   Device/identity novelty (§D.4) untouched.

3. ~~**Frequency-encoding value semantics.**~~ **RESOLVED — see `blocker3_frequency_encoding_semantics.md`, approved.**
   Smoothed-rate form, `(count(v)+α)/(N+α·K)`; frozen-table state, fit on
   TRAIN only, refit and re-versioned per model version. Now locked in
   `feature_contract.md` §C, with `frequency_table_version` added to
   `feature.vector` as a versioning axis independent of
   `feature_contract_version`. `α`'s specific value remains Draft pending
   empirical tuning — the formula and state are locked regardless. The
   separate dataset-suitability question (whether frequency encoding is the
   right representation at all, pending Stage 2 value-distribution
   inspection) is untouched and still Draft.

4. ~~**Raw pass-through fields for the Python model.**~~ **RESOLVED — Blocker #4.**
   C++ Pass-Through pattern selected over Database Lookup (adds a query
   round-trip to the hot inference path, and a new pre-inference Mongo-write
   ordering dependency Java doesn't currently have) and Stream Joining (new
   Kafka topic, stateful join logic, non-deterministic arrival ordering —
   directly conflicts with minimal-infrastructure and determinism
   requirements). `transaction_amt` and `card4` added as pass-through fields:
   both are current-event, intrinsic fields, not historical/derived, so
   passing them through introduces no point-in-time risk. `ProductCD`/`card6`
   remain excluded — unaffected by this decision, still zero-knowledge to
   the live path. No entire raw row is passed; only these two named fields.

5. ~~**Blocker #5: Entity-key feasibility and behavioral-feature design.**~~
   **RESOLVED — see `feature_contract.md` §D (`LOCKED (entity-key
   FEASIBLE)`).**
   The composite entity key (`card1+card2+card3+card5+addr1`, with its
   locked null-component handling) is resolved as feasible. All six
   behavioral features are locked in definition and window, including both
   `txn_count_1h` and `txn_count_24h` as separate fields — not a single
   configurable window — per feature contract §D.2. `K_HIST` (the capped
   entity-history population size used by `amount_zscore_vs_entity_history`,
   §D.1) remains **DRAFT** at a working default of 500 prior transactions,
   pending empirical tuning; this does not block the schema, since
   `feature.vector`'s field names/types/shape for this feature do not depend
   on the specific cap value chosen.

### 4.1 Remaining

These block populating real values in the schemas above. They do not block
approving the schemas' field names/shapes as a draft, but no implementation
should proceed against fields still listed here.