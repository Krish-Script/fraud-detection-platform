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

# Inter-Service Data Schema Contract — Draft 2

**Status:** DRAFT 2 — the six architectural amendments listed in §0 are approved by
the project owner. Wire field shapes are unchanged from Draft 1 (see §0.2). Items still
open are listed in §4.1; no implementation may rely on an item listed there.

**Depends on:** `docs/architecture/feature_contract.md` (revision 1.7), Stage 1 decision
record (Option B, locked).

**Scope:** the two Kafka-adjacent payloads that cross service boundaries:
`transaction.events` (Java → C++) and `feature.vector` (C++ → Python), plus the
transport semantics that apply to them (§5). This document does not define Mongo
document schemas, REST API contracts, the Python → Java prediction path, or any payload
used purely within a single service.

---

## 0. Draft 1 → Draft 2 change log

### 0.1 Approved amendments

1. **Topics.** `transaction.events` (Java → C++) and `feature.vector` (C++ → Python).
   These are the only two topics in V1. (Earlier working names such as
   `transaction.features` are withdrawn.)
2. **Delivery.** At-least-once, with idempotent downstream handling keyed by
   `transaction_id`. Offset-based output suppression may be added as an optimisation; it
   does not by itself give exactly-once output. No Kafka transactions in V1. (§5.2)
3. **Replay.** The C++ engine always replays `transaction.events` from offset 0 and never
   resumes from a committed offset. One partition, `retention.ms=-1`. (§5.1)
4. **Invalid and out-of-order messages.** Skipped, logged and counted; they must not mutate
   feature-engine state. Within the single partition the deterministic ordering key is
   `(transaction_dt, kafka_offset)`. Duplicate handling is defined separately from
   ordering. (§5.3, §5.4)
5. **Persistence.** The C++ MongoDB writer is dropped from V1. Java owns persistence.
   (§5.5)
6. **Pass-through and versions.** Pass-through fields live in the transport/codec layer,
   not in `FeaturePipeline`. `feature_contract_version` is `"1.7"`, distinct from
   `schema_version`. The frequency-table artifact format is JSON. JSON floating-point
   values must round-trip exactly where the representation supports it. (§2, §5.6, §6)

### 0.2 What did NOT change

* `transaction.events` and `feature.vector` field names, types, required/nullable rules.
  (`transaction_amt`, `card4`, `identity_info_present` and the version fields were
  already in Draft 1's `feature.vector`; Draft 2 only records that the C++ `FeatureVector`
  struct does not carry them and the codec supplies them — §5.6.)
* `schema_version` stays `"1.0.0"` for both payloads: no Draft 1 implementation existed, so
  there is no deployed shape to stay compatible with. It is bumped on the first wire-shape
  change made after an implementation ships.
* All feature definitions and parity guarantees (`feature_contract.md`).

### 0.3 Corrections to Draft 1 text

* `feature_contract_version` example value `"draft-1"` → `"1.7"`.
* Reference `blocker2_identity_info_production_input.md` → `blocker2_identity_info_present.md`
  (the file's actual name).
* §4.1 was empty; it now lists the open items.

---

## 1. `transaction.events` Schema

**Producer:** Java Gateway. **Consumer:** C++ Feature Engine.

**Design principle applied:** this schema carries only (a) identifiers/ordering
fields and (b) raw fields required by a feature the C++ engine is defined to
compute. Per sign-off, it deliberately excludes every field whose only defined role is as an
offline synthetic-drift carrier (`ProductCD`, `card6`/`card_type`) or whose
role is undefined (most `V`/`C`/`D`/`M`/`id_` columns). The C++ engine has no
route to see those fields through this topic.

**Entity-key null handling (locked):** `card2`, `card3`, `card5`,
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

`identity_signal` from the earlier draft is removed — resolved and replaced
by `identity_metadata_present` (see §3).

---

## 2. `feature.vector` Schema

**Producer:** C++ Feature Engine. **Consumer:** Python Inference Service.

**v1 payload (fields the engine can actually populate today):**

```json
{
  "schema_version": "1.0.0",
  "feature_contract_version": "1.7",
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

The three version fields version three different things (see §6): `schema_version` the wire
shape, `feature_contract_version` the feature *rules*, `frequency_table_version` the fitted
frequency-table *artifact* — the specific `N`/`K`/`α`/`count(v)` values used to compute this
vector's `freq_*` fields. A model version and its paired frequency-table version must always
travel together (feature contract §C).

All fields currently emitted in this v1 payload — including all six
behavioral fields defined in feature contract §D
(`entity_key_has_missing_component`, `amount_zscore_vs_entity_history`,
`entity_amount_history_sufficient`, `txn_count_1h`, `txn_count_24h`,
`entity_has_prior_txn`, `time_since_entity_last_txn_seconds`) — are defined
and carry real computed values, not placeholder `null`s. The only nullable field is `card4`.

**Fields explicitly NOT part of this schema, on purpose:**
- `ProductCD` and `card6`/`card_type` — offline synthetic-drift carriers only; they remain excluded from the live inference path.
- Any undefined `V`/`C`/`D`/`M`/`id_` fields whose role is not established in the feature contract.
- Other fields not explicitly approved by the feature contract.

`transaction_amt` and `card4` are explicitly included as locked raw pass-through fields.

---

## 3. Field-by-Field Semantic Definitions

### `transaction.events`

| Field | Type | Required | Nullable | Semantics |
|---|---|---|---|---|
| `schema_version` | string `MAJOR.MINOR.PATCH` | yes | no | Semantic version of this schema. Consumers must reject unknown major versions rather than guess-parse (§5.4, §6). |
| `event_id` | string (UUID), non-empty | yes | no | Kafka-message-level identity, assigned by the gateway at publish time. Used for producer-side idempotency/tracing. **Not** the business transaction identifier. |
| `transaction_id` | string, non-empty | yes | no | Maps to the source dataset's `TransactionID`; travels as a JSON **string**, never a number. The join key carried through the entire pipeline (feature vector, prediction, Mongo documents) and the idempotency key for downstream consumers (§5.2). |
| `transaction_dt` | JSON integer (int64) | yes | no | Preserves the source dataset's `TransactionDT` semantics: an elapsed-seconds reference clock (**not** Unix epoch, **not** wall-clock time — confirm this exact meaning is preserved by whatever replay simulator emits it). This is the value that defines "T" for every point-in-time rule in the feature contract. All windowing/ordering logic in the C++ engine must key off this field, never off `event_published_at_utc` or Kafka's own timestamp. |
| `event_published_at_utc` | string, ISO-8601 UTC `YYYY-MM-DDTHH:MM:SS[.f{1,9}]Z` | yes | no | Wall-clock time the gateway published the message. For latency measurement and operational logging only. Must never substitute for `transaction_dt` in any feature computation. |
| `transaction_amt` | JSON number (finite) | yes | no | Raw transaction amount. Required input to `amount_zscore_vs_entity_history` (§D.1, locked). Integer or float literals are both accepted; `NaN`/`Infinity` are not representable in JSON and an overflowing literal such as `1e999` is rejected. |
| `card1` | JSON integer (int32) | yes | no (per dataset characteristic) | Entity-key component 1 of 5. **[Likely, not yet confirmed against this project's own data profiling]** `card1` has no missing values in the source dataset. Until confirmed (§4.1), the codec treats a null `card1` as invalid and the event is skipped. |
| `card2` | JSON integer (int32) | yes (key must be present) | **yes** | Entity-key component 2 of 5. Null handling is locked — feature contract §D: C++ substitutes a `card2`-specific placeholder when null (literal `-1`, Revision 1.7); the transaction is never dropped. |
| `card3` | JSON integer (int32) | yes (key must be present) | **yes** | Entity-key component 3 of 5. Same rule, placeholder `-2`. |
| `card5` | JSON integer (int32) | yes (key must be present) | **yes** | Entity-key component 4 of 5, and input to frequency encoding. Same rule, placeholder `-3`. |
| `addr1` | JSON integer (int32) | yes (key must be present) | **yes** | Entity-key component 5 of 5, and input to frequency encoding. Same rule, placeholder `-4`. |
| `addr2` | JSON integer (int32) | yes (key must be present) | **yes** | Input to frequency encoding only — **not** part of the entity key. |
| `card4` | string | yes (key must be present) | **yes** | **Locked, Blocker #4.** Current-event raw field, carried unchanged for C++ to pass through into `feature.vector`; C++ performs no computation on it. Distinct from `card6`/`ProductCD`, which remain excluded. |
| `identity_metadata_present` | boolean | yes | **no** | **Locked.** Whether identity/device telemetry was captured for this transaction's submission. Sourced by the replay simulator's `TransactionID` → `train_identity.csv` lookup — the same lookup that defines Stage 1's `has_identity_info`. Not derived by Java; Java carries it as given. See feature contract §B.3. Must be a JSON boolean (`0`/`1`/strings are rejected). |

"Required, nullable" means the **key must be present**; an absent key is invalid and is
not treated as null.

### `feature.vector`

| Field | Type | Required | Nullable | Semantics |
|---|---|---|---|---|
| `schema_version` | string | yes | no | Version of this payload schema, independent of `feature_contract_version`. `"1.0.0"`. |
| `feature_contract_version` | string | yes | no | Ties this vector to the exact revision of `feature_contract.md` used to compute it (methodology item 11). `"1.7"` for this draft. Bumped whenever a feature definition in the contract changes, not just when the wire schema changes. |
| `frequency_table_version` | string, non-empty | yes | no | **Locked**, feature contract §C. Versions the fitted frequency-table artifact independently of `feature_contract_version`. A model version and its paired table version must always be used together. |
| `transaction_id` | string | yes | no | Join key back to `transaction.events`, forward to the prediction document, and the downstream idempotency key (§5.2). |
| `transaction_dt` | integer (int64) | yes | no | Passed through unchanged from `transaction.events`. |
| `computed_at_utc` | string, ISO-8601 UTC | yes | no | Wall-clock time the C++ engine finished computing this vector. Operational/latency use only. Supplied by the transport layer, never read from a clock inside the codec. |
| `freq_card1`…`freq_addr2` | JSON float | yes | **no** — always a real value | **Locked**, feature contract §C. Smoothed-rate frequency encoding `(count(v)+α)/(N+α·K)`, fit on TRAIN (W0+W1) only, frozen. Unseen categories receive `α/(N+α·K)`. `α`'s value remains Draft. Always written as a float literal (`1.0`, not `1`). |
| `identity_info_present` | boolean | yes | **no** | **Locked**, feature contract §B.3. Direct pass-through of `identity_metadata_present`; no computation by C++. Distinct from device/identity novelty (§D.4), which remains unresolved. |
| `transaction_amt` | JSON float | yes | no | **Locked, Blocker #4.** Direct pass-through of `transaction_amt`; written as a float literal; exact double round-trip (§5.6). |
| `card4` | string | yes | **yes** | **Locked, Blocker #4.** Direct pass-through of `card4`; `null` iff the source was `null` (never an empty-string default). How Python encodes a null category is Python-side. |
| `entity_key_has_missing_component` | boolean | yes | **no** | **Locked**, feature contract §D. True if any of `card2`/`card3`/`card5`/`addr1` was null when the C++ engine built the composite entity key. Existence of this flag is not evidence that missingness correlates with fraud. |
| `amount_zscore_vs_entity_history` | JSON float | yes | no | **Locked**, §D.1. `0.0` when `entity_amount_history_sufficient=false`. Historical population capped at `K_HIST` (Draft default 500). |
| `entity_amount_history_sufficient` | boolean | yes | no | **Locked**, §D.1. `true` only if ≥2 eligible priors with nonzero amount variance. |
| `txn_count_1h` | JSON integer | yes | no | **Locked**, §D.2. Strictly-prior same-entity transactions within 3600 s, inclusive. |
| `txn_count_24h` | JSON integer | yes | no | **Locked**, §D.2. Same, 86400 s. |
| `entity_has_prior_txn` | boolean | yes | no | **Locked**, §D.3. `false` iff no strictly-prior same-entity transaction exists. |
| `time_since_entity_last_txn_seconds` | JSON integer | yes | no | **Locked**, §D.3. Gap to most recent strictly-prior same-entity transaction; `-1` reserved sentinel when `entity_has_prior_txn=false`. |

No `feature.vector` double may be `NaN` or `±Infinity`: JSON cannot represent them and common
libraries silently emit `null` instead, which would violate the non-nullable rows above. The
encoder refuses (throws) rather than emit them.

---

## 4. Resolved / Remaining Decisions & Blockers

### 4.0 Resolved

1. ~~**Entity-key null handling.**~~ **RESOLVED — `blocker1_entity_key_null_handling.md`, approved.**
   Per-field placeholder tokens, no transaction dropped, plus `entity_key_has_missing_component`
   computed by C++. Literal placeholders (`card2`→`-1`, `card3`→`-2`, `card5`→`-3`, `addr1`→`-4`)
   fixed by the Stage 2 domain-profiling experiment (feature contract Revision 1.7). Does **not**
   establish that missingness correlates with fraud.

2. ~~**`identity_info_present` production input.**~~ **RESOLVED — `blocker2_identity_info_present.md`, approved.**
   `identity_metadata_present` passes through unchanged into `identity_info_present`; both required,
   non-nullable booleans, from the same `TransactionID` → `train_identity.csv` lookup as Stage 1's
   `has_identity_info`. Documented unverified assumption: that the identity/no-identity split reflects
   a real capture distinction, not a release-packaging artifact. Device novelty (§D.4) untouched.

3. ~~**Frequency-encoding value semantics.**~~ **RESOLVED — `blocker3_frequency_encoding_semantics.md`, approved.**
   Smoothed-rate form, frozen table fit on TRAIN only, refit and re-versioned per model version;
   `frequency_table_version` is a versioning axis independent of `feature_contract_version`.
   `α`'s value remains Draft.

4. ~~**Raw pass-through fields for the Python model.**~~ **RESOLVED — Blocker #4.**
   C++ pass-through selected over database lookup and stream joining. `transaction_amt` and
   `card4` are pass-through (current-event, intrinsic, no point-in-time risk). `ProductCD`/`card6`
   remain excluded. Draft 2: the pass-through is implemented in the transport codec, not in
   `FeaturePipeline` (§5.6).

5. ~~**Entity-key feasibility and behavioral-feature design.**~~ **RESOLVED — `feature_contract.md` §D.**
   `K_HIST` remains DRAFT (default 500); it does not affect the schema shape.

### 4.1 Remaining (open)

1. ~~**`card1` non-null.**~~ **CLOSED (your check).** The Pandas check on the dataset you checked reported 0
   missing `card1` values. `card1` stays required and non-nullable; the codec keeps rejecting a null `card1`
   (the event is skipped). *Record which file, which rows and which script produced the 0 (methodology lock 11);
   this contract does not say whether the check covered all of `train_transaction.csv` or only a split.*
2. ~~**Duplicate handling.**~~ **CLOSED — §5.2.1.**
3. ~~**Frequency-table JSON artifact schema.**~~ **CLOSED, pending approval of D7 — §5.7.**
4. **Python → Java prediction path** (HTTP vs. topic, idempotency on Java's side) — outside this
   document, not yet defined.
5. **`event_id` format.** Contract says UUID; the Draft 1 example is elided. The codec currently
   requires only a non-empty string.
6. **README (methodology lock 6).** Must acknowledge that production would need partition-aware
   ordering, event-time processing, watermarks, late-arrival handling and recomputed window
   features. Not yet written.
7. **NEW — D9: missing-value key for `addr2`.** `addr2` is nullable on `transaction.events` and is one of the
   six frequency-encoded fields, but feature contract §D locks placeholders only for `card2` (`-1`), `card3`
   (`-2`), `card5` (`-3`), `addr1` (`-4`). §C says the missing-value placeholder is an ordinary vocabulary
   entry (counted into `N`, `K` and `count`), so *some* int32 key must stand for "`addr2` missing" in the
   artifact's `counts`, and `FrequencyEncodingFeature` must look up that same key. The contract does not define
   it, and `frequency_encoding.cpp` was not available to this review, so what the current code does for a null
   `addr2` is unverified. **Blocks the offline table generator, not Milestone 4.** Decide: (a) lock a literal
   (e.g. `-5`) after a domain-profile check that `addr2` has no negative values in TRAIN/VALIDATION (the Stage 2
   profile covered only the four entity-key fields) — and note that if this changes a feature *definition* it is
   a contract revision and bumps `kFeatureContractVersion` (touching the codec constant and its tests); or (b)
   document whatever the existing code already does, if it already uses a fixed literal.

---

## 5. Transport semantics (V1)

### 5.1 Topology and replay
* Topics: `transaction.events`, `feature.vector`. One partition each; `retention.ms=-1` on
  `transaction.events`.
* The C++ engine holds all history in memory. It therefore **always starts from offset 0** and
  never resumes from a committed offset; a restart rebuilds state by replaying the whole log.
  Resuming mid-log would silently compute features from empty history (training-serving skew).
* Operational consequences: restart time grows with log length; the log must never be truncated
  or compacted while a run is in progress; output produced during replay is re-emitted
  (hence §5.2).

### 5.2 Delivery
* **Output is at-least-once.** Every consumer of `feature.vector` — and Java's persistence — must be idempotent
  by `transaction_id`. Offset-based suppression of already-emitted outputs is **not** done in V1 (D6): every
  engine start replays the whole log and re-emits a vector for every accepted event. Re-deliveries of the same
  `transaction_id` are expected to carry the same feature values for the same log and table (state is rebuilt
  from scratch each start; the mock-broker test `EveryRunReplaysFromOffsetZeroAndRebuildsIdenticalState` covers
  this on its test data) but a different `computed_at_utc`, so idempotency must key on `transaction_id`, never on
  the whole payload.
* No Kafka transactions; the producer is idempotent (`enable.idempotence=true`) only to avoid broker-side
  duplicates from its own retries within one run. It gives no cross-restart guarantee.

### 5.2.1 Duplicate `transaction_id` (D3, D4)
* The engine keeps an **exact, in-memory set** of the `transaction_id`s it has *accepted* in the current process.
  An event whose id is already in the set is skipped (counted `duplicate_transaction_id`) **before**
  `FeaturePipeline::process()` is called, so a duplicate cannot be counted twice in any entity's history.
* **This is an in-memory, per-process guarantee, and nothing more.** It holds for one replay of one process
  lifetime. It does not survive a restart (the set is rebuilt from the log, which is what makes the rebuilt state
  identical), does not de-duplicate output across restarts (§5.2), and is not a distributed or durable
  exactly-once mechanism.
* **Bound.** At most `max_dedup_ids` ids (default 5,000,000; `--max-dedup-ids`). Reaching it is **fatal**
  (§5.4); ids are never evicted, because eviction would let an old id be accepted a second time and silently
  double-count it. Approximate structures (Bloom filter etc.) are not used: a false positive would silently drop a
  genuine transaction.
* **Only accepted ids are remembered (D4).** A message that is skipped (undecodable, out of order, rejected by
  the pipeline) is not added to the set. Consequence: if a later event reuses the id of an *earlier skipped*
  event, it is treated as new and accepted. Duplicates are checked before ordering, so a duplicate is always
  reported as a duplicate, not as out-of-order.

### 5.3 Ordering
* The simulator emits events in `transaction_dt` order on a single partition. The deterministic processing key is
  `(transaction_dt, kafka_offset)`.
* The engine requires **non-decreasing `transaction_dt`** in offset order and **strictly increasing offsets**.
  Equal `transaction_dt` values are allowed; they are processed in offset order and, by the strict
  `prior_dt < transaction_dt` rule, never see each other. A message whose offset is `<=` the highest offset
  already seen (re-delivery, seek back) is skipped without being decoded (`redelivered_offset`). A message whose
  `transaction_dt` is lower than the last accepted one is skipped (`out_of_order`).

* An event whose `transaction_dt` is lower than the last accepted one is **out of order**: it is
  skipped, logged and counted, and does not change engine state.
* This is a deliberate scope boundary, not a claim that Kafka orders events globally (lock 6).

### 5.4 Invalid and skipped messages — fatal conditions and restart-and-replay (D5)
* A message that fails decoding (malformed JSON, missing/null/wrongly-typed field, out-of-range
  value, unsupported schema major, bad timestamp, empty id), or is out of order, is **skipped,
  logged with its reason, and counted**; it never reaches `FeaturePipeline`, so engine state is
  not mutated.
* Consequence to keep visible: a skipped *valid-looking* transaction is permanently absent from
  its entity's history, so later features for that entity will differ from the offline
  (training) computation. Runs used for evaluation or demos should report the skip counters and
  expect them to be zero.

Skips (§5.4 above) are **recoverable**: counted, logged, state untouched. The following are **fatal**: the engine
stops with exit code 2 and prints `FATAL: <reason>`. It does not retry them itself and does not continue with
degraded state ("fail closed").

| # | Condition | Why it cannot be skipped |
|---|---|---|
| 1 | Frequency-table artifact missing, unreadable, or failing any §5.7 check (incl. contract-revision or SHA-256-pin mismatch) | Every `freq_*` value would be wrong |
| 2 | Input topic unavailable, or broker unreachable at start (metadata request, 10 s) | Nothing to replay |
| 3 | Input topic does not have exactly one partition | The ordering rule (§5.3) assumes one partition |
| 4 | Consumer cannot be created/assigned, or a non-transient consumer error mid-stream | Replay would be incomplete → silent feature skew |
| 5 | Dedupe capacity reached (§5.2.1) | Continuing would require evicting ids or dropping events |
| 6 | An event accepted by `FeaturePipeline` cannot be serialised | State was already mutated; skipping it would make later features differ from offline |
| 7 | Producer cannot be created, `produce` fails (other than a full queue, which is retried a bounded number of times), a **delivery report reports failure**, or the final flush is incomplete | A vector the engine believes it published may not exist |

Transient broker errors (transport failure, all brokers down, name resolution) after a successful start are logged
and polling continues; they are not fatal.

**Restart-and-replay, made explicit.** After a fatal exit: (1) vectors already delivered **stay on
`feature.vector`**; nothing is retracted. (2) The next start reads `transaction.events` from offset 0, rebuilds all
state, and re-emits every accepted event (§5.2). (3) No committed offset, checkpoint or partial state is used.
(4) Who restarts the process (compose restart policy, supervisor) is a deployment decision **not yet made**; the
engine only guarantees the exit code. (5) If the cause is persistent (e.g. fatal #5, a bad table), restarting
will fail the same way.

### 5.5 Persistence
* Java owns all MongoDB persistence (transactions, predictions, feature vectors alongside
  predictions). The C++ engine does not write to MongoDB; the `mongo_writer` stub is out of V1.

### 5.6 Codec responsibilities
* JSON (de)serialisation, wire validation and wire-only metadata
  (`schema_version`, `feature_contract_version`, `event_id`, timestamps) and the pass-through
  fields (`transaction_amt`, `card4`, `identity_info_present`) belong to the transport codec
  (`feature_engine::transport`), outside `FeaturePipeline`. `FeatureVector` is unchanged.
* The codec never defaults, coerces or truncates. Unknown extra fields are ignored and not
  forwarded. Known limitation: a duplicated JSON key resolves to its last occurrence.
* JSON doubles are written so that parsing the text yields the identical IEEE-754 double.
  Evidence is the codec's test suite (edge values + 100,000 random finite bit patterns × 8
  fields); it is a tested property, not a proof.

#### One limitation that still stands
The wire codec (Milestone 3, committed, unchanged) still resolves a duplicated JSON key in `transaction.events` to
its last occurrence. D7's duplicate-key detection exists only in the table loader. Closing the same gap in the
codec is a small, separate change to committed code and has **not** been made.

### 5.7 — Frequency-table artifact (D7, pending approval)
#### 5.7.1 Format (`artifact_schema_version` `"1.0.0"`; all keys required, none other allowed)
```json
{
  "artifact_schema_version": "1.0.0",
  "feature_contract_version": "1.7",
  "frequency_table_version": "freq-table-1",
  "n_train_rows": 295270,
  "alpha": 1.0,
  "fields": {
    "card1": {"k": 13553, "counts": {"9633": 1234, "...": 1}},
    "card2": { "...": "same shape" },
    "card3": { "...": "same shape" },
    "card5": { "...": "same shape" },
    "addr1": { "...": "same shape" },
    "addr2": { "...": "same shape" }
  }
}
```
(`...` marks elision for this document only. A real file contains all six fields in full, with every level of
every field listed.)

#### 5.7.2 Invariants, each derived from `feature_contract.md` §C / `blocker3_frequency_encoding_semantics.md`
The loader rejects the file (fatal #1) on any violation.

| Rule | Source in the contract |
|---|---|
| `k == counts.size()` and every `count >= 1`: the artifact lists **every** level | §C: `K` = distinct TRAIN levels incl. placeholder; "every vocabulary entry has `count(v) >= 1` by construction"; a value absent from the table is *unseen* and gets `α/(N+α·K)`. A pruned table would score a pruned-but-seen value as unseen → silent Python/C++ divergence. |
| `sum(counts) == n_train_rows`, **for each of the six fields** | §C/blocker3 §3: the placeholder is an ordinary value "counted into `N`/`K`", so every TRAIN row contributes exactly one value per field and `N = |TRAIN|` is common to all fields. Also catches truncation/pruning. |
| `n_train_rows <= 2^53`; `n_train_rows + alpha*k` finite | The formula is evaluated in IEEE-754 double on both sides (§C parity rule); beyond 2^53 integers are not exact. |
| `alpha > 0` and finite | blocker3 §2.3: the plain (unsmoothed) rate was rejected; `alpha = 0` is that rate and makes the unseen floor 0. `alpha`'s *value* remains DRAFT. |
| `counts` keys are canonical decimal int32 strings (no `+`, no leading zeros, no `-0`) | Makes "distinct string" ⇔ "distinct integer". Negative keys are the locked placeholders. |
| **No duplicate object key anywhere in the document** | A repeated key would silently keep the last value in a standard JSON parser. |
| `artifact_schema_version` is strict `MAJOR.MINOR.PATCH` (digits only, no leading zeros, no pre-release/build suffix); `MAJOR == 1`; `MINOR <= 0`; `PATCH` ignored | §6 rules: MAJOR = incompatible, MINOR = additive field, PATCH = clarification. A newer MINOR adds a key this key-rejecting loader cannot know. |
| `feature_contract_version` equals the revision the binary implements (`"1.7"`) | §C: the table is "fit once per `(TRAIN population, feature-contract version)` pair". Revision 1.7 is what fixed the placeholder literals that appear as keys. |
| `frequency_table_version`: 1–64 chars of `[A-Za-z0-9._-]`, first char alphanumeric | It is a join key written into every `feature.vector` and Mongo document. (Hygiene rule, not derived from §C.) |

**Not checked (the loader cannot know):** that the counts are the true TRAIN counts; that keys lie in a field's
real value range; which negative key belongs to which field. Those are properties of the offline fit and are
recorded in that experiment's record.

#### 5.7.3 How `frequency_table_version` binds to the artifact; content hash (V1 decision)
* `frequency_table_version` is a **label**. The artifact's **content** is identified by the **SHA-256 of the file's
  exact bytes**. The label alone does not bind to content: nothing stops two different files carrying the same
  label.
* The digest is **not stored inside the file** (a file cannot contain its own hash; canonicalising JSON across
  Python and C++ to hash "the content" is a parity trap) and is **not on the wire in V1** (that would be a
  `schema_version` change).
* **V1 mechanism.** The engine computes the digest over the bytes it actually read and prints it at start
  (`frequency_table_sha256=…`). If `--frequency-table-sha256 <hex>` is passed, a mismatch is fatal #1. The offline
  generator records the same digest in the fit's experiment record (methodology lock 11) next to the label and
  the TRAIN boundaries; the future model-version record carries `(model_version, frequency_table_version,
  frequency_table_sha256)` together.
* **Rule:** a `frequency_table_version` must never be reused for different bytes. A refit gets a new label. The
  recorded digest is what makes a violation detectable; the pin is optional so that ad-hoc local runs stay
  simple.
* Treat the artifact as **binary** in git (`*.json -text` for this file, or a dedicated extension): a CRLF
  conversion changes the digest.
* **Out of V1 scope:** the Python inference service verifying label/digest against the model version (V2 model
  versioning); a digest on the wire.

#### 5.7.4 Obligations on the (not yet written) offline generator
Fit on TRAIN only; map a missing value to the field's locked placeholder (`card2`→`-1`, `card3`→`-2`,
`card5`→`-3`, `addr1`→`-4`; `card1` has none; `addr2` per D9) **before** counting; list every level; write
`k = len(counts)` and `n_train_rows = |TRAIN|`; run the same §5.7.2 checks in Python before writing; write the file,
hash its bytes, and record label + digest + TRAIN boundaries + seed/commit in the experiment record.

## 5.8 — Observability (D8, V1 scope)
* Each skipped message is logged with its reason, **at most 20 lines per reason** (`max_logged_skips_per_reason`);
  further skips of that reason are counted, not logged.
* Counters (`seen`, `produced`, `delivered`, `skipped` split into `decode_failed[reason]`, `duplicate`,
  `out_of_order`, `redelivered_offset`, `pipeline_rejected`) are printed once at **normal** exit. On a fatal exit
  only the `FATAL:` line and the already-logged skip lines are printed; the counters are lost.
* No metrics endpoint, no Prometheus (excluded for V1/V2). Evaluation or demo runs should report the summary and
  expect every skip counter to be zero (§5.4).

## 6. Versioning rules

| Field | Versions | Bump when |
|---|---|---|
| `schema_version` (`MAJOR.MINOR.PATCH`) | the wire shape of `transaction.events` / `feature.vector` | MAJOR: incompatible shape change (consumers reject unknown majors). MINOR: additive field. PATCH: clarification only. |
| `feature_contract_version` (`"1.7"`) | the revision of `feature_contract.md` the feature code implements | any change to a feature definition, window, null rule, or the parity-locked computation; equals the contract's revision number |
| `frequency_table_version` | the fitted frequency-table artifact | every refit; always paired with a model version |
| `artifact_schema_version` (`MAJOR.MINOR.PATCH`, `"1.0.0"`) | the JSON layout of the frequency-table artifact | MAJOR: incompatible; MINOR: additive key (older loaders reject it); PATCH: clarification only |

The three move independently. Every metric or experiment record (methodology lock 11) must cite
all three.