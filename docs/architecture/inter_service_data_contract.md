# Inter-Service Data Schema Contract — Draft 2

**Status:** DRAFT 2 — the six architectural amendments listed in §0 are approved by
the project owner. Wire field shapes are unchanged from Draft 1 (see §0.2). Items still
open are listed in §4.1; no implementation may rely on an item listed there.

**Depends on:** `docs/architecture/feature_contract.md` (serving version 1.8, document revision 1.9), Stage 1 decision record (Option B, locked).

**Scope:** the two Kafka-adjacent payloads that cross service boundaries:
`transaction.events` (Java → C++) and `feature.vector` (C++ → Java), plus the
transport semantics that apply to them (§5), and the Java → Python scoring call that
consumes `feature.vector` (§4.2). This document does not define Mongo document schemas,
REST API contracts other than that scoring call, or any payload used purely within a
single service.

**V1 ingestion boundary (Milestone 9).** V1 has no REST ingestion or query API. There is no
`POST /v1/transactions` or `GET /v1/transactions/{id}`; both are deferred to V2
(`m9_v1_scope.md` §2). Historical replay is the only producer of `transaction.events`. The only
HTTP contract in V1 is the Java → Python scoring call (§4.2).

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
   not in `FeaturePipeline`. `feature_contract_version` is `"1.8"`, distinct from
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
* `feature_contract_version` updated from `"1.7"` to `"1.8"` throughout the
  active Draft 2 contract to match `feature_contract.md` revision 1.8.
* D9 `addr2` missing-value placeholder resolved to `-5` per feature contract
  revision 1.8; the offline generator and artifact validation rules updated
  accordingly.
* D7 validation rules expanded to enforce exact object shape, strict types,
  reserved placeholder conventions, numeric safety, and fail-closed loading.

### 0.4 Milestone 9 clarifications (documentation only)

* The V1 ingestion boundary is stated in the header: no REST ingestion or query API.
* `computed_at_utc` (§3) now describes what the engine does: the value is captured when the input
  record is received, before the vector is computed. The earlier text said "finished computing".
* §4.1 item 6 is closed by the root `README.md`.
* No wire shape, feature definition or code changes. `schema_version` stays `"1.0.0"` and
  `feature_contract_version` stays `"1.8"`.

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

**Producer:** C++ Feature Engine. **Consumer:** Java Gateway, which forwards each message's bytes unmodified to the Python Inference Service for scoring (§4.2).

**v1 payload (fields the engine can actually populate today):**

```json
{
  "schema_version": "1.0.0",
  "feature_contract_version": "1.8",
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

All fields currently emitted in this v1 payload — including the entity-key missing-component flag
and all six behavioral features defined in feature contract §D
(`amount_zscore_vs_entity_history`, `entity_amount_history_sufficient`, `txn_count_1h`,
`txn_count_24h`, `entity_has_prior_txn`, `time_since_entity_last_txn_seconds`) — are defined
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
| `feature_contract_version` | string | yes | no | Ties this vector to the exact revision of `feature_contract.md` used to compute it (methodology item 11). `"1.8"` for this draft. Bumped whenever a feature definition in the contract changes, not just when the wire schema changes. |
| `frequency_table_version` | string, non-empty | yes | no | **Locked**, feature contract §C. Versions the fitted frequency-table artifact independently of `feature_contract_version`. A model version and its paired table version must always be used together. |
| `transaction_id` | string | yes | no | Join key back to `transaction.events`, forward to the prediction document, and the downstream idempotency key (§5.2). |
| `transaction_dt` | integer (int64) | yes | no | Passed through unchanged from `transaction.events`. |
| `computed_at_utc` | string, ISO-8601 UTC | yes | no | Wall-clock time, to the millisecond, captured by the C++ engine when it received the input record, immediately **before** decoding it and computing this vector. It is not a completion time, despite the field name. Operational/latency use only. Supplied by the transport layer, never read from a clock inside the codec. |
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
3. **Frequency-table JSON artifact schema (D7) — review in progress, §5.7.**
   The schema fields and validation rules are being reviewed and approved
   individually. Do not mark D7 fully approved until the complete Section 5.7
   review receives final sign-off.
4. ~~**Python → Java prediction path** (HTTP vs. topic, idempotency on Java's side)~~
   **CLOSED — §4.2 (Milestone 7).** Java consumes `feature.vector` and calls Python over HTTP.
5. **`event_id` format.** Contract says UUID; the Draft 1 example is elided. The codec currently
   requires only a non-empty string.
6. ~~**README (methodology lock 6).**~~ **CLOSED (Milestone 9).** The root `README.md`, "Known
   limitations", states that production would need partition-aware ordering, event-time processing,
   watermarks, late-arrival handling and recomputed window features, none of which V1 implements.
7. ~~**D9: missing-value key for `addr2`.**~~
   **CLOSED — feature contract revision 1.8.**
   Missing `addr2` values use the dedicated frequency-encoding placeholder
   `-5` before vocabulary counts and frequency values are computed. The
   placeholder is an ordinary vocabulary entry, contributing to `N`, `K`,
   and `count(v)`. It does not add `addr2` to the composite entity key.
   The offline generator and C++ loader must use the same convention.

### 4.2 Java → Python scoring path (closes §4.1 item 4; Milestone 7)

**Decision (option B).** Java consumes `feature.vector` and calls the Python Inference Service over
synchronous HTTP. Python does not consume Kafka, holds no offset state and writes nothing. Java owns the
consumer loop, retries, the fraud decision and MongoDB persistence (§5.5); Python returns a probability and
provenance only, and never a decision, a threshold or an `is_fraud` field. No third topic is introduced
(§0.1 item 1). This supersedes the consumer designation `(C++ → Python)` in §0.1 item 1. It is a
documentation change: `feature_contract_version` stays `"1.8"` and `schema_version` stays `"1.0.0"`.

**`POST /v1/score`.**
* **Request body:** the exact value bytes of the Kafka record, forwarded without re-serialisation (a Java
  deserialise/serialise round trip could change a double's text). `Content-Type` is not used. Python parses the
  raw bytes itself rather than using framework body binding:
  * strict UTF-8 JSON; top-level object; at most 65,536 bytes;
  * a duplicate object key anywhere is rejected; the tokens `NaN`, `Infinity`, `-Infinity` are rejected; a
    literal that overflows a double (`1e999`) is rejected;
  * the 22 fields of §3 are required; unknown extra keys are ignored;
  * a float field (the six `freq_*`, `transaction_amt`, `amount_zscore_vs_entity_history`) must be a float
    literal: `1` is rejected, `1.0` is accepted. A count or `transaction_dt` must be a JSON integer, a
    boolean must be `true`/`false`, `card4` must be a string or `null`;
  * invariants: each `freq_*` is in (0, 1] (it equals 1.0 when `K` = 1); `amount_zscore_vs_entity_history` is
    `+0.0` when `entity_amount_history_sufficient` is `false`; when `entity_has_prior_txn` is `false`,
    `time_since_entity_last_txn_seconds` is `-1` and both counts are `0`; when it is `true`,
    `time_since_entity_last_txn_seconds` is at least `0`; counts are at least `0`.
* **Check order:** the three version fields are examined first, then everything else.
* **200:** `transaction_id`, `fraud_probability` (float64 `predict_proba[:, 1]`), `model_id` (the fit run id),
  `model_sha256`, `feature_contract_version`, `frequency_table_version`, `scoring_schema_version`
  (`"1.0.0"`). There is no clock field, so the same bytes against the same model give the same response bytes.
* **422** `{"error":"invalid_request","detail":...}`: this message is bad. Java skips it, logs it and counts it,
  and advances its offset, subject to the circuit breaker below. A 422 with any other body is not this case:
  Java stops consuming and does not commit the offset.
* **409** `{"error":"version_mismatch","detail":...}`: the message is well-formed but `schema_version` has a major
  other than `1`, `feature_contract_version` is not `"1.8"`, or `frequency_table_version` is not the label
  paired with the loaded model (§5.7.3). This is systemic: Java stops consuming and does not commit the offset.
* **5xx, timeout or connection error:** Java retries with bounded backoff, then stops consuming without
  committing the offset.

**422 circuit breaker (Milestone 8).** A long run of rejected messages is more likely a systemic fault than
a run of individually bad messages, so Java limits how many it will discard in a row.

* The limit `N` is configurable (`scoring.max-consecutive-422`, default `10`, at least `1`).
* In a run of consecutive 422 responses, records 1 to `N−1` are logged, counted and their offsets committed.
* The `N`th is **not** committed: the consumer stops and the process exits non-zero.
* The count returns to zero when Java commits a record that was not a 422: a 200 whose document was
  persisted, or an existing matching document recognised without re-scoring.
* The count is held in memory, per process. It is not persisted.
* There is no automatic restart: the consumer must not be run under a restart policy. The operator inspects
  the log and the uncommitted record before starting it again. Java cannot enforce this.
* **A restart is the operator's authorisation to discard more records.** The count starts again at zero, so
  the record that tripped the breaker is skipped and committed if it still returns 422, and each restart can
  discard up to `N−1` records (that one included) before the consumer stops again.

**`GET /health`.** `200` only after startup verification has succeeded (the service exits at startup on any
failure and never serves from unverified artifacts). The body carries `model_id`, `model_sha256`,
`card4_vocabulary_sha256`, `fit_ledger_sha256_lf`, `frequency_table_version`, `frequency_table_sha256`,
`feature_contract_version`, `scikit_learn_version` and `scoring_schema_version`.

**Idempotency.** `POST /v1/score` is a pure function; Python has no idempotency obligation. Java's obligations
(§5.2): upsert the prediction by `transaction_id`; commit the Kafka offset only after the upsert; the engine
re-emits every vector on each restart, so Java checks for an existing prediction before re-scoring; treat a
response whose `transaction_id` differs from the request's as an error.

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
* **Simulator tie-break (producer side).** The simulator publishes events in (`transaction_dt` ascending, numeric
  `transaction_id` ascending) order: events with equal `transaction_dt` are ordered by numeric `transaction_id`
  (`CsvValues::compareCanonicalIds`; ids are canonical decimal strings). This is a simulator rule, not a Kafka
  property, and it is not the consumer's processing key, which remains (`transaction_dt`, `kafka_offset`). It applies
  to simulator runs made with `ReplayPlanner.java` at git commit `22d37c6e486df4cf2cc8365ec70d0caa5164114e` (git blob
  `70eb03909660f435cd37639617c80170dd5fbb3f`) and to later runs that keep this comparator. It does not change any
  D.2, D.3 or §C value; it determines D.1 only where the `K_HIST`-th and `(K_HIST+1)`-th most recent strict priors
  share a `transaction_dt` (20 rows on TRAIN+VALIDATION). **The order of equal-`transaction_dt` events in the
  existing `transaction.events` topic (TRAIN, offsets 0..295270)** is **consistent with** this rule and with CSV order
  on its TRAIN rows (E5, 2026-12-19; the two coincide on this data); which program produced the topic is not
  established (`docs/architecture/rev1.9_decision_register.md`, DEC-3).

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
* **Milestone 8 scope.** The scoring consumer reads only `feature.vector`. Of the transaction data it persists
  what that message carries: `transaction_id`, `transaction_dt`, `transaction_amt`, `card4` and
  `identity_info_present`. The raw fields `card1`, `card2`, `card3`, `card5`, `addr1`, `addr2` and the
  metadata `event_id`, `event_published_at_utc` exist only in `transaction.events`; persisting them is out of
  Milestone 8 scope.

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
  "feature_contract_version": "1.8",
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

#### 5.7.2 Invariants and validation rules

The loader must reject the artifact and terminate startup with a clear error if any rule below is violated. No transaction processing may begin with a missing, malformed, corrupted, or incompatible artifact.

| Rule | Required behavior |
|---|---|
| Exact object shape | All required keys must be present. Reject unexpected keys at the top level, inside `fields`, and inside each field object. The top level must contain exactly `artifact_schema_version`, `feature_contract_version`, `frequency_table_version`, `n_train_rows`, `alpha`, and `fields`. `fields` must contain exactly `card1`, `card2`, `card3`, `card5`, `addr1`, and `addr2`. Each field object must contain exactly `k` and `counts`. |
| Strict JSON types | Reject wrong types, nulls where not allowed, malformed values, and silent coercion. In particular, `n_train_rows`, `k`, and each count must be JSON integers; `alpha` must be a JSON number. Version fields must be strings. |
| `n_train_rows` | Must be a positive integer and no greater than \(2^{53}\), so the integer is exactly representable in IEEE-754 double precision. |
| `k` and counts | For each field, `k == counts.size()`. Every count must be an integer greater than or equal to 1. |
| Count sums | For each of the six fields, `sum(counts) == n_train_rows`. Reject any field whose counts do not sum to the declared training-row count. |
| Numeric safety | `alpha` must be finite and greater than zero. The computed denominator `n_train_rows + alpha * k` must be finite. Do not silently coerce strings, fractional integers, `NaN`, or infinity into acceptable values. |
| `alpha` configurability | The artifact must contain `alpha`, but its specific value remains a separate feature-contract decision. Do not lock the value to `1.0` merely because the current example uses it. The Python writer and C++ loader must interpret the serialized value consistently. |
| Category-key syntax | Every `counts` key must be a canonical decimal int32 string: no leading `+`, no leading zeros, and no `-0`. Parsing must not silently merge different strings into the same integer key. |
| Placeholder-key conventions | Validate the reserved missing-value placeholder conventions against feature contract revision 1.8: `card2` → `-1`, `card3` → `-2`, `card5` → `-3`, `addr1` → `-4`, and frequency-encoding `addr2` → `-5`. No reserved missing-value placeholder is defined for `card1`; `card1` remains required and non-nullable under §4.1. The scope of the dataset check supporting
that requirement remains undocumented and must not be inferred from this rule. Do not infer or silently remap placeholder keys. |
| Duplicate JSON keys | Reject duplicate object keys anywhere in the artifact, including nested objects. Do not use last-key-wins behavior. |
| Artifact schema version | Require the supported version `1.0.0` for V1. Reject incompatible or unsupported artifact schema versions; do not guess-parse them. |
| Feature contract version | Require `feature_contract_version` to equal `"1.8"`, the version implemented by the engine. Reject mismatches. |
| Frequency-table version | Require a non-empty version label of 1–64 characters matching `[A-Za-z0-9._-]`, with an alphanumeric first character. A refitted table must receive a new label. |
| SHA-256 integrity | Compute SHA-256 over the exact artifact bytes. If `--frequency-table-sha256` is supplied, reject a mismatch. Do not embed the hash inside the artifact or silently normalize line endings before hashing. |

The loader must fail closed: if any check fails, it must report a clear error and prevent transaction processing from starting.

**Not independently verified by the loader:** whether the artifact's counts are the true counts from the intended TRAIN population, and whether the offline generator used the correct TRAIN boundaries and missing-value mapping when producing the artifact. The loader validates structural consistency, key syntax, and the reserved placeholder conventions; these checks do not prove that the artifact was fitted from the correct source data. Record the source data, TRAIN boundaries, generator revision, artifact version label, and SHA-256 digest in the experiment record.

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
* **Milestone 7 clarification:** the Python inference service checks the wire `frequency_table_version` *label* against the label recorded in the fit ledger of the single model it has loaded (§4.2; a mismatch is a 409). **Out of V1 scope:** a multi-model registry, the service verifying the table's SHA-256 digest, and a digest on the wire (V2 model versioning).

The loader must finish all artifact validation, including an optional expected-hash
check, before it starts consuming transactions or mutating feature-engine state.

#### 5.7.4 Obligations on the offline generator

Fit on TRAIN only. Before counting, map missing values using the feature contract's locked conventions: `card2` → `-1`, `card3` → `-2`, `card5` → `-3`, `addr1` → `-4`, and frequency-encoding `addr2` → `-5`. `card1` has no missing-value placeholder under the contract. List every observed level after applying the relevant missing-value mapping; do not prune vocabulary entries.

Write `k = len(counts)` for each field and `n_train_rows = |TRAIN|`. Run the same §5.7.2 validations in Python before writing the artifact. Write the artifact, calculate SHA-256 over its exact bytes, and record the artifact label, digest, TRAIN boundaries, source-data identity, generator revision, and relevant experiment metadata in the experiment record.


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
| `feature_contract_version` (`"1.8"`) | the serving feature definitions implemented by the feature code; independent of the document revision | Any serving-affecting change: a change to a feature definition, formula, window, placeholder, null rule, tie rule, or parity-locked computation. Non-serving documentation revisions do not require a version bump. |
| `frequency_table_version` | the fitted frequency-table artifact | Every refit; always paired with a model version. |
| `artifact_schema_version` (`MAJOR.MINOR.PATCH`, `"1.0.0"`) | the JSON layout of the frequency-table artifact | MAJOR: incompatible; MINOR: additive key (older loaders reject it); PATCH: clarification only. |

The version axes move independently. `feature_contract_version` tracks serving-definition revisions, not document revisions. The current serving version remains `"1.8"`.

Every metric or experiment record (methodology lock 11) must cite the serving `feature_contract_version`, the feature-contract document commit, the `frequency_table_version`, and the `artifact_schema_version` where applicable. This preserves both serving-definition identity and document-level reproducibility.