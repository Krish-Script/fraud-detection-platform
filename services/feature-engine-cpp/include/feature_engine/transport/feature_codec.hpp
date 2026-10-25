#pragma once

// JSON codec for the two Kafka-adjacent payloads defined in
// docs/architecture/inter_service_data_contract.md (Draft 2):
//
//   transaction.events  (Java -> C++)   decodeTransactionEvent()
//   feature.vector      (C++  -> Python) encodeFeatureVector()
//
// This is a TRANSPORT-layer component. It owns wire parsing, wire validation and
// wire-only metadata (schema/contract versions, event_id, timestamps) and the
// pass-through fields (transaction_amt, card4, identity_info_present). It performs
// no feature computation and does not touch FeaturePipeline's calculations: the
// decoded RawTransaction is exactly what FeaturePipeline::process() already accepts,
// and the FeatureVector it returns is serialised unchanged.
//
// No Kafka, MongoDB or file I/O here. Nothing in this header exposes nlohmann/json.

#include <cstdint>
#include <optional>
#include <string>
#include <string_view>

#include "feature_engine/pipeline/feature_pipeline.hpp"
#include "feature_engine/vector/feature_vector.hpp"

namespace feature_engine::transport {

// Wire schema this build implements, for BOTH payloads (inter_service_data_contract.md §1/§2).
// Decoding accepts any 1.x.y (additive minor/patch changes) and rejects every other major.
inline constexpr int kSupportedSchemaMajor = 1;
inline constexpr std::string_view kFeatureVectorSchemaVersion = "1.0.0";

// Version of feature_contract.md that the feature calculations in this build implement.
// Distinct from the wire schema version and from frequency_table_version
// (which travels in FeatureVector). Must be bumped together with the contract revision.
inline constexpr std::string_view kFeatureContractVersion = "1.8";

// ---- Decoded transaction.events ------------------------------------------------------

// Wire-only metadata. Never feeds feature computation.
struct EventEnvelope {
    std::string schema_version;
    std::string event_id;                // Kafka-message identity, NOT the business key
    std::string event_published_at_utc;  // operational/latency use only
};

// Fields that are carried through to feature.vector without computation.
// (transaction_amt is also pass-through, but it is the same value FeaturePipeline
//  consumes, so it lives once, in TransactionEvent::raw.amount.)
struct EventPassThrough {
    std::optional<std::string> card4;      // nullable categorical, passed unchanged
    bool identity_metadata_present = false;  // becomes feature.vector's identity_info_present
};

struct TransactionEvent {
    pipeline::RawTransaction raw;  // hand this, and only this, to FeaturePipeline::process()
    EventPassThrough pass_through;
    EventEnvelope envelope;
};

enum class DecodeErrorCode {
    kMalformedJson,            // not parseable JSON (including trailing garbage, NaN/Infinity tokens)
    kNotAnObject,              // valid JSON, but the top-level value is not an object
    kMissingField,             // required key absent (an absent key is NOT the same as null)
    kNullNotAllowed,           // key present with null, but the field is non-nullable
    kWrongType,                // JSON type does not match the contract type
    kOutOfRange,               // integer outside the target type's range, or non-finite number
    kInvalidValue,             // right type, unacceptable value (empty id, malformed version/timestamp)
    kUnsupportedSchemaVersion  // well-formed version whose major is not kSupportedSchemaMajor
};

std::string_view toString(DecodeErrorCode code) noexcept;

struct DecodeError {
    DecodeErrorCode code = DecodeErrorCode::kMalformedJson;
    std::string field;    // offending JSON key; empty when the whole payload is at fault
    std::string message;  // human-readable, for logs; NOT a stable interface
};

// Exactly one of `event` / `error` is set.
struct DecodeResult {
    std::optional<TransactionEvent> event;
    std::optional<DecodeError> error;

    bool ok() const noexcept { return event.has_value(); }
};

// Strict decode. Never throws for bad input; every rejection is reported in the result
// and nothing is defaulted, coerced or partially returned. The caller skips, logs and
// counts a rejected message (it must not call FeaturePipeline for it).
//
// Policy, all per the contract unless marked:
//  * schema_version is checked first. Unknown major -> kUnsupportedSchemaVersion.
//  * Required, non-nullable: schema_version, event_id, transaction_id, transaction_dt,
//    event_published_at_utc, transaction_amt, card1, identity_metadata_present.
//  * Required key, nullable: card2, card3, card5, addr1, addr2 (integer), card4 (string).
//  * Integers must be JSON integers: 7519002.0 and 1e3 are rejected. card* / addr* must fit
//    int32, transaction_dt must fit int64; no truncation or wrapping.
//  * transaction_amt may be a JSON integer or float and must be finite.
//  * transaction_id and event_id must be non-empty strings (codec policy: an empty join key
//    can never be matched downstream).
//  * event_published_at_utc must be ISO-8601 UTC in the form YYYY-MM-DDTHH:MM:SS[.f{1,9}]Z
//    (codec policy: the contract says "ISO-8601, UTC"; this is the one form Java's
//    Instant.toString() produces).
//  * Unknown extra fields are ignored (forward compatibility within a major) and NOT forwarded.
//  * Known limitation: a JSON object with a duplicated key is accepted and the LAST
//    occurrence wins (nlohmann/json behaviour). The Java producer never emits duplicates.
DecodeResult decodeTransactionEvent(std::string_view json_text);

// ---- feature.vector ------------------------------------------------------------------

// Serialises `vec`, plus wire metadata and the pass-through fields taken from `source`,
// into a feature.vector JSON document (contract field order). Field order is stable but
// carries no meaning for consumers.
//
// `computed_at_utc` is supplied by the caller (the codec never reads a clock, so output is
// deterministic) and must satisfy the same timestamp form as event_published_at_utc.
//
// Throws std::invalid_argument -- these are internal-consistency failures, not input errors --
// if any of the following hold, so that nothing is ever silently emitted as JSON `null`
// (which is what a JSON library would otherwise write for NaN/Inf):
//  * any double (freq_*, amount_zscore_vs_entity_history, transaction_amt) is not finite;
//  * vec.transaction_id / vec.transaction_dt differ from source.raw (wrong pass-through pairing);
//  * vec.transaction_id or vec.frequency_table_version is empty;
//  * computed_at_utc is malformed;
//  * a string is not valid UTF-8.
//
// Doubles are written so that parsing the text back yields the identical double
// (verified by tests, see test_feature_codec.cpp), e.g. 128.5 -> 128.5, 1.0 -> 1.0.
std::string encodeFeatureVector(const feature_engine::vector::FeatureVector& vec,
                                const TransactionEvent& source, std::string_view computed_at_utc);

}  // namespace feature_engine::transport