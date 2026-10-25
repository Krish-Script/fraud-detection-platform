#pragma once

// Broker-independent core of the feature-engine consumer loop.
//
// ReplayProcessor turns ONE raw `transaction.events` message into either a ready-to-publish
// `feature.vector` payload or a counted skip, enforcing -- in this order -- the V1 rules of
// docs/architecture/inter_service_data_contract.md (Draft 2) section 5:
//
//   1. offset check      offset must be > every offset already seen        (5.3)
//   2. decode            strict codec; failure => skip                      (5.4)
//   3. dedupe            transaction_id already accepted => skip            (5.2, 4.1 item 2)
//   4. order check       transaction_dt < last accepted transaction_dt => skip (5.3)
//   5. FeaturePipeline::process()   the ONLY step that mutates feature state
//   6. encode            feature.vector JSON
//
// A skipped message never reaches step 5, so a skip cannot change any later feature value.
// There is no Kafka, file or clock access in here (computed_at_utc is a parameter), which is
// what makes every rule above unit-testable without a broker.

#include <array>
#include <chrono>
#include <cstdint>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <unordered_set>

#include "feature_engine/pipeline/feature_pipeline.hpp"
#include "feature_engine/transport/feature_codec.hpp"

namespace feature_engine::transport {

// "YYYY-MM-DDTHH:MM:SS.mmmZ" (UTC, millisecond precision, truncating). Always accepted by
// the codec's timestamp validator.
std::string formatUtcTimestamp(std::chrono::system_clock::time_point tp);

// The processor cannot continue without breaking a correctness guarantee. The caller must stop
// the service; restarting replays from offset 0 and rebuilds state (Draft 2 section 5.1).
class FatalProcessingError : public std::runtime_error {
public:
    using std::runtime_error::runtime_error;
};

enum class SkipReason {
    kDecodeFailed,            // codec rejected the payload; see ProcessOutcome::decode_code
    kRedeliveredOffset,       // offset <= highest offset already seen (re-delivery / seek back)
    kDuplicateTransactionId,  // transaction_id was already accepted
    kOutOfOrder,              // transaction_dt lower than the last accepted transaction_dt
    kPipelineRejected         // FeaturePipeline refused it (state untouched by its contract)
};

std::string_view toString(SkipReason reason) noexcept;

inline constexpr std::size_t kDecodeErrorCodeCount = 8;
static_assert(static_cast<std::size_t>(DecodeErrorCode::kUnsupportedSchemaVersion) + 1 ==
                  kDecodeErrorCodeCount,
              "DecodeErrorCode gained an enumerator; update kDecodeErrorCodeCount");

struct ProcessorCounters {
    std::uint64_t messages_seen = 0;
    std::uint64_t produced = 0;
    std::uint64_t redelivered_offset = 0;
    std::uint64_t duplicate_transaction_id = 0;
    std::uint64_t out_of_order = 0;
    std::uint64_t pipeline_rejected = 0;
    std::array<std::uint64_t, kDecodeErrorCodeCount> decode_failed{};  // indexed by DecodeErrorCode

    std::uint64_t decodeFailedTotal() const noexcept;
    std::uint64_t skippedTotal() const noexcept;
};

struct ProcessOutcome {
    bool produced = false;

    // produced == true:
    std::string key;      // transaction_id, the idempotency key (Draft 2 section 5.2)
    std::string payload;  // feature.vector JSON

    // produced == false:
    SkipReason skip_reason = SkipReason::kDecodeFailed;
    std::optional<DecodeErrorCode> decode_code;  // set iff skip_reason == kDecodeFailed
    std::string detail;                          // human-readable, for logs only
};

class ReplayProcessor {
public:
    struct Options {
        // Hard cap on remembered transaction_ids. Reaching it is FATAL, never an eviction: a
        // silent eviction would quietly weaken the duplicate guarantee. The finite IEEE-CIS
        // replay (~590k rows) is far below the default.
        std::size_t max_dedup_ids = 5'000'000;
    };

    explicit ReplayProcessor(pipeline::FeaturePipeline& pipeline);
    ReplayProcessor(pipeline::FeaturePipeline& pipeline, Options options);

    ReplayProcessor(const ReplayProcessor&) = delete;
    ReplayProcessor& operator=(const ReplayProcessor&) = delete;

    // `offset` is the Kafka offset of `payload` within the single partition. `computed_at_utc`
    // is stamped into the produced vector (ISO-8601 UTC; see formatUtcTimestamp).
    //
    // Throws FatalProcessingError (never for bad input) when
    //   * the dedupe cap is reached (thrown BEFORE the event touches the pipeline), or
    //   * the vector cannot be serialised after the pipeline already accepted the event
    //     (non-finite feature, malformed computed_at_utc). Pipeline state HAS advanced in this
    //     case and its output is lost, which is why the service must stop.
    ProcessOutcome handle(std::int64_t offset, std::string_view payload,
                          std::string_view computed_at_utc);

    const ProcessorCounters& counters() const noexcept { return counters_; }

private:
    pipeline::FeaturePipeline& pipeline_;
    Options options_;
    ProcessorCounters counters_;

    std::optional<std::int64_t> highest_offset_seen_;
    std::optional<std::int64_t> last_accepted_dt_;
    std::unordered_set<std::string> accepted_ids_;
};

}  // namespace feature_engine::transport
