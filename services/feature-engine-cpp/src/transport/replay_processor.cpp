#include "feature_engine/transport/replay_processor.hpp"

#include <cstdio>
#include <numeric>
#include <utility>

namespace feature_engine::transport {

std::string formatUtcTimestamp(std::chrono::system_clock::time_point tp) {
    using namespace std::chrono;
    const auto ms = floor<milliseconds>(tp);
    const auto day = floor<days>(ms);
    const year_month_day ymd{day};
    const hh_mm_ss<milliseconds> hms{ms - day};
    char buf[40];
    std::snprintf(buf, sizeof buf, "%04d-%02u-%02uT%02d:%02d:%02d.%03dZ", static_cast<int>(ymd.year()),
                  static_cast<unsigned>(ymd.month()), static_cast<unsigned>(ymd.day()),
                  static_cast<int>(hms.hours().count()), static_cast<int>(hms.minutes().count()),
                  static_cast<int>(hms.seconds().count()), static_cast<int>(hms.subseconds().count()));
    return buf;
}

std::string_view toString(SkipReason reason) noexcept {
    switch (reason) {
        case SkipReason::kDecodeFailed: return "decode_failed";
        case SkipReason::kRedeliveredOffset: return "redelivered_offset";
        case SkipReason::kDuplicateTransactionId: return "duplicate_transaction_id";
        case SkipReason::kOutOfOrder: return "out_of_order";
        case SkipReason::kPipelineRejected: return "pipeline_rejected";
    }
    return "unknown";
}

std::uint64_t ProcessorCounters::decodeFailedTotal() const noexcept {
    return std::accumulate(decode_failed.begin(), decode_failed.end(), std::uint64_t{0});
}

std::uint64_t ProcessorCounters::skippedTotal() const noexcept {
    return decodeFailedTotal() + redelivered_offset + duplicate_transaction_id + out_of_order +
           pipeline_rejected;
}

ReplayProcessor::ReplayProcessor(pipeline::FeaturePipeline& pipeline)
    : ReplayProcessor(pipeline, Options{}) {}

ReplayProcessor::ReplayProcessor(pipeline::FeaturePipeline& pipeline, Options options)
    : pipeline_(pipeline), options_(options) {}

namespace {
ProcessOutcome skipped(SkipReason reason, std::string detail,
                       std::optional<DecodeErrorCode> code = std::nullopt) {
    ProcessOutcome o;
    o.produced = false;
    o.skip_reason = reason;
    o.decode_code = code;
    o.detail = std::move(detail);
    return o;
}
}  // namespace

ProcessOutcome ReplayProcessor::handle(std::int64_t offset, std::string_view payload,
                                       std::string_view computed_at_utc) {
    ++counters_.messages_seen;

    // 1. Offset. Within one partition offsets only grow, so this can only fire on a re-delivery
    //    or a seek backwards. Offsets of skipped messages count: the message WAS seen.
    if (highest_offset_seen_ && offset <= *highest_offset_seen_) {
        ++counters_.redelivered_offset;
        return skipped(SkipReason::kRedeliveredOffset,
                       "offset " + std::to_string(offset) + " <= highest seen " +
                           std::to_string(*highest_offset_seen_));
    }
    highest_offset_seen_ = offset;

    // 2. Decode.
    DecodeResult decoded = decodeTransactionEvent(payload);
    if (!decoded.ok()) {
        const DecodeError& e = *decoded.error;
        ++counters_.decode_failed[static_cast<std::size_t>(e.code)];
        return skipped(SkipReason::kDecodeFailed,
                       std::string(toString(e.code)) + (e.field.empty() ? "" : " [" + e.field + "]") +
                           ": " + e.message,
                       e.code);
    }
    const TransactionEvent& event = *decoded.event;

    // 3. Duplicate. Checked before ordering so a re-delivered event is reported as a duplicate
    //    whatever its timestamp. Only ACCEPTED ids are remembered (see step 5).
    if (accepted_ids_.find(event.raw.id) != accepted_ids_.end()) {
        ++counters_.duplicate_transaction_id;
        return skipped(SkipReason::kDuplicateTransactionId,
                       "transaction_id " + event.raw.id + " already accepted");
    }

    // 4. Order. Equal transaction_dt is allowed (ties are processed in offset order and, by the
    //    strict prior_dt < dt rule, never see each other).
    if (last_accepted_dt_ && event.raw.dt < *last_accepted_dt_) {
        ++counters_.out_of_order;
        return skipped(SkipReason::kOutOfOrder,
                       "transaction_dt " + std::to_string(event.raw.dt) + " < last accepted " +
                           std::to_string(*last_accepted_dt_));
    }

    // Fail closed BEFORE touching state: never accept an event we could not remember.
    if (accepted_ids_.size() >= options_.max_dedup_ids) {
        throw FatalProcessingError("dedupe capacity reached (" + std::to_string(options_.max_dedup_ids) +
                                   " ids); refusing to evict because that would weaken duplicate protection");
    }

    // 5. The single state-mutating step.
    feature_engine::vector::FeatureVector vec;
    try {
        vec = pipeline_.process(event.raw);
    } catch (const std::invalid_argument& e) {
        ++counters_.pipeline_rejected;
        return skipped(SkipReason::kPipelineRejected, e.what());
    }
    last_accepted_dt_ = event.raw.dt;
    accepted_ids_.insert(event.raw.id);

    // 6. Encode. The pipeline has already advanced, so a failure here cannot be skipped.
    ProcessOutcome out;
    try {
        out.payload = encodeFeatureVector(vec, event, computed_at_utc);
    } catch (const std::invalid_argument& e) {
        throw FatalProcessingError(std::string("accepted transaction ") + event.raw.id +
                                   " could not be serialised: " + e.what());
    }
    out.produced = true;
    out.key = event.raw.id;
    ++counters_.produced;
    return out;
}

}  // namespace feature_engine::transport
