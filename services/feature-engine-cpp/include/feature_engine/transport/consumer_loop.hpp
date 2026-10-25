#pragma once

// The complete V1 flow (inter_service_data_contract.md Draft 2, section 5):
//
//   Kafka poll -> ReplayProcessor (decode, order, dedupe, FeaturePipeline, encode) -> produce
//
// Replays `input_topic` from offset 0 (never from a committed offset), publishes accepted
// feature vectors to `output_topic`, logs and counts every skipped message. Runs until
// `stop_requested` is set or, with exit_on_eof, until the log's current end is reached.

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <ostream>
#include <string>

#include "feature_engine/pipeline/feature_pipeline.hpp"
#include "feature_engine/transport/replay_processor.hpp"

namespace feature_engine::transport {

struct ConsumerLoopConfig {
    std::string brokers;
    std::string input_topic = "transaction.events";
    std::string output_topic = "feature.vector";
    std::string group_id = "feature-engine-replay";  // required by librdkafka; nothing is committed
    bool exit_on_eof = false;                        // stop once caught up (demos, tests, batch replay)
    int poll_timeout_ms = 100;
    std::size_t max_dedup_ids = ReplayProcessor::Options{}.max_dedup_ids;
    std::size_t max_logged_skips_per_reason = 20;  // further skips of a reason are counted, not logged
};

struct LoopSummary {
    ProcessorCounters counters;
    std::uint64_t delivered = 0;           // vectors acknowledged by the broker
    bool reached_end_of_log = false;       // only meaningful with exit_on_eof
    bool stopped_by_request = false;
    std::optional<std::int64_t> last_offset;  // highest input offset seen
};

// Throws KafkaError (topology, broker, undelivered output) or FatalProcessingError (see
// ReplayProcessor). Either means: stop, and rely on restart-and-replay.
LoopSummary runConsumerLoop(const ConsumerLoopConfig& config, pipeline::FeaturePipeline& pipeline,
                            const std::atomic<bool>& stop_requested, std::ostream& log);

}  // namespace feature_engine::transport
