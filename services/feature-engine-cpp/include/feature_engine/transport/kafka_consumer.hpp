#pragma once

// Single-partition, replay-from-the-beginning reader for `transaction.events`
// (inter_service_data_contract.md Draft 2, section 5.1).
//
//  * Partitions are ASSIGNED manually at OFFSET_BEGINNING. There is no group subscription, no
//    rebalance, and committed offsets are neither read nor written (auto-commit and
//    auto-offset-store are off). Restarting therefore always replays from offset 0, which is what
//    rebuilds the in-memory feature state.
//  * The topic must have EXACTLY ONE partition (partition 0). Anything else is a KafkaError at
//    construction: with several partitions the engine could not honour (transaction_dt, offset)
//    ordering.

#include <cstdint>
#include <memory>
#include <string>
#include <string_view>

#include "feature_engine/transport/kafka_error.hpp"

namespace feature_engine::transport {

class KafkaConsumer {
public:
    struct Config {
        std::string brokers;  // bootstrap.servers, required
        std::string topic = "transaction.events";
        // librdkafka requires a group.id even though nothing is committed under it.
        std::string group_id = "feature-engine-replay";
    };

    struct Message {
        std::int64_t offset = 0;
        // Valid only until the next poll() or until the consumer is destroyed. Empty for a
        // tombstone / null-value record (which the codec then rejects as malformed).
        std::string_view payload;
    };

    enum class PollStatus {
        kMessage,          // `out` was filled
        kTimeout,          // nothing within timeout (also: transient broker connectivity events)
        kEndOfPartition    // caught up with the log's current end; more may still arrive
    };

    explicit KafkaConsumer(const Config& config);  // throws KafkaError
    ~KafkaConsumer();
    KafkaConsumer(const KafkaConsumer&) = delete;
    KafkaConsumer& operator=(const KafkaConsumer&) = delete;

    PollStatus poll(int timeout_ms, Message& out);  // throws KafkaError on non-transient errors

private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
};

}  // namespace feature_engine::transport
