#pragma once

// Producer for `feature.vector` (inter_service_data_contract.md Draft 2, sections 5.1-5.2).
//
//  * Idempotent producer (enable.idempotence=true: acks=all, retries, in-order, no producer-side
//    duplicates). This does NOT make end-to-end delivery exactly-once: after a restart the whole
//    log is replayed and every vector is produced again, so consumers must be idempotent by
//    transaction_id (at-least-once, section 5.2). No Kafka transactions.
//  * Everything is written to partition 0, keyed by transaction_id.
//  * A failed delivery is FATAL (KafkaError): the vector is lost while feature state has already
//    advanced, and the remedy is a restart-and-replay.

#include <cstdint>
#include <memory>
#include <string>
#include <string_view>

#include "feature_engine/transport/kafka_error.hpp"

namespace feature_engine::transport {

class KafkaProducer {
public:
    struct Config {
        std::string brokers;  // bootstrap.servers, required
        std::string topic = "feature.vector";
        int delivery_timeout_ms = 30000;  // fail fast rather than retry for librdkafka's 5 minutes
    };

    explicit KafkaProducer(const Config& config);  // throws KafkaError
    ~KafkaProducer();
    KafkaProducer(const KafkaProducer&) = delete;
    KafkaProducer& operator=(const KafkaProducer&) = delete;

    // Enqueue one message. Waits (bounded) if the local queue is full. Throws KafkaError.
    void produce(std::string_view key, std::string_view payload);

    // Serve delivery reports; throws KafkaError if any message failed delivery.
    void poll(int timeout_ms);

    // Wait until everything enqueued is delivered; throws KafkaError on timeout or failure.
    void flush(int timeout_ms);

    std::uint64_t delivered() const noexcept;

private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
};

}  // namespace feature_engine::transport
