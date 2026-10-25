#pragma once

#include <stdexcept>

namespace feature_engine::transport {

// Unrecoverable Kafka-side failure (bad topology, broker error, undelivered output). The service
// stops; a restart replays from offset 0 and rebuilds state (Draft 2 section 5.1).
class KafkaError : public std::runtime_error {
public:
    using std::runtime_error::runtime_error;
};

}  // namespace feature_engine::transport
