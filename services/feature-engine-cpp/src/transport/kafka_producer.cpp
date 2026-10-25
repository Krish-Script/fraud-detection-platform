#include "feature_engine/transport/kafka_producer.hpp"

#include <librdkafka/rdkafkacpp.h>

namespace feature_engine::transport {

namespace {

class DeliveryReport final : public RdKafka::DeliveryReportCb {
public:
    void dr_cb(RdKafka::Message& m) override {
        if (m.err() == RdKafka::ERR_NO_ERROR) {
            ++delivered;
        } else {
            ++failed;
            if (first_error.empty()) first_error = m.errstr();
        }
    }
    std::uint64_t delivered = 0;
    std::uint64_t failed = 0;
    std::string first_error;
};

void setOrThrow(RdKafka::Conf& conf, const std::string& key, const std::string& value) {
    std::string err;
    if (conf.set(key, value, err) != RdKafka::Conf::CONF_OK) {
        throw KafkaError("producer config '" + key + "': " + err);
    }
}

}  // namespace

struct KafkaProducer::Impl {
    std::string topic;
    DeliveryReport report;  // must outlive `producer`
    std::unique_ptr<RdKafka::Producer> producer;

    void throwIfFailed() const {
        if (report.failed > 0) {
            throw KafkaError("delivery to '" + topic + "' failed (" + std::to_string(report.failed) +
                             " message(s)); first error: " + report.first_error);
        }
    }
};

KafkaProducer::KafkaProducer(const Config& cfg) : impl_(std::make_unique<Impl>()) {
    if (cfg.brokers.empty()) throw KafkaError("producer: brokers must not be empty");
    impl_->topic = cfg.topic;

    std::unique_ptr<RdKafka::Conf> conf(RdKafka::Conf::create(RdKafka::Conf::CONF_GLOBAL));
    setOrThrow(*conf, "bootstrap.servers", cfg.brokers);
    setOrThrow(*conf, "enable.idempotence", "true");
    setOrThrow(*conf, "delivery.timeout.ms", std::to_string(cfg.delivery_timeout_ms));
    std::string err;
    if (conf->set("dr_cb", &impl_->report, err) != RdKafka::Conf::CONF_OK) {
        throw KafkaError("producer config 'dr_cb': " + err);
    }
    impl_->producer.reset(RdKafka::Producer::create(conf.get(), err));
    if (!impl_->producer) throw KafkaError("producer create failed: " + err);
}

KafkaProducer::~KafkaProducer() {
    // Best effort; a caller that cares about delivery calls flush() and sees the exception.
    if (impl_ && impl_->producer) impl_->producer->flush(5000);
}

void KafkaProducer::produce(std::string_view key, std::string_view payload) {
    constexpr int kMaxQueueFullRetries = 100;  // x 100 ms
    for (int attempt = 0;; ++attempt) {
        const RdKafka::ErrorCode ec = impl_->producer->produce(
            impl_->topic, /*partition=*/0, RdKafka::Producer::RK_MSG_COPY,
            const_cast<char*>(payload.data()), payload.size(), key.data(), key.size(),
            /*timestamp=*/0, /*msg_opaque=*/nullptr);
        if (ec == RdKafka::ERR_NO_ERROR) return;
        if (ec == RdKafka::ERR__QUEUE_FULL && attempt < kMaxQueueFullRetries) {
            impl_->producer->poll(100);
            impl_->throwIfFailed();
            continue;
        }
        throw KafkaError("produce to '" + impl_->topic + "' failed: " + RdKafka::err2str(ec));
    }
}

void KafkaProducer::poll(int timeout_ms) {
    impl_->producer->poll(timeout_ms);
    impl_->throwIfFailed();
}

void KafkaProducer::flush(int timeout_ms) {
    const RdKafka::ErrorCode ec = impl_->producer->flush(timeout_ms);
    impl_->throwIfFailed();
    if (ec != RdKafka::ERR_NO_ERROR) {
        throw KafkaError("flush of '" + impl_->topic + "' incomplete: " + RdKafka::err2str(ec));
    }
}

std::uint64_t KafkaProducer::delivered() const noexcept { return impl_->report.delivered; }

}  // namespace feature_engine::transport
