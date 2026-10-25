#include "feature_engine/transport/kafka_consumer.hpp"

#include <iostream>
#include <vector>

#include <librdkafka/rdkafkacpp.h>

namespace feature_engine::transport {

struct KafkaConsumer::Impl {
    std::unique_ptr<RdKafka::KafkaConsumer> consumer;
    std::unique_ptr<RdKafka::Message> last;  // owns the payload handed out by poll()
};

namespace {

void setOrThrow(RdKafka::Conf& conf, const std::string& key, const std::string& value) {
    std::string err;
    if (conf.set(key, value, err) != RdKafka::Conf::CONF_OK) {
        throw KafkaError("consumer config '" + key + "': " + err);
    }
}

}  // namespace

KafkaConsumer::KafkaConsumer(const Config& cfg) : impl_(std::make_unique<Impl>()) {
    if (cfg.brokers.empty()) throw KafkaError("consumer: brokers must not be empty");

    std::unique_ptr<RdKafka::Conf> conf(RdKafka::Conf::create(RdKafka::Conf::CONF_GLOBAL));
    setOrThrow(*conf, "bootstrap.servers", cfg.brokers);
    setOrThrow(*conf, "group.id", cfg.group_id);
    setOrThrow(*conf, "enable.auto.commit", "false");        // never write committed offsets
    setOrThrow(*conf, "enable.auto.offset.store", "false");  // ...and never store them either
    setOrThrow(*conf, "enable.partition.eof", "true");       // lets the loop see "caught up"
    setOrThrow(*conf, "auto.offset.reset", "earliest");      // belt and braces; assign() is explicit

    std::string err;
    impl_->consumer.reset(RdKafka::KafkaConsumer::create(conf.get(), err));
    if (!impl_->consumer) throw KafkaError("consumer create failed: " + err);

    // Topology check: exactly one partition, and the topic must exist.
    std::unique_ptr<RdKafka::Conf> tconf(RdKafka::Conf::create(RdKafka::Conf::CONF_TOPIC));
    std::unique_ptr<RdKafka::Topic> topic(
        RdKafka::Topic::create(impl_->consumer.get(), cfg.topic, tconf.get(), err));
    if (!topic) throw KafkaError("topic handle for '" + cfg.topic + "' failed: " + err);

    RdKafka::Metadata* raw_md = nullptr;
    const RdKafka::ErrorCode mec = impl_->consumer->metadata(false, topic.get(), &raw_md, 10000);
    std::unique_ptr<RdKafka::Metadata> md(raw_md);
    if (mec != RdKafka::ERR_NO_ERROR || !md) {
        throw KafkaError("metadata request for '" + cfg.topic + "' failed: " + RdKafka::err2str(mec));
    }
    const RdKafka::TopicMetadata* tm = nullptr;
    for (const RdKafka::TopicMetadata* t : *md->topics()) {
        if (t->topic() == cfg.topic) tm = t;
    }
    if (!tm || tm->err() != RdKafka::ERR_NO_ERROR) {
        throw KafkaError("topic '" + cfg.topic + "' is not available: " +
                         (tm ? RdKafka::err2str(tm->err()) : std::string("not in metadata")));
    }
    if (tm->partitions()->size() != 1 || tm->partitions()->front()->id() != 0) {
        throw KafkaError("topic '" + cfg.topic + "' must have exactly one partition (found " +
                         std::to_string(tm->partitions()->size()) + ")");
    }

    std::vector<RdKafka::TopicPartition*> tps{
        RdKafka::TopicPartition::create(cfg.topic, 0, RdKafka::Topic::OFFSET_BEGINNING)};
    const RdKafka::ErrorCode aec = impl_->consumer->assign(tps);
    RdKafka::TopicPartition::destroy(tps);
    if (aec != RdKafka::ERR_NO_ERROR) throw KafkaError("assign failed: " + RdKafka::err2str(aec));
}

KafkaConsumer::~KafkaConsumer() {
    if (impl_ && impl_->consumer) {
        impl_->last.reset();
        impl_->consumer->close();
    }
}

KafkaConsumer::PollStatus KafkaConsumer::poll(int timeout_ms, Message& out) {
    impl_->last.reset(impl_->consumer->consume(timeout_ms));
    const RdKafka::Message& m = *impl_->last;
    switch (m.err()) {
        case RdKafka::ERR_NO_ERROR:
            out.offset = m.offset();
            out.payload = m.payload() ? std::string_view(static_cast<const char*>(m.payload()), m.len())
                                      : std::string_view();
            return PollStatus::kMessage;
        case RdKafka::ERR__TIMED_OUT:
            return PollStatus::kTimeout;
        case RdKafka::ERR__PARTITION_EOF:
            return PollStatus::kEndOfPartition;
        // librdkafka reconnects on its own; these are informational, not reasons to stop.
        case RdKafka::ERR__TRANSPORT:
        case RdKafka::ERR__ALL_BROKERS_DOWN:
        case RdKafka::ERR__RESOLVE:
            std::cerr << "kafka consumer: transient: " << m.errstr() << '\n';
            return PollStatus::kTimeout;
        default:
            throw KafkaError("kafka consumer: " + m.errstr());
    }
}

}  // namespace feature_engine::transport
