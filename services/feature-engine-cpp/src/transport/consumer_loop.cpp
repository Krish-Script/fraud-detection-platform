#include "feature_engine/transport/consumer_loop.hpp"

#include <array>
#include <chrono>
#include <map>

#include "feature_engine/transport/kafka_consumer.hpp"
#include "feature_engine/transport/kafka_producer.hpp"

namespace feature_engine::transport {

namespace {

// Logs the first N skips per reason, then one suppression notice; counting is never suppressed.
class SkipLogger {
public:
    SkipLogger(std::ostream& log, std::size_t limit) : log_(log), limit_(limit) {}

    void logSkip(std::int64_t offset, const ProcessOutcome& o) {
        const std::string reason(toString(o.skip_reason));
        std::size_t& n = logged_[reason];
        if (n < limit_) {
            ++n;
            log_ << "skip offset=" << offset << " reason=" << reason << " detail=\"" << o.detail << "\"\n";
            if (n == limit_) {
                log_ << "skip reason=" << reason << ": further occurrences are counted but not logged\n";
            }
        }
    }

private:
    std::ostream& log_;
    std::size_t limit_;
    std::map<std::string, std::size_t> logged_;
};

}  // namespace

LoopSummary runConsumerLoop(const ConsumerLoopConfig& cfg, pipeline::FeaturePipeline& pipeline,
                            const std::atomic<bool>& stop_requested, std::ostream& log) {
    KafkaConsumer::Config cc;
    cc.brokers = cfg.brokers;
    cc.topic = cfg.input_topic;
    cc.group_id = cfg.group_id;
    KafkaConsumer consumer(cc);  // validates topology before anything is produced

    KafkaProducer::Config pc;
    pc.brokers = cfg.brokers;
    pc.topic = cfg.output_topic;
    KafkaProducer producer(pc);

    ReplayProcessor::Options po;
    po.max_dedup_ids = cfg.max_dedup_ids;
    ReplayProcessor processor(pipeline, po);
    SkipLogger skips(log, cfg.max_logged_skips_per_reason);

    LoopSummary summary;
    KafkaConsumer::Message msg;
    while (!stop_requested.load()) {
        const auto status = consumer.poll(cfg.poll_timeout_ms, msg);
        if (status == KafkaConsumer::PollStatus::kMessage) {
            summary.last_offset = msg.offset;
            const std::string stamp = formatUtcTimestamp(std::chrono::system_clock::now());
            const ProcessOutcome out = processor.handle(msg.offset, msg.payload, stamp);
            if (out.produced) {
                producer.produce(out.key, out.payload);
            } else {
                skips.logSkip(msg.offset, out);
            }
        } else if (status == KafkaConsumer::PollStatus::kEndOfPartition && cfg.exit_on_eof) {
            summary.reached_end_of_log = true;
            break;
        }
        producer.poll(0);  // serve delivery reports; throws if one failed
    }
    summary.stopped_by_request = stop_requested.load();

    producer.flush(30000);
    summary.counters = processor.counters();
    summary.delivered = producer.delivered();
    return summary;
}

}  // namespace feature_engine::transport
