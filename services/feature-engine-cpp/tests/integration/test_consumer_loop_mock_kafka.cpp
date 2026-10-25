// End-to-end test of the consumer loop against librdkafka's IN-PROCESS MOCK BROKER
// (rd_kafka_mock_cluster_*): real KafkaConsumer / KafkaProducer / ReplayProcessor / FeaturePipeline /
// codec, no external Kafka. It proves the wiring and the replay semantics; it says nothing about a
// real multi-broker cluster's behaviour.

#include <gtest/gtest.h>

#include <nlohmann/json.hpp>

#include <atomic>
#include <chrono>
#include <memory>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

// rdkafka headers last: on Windows they pull in <winsock2.h>/<windows.h>.
#include <librdkafka/rdkafka.h>
#include <librdkafka/rdkafka_mock.h>
#include <librdkafka/rdkafkacpp.h>

#include "feature_engine/pipeline/feature_pipeline.hpp"
#include "feature_engine/reference_data/frequency_table_provider.hpp"
#include "feature_engine/transport/consumer_loop.hpp"
#include "feature_engine/transport/kafka_consumer.hpp"
#include "feature_engine/transport/kafka_producer.hpp"
#include "feature_engine/transport/replay_processor.hpp"

namespace {

namespace tr = feature_engine::transport;
namespace rd = feature_engine::reference_data;
using feature_engine::pipeline::FeaturePipeline;
using nlohmann::json;

constexpr const char* kIn = "transaction.events";
constexpr const char* kOut = "feature.vector";

rd::FrequencyTableProvider makeTable() {
    using T = rd::FrequencyTableProvider::FieldFrequencyTable;
    return rd::FrequencyTableProvider("test-freq-v1", 1000, 1.0,  //
                                      T{3, {{1111, 50}}}, T{4, {{2, 10}}}, T{5, {{150, 20}}},
                                      T{6, {{226, 30}}}, T{7, {{315, 40}}}, T{8, {{87, 7}}});
}

std::string ev(const std::string& id, std::int64_t dt, double amt = 10.0, int card1 = 1111) {
    return json{{"schema_version", "1.0.0"},
                {"event_id", "evt-" + id},
                {"transaction_id", id},
                {"transaction_dt", dt},
                {"event_published_at_utc", "2026-09-13T14:02:31.114Z"},
                {"transaction_amt", amt},
                {"card1", card1},
                {"card2", 2},
                {"card3", 150},
                {"card5", 226},
                {"addr1", 315},
                {"addr2", 87},
                {"card4", "visa"},
                {"identity_metadata_present", false}}
        .dump();
}

// Owns a mock broker cluster for one test.
class MockBroker {
public:
    MockBroker() {
        char err[512];
        rd_kafka_conf_t* conf = rd_kafka_conf_new();
        rd_kafka_conf_set(conf, "log_level", "3", err, sizeof err);  // hide the "no bootstrap.servers" notice
        rk_ = rd_kafka_new(RD_KAFKA_PRODUCER, conf, err, sizeof err);
        if (!rk_) throw std::runtime_error(std::string("mock rk: ") + err);
        mc_ = rd_kafka_mock_cluster_new(rk_, 1);
        if (!mc_) throw std::runtime_error("mock cluster creation failed");
        bootstraps_ = rd_kafka_mock_cluster_bootstraps(mc_);
    }
    ~MockBroker() {
        if (mc_) rd_kafka_mock_cluster_destroy(mc_);
        if (rk_) rd_kafka_destroy(rk_);
    }
    MockBroker(const MockBroker&) = delete;
    MockBroker& operator=(const MockBroker&) = delete;

    void createTopic(const char* name, int partitions) {
        ASSERT_EQ(rd_kafka_mock_topic_create(mc_, name, partitions, 1), RD_KAFKA_RESP_ERR_NO_ERROR);
    }
    const std::string& bootstraps() const { return bootstraps_; }

    void setBrokerDown() { ASSERT_EQ(rd_kafka_mock_broker_set_down(mc_, 1), RD_KAFKA_RESP_ERR_NO_ERROR); }

    void publish(const char* topic, const std::vector<std::string>& payloads) {
        std::string err;
        std::unique_ptr<RdKafka::Conf> conf(RdKafka::Conf::create(RdKafka::Conf::CONF_GLOBAL));
        ASSERT_EQ(conf->set("bootstrap.servers", bootstraps_, err), RdKafka::Conf::CONF_OK) << err;
        std::unique_ptr<RdKafka::Producer> p(RdKafka::Producer::create(conf.get(), err));
        ASSERT_TRUE(p) << err;
        for (const auto& s : payloads) {
            ASSERT_EQ(p->produce(topic, 0, RdKafka::Producer::RK_MSG_COPY, const_cast<char*>(s.data()),
                                 s.size(), nullptr, 0, 0, nullptr),
                      RdKafka::ERR_NO_ERROR);
        }
        ASSERT_EQ(p->flush(10000), RdKafka::ERR_NO_ERROR);
    }

    // Everything currently in `topic`, read from offset 0 with the production consumer class.
    std::vector<std::string> readAll(const char* topic) {
        tr::KafkaConsumer::Config c;
        c.brokers = bootstraps_;
        c.topic = topic;
        c.group_id = "test-reader";
        tr::KafkaConsumer consumer(c);
        std::vector<std::string> out;
        tr::KafkaConsumer::Message m;
        for (int idle = 0; idle < 200;) {
            const auto st = consumer.poll(100, m);
            if (st == tr::KafkaConsumer::PollStatus::kMessage) {
                out.emplace_back(m.payload);
                idle = 0;
            } else if (st == tr::KafkaConsumer::PollStatus::kEndOfPartition) {
                break;
            } else {
                ++idle;
            }
        }
        return out;
    }

private:
    rd_kafka_t* rk_ = nullptr;
    rd_kafka_mock_cluster_t* mc_ = nullptr;
    std::string bootstraps_;
};

// Runs the loop to end-of-log with a watchdog so a hang fails the test instead of the build.
tr::LoopSummary runToEof(const std::string& brokers, FeaturePipeline& pipeline, std::string* log_out = nullptr) {
    tr::ConsumerLoopConfig cfg;
    cfg.brokers = brokers;
    cfg.exit_on_eof = true;
    std::atomic<bool> stop{false};
    std::atomic<bool> done{false};
    std::thread watchdog([&] {
        for (int i = 0; i < 300 && !done.load(); ++i) std::this_thread::sleep_for(std::chrono::milliseconds(100));
        if (!done.load()) stop.store(true);
    });
    std::ostringstream log;
    tr::LoopSummary s;
    try {
        s = tr::runConsumerLoop(cfg, pipeline, stop, log);
    } catch (...) {
        done.store(true);
        watchdog.join();
        throw;
    }
    done.store(true);
    watchdog.join();
    if (log_out) *log_out = log.str();
    EXPECT_FALSE(s.stopped_by_request) << "watchdog fired: loop did not reach end of log";
    return s;
}

json withoutStamp(const std::string& payload) {
    json j = json::parse(payload);
    j.erase("computed_at_utc");
    return j;
}

// Expected outputs, computed WITHOUT Kafka: decode -> pipeline -> encode for the accepted events.
std::vector<json> expectedFor(const std::vector<std::string>& accepted_payloads) {
    rd::FrequencyTableProvider table = makeTable();
    FeaturePipeline pipeline(table);
    std::vector<json> out;
    for (const auto& p : accepted_payloads) {
        const auto d = tr::decodeTransactionEvent(p);
        EXPECT_TRUE(d.ok());
        out.push_back(withoutStamp(
            tr::encodeFeatureVector(pipeline.process(d.event->raw), *d.event, "2026-09-13T14:02:31.402Z")));
    }
    return out;
}

// ------------------------------------------------------------------------------------------

TEST(ConsumerLoopMockKafka, PublishesExactlyTheAcceptedEventsInOrderAndCountsTheRest) {
    MockBroker b;
    b.createTopic(kIn, 1);
    b.createTopic(kOut, 1);
    const std::string A = ev("A", 100, 5.0), B = ev("B", 200, 7.5), C = ev("C", 300, 9.0, 2222);
    b.publish(kIn, {A,                       // accepted
                    "{this is not json",     // decode_failed
                    B,                       // accepted
                    A,                       // duplicate transaction_id
                    ev("LATE", 50),          // out of order
                    C});                     // accepted (different entity)

    rd::FrequencyTableProvider table = makeTable();
    FeaturePipeline pipeline(table);
    std::string log;
    const auto s = runToEof(b.bootstraps(), pipeline, &log);

    EXPECT_TRUE(s.reached_end_of_log);
    EXPECT_EQ(s.counters.messages_seen, 6u);
    EXPECT_EQ(s.counters.produced, 3u);
    EXPECT_EQ(s.delivered, 3u);
    EXPECT_EQ(s.counters.decodeFailedTotal(), 1u);
    EXPECT_EQ(s.counters.duplicate_transaction_id, 1u);
    EXPECT_EQ(s.counters.out_of_order, 1u);
    EXPECT_EQ(s.counters.skippedTotal(), 3u);
    EXPECT_EQ(s.last_offset, 5);
    EXPECT_NE(log.find("reason=decode_failed"), std::string::npos) << log;
    EXPECT_NE(log.find("reason=duplicate_transaction_id"), std::string::npos) << log;
    EXPECT_NE(log.find("reason=out_of_order"), std::string::npos) << log;

    const auto got = b.readAll(kOut);
    const auto want = expectedFor({A, B, C});
    ASSERT_EQ(got.size(), want.size());
    for (std::size_t i = 0; i < got.size(); ++i) {
        EXPECT_EQ(withoutStamp(got[i]), want[i]) << "message " << i;
        // computed_at_utc is stamped by the loop and must be a valid timestamp.
        EXPECT_TRUE(json::parse(got[i])["computed_at_utc"].is_string());
    }
    // B saw A; C (a different entity) saw nothing: skips left no trace in the features.
    EXPECT_EQ(json::parse(got[1])["txn_count_1h"], 1);
    EXPECT_EQ(json::parse(got[2])["entity_has_prior_txn"], false);
}

TEST(ConsumerLoopMockKafka, EveryRunReplaysFromOffsetZeroAndRebuildsIdenticalState) {
    MockBroker b;
    b.createTopic(kIn, 1);
    b.createTopic(kOut, 1);
    b.publish(kIn, {ev("A", 100, 5.0), ev("B", 200, 7.0), ev("C", 300, 9.0)});

    {
        rd::FrequencyTableProvider t = makeTable();
        FeaturePipeline p(t);
        EXPECT_EQ(runToEof(b.bootstraps(), p).counters.produced, 3u);
    }
    {
        // A brand-new process: empty state, same group id. It must NOT resume from a committed
        // offset (that would leave it computing from empty history).
        rd::FrequencyTableProvider t = makeTable();
        FeaturePipeline p(t);
        const auto s = runToEof(b.bootstraps(), p);
        EXPECT_EQ(s.counters.messages_seen, 3u);
        EXPECT_EQ(s.counters.produced, 3u);
    }

    const auto all = b.readAll(kOut);
    ASSERT_EQ(all.size(), 6u);  // at-least-once: the second replay re-emits everything
    for (std::size_t i = 0; i < 3; ++i) {
        EXPECT_EQ(withoutStamp(all[i]), withoutStamp(all[i + 3])) << "vector " << i << " differs after replay";
    }
}

TEST(ConsumerLoopMockKafka, EmptyInputTopicReachesEndWithoutOutput) {
    MockBroker b;
    b.createTopic(kIn, 1);
    b.createTopic(kOut, 1);
    rd::FrequencyTableProvider t = makeTable();
    FeaturePipeline p(t);
    const auto s = runToEof(b.bootstraps(), p);
    EXPECT_TRUE(s.reached_end_of_log);
    EXPECT_EQ(s.counters.messages_seen, 0u);
    EXPECT_TRUE(b.readAll(kOut).empty());
}

TEST(ConsumerLoopMockKafka, MultiPartitionInputTopicIsRejectedBeforeAnythingIsProduced) {
    MockBroker b;
    b.createTopic(kIn, 2);
    b.createTopic(kOut, 1);
    rd::FrequencyTableProvider t = makeTable();
    FeaturePipeline p(t);
    tr::ConsumerLoopConfig cfg;
    cfg.brokers = b.bootstraps();
    cfg.exit_on_eof = true;
    std::atomic<bool> stop{false};
    std::ostringstream log;
    try {
        tr::runConsumerLoop(cfg, p, stop, log);
        FAIL() << "expected KafkaError";
    } catch (const tr::KafkaError& e) {
        EXPECT_NE(std::string(e.what()).find("exactly one partition"), std::string::npos) << e.what();
    }
    EXPECT_TRUE(b.readAll(kOut).empty());
}

TEST(ConsumerLoopMockKafka, MissingInputTopicIsAnError) {
    MockBroker b;
    b.createTopic(kOut, 1);
    rd::FrequencyTableProvider t = makeTable();
    FeaturePipeline p(t);
    tr::ConsumerLoopConfig cfg;
    cfg.brokers = b.bootstraps();
    cfg.input_topic = "does.not.exist";
    cfg.exit_on_eof = true;
    std::atomic<bool> stop{false};
    std::ostringstream log;
    EXPECT_THROW(tr::runConsumerLoop(cfg, p, stop, log), tr::KafkaError);
}

TEST(KafkaProducerMockKafka, DeliveryHappensAndIsCounted) {
    MockBroker b;
    b.createTopic(kOut, 1);
    tr::KafkaProducer::Config pc;
    pc.brokers = b.bootstraps();
    tr::KafkaProducer p(pc);
    p.produce("A", "{\"x\":1}");
    p.produce("B", "{\"x\":2}");
    p.flush(10000);
    EXPECT_EQ(p.delivered(), 2u);
    EXPECT_EQ(b.readAll(kOut), (std::vector<std::string>{"{\"x\":1}", "{\"x\":2}"}));
}

TEST(KafkaProducerMockKafka, UndeliverableMessageSurfacesAsKafkaErrorNotSilence) {
    MockBroker b;
    b.createTopic(kOut, 1);
    b.setBrokerDown();
    tr::KafkaProducer::Config pc;
    pc.brokers = b.bootstraps();
    pc.delivery_timeout_ms = 1000;  // fail fast for the test
    tr::KafkaProducer p(pc);
    p.produce("A", "{\"x\":1}");  // enqueues locally; cannot be delivered
    EXPECT_THROW(p.flush(10000), tr::KafkaError);
}

TEST(ConsumerLoopMockKafka, StopRequestEndsTheLoopCleanly) {
    MockBroker b;
    b.createTopic(kIn, 1);
    b.createTopic(kOut, 1);
    b.publish(kIn, {ev("A", 100)});
    rd::FrequencyTableProvider t = makeTable();
    FeaturePipeline p(t);
    tr::ConsumerLoopConfig cfg;  // exit_on_eof = false: would tail forever
    cfg.brokers = b.bootstraps();
    std::atomic<bool> stop{false};
    std::ostringstream log;
    std::thread stopper([&] {
        std::this_thread::sleep_for(std::chrono::seconds(2));
        stop.store(true);
    });
    const auto s = tr::runConsumerLoop(cfg, p, stop, log);
    stopper.join();
    EXPECT_TRUE(s.stopped_by_request);
    EXPECT_FALSE(s.reached_end_of_log);
    EXPECT_EQ(s.counters.produced, 1u);
    EXPECT_EQ(s.delivered, 1u);
}

}  // namespace
