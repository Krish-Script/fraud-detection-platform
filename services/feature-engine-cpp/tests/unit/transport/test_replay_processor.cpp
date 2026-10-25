// Unit tests for the broker-independent consumer-loop core (replay_processor.hpp).
// The central property under test: a skipped message leaves NO trace in any later feature value.
// That is checked by comparing the output bytes against a CONTROL processor that never saw the
// skipped message.

#include <gtest/gtest.h>

#include <nlohmann/json.hpp>

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <memory>
#include <string>
#include <vector>

#include "feature_engine/pipeline/feature_pipeline.hpp"
#include "feature_engine/reference_data/frequency_table_provider.hpp"
#include "feature_engine/transport/feature_codec.hpp"
#include "feature_engine/transport/replay_processor.hpp"

namespace {

namespace tr = feature_engine::transport;
namespace rd = feature_engine::reference_data;
using feature_engine::pipeline::FeaturePipeline;
using nlohmann::json;

constexpr const char* kStamp = "2026-09-13T14:02:31.402Z";

rd::FrequencyTableProvider makeTable() {
    using T = rd::FrequencyTableProvider::FieldFrequencyTable;
    return rd::FrequencyTableProvider("test-freq-v1", 1000, 1.0,  //
                                      T{3, {{1111, 50}}}, T{4, {{2, 10}}}, T{5, {{150, 20}}},
                                      T{6, {{226, 30}}}, T{7, {{315, 40}}}, T{8, {{87, 7}}});
}

// Same entity key (card1 1111 / 2 / 150 / 226 / 315) unless card1 is overridden.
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

// A processor with its own table + pipeline, so two instances never share state.
struct Rig {
    rd::FrequencyTableProvider table = makeTable();
    FeaturePipeline pipeline{table};
    tr::ReplayProcessor proc;
    explicit Rig(tr::ReplayProcessor::Options o = {}) : proc(pipeline, o) {}
};

struct Msg {
    std::int64_t offset;
    std::string payload;
};

// ---- basics ------------------------------------------------------------------------------

TEST(ReplayProcessor, AcceptedEventProducesContractVector) {
    Rig r;
    const auto out = r.proc.handle(0, ev("T1", 1000, 10.5), kStamp);
    ASSERT_TRUE(out.produced);
    EXPECT_EQ(out.key, "T1");
    const json j = json::parse(out.payload);
    EXPECT_EQ(j["transaction_id"], "T1");
    EXPECT_EQ(j["transaction_dt"], 1000);
    EXPECT_EQ(j["computed_at_utc"], kStamp);
    EXPECT_EQ(j["feature_contract_version"], "1.8");
    EXPECT_EQ(j["entity_has_prior_txn"], false);
    EXPECT_EQ(r.proc.counters().produced, 1u);
    EXPECT_EQ(r.proc.counters().skippedTotal(), 0u);
}

TEST(ReplayProcessor, OffsetsNeedNotBeContiguous) {
    Rig r;
    EXPECT_TRUE(r.proc.handle(0, ev("A", 100), kStamp).produced);
    EXPECT_TRUE(r.proc.handle(3, ev("B", 200), kStamp).produced);
    EXPECT_TRUE(r.proc.handle(10, ev("C", 300), kStamp).produced);
}

// ---- skips never mutate later features ---------------------------------------------------

// Feed `with_skip` to one processor and `control` (same accepted events, no skipped message)
// to another. Every accepted event must produce identical bytes.
void expectSkipLeavesNoTrace(const std::vector<Msg>& with_skip, const std::vector<Msg>& control,
                             const std::vector<std::size_t>& expect_skipped_idx) {
    Rig a, b;
    std::vector<std::string> out_a, out_b;
    for (std::size_t i = 0; i < with_skip.size(); ++i) {
        const auto o = a.proc.handle(with_skip[i].offset, with_skip[i].payload, kStamp);
        const bool should_skip =
            std::find(expect_skipped_idx.begin(), expect_skipped_idx.end(), i) != expect_skipped_idx.end();
        EXPECT_EQ(o.produced, !should_skip) << "message " << i << " detail: " << o.detail;
        if (o.produced) out_a.push_back(o.payload);
    }
    for (const auto& m : control) {
        const auto o = b.proc.handle(m.offset, m.payload, kStamp);
        ASSERT_TRUE(o.produced) << o.detail;
        out_b.push_back(o.payload);
    }
    EXPECT_EQ(out_a, out_b);
}

TEST(ReplayProcessor, MalformedPayloadIsSkippedAndLeavesNoTrace) {
    expectSkipLeavesNoTrace(
        {{0, ev("A", 100, 5)}, {1, "{not json"}, {2, ev("B", 200, 7)}, {3, ev("C", 300, 9)}},
        {{0, ev("A", 100, 5)}, {2, ev("B", 200, 7)}, {3, ev("C", 300, 9)}}, {1});
}

TEST(ReplayProcessor, DecodeFailuresAreCountedByCode) {
    Rig r;
    r.proc.handle(0, "{not json", kStamp);
    r.proc.handle(1, "[]", kStamp);
    json bad = json::parse(ev("X", 100));
    bad.erase("card1");
    r.proc.handle(2, bad.dump(), kStamp);
    json v2 = json::parse(ev("Y", 100));
    v2["schema_version"] = "2.0.0";
    const auto o = r.proc.handle(3, v2.dump(), kStamp);
    ASSERT_FALSE(o.produced);
    EXPECT_EQ(o.skip_reason, tr::SkipReason::kDecodeFailed);
    ASSERT_TRUE(o.decode_code.has_value());
    EXPECT_EQ(*o.decode_code, tr::DecodeErrorCode::kUnsupportedSchemaVersion);

    const auto& c = r.proc.counters();
    EXPECT_EQ(c.decode_failed[static_cast<std::size_t>(tr::DecodeErrorCode::kMalformedJson)], 1u);
    EXPECT_EQ(c.decode_failed[static_cast<std::size_t>(tr::DecodeErrorCode::kNotAnObject)], 1u);
    EXPECT_EQ(c.decode_failed[static_cast<std::size_t>(tr::DecodeErrorCode::kMissingField)], 1u);
    EXPECT_EQ(c.decode_failed[static_cast<std::size_t>(tr::DecodeErrorCode::kUnsupportedSchemaVersion)], 1u);
    EXPECT_EQ(c.decodeFailedTotal(), 4u);
    EXPECT_EQ(c.messages_seen, 4u);
    EXPECT_EQ(c.produced, 0u);
}

TEST(ReplayProcessor, OutOfOrderEventIsSkippedAndLeavesNoTrace) {
    expectSkipLeavesNoTrace(
        {{0, ev("A", 200, 5)}, {1, ev("LATE", 100, 99)}, {2, ev("B", 300, 7)}},
        {{0, ev("A", 200, 5)}, {2, ev("B", 300, 7)}}, {1});
    Rig r;
    r.proc.handle(0, ev("A", 200), kStamp);
    const auto o = r.proc.handle(1, ev("LATE", 100), kStamp);
    EXPECT_EQ(o.skip_reason, tr::SkipReason::kOutOfOrder);
    EXPECT_EQ(r.proc.counters().out_of_order, 1u);
}

TEST(ReplayProcessor, EqualTransactionDtIsAcceptedAndTiesNeverSeeEachOther) {
    Rig r;
    ASSERT_TRUE(r.proc.handle(0, ev("A", 500), kStamp).produced);
    const auto o = r.proc.handle(1, ev("B", 500), kStamp);  // same dt, same entity
    ASSERT_TRUE(o.produced);
    const json j = json::parse(o.payload);
    EXPECT_EQ(j["entity_has_prior_txn"], false);  // strict prior_dt < dt
    EXPECT_EQ(j["txn_count_1h"], 0);
    // ...and the NEXT event sees both.
    const json k = json::parse(r.proc.handle(2, ev("C", 600), kStamp).payload);
    EXPECT_EQ(k["txn_count_1h"], 2);
    EXPECT_EQ(k["time_since_entity_last_txn_seconds"], 100);
}

// ---- duplicates --------------------------------------------------------------------------

TEST(ReplayProcessor, DuplicateAtTheCurrentTieTimestampIsSkippedAndLeavesNoTrace) {
    // The case the ordering rule alone cannot catch: dt == last accepted dt.
    expectSkipLeavesNoTrace(
        {{0, ev("A", 200, 5)}, {1, ev("A", 200, 5)}, {2, ev("B", 300, 7)}},
        {{0, ev("A", 200, 5)}, {2, ev("B", 300, 7)}}, {1});
}

TEST(ReplayProcessor, DuplicateWithOlderTimestampIsReportedAsDuplicateNotOutOfOrder) {
    Rig r;
    r.proc.handle(0, ev("A", 100), kStamp);
    r.proc.handle(1, ev("B", 200), kStamp);
    const auto o = r.proc.handle(2, ev("A", 100), kStamp);
    EXPECT_EQ(o.skip_reason, tr::SkipReason::kDuplicateTransactionId);
    EXPECT_EQ(r.proc.counters().duplicate_transaction_id, 1u);
    EXPECT_EQ(r.proc.counters().out_of_order, 0u);
}

TEST(ReplayProcessor, SameIdWithDifferentContentIsStillADuplicate) {
    Rig r;
    r.proc.handle(0, ev("A", 100, 10.0), kStamp);
    const auto o = r.proc.handle(1, ev("A", 150, 9999.0), kStamp);
    EXPECT_FALSE(o.produced);
    EXPECT_EQ(o.skip_reason, tr::SkipReason::kDuplicateTransactionId);
}

TEST(ReplayProcessor, OnlyAcceptedIdsAreRemembered) {
    // Documented behaviour: an id that was SKIPPED (here: out of order) is not registered, so a
    // later well-ordered event carrying that id is accepted. State was never touched by the skip.
    Rig r;
    r.proc.handle(0, ev("A", 200), kStamp);
    EXPECT_EQ(r.proc.handle(1, ev("X", 100), kStamp).skip_reason, tr::SkipReason::kOutOfOrder);
    EXPECT_TRUE(r.proc.handle(2, ev("X", 300), kStamp).produced);
}

TEST(ReplayProcessor, DedupeCapIsFailClosedAndRefusesBeforeTouchingState) {
    tr::ReplayProcessor::Options o;
    o.max_dedup_ids = 2;
    Rig r(o);
    ASSERT_TRUE(r.proc.handle(0, ev("A", 100), kStamp).produced);
    ASSERT_TRUE(r.proc.handle(1, ev("B", 200), kStamp).produced);
    EXPECT_THROW(r.proc.handle(2, ev("C", 300), kStamp), tr::FatalProcessingError);
    EXPECT_EQ(r.proc.counters().produced, 2u);
    // C never reached the pipeline: a new event for the same entity sees only A and B.
    const auto probe = r.pipeline.process([] {
        feature_engine::pipeline::RawTransaction t;
        t.id = "PROBE";
        t.dt = 400;
        t.amount = 1.0;
        t.card1 = 1111;
        t.card2 = 2;
        t.card3 = 150;
        t.card5 = 226;
        t.addr1 = 315;
        t.addr2 = 87;
        return t;
    }());
    EXPECT_EQ(probe.txn_count_1h, 2);
}

// ---- offsets -----------------------------------------------------------------------------

TEST(ReplayProcessor, RedeliveredOrRewoundOffsetsAreSkippedWithoutDecoding) {
    Rig r;
    ASSERT_TRUE(r.proc.handle(5, ev("A", 100), kStamp).produced);
    EXPECT_EQ(r.proc.handle(5, ev("B", 200), kStamp).skip_reason, tr::SkipReason::kRedeliveredOffset);
    EXPECT_EQ(r.proc.handle(4, ev("C", 300), kStamp).skip_reason, tr::SkipReason::kRedeliveredOffset);
    EXPECT_EQ(r.proc.counters().redelivered_offset, 2u);
    // Not decoded, so not counted as a decode failure even for garbage:
    EXPECT_EQ(r.proc.handle(3, "garbage", kStamp).skip_reason, tr::SkipReason::kRedeliveredOffset);
    EXPECT_EQ(r.proc.counters().decodeFailedTotal(), 0u);
    // And the stream continues normally afterwards.
    EXPECT_TRUE(r.proc.handle(6, ev("D", 400), kStamp).produced);
}

TEST(ReplayProcessor, SkippedMessagesStillAdvanceTheSeenOffset) {
    Rig r;
    r.proc.handle(0, "garbage", kStamp);
    EXPECT_EQ(r.proc.handle(0, ev("A", 100), kStamp).skip_reason, tr::SkipReason::kRedeliveredOffset);
    EXPECT_TRUE(r.proc.handle(1, ev("A", 100), kStamp).produced);
}

// ---- processor adds nothing to the features ----------------------------------------------

TEST(ReplayProcessor, OutputEqualsDirectDecodePipelineEncodeByteForByte) {
    const std::vector<std::string> events = {ev("A", 100, 5), ev("B", 200, 7.5, 2222), ev("C", 300, 9),
                                             ev("D", 300, 11), ev("E", 5000, 13)};
    Rig r;
    rd::FrequencyTableProvider table = makeTable();
    FeaturePipeline direct(table);
    for (std::size_t i = 0; i < events.size(); ++i) {
        const auto via = r.proc.handle(static_cast<std::int64_t>(i), events[i], kStamp);
        const auto d = tr::decodeTransactionEvent(events[i]);
        ASSERT_TRUE(d.ok());
        const auto vec = direct.process(d.event->raw);
        ASSERT_TRUE(via.produced);
        EXPECT_EQ(via.payload, tr::encodeFeatureVector(vec, *d.event, kStamp));
    }
}

// ---- fatal serialisation failures --------------------------------------------------------

TEST(ReplayProcessor, UnserialisableAcceptedEventIsFatalNotSkipped) {
    Rig r;
    EXPECT_THROW(r.proc.handle(0, ev("A", 100), "not-a-timestamp"), tr::FatalProcessingError);
}

// ---- UTC formatter -----------------------------------------------------------------------

TEST(UtcTimestamp, FormatsKnownInstantsAtMillisecondPrecision) {
    using namespace std::chrono;
    auto at = [](long long ms) { return system_clock::time_point{milliseconds{ms}}; };
    EXPECT_EQ(tr::formatUtcTimestamp(at(0)), "1970-01-01T00:00:00.000Z");
    EXPECT_EQ(tr::formatUtcTimestamp(at(1757772151114LL)), "2025-09-13T14:02:31.114Z");
    EXPECT_EQ(tr::formatUtcTimestamp(at(1709251199999LL)), "2024-02-29T23:59:59.999Z");  // leap day
    EXPECT_EQ(tr::formatUtcTimestamp(at(951868800000LL)), "2000-03-01T00:00:00.000Z");
    EXPECT_EQ(tr::formatUtcTimestamp(at(-1)), "1969-12-31T23:59:59.999Z");  // before the epoch
    // Sub-millisecond precision truncates toward the past.
    EXPECT_EQ(tr::formatUtcTimestamp(system_clock::time_point{microseconds{1999}}), "1970-01-01T00:00:00.001Z");
}

TEST(UtcTimestamp, OutputIsAlwaysAcceptedByTheCodecValidator) {
    using namespace std::chrono;
    json e = json::parse(ev("A", 100));
    for (long long ms : {0LL, 1LL, 86399999LL, 1709251199999LL, 1757772151114LL, 4102444799999LL}) {
        e["event_published_at_utc"] = tr::formatUtcTimestamp(system_clock::time_point{milliseconds{ms}});
        EXPECT_TRUE(tr::decodeTransactionEvent(e.dump()).ok()) << e["event_published_at_utc"];
    }
}

}  // namespace
