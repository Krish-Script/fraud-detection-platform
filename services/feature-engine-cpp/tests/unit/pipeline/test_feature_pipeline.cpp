#include <gtest/gtest.h>

#include <cmath>
#include <cstdint>
#include <optional>
#include <stdexcept>
#include <string>

#include "feature_engine/pipeline/feature_pipeline.hpp"
#include "feature_engine/reference_data/frequency_table_provider.hpp"
#include "feature_engine/vector/feature_vector.hpp"

namespace {

namespace rd = feature_engine::reference_data;
using feature_engine::pipeline::FeaturePipeline;
using feature_engine::pipeline::RawTransaction;

constexpr std::int64_t kTrainRows = 1000;
constexpr double kAlpha = 1.0;
constexpr std::int32_t kEntityCard1 = 1111;
constexpr std::int32_t kOtherCard1 = 2222;

// Counts/K chosen so every field's expected rate is different and hand-checkable.
constexpr std::int64_t kCountCard1 = 50;
constexpr std::int32_t kKCard1 = 3;
constexpr std::int64_t kCountCard2 = 10;
constexpr std::int32_t kKCard2 = 4;
constexpr std::int64_t kCountCard3 = 20;
constexpr std::int32_t kKCard3 = 5;
constexpr std::int64_t kCountCard5 = 30;
constexpr std::int32_t kKCard5 = 6;
constexpr std::int64_t kCountAddr1 = 40;
constexpr std::int32_t kKAddr1 = 7;
constexpr std::int64_t kCountAddr2 = 7;
constexpr std::int32_t kKAddr2 = 8;

double rate(std::int64_t count, std::int32_t k) {
    return (static_cast<double>(count) + kAlpha) / (static_cast<double>(kTrainRows) + kAlpha * k);
}

rd::FrequencyTableProvider makeTable() {
    using T = rd::FrequencyTableProvider::FieldFrequencyTable;
    return rd::FrequencyTableProvider(
        "test-freq-v1", kTrainRows, kAlpha,
        T{kKCard1, {{kEntityCard1, kCountCard1}}},  //
        T{kKCard2, {{2, kCountCard2}}},             //
        T{kKCard3, {{150, kCountCard3}}},           //
        T{kKCard5, {{226, kCountCard5}}},           //
        T{kKAddr1, {{315, kCountAddr1}}},           //
        T{kKAddr2, {{87, kCountAddr2}}});
}

RawTransaction makeTxn(const std::string& id, std::int64_t dt, double amount,
                       std::int32_t card1 = kEntityCard1) {
    RawTransaction t;
    t.id = id;
    t.dt = dt;
    t.amount = amount;
    t.card1 = card1;
    t.card2 = 2;
    t.card3 = 150;
    t.card5 = 226;
    t.addr1 = 315;
    t.addr2 = 87;
    return t;
}

class FeaturePipelineTest : public ::testing::Test {
protected:
    // table_ is declared before pipeline_: the pipeline holds it by reference.
    FeaturePipelineTest() : table_(makeTable()), pipeline_(table_) {}

    rd::FrequencyTableProvider table_;
    FeaturePipeline pipeline_;
};

// ---- Point-in-time regression -------------------------------------------------------------

TEST_F(FeaturePipelineTest, FirstTransactionDoesNotSeeItself) {
    const auto v = pipeline_.process(makeTxn("T1", 100000, 10.0));

    EXPECT_EQ(v.transaction_id, "T1");
    EXPECT_EQ(v.transaction_dt, 100000);
    EXPECT_EQ(v.txn_count_1h, 0);
    EXPECT_EQ(v.txn_count_24h, 0);
    EXPECT_FALSE(v.entity_has_prior_txn);
    EXPECT_EQ(v.time_since_entity_last_txn_seconds, -1);
    EXPECT_DOUBLE_EQ(v.amount_zscore_vs_entity_history, 0.0);
    EXPECT_FALSE(v.entity_amount_history_sufficient);
}

TEST_F(FeaturePipelineTest, SecondTransactionObservesFirstButNotItself) {
    (void)pipeline_.process(makeTxn("T1", 100000, 10.0));
    const auto v = pipeline_.process(makeTxn("T2", 100100, 20.0));

    // Sees T1 (and only T1) ...
    EXPECT_EQ(v.txn_count_1h, 1);
    EXPECT_EQ(v.txn_count_24h, 1);
    EXPECT_TRUE(v.entity_has_prior_txn);
    EXPECT_EQ(v.time_since_entity_last_txn_seconds, 100);
    // ... but one prior amount is not enough for a z-score: fallback, not "T2 vs T2".
    EXPECT_DOUBLE_EQ(v.amount_zscore_vs_entity_history, 0.0);
    EXPECT_FALSE(v.entity_amount_history_sufficient);
}

TEST_F(FeaturePipelineTest, ThirdTransactionZScoreUsesOnlyTheTwoPriorAmounts) {
    (void)pipeline_.process(makeTxn("T1", 100000, 10.0));
    (void)pipeline_.process(makeTxn("T2", 100100, 20.0));
    const auto v = pipeline_.process(makeTxn("T3", 100200, 30.0));

    // priors {10, 20}: mean 15, population std 5 -> z = (30 - 15) / 5 = 3.
    // If T3 leaked into its own history the mean/std (and z) would differ.
    EXPECT_TRUE(v.entity_amount_history_sufficient);
    EXPECT_NEAR(v.amount_zscore_vs_entity_history, 3.0, 1e-12);
    EXPECT_EQ(v.txn_count_1h, 2);
    EXPECT_EQ(v.time_since_entity_last_txn_seconds, 100);
}

TEST_F(FeaturePipelineTest, EqualTimestampTransactionsAreNotPriorsOfEachOther) {
    const auto a = pipeline_.process(makeTxn("A", 5000, 10.0));
    const auto b = pipeline_.process(makeTxn("B", 5000, 20.0));  // same dt, same entity

    EXPECT_EQ(a.txn_count_1h, 0);
    EXPECT_EQ(b.txn_count_1h, 0);
    EXPECT_FALSE(b.entity_has_prior_txn);
    EXPECT_EQ(b.time_since_entity_last_txn_seconds, -1);
    EXPECT_FALSE(b.entity_amount_history_sufficient);

    // Both are strictly in the past for a later transaction.
    const auto c = pipeline_.process(makeTxn("C", 5001, 30.0));
    EXPECT_EQ(c.txn_count_1h, 2);
    EXPECT_TRUE(c.entity_has_prior_txn);
    EXPECT_EQ(c.time_since_entity_last_txn_seconds, 1);
    EXPECT_TRUE(c.entity_amount_history_sufficient);
}

// ---- Wiring ---------------------------------------------------------------------------------

TEST_F(FeaturePipelineTest, WindowsAreWiredToTheRightFeatures) {
    (void)pipeline_.process(makeTxn("T1", 100000, 10.0));
    const auto v = pipeline_.process(makeTxn("T2", 100000 + 7200, 10.0));  // 2h later

    EXPECT_EQ(v.txn_count_1h, 0);   // outside 1h
    EXPECT_EQ(v.txn_count_24h, 1);  // inside 24h
    EXPECT_EQ(v.time_since_entity_last_txn_seconds, 7200);
}

TEST_F(FeaturePipelineTest, HistoryIsKeyedByEntity) {
    (void)pipeline_.process(makeTxn("T1", 100000, 10.0, kEntityCard1));
    const auto other = pipeline_.process(makeTxn("T2", 100100, 20.0, kOtherCard1));

    EXPECT_EQ(other.txn_count_24h, 0);
    EXPECT_FALSE(other.entity_has_prior_txn);

    const auto same = pipeline_.process(makeTxn("T3", 100200, 20.0, kEntityCard1));
    EXPECT_EQ(same.txn_count_24h, 1);
    EXPECT_EQ(same.time_since_entity_last_txn_seconds, 200);
}

TEST_F(FeaturePipelineTest, FrequencyFeaturesComeFromTableAndAreIndependentOfHistory) {
    const auto first = pipeline_.process(makeTxn("T1", 100000, 10.0));
    const auto second = pipeline_.process(makeTxn("T2", 100100, 20.0));

    for (const auto* v : {&first, &second}) {
        EXPECT_EQ(v->frequency_table_version, "test-freq-v1");
        EXPECT_NEAR(v->freq_card1, rate(kCountCard1, kKCard1), 1e-12);
        EXPECT_NEAR(v->freq_card2, rate(kCountCard2, kKCard2), 1e-12);
        EXPECT_NEAR(v->freq_card3, rate(kCountCard3, kKCard3), 1e-12);
        EXPECT_NEAR(v->freq_card5, rate(kCountCard5, kKCard5), 1e-12);
        EXPECT_NEAR(v->freq_addr1, rate(kCountAddr1, kKAddr1), 1e-12);
        EXPECT_NEAR(v->freq_addr2, rate(kCountAddr2, kKAddr2), 1e-12);
    }
}

TEST_F(FeaturePipelineTest, MissingKeyComponentIsReported) {
    RawTransaction complete = makeTxn("T1", 100000, 10.0);
    EXPECT_FALSE(pipeline_.process(complete).entity_key_has_missing_component);

    RawTransaction with_null = makeTxn("T2", 100100, 10.0);
    with_null.card2 = std::nullopt;
    EXPECT_TRUE(pipeline_.process(with_null).entity_key_has_missing_component);
}

TEST(FeaturePipelineStandalone, InstancesDoNotShareState) {
    const rd::FrequencyTableProvider table = makeTable();
    FeaturePipeline p1(table);
    FeaturePipeline p2(table);

    (void)p1.process(makeTxn("T1", 100000, 10.0));
    const auto v = p2.process(makeTxn("T2", 100100, 10.0));

    EXPECT_EQ(v.txn_count_24h, 0);
    EXPECT_FALSE(v.entity_has_prior_txn);
}

// ---- Input validation: rejected input must leave state untouched -------------------------

TEST_F(FeaturePipelineTest, OutOfOrderTimestampIsRejectedAndNotRecorded) {
    (void)pipeline_.process(makeTxn("T1", 100000, 10.0));
    EXPECT_THROW((void)pipeline_.process(makeTxn("BAD", 99000, 999.0)), std::invalid_argument);

    // BAD must not have been recorded: only T1 is a prior, and the z-score stays on fallback.
    const auto v = pipeline_.process(makeTxn("T2", 100100, 20.0));
    EXPECT_EQ(v.txn_count_24h, 1);
    EXPECT_EQ(v.time_since_entity_last_txn_seconds, 100);
    EXPECT_FALSE(v.entity_amount_history_sufficient);
}

TEST_F(FeaturePipelineTest, NonFiniteAmountIsRejectedAndNotRecorded) {
    (void)pipeline_.process(makeTxn("T1", 100000, 10.0));
    EXPECT_THROW((void)pipeline_.process(makeTxn("NAN", 100050, std::nan(""))),
                 std::invalid_argument);

    const auto v = pipeline_.process(makeTxn("T2", 100100, 20.0));
    EXPECT_EQ(v.txn_count_24h, 1);
    EXPECT_FALSE(v.entity_amount_history_sufficient);
}

}  // namespace