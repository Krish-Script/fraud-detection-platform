#include "feature_engine/features/behavioral/time_since_entity_last_txn.hpp"

#include <gtest/gtest.h>

#include "feature_engine/entity/entity_history_manager.hpp"
#include "feature_engine/entity/proxy_entity_key.hpp"

namespace feature_engine::features::behavioral {
namespace {

using entity::EntityHistoryManager;
using entity::ProxyEntityKey;

ProxyEntityKey makeKey(std::int32_t card1) {
    return ProxyEntityKey{card1, 100, 150, 226, 315};
}

TEST(TimeSinceEntityLastTxnFeatureTest, FirstTransaction_NoPrior) {
    EntityHistoryManager history;
    TimeSinceEntityLastTxnFeature feature;
    const auto key = makeKey(1);

    auto result = feature.compute(history, key, 1000);
    EXPECT_FALSE(result.entity_has_prior_txn);
    EXPECT_EQ(result.time_since_entity_last_txn_seconds, -1);
}

TEST(TimeSinceEntityLastTxnFeatureTest, SecondTransaction_HasPrior) {
    EntityHistoryManager history;
    TimeSinceEntityLastTxnFeature feature;
    const auto key = makeKey(1);

    history.recordTransaction(key, 1000);
    auto result = feature.compute(history, key, 1000 + 1800);
    EXPECT_TRUE(result.entity_has_prior_txn);
    EXPECT_EQ(result.time_since_entity_last_txn_seconds, 1800);
}

TEST(TimeSinceEntityLastTxnFeatureTest, MultiplePriorTransactions_UsesMostRecent) {
    EntityHistoryManager history;
    TimeSinceEntityLastTxnFeature feature;
    const auto key = makeKey(1);

    history.recordTransaction(key, 0);
    history.recordTransaction(key, 1800);
    history.recordTransaction(key, 4000);

    auto result = feature.compute(history, key, 7000);
    EXPECT_TRUE(result.entity_has_prior_txn);
    EXPECT_EQ(result.time_since_entity_last_txn_seconds, 3000);  // vs 4000
}

TEST(TimeSinceEntityLastTxnFeatureTest, VeryOldPrior_StillEstablishesHasPrior) {
    EntityHistoryManager history;
    TimeSinceEntityLastTxnFeature feature;
    const auto key = makeKey(1);

    history.recordTransaction(key, 0);
    auto result = feature.compute(history, key, 200000);  // far beyond 24h
    EXPECT_TRUE(result.entity_has_prior_txn);
}

TEST(TimeSinceEntityLastTxnFeatureTest, VeryOldPrior_StillDeterminesTimeSince) {
    EntityHistoryManager history;
    TimeSinceEntityLastTxnFeature feature;
    const auto key = makeKey(1);

    history.recordTransaction(key, 0);
    auto result = feature.compute(history, key, 200000);
    EXPECT_EQ(result.time_since_entity_last_txn_seconds, 200000);
}

TEST(TimeSinceEntityLastTxnFeatureTest, SameTimestampTransactions_NotTreatedAsPrior) {
    EntityHistoryManager history;
    TimeSinceEntityLastTxnFeature feature;
    const auto key = makeKey(1);

    history.recordTransaction(key, 5000);
    auto result = feature.compute(history, key, 5000);  // exact tie
    EXPECT_FALSE(result.entity_has_prior_txn);
    EXPECT_EQ(result.time_since_entity_last_txn_seconds, -1);
}

TEST(TimeSinceEntityLastTxnFeatureTest, LaterTransactionSeesPreviousDistinctTimestamp) {
    // Sequence: 100, 150, 150, 150, 200 -- every transaction at 150 must
    // resolve its prior to 100 (the ties at 150 are not strictly prior);
    // the transaction at 200 must resolve its prior to 150.
    EntityHistoryManager history;
    TimeSinceEntityLastTxnFeature feature;
    const auto key = makeKey(1);

    history.recordTransaction(key, 100);

    auto at_first_150 = feature.compute(history, key, 150);
    EXPECT_TRUE(at_first_150.entity_has_prior_txn);
    EXPECT_EQ(at_first_150.time_since_entity_last_txn_seconds, 50);  // vs 100
    history.recordTransaction(key, 150);

    auto at_second_150 = feature.compute(history, key, 150);
    EXPECT_TRUE(at_second_150.entity_has_prior_txn);
    EXPECT_EQ(at_second_150.time_since_entity_last_txn_seconds, 50);  // still vs 100
    history.recordTransaction(key, 150);

    auto at_third_150 = feature.compute(history, key, 150);
    EXPECT_TRUE(at_third_150.entity_has_prior_txn);
    EXPECT_EQ(at_third_150.time_since_entity_last_txn_seconds, 50);  // still vs 100
    history.recordTransaction(key, 150);

    auto at_200 = feature.compute(history, key, 200);
    EXPECT_TRUE(at_200.entity_has_prior_txn);
    EXPECT_EQ(at_200.time_since_entity_last_txn_seconds, 50);  // vs 150, not 100
}

TEST(TimeSinceEntityLastTxnFeatureTest, CurrentTransactionDoesNotContributeToOwnValue) {
    EntityHistoryManager history;
    TimeSinceEntityLastTxnFeature feature;
    const auto key = makeKey(1);

    auto result = feature.compute(history, key, 1000);
    EXPECT_FALSE(result.entity_has_prior_txn);
    EXPECT_EQ(result.time_since_entity_last_txn_seconds, -1);
    history.recordTransaction(key, 1000);  // recorded only after computing
}

}  // namespace
}  // namespace feature_engine::features::behavioral