#include "feature_engine/features/behavioral/txn_count_recent_window.hpp"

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

TEST(TxnCountRecentWindowFeatureTest, FirstTransactionForEntity_CountsZero) {
    EntityHistoryManager history;
    TxnCountRecentWindowFeature count_1h(3600);
    TxnCountRecentWindowFeature count_24h(86400);
    const auto key = makeKey(1);

    EXPECT_EQ(count_1h.compute(history, key, 1000), 0);
    EXPECT_EQ(count_24h.compute(history, key, 1000), 0);
}

TEST(TxnCountRecentWindowFeatureTest, SecondTransactionWithinOneHour) {
    EntityHistoryManager history;
    TxnCountRecentWindowFeature count_1h(3600);
    const auto key = makeKey(1);

    history.recordTransaction(key, 1000);
    EXPECT_EQ(count_1h.compute(history, key, 1000 + 1800), 1);
}

TEST(TxnCountRecentWindowFeatureTest, ExactlyOneHourBoundary_Inclusive) {
    EntityHistoryManager history;
    TxnCountRecentWindowFeature count_1h(3600);
    const auto key = makeKey(1);

    history.recordTransaction(key, 1000);
    EXPECT_EQ(count_1h.compute(history, key, 1000 + 3600), 1);
}

TEST(TxnCountRecentWindowFeatureTest, JustOutsideOneHourBoundary_Excluded) {
    EntityHistoryManager history;
    TxnCountRecentWindowFeature count_1h(3600);
    const auto key = makeKey(1);

    history.recordTransaction(key, 1000);
    EXPECT_EQ(count_1h.compute(history, key, 1000 + 3601), 0);
}

TEST(TxnCountRecentWindowFeatureTest, ExactlyTwentyFourHourBoundary_Inclusive) {
    EntityHistoryManager history;
    TxnCountRecentWindowFeature count_24h(86400);
    const auto key = makeKey(1);

    history.recordTransaction(key, 1000);
    EXPECT_EQ(count_24h.compute(history, key, 1000 + 86400), 1);
}

TEST(TxnCountRecentWindowFeatureTest, JustOutsideTwentyFourHourBoundary_Excluded) {
    EntityHistoryManager history;
    TxnCountRecentWindowFeature count_24h(86400);
    const auto key = makeKey(1);

    history.recordTransaction(key, 1000);
    EXPECT_EQ(count_24h.compute(history, key, 1000 + 86401), 0);
}

TEST(TxnCountRecentWindowFeatureTest, MultiplePriorTransactions_BothWindows) {
    EntityHistoryManager history;
    TxnCountRecentWindowFeature count_1h(3600);
    TxnCountRecentWindowFeature count_24h(86400);
    const auto key = makeKey(1);

    history.recordTransaction(key, 0);
    history.recordTransaction(key, 1800);
    history.recordTransaction(key, 4000);

    const std::int64_t current_dt = 7000;
    // gaps from 7000: 7000 (vs 0), 5200 (vs 1800), 3000 (vs 4000)
    EXPECT_EQ(count_1h.compute(history, key, current_dt), 1);   // only the 4000 one
    EXPECT_EQ(count_24h.compute(history, key, current_dt), 3);  // all three
}

TEST(TxnCountRecentWindowFeatureTest, DifferentEntitiesDoNotShareHistory) {
    EntityHistoryManager history;
    TxnCountRecentWindowFeature count_24h(86400);
    const auto key_a = makeKey(1);
    const auto key_b = makeKey(2);

    history.recordTransaction(key_a, 1000);
    EXPECT_EQ(count_24h.compute(history, key_b, 1500), 0);
}

TEST(TxnCountRecentWindowFeatureTest, CurrentTransactionDoesNotContributeToOwnCount) {
    EntityHistoryManager history;
    TxnCountRecentWindowFeature count_1h(3600);
    TxnCountRecentWindowFeature count_24h(86400);
    const auto key = makeKey(1);

    // Compute for the very first transaction, then record it -- if
    // recording happened before computing, both counts would incorrectly
    // read 1 instead of 0.
    EXPECT_EQ(count_1h.compute(history, key, 1000), 0);
    EXPECT_EQ(count_24h.compute(history, key, 1000), 0);
    history.recordTransaction(key, 1000);
}

TEST(TxnCountRecentWindowFeatureTest, SameTimestampTransactionsDoNotCountOneAnother) {
    EntityHistoryManager history;
    TxnCountRecentWindowFeature count_1h(3600);
    TxnCountRecentWindowFeature count_24h(86400);
    const auto key = makeKey(1);

    history.recordTransaction(key, 5000);
    EXPECT_EQ(count_1h.compute(history, key, 5000), 0);
    EXPECT_EQ(count_24h.compute(history, key, 5000), 0);
}

TEST(TxnCountRecentWindowFeatureTest, MultipleTransactionsTiedAtSameTimestamp) {
    EntityHistoryManager history;
    TxnCountRecentWindowFeature count_24h(86400);
    const auto key = makeKey(1);

    history.recordTransaction(key, 100);
    history.recordTransaction(key, 150);
    // A third transaction tying the second's timestamp must count only
    // the entry at 100 (strictly prior); the entry at 150 is a tie and is
    // excluded.
    EXPECT_EQ(count_24h.compute(history, key, 150), 1);
}

TEST(TxnCountRecentWindowFeatureTest, OldTransactionsOutside24hDoNotContribute) {
    EntityHistoryManager history;
    TxnCountRecentWindowFeature count_1h(3600);
    TxnCountRecentWindowFeature count_24h(86400);
    const auto key = makeKey(1);

    history.recordTransaction(key, 0);
    EXPECT_EQ(count_1h.compute(history, key, 200000), 0);
    EXPECT_EQ(count_24h.compute(history, key, 200000), 0);
}

}  // namespace
}  // namespace feature_engine::features::behavioral