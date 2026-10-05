#include "feature_engine/entity/entity_history_manager.hpp"

#include <gtest/gtest.h>

#include "feature_engine/entity/proxy_entity_key.hpp"

namespace feature_engine::entity {
namespace {

ProxyEntityKey makeKey(std::int32_t card1) {
    return ProxyEntityKey{card1, 100, 150, 226, 315};
}

TEST(EntityHistoryManagerTest, EmptyHistory_NoPriorNoCounts) {
    EntityHistoryManager history;
    const auto key = makeKey(1);

    EXPECT_EQ(history.countWithinWindow(key, 1000, 3600), 0);
    EXPECT_EQ(history.countWithinWindow(key, 1000, 86400), 0);

    auto prior = history.mostRecentPrior(key, 1000);
    EXPECT_FALSE(prior.has_prior);
    EXPECT_EQ(prior.time_since_seconds, -1);
}

TEST(EntityHistoryManagerTest, SharedStateVisibleToBothQueryMethods) {
    // The core architectural requirement: both read methods, called
    // against the SAME EntityHistoryManager instance for the SAME
    // transaction, must observe the SAME underlying history -- there is
    // no separate/duplicated state per feature.
    EntityHistoryManager history;
    const auto key = makeKey(1);

    history.recordTransaction(key, 0);
    history.recordTransaction(key, 5000);

    const std::int64_t current_dt = 7200;
    // gaps from 7200: 7200 (vs 0), 2200 (vs 5000)
    const auto count_1h = history.countWithinWindow(key, current_dt, 3600);
    const auto count_24h = history.countWithinWindow(key, current_dt, 86400);
    const auto prior = history.mostRecentPrior(key, current_dt);

    EXPECT_EQ(count_1h, 1);   // only the 5000 one (gap 2200 <= 3600)
    EXPECT_EQ(count_24h, 2);  // both (gaps 7200 and 2200, both <= 86400)
    EXPECT_TRUE(prior.has_prior);
    EXPECT_EQ(prior.time_since_seconds, 2200);  // vs the more recent, 5000
}

TEST(EntityHistoryManagerTest, RecordTransaction_NotVisibleToItsOwnQueries) {
    EntityHistoryManager history;
    const auto key = makeKey(1);

    // Query BEFORE recording -- simulates reading pre-transaction state.
    EXPECT_EQ(history.countWithinWindow(key, 1000, 3600), 0);
    EXPECT_FALSE(history.mostRecentPrior(key, 1000).has_prior);

    history.recordTransaction(key, 1000);

    // A second, later transaction now sees the first as prior.
    EXPECT_EQ(history.countWithinWindow(key, 1500, 3600), 1);
    EXPECT_TRUE(history.mostRecentPrior(key, 1500).has_prior);
}

TEST(EntityHistoryManagerTest, TwentyFourHourWindow_IncludesBoundary_ExcludesOlder) {
    EntityHistoryManager history;
    const auto key = makeKey(1);

    history.recordTransaction(key, 0);
    history.recordTransaction(key, 86400);

    const std::int64_t current_dt = 86400;

    // The transaction at t=0 is exactly 24 hours old and must be included.
    // The transaction at t=86400 is the current transaction and must be excluded.
    EXPECT_EQ(history.countWithinWindow(key, current_dt, 86400), 1);
}

TEST(EntityHistoryManagerTest, DifferentEntitiesDoNotShareHistory) {
    EntityHistoryManager history;
    const auto key_a = makeKey(1);
    const auto key_b = makeKey(2);

    history.recordTransaction(key_a, 1000);

    EXPECT_EQ(history.countWithinWindow(key_b, 1500, 3600), 0);
    EXPECT_FALSE(history.mostRecentPrior(key_b, 1500).has_prior);
}

TEST(EntityHistoryManagerTest, VeryOldPriorTransaction_StillEstablishesHasPrior) {
    EntityHistoryManager history;
    const auto key = makeKey(1);

    history.recordTransaction(key, 0);
    auto prior = history.mostRecentPrior(key, 200000);  // far beyond 24h
    EXPECT_TRUE(prior.has_prior);
    EXPECT_EQ(prior.time_since_seconds, 200000);

    // But the bounded window count correctly excludes it.
    EXPECT_EQ(history.countWithinWindow(key, 200000, 86400), 0);
}

}  // namespace
}  // namespace feature_engine::entity