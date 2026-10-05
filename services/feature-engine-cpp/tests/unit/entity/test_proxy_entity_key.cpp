#include "feature_engine/entity/proxy_entity_key.hpp"

#include <gtest/gtest.h>

namespace feature_engine::entity {
namespace {

TEST(ProxyEntityKeyTest, NormalKeyConstruction_AllComponentsPresent) {
    auto result = buildProxyEntityKey(1, 100, 150, 226, 315);
    EXPECT_EQ(result.key.card1, 1);
    EXPECT_EQ(result.key.card2, 100);
    EXPECT_EQ(result.key.card3, 150);
    EXPECT_EQ(result.key.card5, 226);
    EXPECT_EQ(result.key.addr1, 315);
    EXPECT_FALSE(result.has_missing_component);
}

TEST(ProxyEntityKeyTest, MissingCard2_UsesLockedPlaceholder) {
    auto result = buildProxyEntityKey(1, std::nullopt, 150, 226, 315);
    EXPECT_EQ(result.key.card2, kCard2NullPlaceholder);
    EXPECT_EQ(result.key.card2, -1);
    EXPECT_TRUE(result.has_missing_component);
}

TEST(ProxyEntityKeyTest, MissingCard3_UsesLockedPlaceholder) {
    auto result = buildProxyEntityKey(1, 100, std::nullopt, 226, 315);
    EXPECT_EQ(result.key.card3, kCard3NullPlaceholder);
    EXPECT_EQ(result.key.card3, -2);
    EXPECT_TRUE(result.has_missing_component);
}

TEST(ProxyEntityKeyTest, MissingCard5_UsesLockedPlaceholder) {
    auto result = buildProxyEntityKey(1, 100, 150, std::nullopt, 315);
    EXPECT_EQ(result.key.card5, kCard5NullPlaceholder);
    EXPECT_EQ(result.key.card5, -3);
    EXPECT_TRUE(result.has_missing_component);
}

TEST(ProxyEntityKeyTest, MissingAddr1_UsesLockedPlaceholder) {
    auto result = buildProxyEntityKey(1, 100, 150, 226, std::nullopt);
    EXPECT_EQ(result.key.addr1, kAddr1NullPlaceholder);
    EXPECT_EQ(result.key.addr1, -4);
    EXPECT_TRUE(result.has_missing_component);
}

TEST(ProxyEntityKeyTest, MissingnessFlag_FalseWhenAllPresent) {
    auto result = buildProxyEntityKey(1, 100, 150, 226, 315);
    EXPECT_FALSE(result.has_missing_component);
}

TEST(ProxyEntityKeyTest, MissingnessFlag_TrueForAnySingleMissingComponent) {
    EXPECT_TRUE(buildProxyEntityKey(1, std::nullopt, 150, 226, 315).has_missing_component);
    EXPECT_TRUE(buildProxyEntityKey(1, 100, std::nullopt, 226, 315).has_missing_component);
    EXPECT_TRUE(buildProxyEntityKey(1, 100, 150, std::nullopt, 315).has_missing_component);
    EXPECT_TRUE(buildProxyEntityKey(1, 100, 150, 226, std::nullopt).has_missing_component);
}

TEST(ProxyEntityKeyTest, DifferentMissingComponents_ProduceDistinctPlaceholderValues) {
    // The four placeholder constants must be mutually distinct, so that
    // keys differing only in which component is missing are never
    // conflated by placeholder value alone.
    EXPECT_NE(kCard2NullPlaceholder, kCard3NullPlaceholder);
    EXPECT_NE(kCard2NullPlaceholder, kCard5NullPlaceholder);
    EXPECT_NE(kCard2NullPlaceholder, kAddr1NullPlaceholder);
    EXPECT_NE(kCard3NullPlaceholder, kCard5NullPlaceholder);
    EXPECT_NE(kCard3NullPlaceholder, kAddr1NullPlaceholder);
    EXPECT_NE(kCard5NullPlaceholder, kAddr1NullPlaceholder);
}

TEST(ProxyEntityKeyTest, DifferentMissingComponents_ProduceDistinctKeys) {
    // Two transactions sharing every other field but missing a different
    // single component must not resolve to the same composite key.
    auto missing_card2 = buildProxyEntityKey(1, std::nullopt, 150, 226, 315);
    auto missing_card3 = buildProxyEntityKey(1, 100, std::nullopt, 226, 315);
    EXPECT_FALSE(missing_card2.key == missing_card3.key);
}

TEST(ProxyEntityKeyTest, EqualKeys_CompareEqual) {
    auto a = buildProxyEntityKey(1, 100, 150, 226, 315);
    auto b = buildProxyEntityKey(1, 100, 150, 226, 315);
    EXPECT_TRUE(a.key == b.key);
}

}  // namespace
}  // namespace feature_engine::entity