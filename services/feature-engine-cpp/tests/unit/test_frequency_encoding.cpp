#include "feature_engine/features/frequency_encoding.hpp"

#include <gtest/gtest.h>

#include "feature_engine/reference_data/frequency_table_provider.hpp"

namespace feature_engine::features {
namespace {

using reference_data::FrequencyField;
using reference_data::FrequencyTableProvider;

// A small, hand-computable provider: N=1000, alpha=1.0.
// card1: K=3, {10:500, 20:300, 30:200}
// card2: K=3, {100:400, 200:450, -1:150}   (-1 is the locked card2 placeholder's own count)
// card3: K=1, {150:1000}
// card5: K=1, {226:1000}
// addr1: K=2, {315:900, -4:100}            (-4 is the locked addr1 placeholder's own count)
// addr2: K=1, {5:900}                      (no missing-cohort entry -- no placeholder is locked)
FrequencyTableProvider makeProvider() {
    return FrequencyTableProvider(
        /*frequency_table_version=*/"test-v1",
        /*n_train_rows=*/1000,
        /*alpha=*/1.0,
        /*card1=*/{3, {{10, 500}, {20, 300}, {30, 200}}},
        /*card2=*/{3, {{100, 400}, {200, 450}, {-1, 150}}},
        /*card3=*/{1, {{150, 1000}}},
        /*card5=*/{1, {{226, 1000}}},
        /*addr1=*/{2, {{315, 900}, {-4, 100}}},
        /*addr2=*/{1, {{5, 900}}});
}

TEST(FrequencyEncodingFeatureTest, KnownValue_Card1) {
    auto table = makeProvider();
    FrequencyEncodingFeature feature(FrequencyField::kCard1);
    // (500 + 1) / (1000 + 1*3) = 501 / 1003
    EXPECT_DOUBLE_EQ(feature.compute(table, 10), 501.0 / 1003.0);
}

TEST(FrequencyEncodingFeatureTest, KnownValue_Addr1Present) {
    auto table = makeProvider();
    FrequencyEncodingFeature feature(FrequencyField::kAddr1);
    // (900 + 1) / (1000 + 1*2) = 901 / 1002
    EXPECT_DOUBLE_EQ(feature.compute(table, 315), 901.0 / 1002.0);
}

TEST(FrequencyEncodingFeatureTest, CompletelyUnseenValue_FallsBackToAlphaOverNPlusAlphaK) {
    auto table = makeProvider();
    FrequencyEncodingFeature feature(FrequencyField::kCard1);
    // 999999 was never observed for card1 in TRAIN.
    // (0 + 1) / (1000 + 1*3) = 1 / 1003
    EXPECT_DOUBLE_EQ(feature.compute(table, 999999), 1.0 / 1003.0);
}

TEST(FrequencyEncodingFeatureTest, MissingCard2_MapsToLockedPlaceholderAndRetrievesItsRate) {
    auto table = makeProvider();
    FrequencyEncodingFeature feature(FrequencyField::kCard2);
    // nullopt -> locked placeholder -1 -> count 150
    // (150 + 1) / (1000 + 1*3) = 151 / 1003
    EXPECT_DOUBLE_EQ(feature.compute(table, std::nullopt), 151.0 / 1003.0);
}

TEST(FrequencyEncodingFeatureTest, MissingCard3_MapsToLockedPlaceholder_UnseenThere) {
    auto table = makeProvider();
    FrequencyEncodingFeature feature(FrequencyField::kCard3);
    // card3's table has no entry at all for -2 (the locked card3
    // placeholder) -- it was never observed missing in this TRAIN slice.
    // count(-2) correctly resolves to 0, not an error.
    // (0 + 1) / (1000 + 1*1) = 1 / 1001
    EXPECT_DOUBLE_EQ(feature.compute(table, std::nullopt), 1.0 / 1001.0);
}

TEST(FrequencyEncodingFeatureTest, MissingCard5_MapsToLockedPlaceholder) {
    auto table = makeProvider();
    FrequencyEncodingFeature feature(FrequencyField::kCard5);
    EXPECT_DOUBLE_EQ(feature.compute(table, std::nullopt), 1.0 / 1001.0);
}

TEST(FrequencyEncodingFeatureTest, MissingAddr1_MapsToLockedPlaceholderAndRetrievesItsRate) {
    auto table = makeProvider();
    FrequencyEncodingFeature feature(FrequencyField::kAddr1);
    // nullopt -> locked placeholder -4 -> count 100
    // (100 + 1) / (1000 + 1*2) = 101 / 1002
    EXPECT_DOUBLE_EQ(feature.compute(table, std::nullopt), 101.0 / 1002.0);
}

TEST(FrequencyEncodingFeatureTest, MissingAddr2_NoLockedPlaceholder_TreatedAsUnseen) {
    auto table = makeProvider();
    FrequencyEncodingFeature feature(FrequencyField::kAddr2);
    // No placeholder is locked for addr2 anywhere in the contract (see
    // frequency_encoding.cpp). nullopt here must NOT be treated as
    // observed count 900 (addr2's only populated value) -- it must fall
    // through to the genuinely-unseen path.
    // (0 + 1) / (1000 + 1*1) = 1 / 1001
    EXPECT_DOUBLE_EQ(feature.compute(table, std::nullopt), 1.0 / 1001.0);
}

TEST(FrequencyEncodingFeatureTest, FieldAccessor_ReturnsConstructedField) {
    FrequencyEncodingFeature feature(FrequencyField::kCard5);
    EXPECT_EQ(feature.field(), FrequencyField::kCard5);
}

}  // namespace
}  // namespace feature_engine::features