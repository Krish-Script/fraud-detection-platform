#include <gtest/gtest.h>

#include <algorithm>
#include <cmath>
#include <cstdint>
#include <cstdlib>
#include <fstream>
#include <sstream>
#include <string>
#include <vector>

#include "feature_engine/entity/entity_amount_history.hpp"
#include "feature_engine/entity/proxy_entity_key.hpp"
#include "feature_engine/features/behavioral/amount_zscore_vs_entity_history.hpp"
#include "feature_engine/vector/feature_vector.hpp"

namespace {

using feature_engine::entity::EntityAmountHistory;
using feature_engine::entity::ProxyEntityKey;
using feature_engine::features::behavioral::AmountZscoreResult;
using feature_engine::features::behavioral::computeAmountZscoreFromPriors;
using feature_engine::features::behavioral::computeAmountZscoreVsEntityHistory;
using feature_engine::features::behavioral::kAmountZscoreKHist;
using feature_engine::vector::FeatureVector;

constexpr double kTol = 1e-12;

// Test-only helper: gives every test entity a deterministic five-component ProxyEntityKey.
// The same id always produces the same key; different ids produce distinct keys. Every test
// builds its keys through this function.
ProxyEntityKey makeKey(int id) {
    const auto value = static_cast<std::int32_t>(id);
    return ProxyEntityKey{
        value,  // card1
        value,  // card2
        value,  // card3
        value,  // card5
        value   // addr1
    };
}

// Production call order for one transaction: read (compute) THEN record.
AmountZscoreResult computeThenRecord(EntityAmountHistory& history, const ProxyEntityKey& key,
                                     std::int64_t dt, double amount) {
    const AmountZscoreResult result = computeAmountZscoreVsEntityHistory(history, key, dt, amount);
    history.recordTransaction(key, dt, amount);
    return result;
}

void expectFallback(const AmountZscoreResult& r) {
    EXPECT_EQ(r.zscore, 0.0);
    EXPECT_FALSE(std::signbit(r.zscore)) << "fallback must be +0.0";
    EXPECT_FALSE(r.history_sufficient);
}

// Independent closed-form population z-score, used where the expected value is not hand-derived.
double referenceZ(const std::vector<double>& priors, double current) {
    double sum = 0.0;
    for (double x : priors) sum += x;
    const double mean = sum / static_cast<double>(priors.size());
    double sq = 0.0;
    for (double x : priors) sq += (x - mean) * (x - mean);
    return (current - mean) / std::sqrt(sq / static_cast<double>(priors.size()));
}

}  // namespace

// 1. First transaction / no prior history.
TEST(AmountZscoreVsEntityHistory, FirstTransactionHasNoHistory) {
    EntityAmountHistory history;
    expectFallback(computeThenRecord(history, makeKey(1), 100, 50.0));
}

// 2. Exactly one prior transaction.
TEST(AmountZscoreVsEntityHistory, ExactlyOnePriorIsInsufficient) {
    EntityAmountHistory history;
    const ProxyEntityKey key = makeKey(1);
    history.recordTransaction(key, 100, 50.0);
    expectFallback(computeAmountZscoreVsEntityHistory(history, key, 200, 75.0));
}

// 3. Insufficient history per the locked contract: < 2 priors falls back, exactly 2 is the
//    first sufficient size (and uses POPULATION std: [1,2] vs 3 -> z == 3; a sample std would
//    give ~2.12).
TEST(AmountZscoreVsEntityHistory, TwoPriorsIsTheSmallestSufficientHistory) {
    EntityAmountHistory history;
    const ProxyEntityKey key = makeKey(1);
    history.recordTransaction(key, 1, 1.0);
    expectFallback(computeAmountZscoreVsEntityHistory(history, key, 2, 3.0));  // one prior
    history.recordTransaction(key, 2, 2.0);
    const AmountZscoreResult r = computeAmountZscoreVsEntityHistory(history, key, 3, 3.0);
    EXPECT_TRUE(r.history_sufficient);
    EXPECT_NEAR(r.zscore, 3.0, kTol);
}

// 4. Normal variance with a known expected z-score: [10,20,30] -> mean 20, population
//    variance 200/3, so z(40) = 20 / sqrt(200/3) = sqrt(6).
TEST(AmountZscoreVsEntityHistory, NormalVarianceKnownZScore) {
    EntityAmountHistory history;
    const ProxyEntityKey key = makeKey(1);
    history.recordTransaction(key, 1, 10.0);
    history.recordTransaction(key, 2, 20.0);
    history.recordTransaction(key, 3, 30.0);

    const AmountZscoreResult above = computeAmountZscoreVsEntityHistory(history, key, 4, 40.0);
    EXPECT_TRUE(above.history_sufficient);
    EXPECT_NEAR(above.zscore, std::sqrt(6.0), kTol);

    const AmountZscoreResult at_mean = computeAmountZscoreVsEntityHistory(history, key, 4, 20.0);
    EXPECT_TRUE(at_mean.history_sufficient);  // a real z of 0.0 is distinguishable from fallback
    EXPECT_NEAR(at_mean.zscore, 0.0, kTol);

    const AmountZscoreResult below = computeAmountZscoreVsEntityHistory(history, key, 4, 0.0);
    EXPECT_NEAR(below.zscore, -std::sqrt(6.0), kTol);
}

// 5. Zero variance: all prior amounts identical.
TEST(AmountZscoreVsEntityHistory, ZeroVarianceFallsBack) {
    EntityAmountHistory history;
    const ProxyEntityKey key = makeKey(1);
    for (int i = 1; i <= 3; ++i) history.recordTransaction(key, i, 5.0);
    expectFallback(computeAmountZscoreVsEntityHistory(history, key, 10, 5.0));
    expectFallback(computeAmountZscoreVsEntityHistory(history, key, 10, 1.0e9));  // extreme current
}

TEST(AmountZscoreVsEntityHistory, StandardDeviationUnderflowFallsBack) {
    EntityAmountHistory history;
    const ProxyEntityKey key = makeKey(1);

    history.recordTransaction(key, 1, 1.0e-200);
    history.recordTransaction(key, 2, 2.0e-200);

    EXPECT_NE(history.priorAmounts(key, 3)[0], history.priorAmounts(key, 3)[1]);
    expectFallback(computeAmountZscoreVsEntityHistory(history, key, 3, 3.0e-200));
}


// 5b. The exact min==max safeguard: 500 copies of 0.1 (sum/n is not guaranteed to equal 0.1
//     bit-for-bit) must still be treated as zero variance, not produce a huge spurious z.
TEST(AmountZscoreVsEntityHistory, ZeroVarianceDetectedExactlyNotViaComputedStd) {
    std::vector<double> priors(kAmountZscoreKHist, 0.1);
    expectFallback(computeAmountZscoreFromPriors(priors, 7.0));
}


TEST(AmountZscoreVsEntityHistory, OptimizedPathFallsBackFor500IdenticalPriors) {
    EntityAmountHistory history;
    const ProxyEntityKey key = makeKey(1);

    for (int i = 1; i <= 500; ++i) {
        history.recordTransaction(key, i, 0.1);
    }

    const AmountZscoreResult actual =
        computeAmountZscoreVsEntityHistory(history, key, 501, 7.0);
    const std::vector<double> priors = history.priorAmounts(key, 501);
    const AmountZscoreResult expected = computeAmountZscoreFromPriors(priors, 7.0);

    ASSERT_EQ(priors.size(), kAmountZscoreKHist);
    EXPECT_EQ(actual.history_sufficient, expected.history_sufficient);
    EXPECT_EQ(actual.zscore, expected.zscore);
    expectFallback(actual);
}


// 6. More than K_HIST prior transactions: only K_HIST are retained / used.
TEST(AmountZscoreVsEntityHistory, MoreThanKHistPriorsAreCapped) {
    EntityAmountHistory history;
    const ProxyEntityKey key = makeKey(1);
    for (int i = 1; i <= 600; ++i) history.recordTransaction(key, i, static_cast<double>(i));
    EXPECT_EQ(history.priorAmounts(key, 601).size(), kAmountZscoreKHist);
    EXPECT_EQ(kAmountZscoreKHist, 500u);
}

// 7. Exact K_HIST = 500 rollover. 501 priors (amounts 1..501): the oldest (1.0) must be
//    excluded and the 500 most recent (2..501) used.
TEST(AmountZscoreVsEntityHistory, ExactKHistRolloverExcludesOldestPrior) {
    EntityAmountHistory history;
    const ProxyEntityKey key = makeKey(1);
    for (int i = 1; i <= 501; ++i) history.recordTransaction(key, i, static_cast<double>(i));

    const std::vector<double> priors = history.priorAmounts(key, 502);
    ASSERT_EQ(priors.size(), 500u);
    EXPECT_EQ(priors.front(), 2.0);  // oldest prior (1.0) excluded
    EXPECT_EQ(priors.back(), 501.0);

    // Closed form for 2..501: mean 251.5, population variance (500^2 - 1) / 12.
    const double expected = (1000.0 - 251.5) / std::sqrt((500.0 * 500.0 - 1.0) / 12.0);
    const AmountZscoreResult r = computeAmountZscoreVsEntityHistory(history, key, 502, 1000.0);
    EXPECT_TRUE(r.history_sufficient);
    EXPECT_NEAR(r.zscore, expected, kTol);

    // Sanity: including the dropped oldest prior would have produced a measurably different z.
    std::vector<double> all_501;
    for (int i = 1; i <= 501; ++i) all_501.push_back(static_cast<double>(i));
    EXPECT_GT(std::fabs(referenceZ(all_501, 1000.0) - r.zscore), 1e-6);
}

// 7b. Boundary: exactly 500 priors are all used (nothing dropped early).
TEST(AmountZscoreVsEntityHistory, ExactlyKHistPriorsAreAllUsed) {
    EntityAmountHistory history;
    const ProxyEntityKey key = makeKey(1);
    for (int i = 1; i <= 500; ++i) history.recordTransaction(key, i, static_cast<double>(i));
    const std::vector<double> priors = history.priorAmounts(key, 501);
    ASSERT_EQ(priors.size(), 500u);
    EXPECT_EQ(priors.front(), 1.0);
}

// 8. Current-transaction exclusion (point-in-time correctness).
TEST(AmountZscoreVsEntityHistory, CurrentTransactionNeverEntersItsOwnStatistics) {
    EntityAmountHistory history;
    const ProxyEntityKey key = makeKey(1);
    for (int i = 1; i <= 3; ++i) history.recordTransaction(key, i, 10.0 * i);  // 10,20,30

    // Computing is read-only: repeating it gives bit-identical results.
    const AmountZscoreResult first = computeAmountZscoreVsEntityHistory(history, key, 4, 1000.0);
    const AmountZscoreResult again = computeAmountZscoreVsEntityHistory(history, key, 4, 1000.0);
    EXPECT_EQ(first.zscore, again.zscore);
    EXPECT_NEAR(first.zscore, (1000.0 - 20.0) / std::sqrt(200.0 / 3.0), kTol);

    // The z-score of the current transaction equals the one computed from priors alone:
    // the outlier amount (1000) does not shift its own mean/std.
    const AmountZscoreResult via_flow = computeThenRecord(history, key, 4, 1000.0);
    EXPECT_EQ(via_flow.zscore, first.zscore);

    // Strictness: a transaction sharing the current dt is not a prior of it.
    EntityAmountHistory ties;
    ties.recordTransaction(key, 100, 10.0);
    ties.recordTransaction(key, 100, 20.0);
    expectFallback(computeAmountZscoreVsEntityHistory(ties, key, 100, 30.0));  // no strict priors
    EXPECT_TRUE(ties.priorAmounts(key, 100).empty());
    EXPECT_EQ(ties.priorAmounts(key, 101).size(), 2u);  // visible once strictly later
}

// 8b. A tie run longer than K_HIST must not evict entries that are still valid strict priors.
TEST(AmountZscoreVsEntityHistory, LongTieRunDoesNotEvictStrictPriors) {
    EntityAmountHistory history;
    const ProxyEntityKey key = makeKey(1);
    for (int i = 1; i <= 500; ++i) history.recordTransaction(key, i, static_cast<double>(i));
    for (int i = 0; i < 600; ++i) history.recordTransaction(key, 1000, 7777.0);  // tied run

    // At the tied dt the 600 ties are excluded; all 500 strict priors (1..500) must still be there.
    const std::vector<double> at_tie = history.priorAmounts(key, 1000);
    ASSERT_EQ(at_tie.size(), 500u);
    EXPECT_EQ(at_tie.front(), 1.0);
    EXPECT_EQ(at_tie.back(), 500.0);

    // Strictly later: the last 500 of all 1100 are the tied run, all 7777.0.
    const std::vector<double> later = history.priorAmounts(key, 1001);
    ASSERT_EQ(later.size(), 500u);
    EXPECT_EQ(later.front(), 7777.0);
    EXPECT_EQ(later.back(), 7777.0);
}

TEST(AmountZscoreVsEntityHistory, OptimizedPathHandlesLongTieRun) {
    EntityAmountHistory history;
    const ProxyEntityKey key = makeKey(1);

    for (int i = 1; i <= 500; ++i) {
        history.recordTransaction(key, i, static_cast<double>(i));
    }
    for (int i = 0; i < 600; ++i) {
        history.recordTransaction(key, 1000, 7777.0);
    }

    // Transactions at dt=1000 must not enter their own statistics.
    const AmountZscoreResult at_tie =
        computeAmountZscoreVsEntityHistory(history, key, 1000, 1000.0);
    const std::vector<double> strict_priors = history.priorAmounts(key, 1000);
    const AmountZscoreResult expected_at_tie =
        computeAmountZscoreFromPriors(strict_priors, 1000.0);

    EXPECT_EQ(at_tie.history_sufficient, expected_at_tie.history_sufficient);
    EXPECT_EQ(at_tie.zscore, expected_at_tie.zscore);
    EXPECT_TRUE(at_tie.history_sufficient);

    // Once strictly later, the last 500 priors are all tied amounts (7777.0),
    // so the zero-variance fallback must apply.
    const AmountZscoreResult after_tie =
        computeAmountZscoreVsEntityHistory(history, key, 1001, 1000.0);
    const std::vector<double> later_priors = history.priorAmounts(key, 1001);
    const AmountZscoreResult expected_after_tie =
        computeAmountZscoreFromPriors(later_priors, 1000.0);

    EXPECT_EQ(after_tie.history_sufficient, expected_after_tie.history_sufficient);
    EXPECT_EQ(after_tie.zscore, expected_after_tie.zscore);
    expectFallback(after_tie);
}


// 9. Multiple entities: another ProxyEntityKey's history is never included.
TEST(AmountZscoreVsEntityHistory, EntitiesAreIsolated) {
    EntityAmountHistory history;
    const ProxyEntityKey a = makeKey(1);
    const ProxyEntityKey b = makeKey(2);
    const ProxyEntityKey unseen = makeKey(3);
    history.recordTransaction(a, 1, 10.0);
    history.recordTransaction(a, 2, 20.0);
    history.recordTransaction(a, 3, 30.0);
    history.recordTransaction(b, 4, 1000.0);
    history.recordTransaction(b, 5, 2000.0);

    const AmountZscoreResult ra = computeAmountZscoreVsEntityHistory(history, a, 6, 40.0);
    EXPECT_NEAR(ra.zscore, std::sqrt(6.0), kTol);  // unaffected by b's large amounts
    EXPECT_EQ(history.priorAmounts(a, 6), (std::vector<double>{10.0, 20.0, 30.0}));
    EXPECT_EQ(history.priorAmounts(b, 6), (std::vector<double>{1000.0, 2000.0}));

    const AmountZscoreResult rb = computeAmountZscoreVsEntityHistory(history, b, 6, 3000.0);
    EXPECT_NEAR(rb.zscore, 3.0, kTol);  // [1000,2000] vs 3000: mean 1500, std 500

    expectFallback(computeAmountZscoreVsEntityHistory(history, unseen, 6, 40.0));
}

// 10. Deterministic fallback behavior across every fallback cause, repeated calls, and the
//     FeatureVector defaults (the DTO's default state IS the fallback representation).
TEST(AmountZscoreVsEntityHistory, FallbackIsDeterministicForEveryCause) {
    const FeatureVector defaults;
    EXPECT_EQ(defaults.amount_zscore_vs_entity_history, 0.0);
    EXPECT_FALSE(defaults.entity_amount_history_sufficient);

    const std::vector<std::vector<double>> insufficient_or_constant = {
        {}, {42.0}, {5.0, 5.0}, {5.0, 5.0, 5.0, 5.0}};
    for (const auto& priors : insufficient_or_constant) {
        for (int repeat = 0; repeat < 3; ++repeat) {
            expectFallback(computeAmountZscoreFromPriors(priors, 9.0));
            expectFallback(computeAmountZscoreFromPriors(priors, -9.0));
        }
    }
}

// 11. The allocation-free visitor must preserve the exact prior sequence contract.
TEST(AmountZscoreVsEntityHistory, PriorAmountVisitorMatchesVectorAPI) {
    EntityAmountHistory history;
    const ProxyEntityKey key = makeKey(1);
    const ProxyEntityKey unseen = makeKey(2);

    // More than K_HIST distinct timestamps, followed by a long tie run. The visitor
    // must omit ties at dt=600 and return the latest 500 strict priors oldest-first.
    for (int i = 1; i <= 520; ++i) {
        history.recordTransaction(key, i, static_cast<double>(i));
    }
    for (int i = 0; i < 30; ++i) {
        history.recordTransaction(key, 600, 9000.0 + static_cast<double>(i));
    }

    const auto expectVisitorMatches = [&](const ProxyEntityKey& query_key, std::int64_t dt) {
        std::vector<double> visited;
        history.forEachPriorAmount(query_key, dt, [&](double amount) { visited.push_back(amount); });
        EXPECT_EQ(visited, history.priorAmounts(query_key, dt)) << "dt=" << dt;
    };

    expectVisitorMatches(key, 1);    // no strict priors
    expectVisitorMatches(key, 400);  // fewer than K_HIST
    expectVisitorMatches(key, 520);  // strict timestamp boundary
    expectVisitorMatches(key, 600);  // tied transactions are excluded
    expectVisitorMatches(key, 601);  // tie run becomes visible after its timestamp
    expectVisitorMatches(unseen, 601);

    std::vector<double> capped;
    history.forEachPriorAmount(key, 600, [&](double amount) { capped.push_back(amount); });
    ASSERT_EQ(capped.size(), kAmountZscoreKHist);
    EXPECT_EQ(capped.front(), 21.0);
    EXPECT_EQ(capped.back(), 520.0);
}

// 12. Differential check: the history-based optimized implementation must match the
//     existing vector-based calculation for the same strict, capped prior set.
TEST(AmountZscoreVsEntityHistory, OptimizedHistoryPathMatchesVectorReference) {
    EntityAmountHistory history;
    const ProxyEntityKey key = makeKey(1);
    const ProxyEntityKey unseen = makeKey(2);

    for (int i = 1; i <= 530; ++i) {
        // Non-constant values exercise the mean and population-standard-deviation passes.
        const double amount = static_cast<double>((i * 17) % 101) + 0.25 * i;
        history.recordTransaction(key, i, amount);
    }
    // Equal timestamps test strict-prior exclusion and later inclusion.
    history.recordTransaction(key, 600, 7.0);
    history.recordTransaction(key, 600, 11.0);

    const auto expectDifferentialMatch = [&](const ProxyEntityKey& query_key, std::int64_t dt,
                                             double current_amount) {
        const std::vector<double> priors = history.priorAmounts(query_key, dt);
        const AmountZscoreResult expected = computeAmountZscoreFromPriors(priors, current_amount);
        const AmountZscoreResult actual =
            computeAmountZscoreVsEntityHistory(history, query_key, dt, current_amount);
        EXPECT_EQ(actual.history_sufficient, expected.history_sufficient)
            << "dt=" << dt << ", current=" << current_amount;
        // Both paths intentionally retain the same arithmetic order, so exact equality
        // is expected with the same compiler/build settings.
        EXPECT_EQ(actual.zscore, expected.zscore)
            << "dt=" << dt << ", current=" << current_amount;
    };

    expectDifferentialMatch(key, 1, 100.0);     // empty history fallback
    expectDifferentialMatch(key, 2, 100.0);     // one prior fallback
    expectDifferentialMatch(key, 300, 100.0);   // ordinary history
    expectDifferentialMatch(key, 530, 1000.0);  // capped strict priors
    expectDifferentialMatch(key, 600, 1000.0);  // tied current timestamp excluded
    expectDifferentialMatch(key, 601, 1000.0);  // timestamp ties now eligible
    expectDifferentialMatch(unseen, 601, 1000.0);  // unknown entity fallback

    EntityAmountHistory constant_history;
    for (int i = 1; i <= 10; ++i) {
        constant_history.recordTransaction(key, i, 0.1);
    }
    const auto constant_priors = constant_history.priorAmounts(key, 11);
    const AmountZscoreResult expected_constant =
        computeAmountZscoreFromPriors(constant_priors, 7.0);
    const AmountZscoreResult actual_constant =
        computeAmountZscoreVsEntityHistory(constant_history, key, 11, 7.0);
    EXPECT_EQ(actual_constant.history_sufficient, expected_constant.history_sufficient);
    EXPECT_EQ(actual_constant.zscore, expected_constant.zscore);
}

// 11. Parity with the Python reference (feature_contract.md §E). The fixture is generated by
//     reference/generate_amount_zscore_parity_fixture.py. Set AMOUNT_ZSCORE_PARITY_FIXTURE to its
//     path to run; without it the test is reported as SKIPPED (visible, not silently passing).
//     Fallback rows must match exactly; sufficient rows within 1e-12 relative.
TEST(AmountZscoreVsEntityHistory, MatchesPythonReferenceFixture) {
    const char* path = std::getenv("AMOUNT_ZSCORE_PARITY_FIXTURE");
    if (path == nullptr || *path == '\0') {
        GTEST_SKIP() << "AMOUNT_ZSCORE_PARITY_FIXTURE not set; parity against the Python "
                        "reference was NOT checked in this run.";
    }
    std::ifstream in(path);
    ASSERT_TRUE(in.is_open()) << "cannot open fixture: " << path;

    std::string line;
    ASSERT_TRUE(static_cast<bool>(std::getline(in, line)));
    ASSERT_EQ(line, "case,entity,dt,amount,expected_z,expected_sufficient");

    EntityAmountHistory history;
    std::string current_case;
    std::size_t rows = 0;
    std::size_t sufficient_rows = 0;
    while (std::getline(in, line)) {
        if (line.empty()) continue;
        std::vector<std::string> f;
        std::stringstream ss(line);
        for (std::string cell; std::getline(ss, cell, ',');) f.push_back(cell);
        ASSERT_EQ(f.size(), 6u) << line;

        if (f[0] != current_case) {  // new case => fresh store
            current_case = f[0];
            history = EntityAmountHistory{};
        }
        const ProxyEntityKey key = makeKey(std::stoi(f[1]));
        const std::int64_t dt = std::stoll(f[2]);
        const double amount = std::strtod(f[3].c_str(), nullptr);
        const double expected_z = std::strtod(f[4].c_str(), nullptr);
        const bool expected_ok = f[5] == "1";

        const AmountZscoreResult r = computeThenRecord(history, key, dt, amount);
        ASSERT_EQ(r.history_sufficient, expected_ok) << "case=" << f[0] << " row=" << rows;
        if (expected_ok) {
            ++sufficient_rows;
            EXPECT_NEAR(r.zscore, expected_z, 1e-12 * std::max(1.0, std::fabs(expected_z)))
                << "case=" << f[0] << " row=" << rows;
        } else {
            ASSERT_EQ(r.zscore, 0.0) << "case=" << f[0] << " row=" << rows;
        }
        ++rows;
    }
    EXPECT_GT(rows, 0u);
    EXPECT_GT(sufficient_rows, 0u);
    RecordProperty("parity_rows", static_cast<int>(rows));
}
