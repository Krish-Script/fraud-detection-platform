// Component-level micro-benchmarks for the pieces FeaturePipeline::process() is built from.
//
// PURPOSE: diagnostic only. These isolate individual operations so a bottleneck hunt does not
// depend on a Windows sampling profiler. The numbers are NOT additive components of the
// end-to-end bench_feature_pipeline figure:
//   * each benchmark runs on its own warm, single-entity data set (the pipeline cycles 10 entities),
//   * the loop/DoNotOptimize overhead is paid once per benchmark here but once per call site there,
//   * BM_AmountZscore_EndToEnd already INCLUDES the retrieval measured by
//     BM_AmountHistory_PriorAmounts plus the arithmetic measured by
//     BM_AmountZscore_ArithmeticOnly (retrieval + arithmetic ~ end-to-end, not "+ both again").
//
// Every benchmark builds its own fixtures (histories, tables, input vectors) BEFORE the timed
// loop, validates the workload against an independent expectation, and refuses to report
// (SkipWithError) if the workload is not the one intended. No timed loop mutates any history.
//
// ---- Fixtures ---------------------------------------------------------------------------
//  Timestamp history (Count1h, Count24h, TimeSince): ONE entity, kTimestampCount = 500
//  timestamps, kTimestampStep = 120 s apart (oldest at kTimestampBaseDt), recorded in
//  nondecreasing order. They span 59,880 s (< 24 h), so EntityHistoryManager's 24 h age pruning
//  removes nothing and all 500 are retained. The query timestamp is 60 s after the newest one:
//     * 24 h window: all 500 priors are inside                      -> count = 500
//     * 1 h window : priors at 60, 180, ..., 3540 s old are inside   -> count = 30
//  (no timestamp sits exactly on the 3,600 s boundary, so inclusive/exclusive semantics cannot
//  change the expected value; static_asserts below enforce this). The expected counts are also
//  recomputed by brute force from the timestamps themselves, independent of production code.
//
//  Amount history (PriorAmounts, ArithmeticOnly, EndToEnd): ONE entity, exactly K_HIST = 500
//  amounts at distinct, increasing dt (same constants and amount formula as bench_amount_zscore).
//  The query dt is later than every recorded dt, so all 500 are strictly prior and none is cut
//  by the K_HIST cap. The returned vector is checked to be exactly the 500 recorded amounts,
//  oldest first (header contract), all finite, with non-zero variance.
//
//  Frequency table: synthetic, built through the public constructor. card1 has
//  kCard1Levels = 13,500 distinct levels (the order of magnitude of IEEE-CIS card1; adjust the
//  constant to change cache behaviour -- note bench_feature_pipeline uses a 9-level table, so a
//  lookup here is NOT expected to cost the same as one inside that benchmark). Queries cycle
//  through a pre-built 4,096-entry ring of values, ~95% present in the table, ~5% unseen.
//
// ---- Memory strategy for the two amount benchmarks ---------------------------------------
//  BM_AmountHistory_PriorAmounts : the std::vector<double> is created INSIDE the timed loop
//    (heap allocation of 500 doubles = 4,000 bytes, copy out of the deque, and the free at the
//    end of the iteration are all timed). It is then made observable with DoNotOptimize +
//    ClobberMemory so neither the allocation nor the copy can be elided.
//  BM_AmountZscore_ArithmeticOnly: the 500-element vector is created ONCE outside the loop
//    (obtained from the production priorAmounts() so the values are identical to the end-to-end
//    case). The timed loop only reads it: no allocation, no copy, no free.
//
// Standard Google Benchmark CLI applies, e.g.:
//   ./bench_feature_components --benchmark_list_tests=true
//   ./bench_feature_components --benchmark_min_time=2s --benchmark_repetitions=5 --benchmark_report_aggregates_only=true

#include <benchmark/benchmark.h>

#include <algorithm>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "feature_engine/entity/entity_amount_history.hpp"
#include "feature_engine/entity/entity_history_manager.hpp"
#include "feature_engine/entity/proxy_entity_key.hpp"
#include "feature_engine/features/behavioral/amount_zscore_vs_entity_history.hpp"
#include "feature_engine/features/behavioral/time_since_entity_last_txn.hpp"
#include "feature_engine/features/behavioral/txn_count_recent_window.hpp"
#include "feature_engine/features/frequency_encoding.hpp"
#include "feature_engine/reference_data/frequency_table_provider.hpp"

namespace ent = feature_engine::entity;
namespace beh = feature_engine::features::behavioral;
namespace feat = feature_engine::features;
namespace rd = feature_engine::reference_data;

#ifndef BENCH_BUILD_CONFIG
#define BENCH_BUILD_CONFIG "unknown"
#endif

namespace {

constexpr std::size_t kHist = ent::EntityAmountHistory::kHist;  // 500 (single source of truth)
constexpr std::int64_t kWindow1hSeconds = 3600;
constexpr std::int64_t kWindow24hSeconds = ent::EntityHistoryManager::kMaxRetainedWindowSeconds;

// ---- timestamp-history fixture ----
constexpr std::size_t kTimestampCount = 500;
constexpr std::int64_t kTimestampBaseDt = 1'000'000;
constexpr std::int64_t kTimestampStep = 120;
constexpr std::int64_t kTimestampQueryOffset = 60;  // query = newest timestamp + 60 s
constexpr std::int64_t kNewestTimestamp =
    kTimestampBaseDt + kTimestampStep * static_cast<std::int64_t>(kTimestampCount - 1);
constexpr std::int64_t kTimestampQueryDt = kNewestTimestamp + kTimestampQueryOffset;

static_assert(kTimestampQueryDt - kTimestampBaseDt <= kWindow24hSeconds,
              "all timestamps must lie inside the 24h window (and none may be age-pruned)");
static_assert(kTimestampQueryDt - kTimestampBaseDt > kWindow1hSeconds,
              "the 1h window must cut the history so the 1h and 24h counts differ");
static_assert(kWindow1hSeconds % kTimestampStep != kTimestampQueryOffset % kTimestampStep,
              "no timestamp may sit exactly on the 1h boundary");

// ---- amount-history fixture (same constants/formula as bench_amount_zscore) ----
constexpr std::int64_t kAmountBaseDt = 1'000'000;
constexpr std::int64_t kAmountStep = 60;  // strictly increasing, no ties
std::int64_t amountQueryDt(std::size_t history_size) {
    return kAmountBaseDt +
           kAmountStep * static_cast<std::int64_t>(history_size);
}
constexpr double kCurrentAmount = 150.0;

// Deterministic, non-degenerate (non-zero variance) amounts, 10.00 .. 109.72.
double amountFor(std::size_t i) {
    return 10.0 + static_cast<double>((i * 7919u) % 9973u) / 100.0;
}

ent::ProxyEntityKey makeKey() {
    // Same entity shape the parity fixtures use; built through the public factory.
    return ent::buildProxyEntityKey(1000, 100, 150, 226, 300).key;
}

std::int64_t timestampFor(std::size_t i) {
    return kTimestampBaseDt + kTimestampStep * static_cast<std::int64_t>(i);
}

void prefillTimestampHistory(ent::EntityHistoryManager& history, const ent::ProxyEntityKey& key) {
    for (std::size_t i = 0; i < kTimestampCount; ++i) {
        history.recordTransaction(key, timestampFor(i));
    }
}

void prefillAmountHistory(ent::EntityAmountHistory& history,
                          const ent::ProxyEntityKey& key,
                          std::size_t history_size) {
    for (std::size_t i = 0; i < history_size; ++i) {
        history.recordTransaction(
            key,
            kAmountBaseDt + kAmountStep * static_cast<std::int64_t>(i),
            amountFor(i));
    }
}
// Independent oracle: strictly-prior timestamps with (query - ts) <= window, from the raw
// timestamps only (never from production code).
std::int64_t bruteForceCountWithin(std::int64_t window_seconds) {
    std::int64_t n = 0;
    for (std::size_t i = 0; i < kTimestampCount; ++i) {
        const std::int64_t age = kTimestampQueryDt - timestampFor(i);
        if (age > 0 && age <= window_seconds) ++n;
    }
    return n;
}

// Returns nullptr if `priors` is exactly the intended 500-amount workload, else a message.
const char* checkPriorAmounts(const std::vector<double>& priors, std::size_t history_size) {

    const std::size_t expected_size = std::min(history_size, ent::EntityAmountHistory::kHist);

    if (priors.size() != expected_size) {
        return "priorAmounts returned an unexpected number of amounts";
    }

    const std::size_t first_index = history_size - expected_size;

    for (std::size_t i = 0; i < priors.size(); ++i) {
        if (priors[i] != amountFor(first_index + i)) {
            return "priorAmounts differs from the expected recorded sequence";
        }
    }

    if (priors.front() != amountFor(first_index) || priors.back() != amountFor(first_index + priors.size() - 1)) {
        return "priorAmounts is not the recorded amounts oldest-first";
    }

    for (double x : priors) {
        if (!std::isfinite(x)) return "a prior amount is not finite";
    }

    const auto mm = std::minmax_element(priors.begin(), priors.end());
    if (!(*mm.first < *mm.second)) return "prior amounts have zero variance";

    return nullptr;
}

// ---------------------------------------------------------------------------------------
// 1. ProxyEntityKey build
// ---------------------------------------------------------------------------------------
void BM_ProxyEntityKey_Build(benchmark::State& state) {
    // ---- setup: not timed. Non-const lvalues so DoNotOptimize accepts them. ----
    std::int32_t card1 = 1000;
    std::optional<std::int32_t> card2 = 100;
    std::optional<std::int32_t> card3 = 150;
    std::optional<std::int32_t> card5 = 226;
    std::optional<std::int32_t> addr1 = 300;

    const ent::ProxyEntityKeyResult probe = ent::buildProxyEntityKey(card1, card2, card3, card5, addr1);
    if (probe.has_missing_component || probe.key.card1 != 1000 || probe.key.addr1 != 300) {
        state.SkipWithError("workload is not the all-components-present key path");
        return;
    }

    // ---- timed region ----
    for (auto _ : state) {
        benchmark::DoNotOptimize(card1);
        benchmark::DoNotOptimize(card2);
        benchmark::DoNotOptimize(card3);
        benchmark::DoNotOptimize(card5);
        benchmark::DoNotOptimize(addr1);
        ent::ProxyEntityKeyResult result = ent::buildProxyEntityKey(card1, card2, card3, card5, addr1);
        benchmark::DoNotOptimize(result);
    }

    state.SetItemsProcessed(static_cast<std::int64_t>(state.iterations()));
}

// ---------------------------------------------------------------------------------------
// 2./3. Windowed counts (1 h and 24 h share the prepared timestamps)
// ---------------------------------------------------------------------------------------
void runWindowCountBenchmark(benchmark::State& state, std::int64_t window_seconds,
                             std::int64_t expected_min, std::int64_t expected_max) {
    // ---- setup: not timed ----
    const ent::ProxyEntityKey key = makeKey();
    ent::EntityHistoryManager history;
    prefillTimestampHistory(history, key);
    const beh::TxnCountRecentWindowFeature feature(window_seconds);
    std::int64_t query_dt = kTimestampQueryDt;

    const std::int64_t expected = bruteForceCountWithin(window_seconds);
    if (expected < expected_min || expected > expected_max) {
        state.SkipWithError("fixture does not exercise the intended window (oracle count out of range)");
        return;
    }
    const std::int64_t observed = feature.compute(history, key, query_dt);
    if (observed != expected) {
        const std::string msg = "production count " + std::to_string(observed) +
                                " != independent expectation " + std::to_string(expected);
        state.SkipWithError(msg.c_str());
        return;
    }

    // ---- timed region: read-only; history is never mutated ----
    for (auto _ : state) {
        benchmark::DoNotOptimize(query_dt);
        std::int64_t count = feature.compute(history, key, query_dt);
        benchmark::DoNotOptimize(count);
    }

    state.SetItemsProcessed(static_cast<std::int64_t>(state.iterations()));
    state.counters["history_size"] = benchmark::Counter(static_cast<double>(kTimestampCount));
    state.counters["window_s"] = benchmark::Counter(static_cast<double>(window_seconds));
    state.counters["count_in_window"] = benchmark::Counter(static_cast<double>(observed));
}

void BM_EntityHistory_Count1h(benchmark::State& state) {
    // Must cut the history: strictly between "nothing" and "everything".
    runWindowCountBenchmark(state, kWindow1hSeconds, 1, static_cast<std::int64_t>(kTimestampCount) - 1);
}

void BM_EntityHistory_Count24h(benchmark::State& state) {
    // Must see the whole 500-timestamp history.
    runWindowCountBenchmark(state, kWindow24hSeconds, static_cast<std::int64_t>(kTimestampCount),
                            static_cast<std::int64_t>(kTimestampCount));
}

// ---------------------------------------------------------------------------------------
// 4. Time since last transaction
// ---------------------------------------------------------------------------------------
void BM_TimeSinceLastTransaction(benchmark::State& state) {
    // ---- setup: not timed ----
    const ent::ProxyEntityKey key = makeKey();
    ent::EntityHistoryManager history;
    prefillTimestampHistory(history, key);
    const beh::TimeSinceEntityLastTxnFeature feature;
    std::int64_t query_dt = kTimestampQueryDt;

    const beh::TimeSinceEntityLastTxnFeature::Result probe = feature.compute(history, key, query_dt);
    if (!probe.entity_has_prior_txn || probe.time_since_entity_last_txn_seconds != kTimestampQueryOffset) {
        state.SkipWithError("time-since result is not (has prior, newest timestamp + offset)");
        return;
    }

    // ---- timed region ----
    for (auto _ : state) {
        benchmark::DoNotOptimize(query_dt);
        beh::TimeSinceEntityLastTxnFeature::Result result = feature.compute(history, key, query_dt);
        benchmark::DoNotOptimize(result);
    }

    state.SetItemsProcessed(static_cast<std::int64_t>(state.iterations()));
    state.counters["history_size"] = benchmark::Counter(static_cast<double>(kTimestampCount));
}

// ---------------------------------------------------------------------------------------
// 5. Prior-amount retrieval (allocation + copy + free are INSIDE the timed loop)
// ---------------------------------------------------------------------------------------
void BM_AmountHistory_PriorAmounts(benchmark::State& state) {
    const auto history_size = static_cast<std::size_t>(state.range(0));

    const ent::ProxyEntityKey key = makeKey();
    ent::EntityAmountHistory history;
    prefillAmountHistory(history, key, history_size);
    const std::int64_t query_dt = amountQueryDt(history_size);

    {
        const std::vector<double> probe = history.priorAmounts(key, query_dt);
        if (const char* error = checkPriorAmounts(probe, history_size)) {
            state.SkipWithError(error);
            return;
        }
    }

    for (auto _ : state) {
        benchmark::DoNotOptimize(query_dt);
        std::vector<double> priors = history.priorAmounts(key, query_dt);
        benchmark::DoNotOptimize(priors);
        benchmark::ClobberMemory();
    }

    state.SetItemsProcessed(static_cast<std::int64_t>(state.iterations()));
    const std::size_t returned_size = std::min(history_size, ent::EntityAmountHistory::kHist);

    state.counters["priors"] = benchmark::Counter(static_cast<double>(returned_size));
    state.counters["bytes_copied"] = benchmark::Counter(static_cast<double>(returned_size * sizeof(double)));

}

// ---------------------------------------------------------------------------------------
// 6. Z-score arithmetic only (vector prepared once, outside the loop)
// ---------------------------------------------------------------------------------------
void BM_AmountZscore_ArithmeticOnly(benchmark::State& state) {
    // ---- setup: not timed ----
    const ent::ProxyEntityKey key = makeKey();
    ent::EntityAmountHistory history;
    prefillAmountHistory(history, key, kHist);
    std::vector<double> priors = history.priorAmounts(key, amountQueryDt(kHist));
    double current_amount = kCurrentAmount;

    if (const char* error = checkPriorAmounts(priors, kHist)) {
        state.SkipWithError(error);
        return;
    }
    const beh::AmountZscoreResult probe = beh::computeAmountZscoreFromPriors(priors, current_amount);
    if (!probe.history_sufficient || !std::isfinite(probe.zscore)) {
        state.SkipWithError("arithmetic path did not produce a sufficient, finite z-score");
        return;
    }

    // ---- timed region: pure read of 500 doubles; no allocation, no copy ----
    for (auto _ : state) {
        benchmark::DoNotOptimize(current_amount);
        benchmark::DoNotOptimize(priors);  // contents may have changed as far as the optimizer knows
        beh::AmountZscoreResult result = beh::computeAmountZscoreFromPriors(priors, current_amount);
        benchmark::DoNotOptimize(result);
    }

    state.SetItemsProcessed(static_cast<std::int64_t>(state.iterations()));
    state.counters["priors"] = benchmark::Counter(static_cast<double>(priors.size()));
}

// ---------------------------------------------------------------------------------------
// 7. Z-score end to end (retrieval + allocation/copy + arithmetic)
// ---------------------------------------------------------------------------------------
void BM_AmountZscore_EndToEnd(benchmark::State& state) {
    // ---- setup: not timed ----
    const ent::ProxyEntityKey key = makeKey();
    ent::EntityAmountHistory history;
    prefillAmountHistory(history, key, kHist);
    std::int64_t query_dt = amountQueryDt(kHist);
    double current_amount = kCurrentAmount;

    const std::vector<double> priors = history.priorAmounts(key, query_dt);
    if (const char* error = checkPriorAmounts(priors, kHist)) {
        state.SkipWithError(error);
        return;
    }
    const beh::AmountZscoreResult via_priors = beh::computeAmountZscoreFromPriors(priors, current_amount);
    const beh::AmountZscoreResult probe =
        beh::computeAmountZscoreVsEntityHistory(history, key, query_dt, current_amount);
    if (!probe.history_sufficient || !std::isfinite(probe.zscore) ||
        std::fabs(probe.zscore - via_priors.zscore) > 1e-12 * std::max(1.0, std::fabs(via_priors.zscore))) {
        state.SkipWithError("end-to-end z-score is not sufficient/finite or disagrees with the arithmetic-only path");
        return;
    }

    // ---- timed region: priorAmounts (alloc + copy) + arithmetic + free, per iteration ----
    for (auto _ : state) {
        benchmark::DoNotOptimize(query_dt);
        benchmark::DoNotOptimize(current_amount);
        beh::AmountZscoreResult result =
            beh::computeAmountZscoreVsEntityHistory(history, key, query_dt, current_amount);
        benchmark::DoNotOptimize(result);
    }

    state.SetItemsProcessed(static_cast<std::int64_t>(state.iterations()));
    state.counters["priors"] = benchmark::Counter(static_cast<double>(priors.size()));
}

// ---------------------------------------------------------------------------------------
// 8. Frequency encoding, card1
// ---------------------------------------------------------------------------------------
constexpr std::int32_t kCard1Levels = 13'500;  // distinct card1 levels in the synthetic table
constexpr std::int32_t kCard1FirstValue = 1000;
constexpr std::int32_t kCard1ValueStride = 3;  // gaps between levels, so "unseen" values exist
constexpr std::size_t kQueryRingSize = 4096;
constexpr std::size_t kQueryRingMask = kQueryRingSize - 1;
static_assert((kQueryRingSize & kQueryRingMask) == 0, "ring size must be a power of two");

std::int32_t card1ValueOfLevel(std::int32_t level) {
    return kCard1FirstValue + kCard1ValueStride * level;
}

void BM_FrequencyEncoding_Card1(benchmark::State& state) {
    // ---- setup: not timed. The table must outlive every compute() call. ----
    using Table = rd::FrequencyTableProvider::FieldFrequencyTable;
    Table card1;
    card1.k = kCard1Levels;
    card1.counts.reserve(static_cast<std::size_t>(kCard1Levels));
    std::int64_t total_rows = 0;
    for (std::int32_t level = 0; level < kCard1Levels; ++level) {
        const std::int64_t count =
            1 + static_cast<std::int64_t>((static_cast<std::uint64_t>(level) * 2654435761ULL) % 60ULL);
        card1.counts.emplace(card1ValueOfLevel(level), count);
        total_rows += count;
    }
    // The other five fields are required by the constructor but not exercised here.
    const rd::FrequencyTableProvider table(
        "bench-components-freq-v1", total_rows, /*alpha=*/1.0, std::move(card1),
        Table{2, {{100, 10}, {101, 5}}}, Table{2, {{150, 10}, {185, 5}}}, Table{2, {{226, 10}, {224, 5}}},
        Table{2, {{300, 10}, {315, 5}}}, Table{2, {{87, 10}, {96, 5}}});
    const feat::FrequencyEncodingFeature feature(rd::FrequencyField::kCard1);

    // Pre-built, deterministic ring of query values (fixed-seed LCG): ~95% present, ~5% unseen.
    std::vector<std::int32_t> ring(kQueryRingSize);
    std::uint64_t x = 0x9E3779B97F4A7C15ULL;
    std::size_t hits = 0;
    for (std::size_t i = 0; i < kQueryRingSize; ++i) {
        x = x * 6364136223846793005ULL + 1442695040888963407ULL;
        const std::int32_t level = static_cast<std::int32_t>((x >> 33) % static_cast<std::uint64_t>(kCard1Levels));
        const bool unseen = (i % 20 == 0);
        ring[i] = card1ValueOfLevel(level) + (unseen ? 1 : 0);  // +1 is never a table value (stride 3)
        if (table.count(rd::FrequencyField::kCard1, ring[i]) > 0) ++hits;
    }
    const double hit_fraction = static_cast<double>(hits) / static_cast<double>(kQueryRingSize);
    // Slots with i % 20 == 0 hold a value that is never a table key (stride 3, offset +1); every
    // other slot holds a real level. So the hit count is exact, not approximate.
    const std::size_t expected_hits = kQueryRingSize - (kQueryRingSize + 19) / 20;

    if (hits != expected_hits) {
        state.SkipWithError("frequency query ring has an unexpected hit count");
        return;
    }
    const double probe = feature.compute(table, std::optional<std::int32_t>{ring[1]});
    if (!(probe > 0.0) || !std::isfinite(probe)) {
        state.SkipWithError("frequency encoding did not return a positive, finite rate");
        return;
    }

    std::size_t index = 0;

    // ---- timed region: one lookup + rate computation per iteration, varying the queried value ----
    for (auto _ : state) {
        std::optional<std::int32_t> value{ring[index & kQueryRingMask]};
        benchmark::DoNotOptimize(value);
        double rate = feature.compute(table, value);
        benchmark::DoNotOptimize(rate);
        ++index;
    }

    state.SetItemsProcessed(static_cast<std::int64_t>(state.iterations()));
    state.counters["table_levels"] = benchmark::Counter(static_cast<double>(kCard1Levels));
    state.counters["hit_fraction"] = benchmark::Counter(hit_fraction);
}

BENCHMARK(BM_ProxyEntityKey_Build)->Unit(benchmark::kNanosecond);
BENCHMARK(BM_EntityHistory_Count1h)->Unit(benchmark::kNanosecond);
BENCHMARK(BM_EntityHistory_Count24h)->Unit(benchmark::kNanosecond);
BENCHMARK(BM_TimeSinceLastTransaction)->Unit(benchmark::kNanosecond);
BENCHMARK(BM_AmountHistory_PriorAmounts)
    ->Arg(100)
    ->Arg(500)
    ->Arg(1000)
    ->Arg(5000)
    ->Unit(benchmark::kNanosecond);
BENCHMARK(BM_AmountZscore_ArithmeticOnly)->Unit(benchmark::kNanosecond);
BENCHMARK(BM_AmountZscore_EndToEnd)->Unit(benchmark::kNanosecond);
BENCHMARK(BM_FrequencyEncoding_Card1)->Unit(benchmark::kNanosecond);

}  // namespace

// Standard Google Benchmark entry sequence (so every --benchmark_* flag works), plus context
// entries that make the output self-describing for later comparison.
int main(int argc, char** argv) {
#ifdef NDEBUG
    benchmark::AddCustomContext("assertions", "disabled (NDEBUG)");
#else
    benchmark::AddCustomContext("assertions", "ENABLED (no NDEBUG) - not representative");
    std::fprintf(stderr,
                 "WARNING: bench_feature_components was built without NDEBUG; the feature_engine assert()s are "
                 "active and the numbers are not representative. Configure with -DCMAKE_BUILD_TYPE=Release.\n");
#endif
    benchmark::AddCustomContext("build_config", BENCH_BUILD_CONFIG);
#ifdef __VERSION__
    benchmark::AddCustomContext("compiler", __VERSION__);
#endif
    benchmark::AddCustomContext("k_hist", std::to_string(kHist));
    benchmark::AddCustomContext("timestamp_fixture",
                                "1 entity, 500 timestamps 120 s apart; query = newest + 60 s; expect 1h count 30, 24h count 500");
    benchmark::AddCustomContext("amount_fixture", "1 entity, exactly K_HIST amounts, distinct increasing dt, query after all");
    benchmark::AddCustomContext("frequency_fixture", "card1 table with 13500 levels; ring of 4096 values, ~95% present");
    benchmark::AddCustomContext("interpretation", "diagnostic component timings; NOT additive parts of the end-to-end figure");

    benchmark::Initialize(&argc, argv);
    if (benchmark::ReportUnrecognizedArguments(argc, argv)) {
        return 1;
    }
    benchmark::RunSpecifiedBenchmarks();
    benchmark::Shutdown();
    return 0;
}