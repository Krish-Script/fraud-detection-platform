// Micro-benchmark for amount_zscore_vs_entity_history under a FULL-HISTORY workload
// (EntityAmountHistory holding exactly K_HIST = 500 strictly-prior amounts for the entity).
//
// Two operations are measured separately; the history is never mutated inside the read loop.
//
//  1. BM_AmountZscore_Read_FullHistory   (primary measurement)
//       Times exactly one call of
//           beh::computeAmountZscoreVsEntityHistory(history, key, transaction_dt, current_amount)
//       i.e. the production read path:
//         - EntityAmountHistory::priorAmounts: entity hash lookup, scan back over equal/later
//           timestamps (none here), one heap-allocated std::vector<double> holding the 500
//           prior amounts, copied oldest -> newest, returned by value;
//         - computeAmountZscoreFromPriors: min/max pass, sum pass, squared-deviation pass,
//           one sqrt, one division.
//       NOT timed: key construction, the other features (counts, time-since, frequency
//       encoding), FeatureVector assembly, and any recording of the transaction.
//
//  2. BM_AmountHistory_Record_FullHistory
//       Times exactly one EntityAmountHistory::recordTransaction(key, dt, amount) into a history
//       that is already full. dt advances by a fixed step on every call, so there are never
//       equal timestamps (no tie run) and the store stays in its steady state: K_HIST + 1
//       entries, one deque push_back plus one pop_front per call.
//
// Everything else (object construction, history pre-fill, the amount table, workload-validity
// checks) happens before the timed loop. All inputs are deterministic; there is no RNG.
//
// What this does NOT measure: many entities (the history map holds ONE entity, so the lookup
// and the data are cache-warm), concurrency, or the surrounding pipeline. Treat the numbers as a
// component micro-benchmark on the machine that produced them, never as an end-to-end latency.
//
// Standard Google Benchmark CLI applies, e.g.:
//   ./bench_amount_zscore --benchmark_min_time=1s --benchmark_repetitions=10 \
//                         --benchmark_report_aggregates_only=true

#include <benchmark/benchmark.h>

#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <string>
#include <vector>

#include "feature_engine/entity/entity_amount_history.hpp"
#include "feature_engine/entity/proxy_entity_key.hpp"
#include "feature_engine/features/behavioral/amount_zscore_vs_entity_history.hpp"

namespace ent = feature_engine::entity;
namespace beh = feature_engine::features::behavioral;

#ifndef BENCH_BUILD_CONFIG
#define BENCH_BUILD_CONFIG "unknown"
#endif

namespace {

constexpr std::size_t kHist = ent::EntityAmountHistory::kHist;  // 500 (single source of truth)
constexpr std::int64_t kBaseDt = 1'000'000;                      // dt of the oldest prior
constexpr std::int64_t kStepSeconds = 60;                        // strictly increasing, no ties
constexpr double kCurrentAmount = 150.0;

// dt of the first transaction AFTER the pre-filled history (strictly later than every prior).
constexpr std::int64_t kNextDt = kBaseDt + kStepSeconds * static_cast<std::int64_t>(kHist);

// Power-of-two ring of deterministic amounts for the record benchmark: indexing with a mask
// keeps the timed loop free of modulo/division and of any generator state.
constexpr std::size_t kAmountRingSize = 4096;
constexpr std::size_t kAmountRingMask = kAmountRingSize - 1;
static_assert((kAmountRingSize & kAmountRingMask) == 0, "ring size must be a power of two");

// Deterministic, non-degenerate (non-zero variance) amounts, 10.00 .. 109.72.
double amountFor(std::size_t i) {
    return 10.0 + static_cast<double>((i * 7919u) % 9973u) / 100.0;
}

ent::ProxyEntityKey makeKey() {
    // Same entity shape the parity fixtures use; built through the public factory.
    return ent::buildProxyEntityKey(1000, 100, 150, 226, 300).key;
}

// Fills the history with exactly kHist strictly-prior transactions at distinct, increasing dt.
void prefillFullHistory(ent::EntityAmountHistory& history, const ent::ProxyEntityKey& key) {
    for (std::size_t i = 0; i < kHist; ++i) {
        history.recordTransaction(key, kBaseDt + kStepSeconds * static_cast<std::int64_t>(i),
                                  amountFor(i));
    }
}

// ---------------------------------------------------------------------------------------
// 1. Read / compute path (primary measurement)
// ---------------------------------------------------------------------------------------
void BM_AmountZscore_Read_FullHistory(benchmark::State& state) {
    // ---- setup: not timed ----
    const ent::ProxyEntityKey key = makeKey();
    ent::EntityAmountHistory history;
    prefillFullHistory(history, key);

    std::int64_t transaction_dt = kNextDt;  // non-const lvalues so DoNotOptimize accepts them
    double current_amount = kCurrentAmount;

    // Workload-validity guard: refuse to report a number for a degenerate workload
    // (e.g. a fallback path that returns early without touching 500 priors).
    const std::size_t priors = history.priorAmounts(key, transaction_dt).size();
    const beh::AmountZscoreResult probe =
        beh::computeAmountZscoreVsEntityHistory(history, key, transaction_dt, current_amount);
    if (priors != kHist || !probe.history_sufficient) {
        state.SkipWithError("workload is not the full-history path (expected K_HIST priors and a sufficient result)");
        return;
    }

    // ---- timed region: one feature read/compute per iteration; history is never mutated ----
    for (auto _ : state) {
        benchmark::DoNotOptimize(transaction_dt);
        benchmark::DoNotOptimize(current_amount);
        beh::AmountZscoreResult result =
            beh::computeAmountZscoreVsEntityHistory(history, key, transaction_dt, current_amount);
        benchmark::DoNotOptimize(result);
    }

    state.SetItemsProcessed(static_cast<std::int64_t>(state.iterations()));
    state.counters["priors"] = benchmark::Counter(static_cast<double>(priors));
}

// ---------------------------------------------------------------------------------------
// 2. Record / update path into an already-full history
// ---------------------------------------------------------------------------------------
void BM_AmountHistory_Record_FullHistory(benchmark::State& state) {
    // ---- setup: not timed ----
    const ent::ProxyEntityKey key = makeKey();
    ent::EntityAmountHistory history;
    prefillFullHistory(history, key);

    std::vector<double> amounts(kAmountRingSize);
    for (std::size_t i = 0; i < kAmountRingSize; ++i) {
        amounts[i] = amountFor(kHist + i);  // continue the deterministic sequence
    }

    std::int64_t dt = kNextDt;
    std::size_t index = 0;

    if (history.priorAmounts(key, dt).size() != kHist) {
        state.SkipWithError("history is not full before the timed loop");
        return;
    }

    // ---- timed region: one recordTransaction per iteration, dt strictly increasing ----
    for (auto _ : state) {
        history.recordTransaction(key, dt, amounts[index & kAmountRingMask]);
        benchmark::ClobberMemory();  // the store must really happen; do not let it be elided
        dt += kStepSeconds;
        ++index;
    }

    // ---- post-check: not timed. The steady state must still be exactly K_HIST priors. ----
    if (history.priorAmounts(key, dt).size() != kHist) {
        state.SkipWithError("history left the full steady state during the run");
        return;
    }
    state.SetItemsProcessed(static_cast<std::int64_t>(state.iterations()));
}

BENCHMARK(BM_AmountZscore_Read_FullHistory)->Unit(benchmark::kNanosecond);
BENCHMARK(BM_AmountHistory_Record_FullHistory)->Unit(benchmark::kNanosecond);

}  // namespace

// Standard Google Benchmark entry sequence (so every --benchmark_* flag works), plus a few
// context entries that make the JSON/console output self-describing for later comparison.
int main(int argc, char** argv) {
#ifdef NDEBUG
    benchmark::AddCustomContext("assertions", "disabled (NDEBUG)");
#else
    benchmark::AddCustomContext("assertions", "ENABLED (no NDEBUG) - not representative");
    std::fprintf(stderr,
                 "WARNING: bench_amount_zscore was built without NDEBUG; the feature_engine assert()s are "
                 "active and the numbers are not representative. Configure with -DCMAKE_BUILD_TYPE=Release.\n");
#endif
    benchmark::AddCustomContext("build_config", BENCH_BUILD_CONFIG);
#ifdef __VERSION__
    benchmark::AddCustomContext("compiler", __VERSION__);
#endif
    benchmark::AddCustomContext("k_hist", std::to_string(kHist));
    benchmark::AddCustomContext("workload", "single entity, full history (K_HIST priors), distinct increasing dt");

    benchmark::Initialize(&argc, argv);
    if (benchmark::ReportUnrecognizedArguments(argc, argv)) {
        return 1;
    }
    benchmark::RunSpecifiedBenchmarks();
    benchmark::Shutdown();
    return 0;
}