// End-to-end benchmark of the production FeaturePipeline::process() under an ESTABLISHED-HISTORY
// workload.
//
// One benchmark is registered:
//
//   BM_FeaturePipeline_Process_SteadyState
//     Times exactly one call of
//         feature_engine::pipeline::FeaturePipeline::process(const RawTransaction&)
//     i.e. everything the production path does for one transaction:
//         validation, proxy-entity-key construction, txn_count_1h / txn_count_24h,
//         time-since-last-txn, six frequency-encoding lookups, amount z-score over the entity's
//         K_HIST priors, FeatureVector assembly (including the returned-by-value copy), and
//         BOTH history updates (EntityHistoryManager and EntityAmountHistory).
//     NOT timed: building the frequency table, building the transaction pattern, the warm-up,
//     the workload-validity checks, and the writes of the benchmark's own loop bookkeeping
//     beyond the one store of `dt` into the pre-built transaction.
//
// ---- Workload ---------------------------------------------------------------------------
//  * 10 distinct entities (distinct ProxyEntityKeys). Four of them have one null key component
//    (card2 / card3 / card5 / addr1), so the locked null-placeholder paths are exercised;
//    addr2 (not part of the key) is null on 1 transaction in 7 and takes three values, one of
//    which is absent from the frequency table, so the "unseen value" path is exercised too.
//  * The entity of each transaction comes from a fixed-seed integer LCG (no <random>), baked
//    into a pre-built pattern of kPatternSize transactions that is cycled. Amounts are finite,
//    deterministic, and have non-zero variance within each entity.
//  * transaction_dt advances by exactly kStepSeconds per transaction across the WHOLE stream
//    (strictly increasing, so no equal timestamps: ties are not exercised here). With 10
//    entities picked about uniformly, one entity sees a transaction roughly every
//    10 * kStepSeconds = 300 s, so a 1 h window holds ~12 priors and a 24 h window ~288 priors.
//    These are recorded as counters (avg_count_1h / avg_count_24h), measured, not assumed.
//
// ---- State / history-growth strategy -----------------------------------------------------
//  Retention policies, from the store headers (they are NOT the same):
//    EntityHistoryManager : per-entity timestamps pruned by AGE to the trailing 24 h.
//    EntityAmountHistory  : per-entity amounts bounded by COUNT, K_HIST (+ any trailing tie run).
//    Neither evicts entities, but this workload only ever has 10.
//  With a constant arrival rate both stores therefore reach a bounded steady state, so ONE
//  pipeline per benchmark invocation is enough and no reset/PauseTiming is needed:
//    1. A fresh FeaturePipeline is built inside the benchmark function (no static/global state;
//       every repetition, and every calibration run Google Benchmark does, starts from empty).
//    2. kWarmupTxns transactions are processed BEFORE the timed loop (not timed). The warm-up
//       spans several days of stream time, so the 24 h pruning is already in steady state, and
//       every entity has far more than K_HIST transactions, so every amount history is full.
//    3. The timed loop continues the same stream (dt keeps increasing, entity pattern keeps
//       cycling), so history conditions stay comparable from the first timed call to the last.
//  Timestamps are int64 and advance 30 s per call: overflow would need ~3e17 iterations.
//
// ---- What this does NOT measure ----------------------------------------------------------
//  Cold start / growing history, tie runs, many entities, concurrency, I/O, JSON, or any latency
//  DISTRIBUTION. The reported figure is the mean wall/CPU time per process() call over
//  `iterations` calls on the machine that produced it. It is not p95/p99 latency, and it is not
//  a service-level number. frequency_table_version and transaction ids are short enough for the
//  small-string optimization, so no heap allocation comes from string copies; the returned
//  FeatureVector is consumed with DoNotOptimize.
//
// Standard Google Benchmark CLI applies, e.g.:
//   ./bench_feature_pipeline --benchmark_min_time=1s --benchmark_repetitions=10
//                            --benchmark_report_aggregates_only=true   (same command line)

#include <benchmark/benchmark.h>

#include <array>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <optional>
#include <string>
#include <vector>

#include "feature_engine/entity/entity_amount_history.hpp"
#include "feature_engine/entity/entity_history_manager.hpp"
#include "feature_engine/pipeline/feature_pipeline.hpp"
#include "feature_engine/reference_data/frequency_table_provider.hpp"
#include "feature_engine/vector/feature_vector.hpp"

namespace ent = feature_engine::entity;
namespace fpipe = feature_engine::pipeline;
namespace rd = feature_engine::reference_data;
namespace vec = feature_engine::vector;

#ifndef BENCH_BUILD_CONFIG
#define BENCH_BUILD_CONFIG "unknown"
#endif

namespace {

constexpr std::size_t kEntities = 10;
constexpr std::size_t kHist = ent::EntityAmountHistory::kHist;  // 500 (single source of truth)
constexpr std::int64_t kWindow24hSeconds = ent::EntityHistoryManager::kMaxRetainedWindowSeconds;

constexpr std::int64_t kBaseDt = 1'000'000;  // dt of the first transaction of the stream
constexpr std::int64_t kStepSeconds = 30;    // dt increment per transaction, whole stream

// Power-of-two pattern so the timed loop indexes with a mask (no modulo, no generator state).
constexpr std::size_t kPatternSize = 4096;
constexpr std::size_t kPatternMask = kPatternSize - 1;
static_assert((kPatternSize & kPatternMask) == 0, "pattern size must be a power of two");

constexpr std::size_t kWarmupTxns = 20'000;  // not timed
constexpr std::size_t kTailTxns = 2'000;     // last part of the warm-up, used for metadata/checks
static_assert(kTailTxns < kWarmupTxns, "tail must fit inside the warm-up");
// Warm-up must cover well over 24 h of stream time so the age-pruned store is in steady state.
static_assert(static_cast<std::int64_t>(kWarmupTxns) * kStepSeconds >= 2 * kWindow24hSeconds,
              "warm-up must span at least two retention windows");

// Every entity must have at least this many recorded transactions before timing starts
// (2 * K_HIST leaves a margin over the K_HIST needed for a full amount history).
constexpr std::size_t kMinWarmupTxnsPerEntity = 2 * kHist;

// ---------------------------------------------------------------------------------------
// Fixtures (built outside the timed region)
// ---------------------------------------------------------------------------------------
struct EntitySpec {
    std::int32_t card1;
    std::optional<std::int32_t> card2, card3, card5, addr1;
};

// Fixed entity table. Entities 3, 5, 7, 9 each have exactly one null key component.
const std::array<EntitySpec, kEntities> kEntitySpecs = {{
    {1000, 100, 150, 226, 300},
    {1001, 101, 150, 226, 315},
    {1002, 102, 185, 224, 325},
    {1003, std::nullopt, 150, 226, 300},
    {1004, 104, 117, 166, 299},
    {1005, 105, std::nullopt, 226, 310},
    {1006, 106, 150, 226, 330},
    {1007, 107, 185, std::nullopt, 325},
    {1008, 108, 117, 166, 305},
    {1009, 109, 150, 226, std::nullopt},
}};

constexpr std::int32_t kAddr2Values[3] = {87, 96, 60};  // 60 is deliberately NOT in the table

// Synthetic frequency table built only through the public constructor. The values are made up
// for this benchmark; counts only need to be plausible, since lookups cost the same regardless.
// It deliberately leaves some pattern values out (card1 1009, addr2 60) and includes the locked
// null placeholders for card2/card3/card5/addr1, so both lookup outcomes occur in the stream.
rd::FrequencyTableProvider makeFrequencyTable() {
    using T = rd::FrequencyTableProvider::FieldFrequencyTable;
    T card1{9, {{1000, 9000}, {1001, 8000}, {1002, 7000}, {1003, 6000}, {1004, 5000},
                {1005, 4000}, {1006, 3000}, {1007, 2000}, {1008, 1000}}};
    T card2{10, {{100, 9000}, {101, 8000}, {102, 7000}, {104, 6000}, {105, 5000},
                 {106, 4000}, {107, 3000}, {108, 2000}, {109, 1000}, {ent::kCard2NullPlaceholder, 800}}};
    T card3{4, {{150, 60000}, {185, 12000}, {117, 9000}, {ent::kCard3NullPlaceholder, 500}}};
    T card5{4, {{226, 60000}, {224, 12000}, {166, 9000}, {ent::kCard5NullPlaceholder, 400}}};
    T addr1{8, {{300, 20000}, {315, 15000}, {325, 9000}, {299, 5000}, {310, 3000},
                {330, 2000}, {305, 1000}, {ent::kAddr1NullPlaceholder, 11000}}};
    T addr2{2, {{87, 90000}, {96, 4000}}};
    return rd::FrequencyTableProvider("bench-freq-v1", /*n_train_rows=*/100'000, /*alpha=*/1.0,
                                      std::move(card1), std::move(card2), std::move(card3),
                                      std::move(card5), std::move(addr1), std::move(addr2));
}

struct Pattern {
    std::vector<fpipe::RawTransaction> txns;       // dt is overwritten per call, everything else fixed
    std::vector<std::uint8_t> entity_of_slot;     // entity index of each slot (for the warm-up checks)
};

// Deterministic: fixed-seed 64-bit LCG (Knuth MMIX constants), high bits used for the pick.
Pattern makePattern() {
    Pattern p;
    p.txns.resize(kPatternSize);
    p.entity_of_slot.resize(kPatternSize);

    std::uint64_t x = 0x9E3779B97F4A7C15ULL;
    for (std::size_t i = 0; i < kPatternSize; ++i) {
        x = x * 6364136223846793005ULL + 1442695040888963407ULL;
        const std::size_t e = static_cast<std::size_t>((x >> 33) % kEntities);
        const EntitySpec& s = kEntitySpecs[e];

        fpipe::RawTransaction& t = p.txns[i];
        t.id = "t" + std::to_string(i);  // <= 5 chars: small-string optimization
        t.dt = 0;                        // set per call
        // Finite, deterministic, non-degenerate; scale differs per entity (about 5 .. 500).
        t.amount = (5.0 + static_cast<double>((i * 7919u) % 9973u) / 100.0) *
                   (1.0 + static_cast<double>(e));
        t.card1 = s.card1;
        t.card2 = s.card2;
        t.card3 = s.card3;
        t.card5 = s.card5;
        t.addr1 = s.addr1;
        t.addr2 = (i % 7 == 0) ? std::optional<std::int32_t>{}
                               : std::optional<std::int32_t>{kAddr2Values[i % 3]};
        p.entity_of_slot[i] = static_cast<std::uint8_t>(e);
    }
    return p;
}

// ---------------------------------------------------------------------------------------
// Benchmark
// ---------------------------------------------------------------------------------------
void BM_FeaturePipeline_Process_SteadyState(benchmark::State& state) {
    // ---- setup: not timed. Everything here is local to this invocation. ----
    // The table must outlive the pipeline (it is held by reference); declared first.
    const rd::FrequencyTableProvider table = makeFrequencyTable();
    fpipe::FeaturePipeline pipeline(table);
    Pattern pattern = makePattern();

    std::int64_t dt = kBaseDt;
    std::size_t index = 0;

    // ---- warm-up: not timed (it runs before the timed loop below starts the clock) ----
    std::array<std::size_t, kEntities> per_entity_txns{};
    bool tail_ok = true;
    double tail_sum_1h = 0.0;
    double tail_sum_24h = 0.0;
    for (std::size_t n = 0; n < kWarmupTxns; ++n, ++index, dt += kStepSeconds) {
        const std::size_t slot = index & kPatternMask;
        fpipe::RawTransaction& txn = pattern.txns[slot];
        txn.dt = dt;
        const vec::FeatureVector v = pipeline.process(txn);
        ++per_entity_txns[pattern.entity_of_slot[slot]];
        if (n >= kWarmupTxns - kTailTxns) {
            tail_ok = tail_ok && v.entity_has_prior_txn && v.entity_amount_history_sufficient;
            tail_sum_1h += static_cast<double>(v.txn_count_1h);
            tail_sum_24h += static_cast<double>(v.txn_count_24h);
        }
    }

    // Workload-validity guard: refuse to report a number for a workload that is not the
    // established-history case (e.g. a cold or partly filled history).
    std::size_t min_txns_per_entity = per_entity_txns[0];
    for (std::size_t c : per_entity_txns) {
        if (c < min_txns_per_entity) min_txns_per_entity = c;
    }
    if (min_txns_per_entity < kMinWarmupTxnsPerEntity) {
        state.SkipWithError("warm-up left at least one entity with fewer than 2*K_HIST transactions");
        return;
    }
    if (!tail_ok) {
        state.SkipWithError("warm-up tail contained a transaction without a prior or without a sufficient z-score");
        return;
    }
    const double avg_count_1h = tail_sum_1h / static_cast<double>(kTailTxns);
    const double avg_count_24h = tail_sum_24h / static_cast<double>(kTailTxns);
    if (!(avg_count_1h > 0.0) || !(avg_count_24h > avg_count_1h)) {
        state.SkipWithError("windows are not populated as intended (expected 0 < avg 1h count < avg 24h count)");
        return;
    }

    // ---- timed region: one production process() call per iteration ----
    // Every call gets a valid transaction: finite amount, dt strictly greater than the previous
    // call's. Only `dt` is written into the pre-built transaction before the call.
    for (auto _ : state) {
        fpipe::RawTransaction& txn = pattern.txns[index & kPatternMask];
        txn.dt = dt;
        benchmark::DoNotOptimize(txn);
        vec::FeatureVector result = pipeline.process(txn);
        benchmark::DoNotOptimize(result);
        dt += kStepSeconds;
        ++index;
    }

    state.SetItemsProcessed(static_cast<std::int64_t>(state.iterations()));
    // Constant workload metadata (not scaled by iterations).
    state.counters["entities"] = benchmark::Counter(static_cast<double>(kEntities));
    state.counters["k_hist"] = benchmark::Counter(static_cast<double>(kHist));
    state.counters["warmup_txns"] = benchmark::Counter(static_cast<double>(kWarmupTxns));
    state.counters["min_txns_per_entity"] =
        benchmark::Counter(static_cast<double>(min_txns_per_entity));
    state.counters["avg_count_1h"] = benchmark::Counter(avg_count_1h);
    state.counters["avg_count_24h"] = benchmark::Counter(avg_count_24h);
    state.counters["dt_step_s"] = benchmark::Counter(static_cast<double>(kStepSeconds));
}

BENCHMARK(BM_FeaturePipeline_Process_SteadyState)->Unit(benchmark::kNanosecond);

}  // namespace

// Standard Google Benchmark entry sequence (so every --benchmark_* flag works), plus context
// entries that make the JSON/console output self-describing for later comparison.
int main(int argc, char** argv) {
#ifdef NDEBUG
    benchmark::AddCustomContext("assertions", "disabled (NDEBUG)");
#else
    benchmark::AddCustomContext("assertions", "ENABLED (no NDEBUG) - not representative");
    std::fprintf(stderr,
                 "WARNING: bench_feature_pipeline was built without NDEBUG; the feature_engine assert()s are "
                 "active and the numbers are not representative. Configure with -DCMAKE_BUILD_TYPE=Release.\n");
#endif
    benchmark::AddCustomContext("build_config", BENCH_BUILD_CONFIG);
#ifdef __VERSION__
    benchmark::AddCustomContext("compiler", __VERSION__);
#endif
    benchmark::AddCustomContext("k_hist", std::to_string(kHist));
    benchmark::AddCustomContext(
        "workload",
        "10 entities, established history (K_HIST priors each, 24h window in steady state), "
        "strictly increasing dt (30 s/txn), deterministic pre-built pattern, one pipeline per run");
    benchmark::AddCustomContext("timed_section", "FeaturePipeline::process() only: features + both history updates");

    benchmark::Initialize(&argc, argv);
    if (benchmark::ReportUnrecognizedArguments(argc, argv)) {
        return 1;
    }
    benchmark::RunSpecifiedBenchmarks();
    benchmark::Shutdown();
    return 0;
}