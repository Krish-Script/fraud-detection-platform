# Feature Pipeline Steady-State Baseline

**Date:** 2026-10-17
**Build directory:** `build-profile`
**Benchmark:** `BM_FeaturePipeline_Process_SteadyState`

## Results

| Metric | Result |
|---|---:|
| Repetitions | 15 |
| Median CPU time | 1,650.39 ns |
| Mean CPU time | 1,652.81 ns |
| CPU-time standard deviation | 25.76 ns |
| CPU-time coefficient of variation | 1.56% |
| Median wall time | 1,646.46 ns |
| Wall-time coefficient of variation | 1.68% |
| Fastest CPU repetition | 1,623.19 ns |
| Slowest CPU repetition | 1,713.87 ns |

## Configuration

- GCC 16.2.0
- Release configuration
- `-O3 -DNDEBUG -g -gdwarf-4 -fno-omit-frame-pointer`
- 10 entities, 500 retained history entries
- 20,000 warm-up transactions
- Timed section: `FeaturePipeline::process()` including feature computation and both history updates

## Assessment

The 15 repetitions were stable, with CPU-time CV of 1.56%. The median is consistent with earlier repeatable `build-profile` runs around 1,617–1,669 ns.

This is the current profiling-build baseline. The previous run with a median of 4,799 ns and CV of 31.9% is retained as an anomalous, noisy result and is not used as the baseline.

**Reproducibility note:** Git commit and working-tree status were not captured because Git was unavailable in the MSYS2 Bash environment. The benchmark executable SHA-256 was recorded in the run log; retain the original text and JSON files alongside this report.
