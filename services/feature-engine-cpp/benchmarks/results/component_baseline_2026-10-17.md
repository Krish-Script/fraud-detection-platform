# Component Benchmark Baseline — 2026-10-17

## Environment
- Build: Release
- Compiler: GCC 16.2.0 (MSYS2 UCRT64)
- History size: 500 prior amounts
- Benchmark repetitions: 10
- Minimum time: 2s per repetition
- Assertions: disabled (NDEBUG)

## Results

| Benchmark | Median CPU time | CPU-time CV |
|---|---:|---:|
| BM_AmountHistory_PriorAmounts/500 | 617 ns | 3.07% |
| BM_AmountZscore_ArithmeticOnly | 859 ns | 1.04% |
| BM_AmountZscore_EndToEnd | 1587 ns | 2.17% |

## Interpretation
- These are component-level diagnostic measurements, not additive pipeline components.
- PriorAmounts includes retrieval, allocation, copying, and vector destruction.
- ArithmeticOnly uses a pre-created vector of 500 prior amounts.
- EndToEnd includes retrieval and Z-score calculation.
- No production source was changed for these measurements.
- The preserved full-pipeline baseline remains separate:
  BM_FeaturePipeline_Process_SteadyState median CPU time = 1650.390551 ns.

## Historical comparison
The earlier priorAmounts baseline recorded 543 ns median CPU time.
The current result is higher, but differences in measurement conditions and
remaining run-to-run variation mean this is not sufficient evidence of a regression.
