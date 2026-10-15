# Micro-benchmarks (Google Benchmark, fetched in cmake/Dependencies.cmake).
#
# Deliberately NOT registered with CTest: a benchmark measures, it does not pass or fail,
# so the unit-test baseline (tests/) stays exactly as it was. Run the executable directly,
# built with -DCMAKE_BUILD_TYPE=Release.

# benchmark::benchmark links Threads::Threads privately inside its own directory scope;
# imported targets are directory-scoped, so look it up here as well and link it explicitly.
find_package(Threads REQUIRED)

add_executable(bench_amount_zscore bench_amount_zscore.cpp)
target_link_libraries(bench_amount_zscore PRIVATE
  feature_engine
  benchmark::benchmark
  Threads::Threads)

# Recorded in the benchmark's output context so results are traceable to a build configuration.
target_compile_definitions(bench_amount_zscore PRIVATE
  BENCH_BUILD_CONFIG="$<CONFIG>")

add_executable(bench_feature_pipeline bench_feature_pipeline.cpp)
target_link_libraries(bench_feature_pipeline PRIVATE
  feature_engine
  benchmark::benchmark
  Threads::Threads)

target_compile_definitions(bench_feature_pipeline PRIVATE
  BENCH_BUILD_CONFIG="$<CONFIG>")

add_executable(bench_feature_components bench_feature_components.cpp)
target_link_libraries(bench_feature_components PRIVATE
  feature_engine
  benchmark::benchmark
  Threads::Threads)

target_compile_definitions(bench_feature_components PRIVATE
  BENCH_BUILD_CONFIG="$<CONFIG>")