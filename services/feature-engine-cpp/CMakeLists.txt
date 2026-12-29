# D:\fraud-detection-platform\services\feature-engine-cpp\CMakeLists.txt
cmake_minimum_required(VERSION 3.14)

project(feature_engine_cpp LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

add_library(feature_engine STATIC
  src/entity/proxy_entity_key.cpp
  src/entity/entity_history_manager.cpp
  src/entity/entity_amount_history.cpp
  src/features/behavioral/amount_zscore_vs_entity_history.cpp
  src/features/behavioral/txn_count_recent_window.cpp
  src/features/behavioral/time_since_entity_last_txn.cpp
  src/reference_data/frequency_table_provider.cpp
  src/features/frequency_encoding.cpp
  src/pipeline/feature_pipeline.cpp
  src/transport/feature_codec.cpp
  src/transport/replay_processor.cpp
  src/reference_data/frequency_table_json.cpp
  src/reference_data/sha256.cpp
)

# OFF skips both the Google Benchmark download (cmake/Dependencies.cmake) and benchmarks/.
# No test depends on either.
option(FEATURE_ENGINE_WITH_BENCHMARKS "Fetch Google Benchmark and build the micro-benchmarks" ON)

include(cmake/Dependencies.cmake)

target_include_directories(feature_engine PUBLIC
  ${CMAKE_CURRENT_SOURCE_DIR}/include
)

# PRIVATE: no public header includes <nlohmann/json.hpp>.
target_link_libraries(feature_engine PRIVATE nlohmann_json::nlohmann_json)


enable_testing()
add_subdirectory(tests)
if(FEATURE_ENGINE_WITH_BENCHMARKS)
  add_subdirectory(benchmarks)
endif()
include(cmake/KafkaService.cmake)