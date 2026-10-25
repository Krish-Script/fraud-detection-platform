# D:\fraud-detection-platform\services\feature-engine-cpp\tests\CMakeLists.txt
# One executable per test source, each linked against the feature_engine
# library and GoogleTest (gtest_main supplies main()), and registered with
# CTest under the same name as its executable.
function(add_feature_engine_test test_name test_source)
  add_executable(${test_name} ${test_source})
  target_link_libraries(${test_name} PRIVATE feature_engine GTest::gtest_main)
  add_test(NAME ${test_name} COMMAND ${test_name})
endfunction()

add_feature_engine_test(test_proxy_entity_key
  unit/entity/test_proxy_entity_key.cpp)

add_feature_engine_test(test_entity_history_manager
  unit/entity/test_entity_history_manager.cpp)

add_feature_engine_test(test_txn_count_recent_window
  unit/behavioral/test_txn_count_recent_window.cpp)

add_feature_engine_test(test_time_since_entity_last_txn
  unit/behavioral/test_time_since_entity_last_txn.cpp)

add_feature_engine_test(test_amount_zscore_vs_entity_history
  unit/behavioral/test_amount_zscore_vs_entity_history.cpp)

add_feature_engine_test(test_frequency_encoding
  unit/test_frequency_encoding.cpp)

add_feature_engine_test(test_feature_pipeline
  unit/pipeline/test_feature_pipeline.cpp)

add_feature_engine_test(test_feature_codec
  unit/transport/test_feature_codec.cpp)

# Python <-> C++ parity test.
add_feature_engine_test(test_python_cpp_parity
  parity/test_python_cpp_parity.cpp)

target_link_libraries(test_python_cpp_parity
  PRIVATE nlohmann_json::nlohmann_json)

target_compile_definitions(test_python_cpp_parity PRIVATE
  PARITY_GOLDEN_VECTORS_PATH="${CMAKE_CURRENT_SOURCE_DIR}/parity/golden_vectors.json")

target_link_libraries(test_feature_codec
  PRIVATE nlohmann_json::nlohmann_json)

add_feature_engine_test(test_replay_processor
  unit/transport/test_replay_processor.cpp)
target_link_libraries(test_replay_processor PRIVATE nlohmann_json::nlohmann_json)

add_feature_engine_test(test_frequency_table_json
  unit/reference_data/test_frequency_table_json.cpp)
target_link_libraries(test_frequency_table_json PRIVATE nlohmann_json::nlohmann_json)