# Kafka transport, service executable and Kafka-backed tests.
# Included from the root CMakeLists.txt AFTER add_subdirectory(tests).
#
# Needs librdkafka and its C++ API (rdkafka++). Everything that talks to Kafka lives in
# feature_engine_kafka so the base library, benchmarks and the existing tests never depend on it.

option(FEATURE_ENGINE_WITH_KAFKA "Build the Kafka transport, feature_engine_service and Kafka tests" ON)
if(NOT FEATURE_ENGINE_WITH_KAFKA)
  message(STATUS "Kafka transport disabled (FEATURE_ENGINE_WITH_KAFKA=OFF)")
  return()
endif()

# Discovery, in order. Each route must yield FE_KAFKA_LIBS = targets/libraries for rdkafka++ + rdkafka.
#   1. librdkafka's own CMake package (RdKafkaConfig.cmake). If the package is found but one of its
#      dependencies is not, QUIET makes this route fail silently and we fall through.
#   2. pkg-config (rdkafka.pc / rdkafka++.pc), e.g. Debian/Ubuntu and MSYS2.
#   3. Plain find_path/find_library, which honours CMAKE_PREFIX_PATH (e.g. C:/msys64/ucrt64).
set(FE_KAFKA_LIBS "")
set(FE_KAFKA_ROUTE "")

find_package(RdKafka CONFIG QUIET)
if(TARGET RdKafka::rdkafka++ AND TARGET RdKafka::rdkafka)
  set(FE_KAFKA_LIBS RdKafka::rdkafka++ RdKafka::rdkafka)
  set(FE_KAFKA_ROUTE "CMake package (RdKafka_DIR=${RdKafka_DIR})")
endif()

if(NOT FE_KAFKA_LIBS)
  find_package(PkgConfig QUIET)
  if(PKG_CONFIG_FOUND)
    pkg_check_modules(RDKAFKA QUIET IMPORTED_TARGET rdkafka++ rdkafka)
    if(RDKAFKA_FOUND)
      set(FE_KAFKA_LIBS PkgConfig::RDKAFKA)
      # With several modules, RDKAFKA_VERSION is empty; the per-module variable carries it.
      set(FE_KAFKA_ROUTE "pkg-config (rdkafka++ ${RDKAFKA_rdkafka++_VERSION})")
    endif()
  endif()
endif()

if(NOT FE_KAFKA_LIBS)
  find_path(FE_RDKAFKA_INCLUDE_DIR librdkafka/rdkafkacpp.h)
  find_library(FE_RDKAFKA_LIB     NAMES rdkafka)
  find_library(FE_RDKAFKACPP_LIB  NAMES rdkafka++)
  if(FE_RDKAFKA_INCLUDE_DIR AND FE_RDKAFKA_LIB AND FE_RDKAFKACPP_LIB)
    add_library(fe_rdkafka_manual INTERFACE)
    target_include_directories(fe_rdkafka_manual SYSTEM INTERFACE "${FE_RDKAFKA_INCLUDE_DIR}")
    target_link_libraries(fe_rdkafka_manual INTERFACE "${FE_RDKAFKACPP_LIB}" "${FE_RDKAFKA_LIB}")
    set(FE_KAFKA_LIBS fe_rdkafka_manual)
    set(FE_KAFKA_ROUTE "find_library (${FE_RDKAFKACPP_LIB})")
  endif()
endif()

if(NOT FE_KAFKA_LIBS)
  message(FATAL_ERROR
    "librdkafka (with the C++ API, rdkafka++) was not found.\n"
    "  MSYS2 UCRT64:  pacman -S mingw-w64-ucrt-x86_64-librdkafka mingw-w64-ucrt-x86_64-pkgconf\n"
    "                 and, if CMake is not the MSYS2 one, pass -DCMAKE_PREFIX_PATH=C:/msys64/ucrt64\n"
    "  Debian/Ubuntu: apt install librdkafka-dev\n"
    "  Or configure with -DFEATURE_ENGINE_WITH_KAFKA=OFF to build without the Kafka transport.")
endif()
message(STATUS "Kafka transport: librdkafka via ${FE_KAFKA_ROUTE}")

# Windows/MinGW: <librdkafka/rdkafka.h> pulls in <winsock2.h> (and so <windows.h>), which defines
# min/max macros unless NOMINMAX is set, and its own lean-and-mean guard is misspelled
# (WIN32_MEAN_AND_LEAN). Define both for every target that includes an rdkafka header.
function(fe_kafka_windows_defs target)
  if(WIN32)
    target_compile_definitions(${target} PRIVATE NOMINMAX WIN32_LEAN_AND_MEAN)
  endif()
endfunction()

# Imported targets are directory-scoped, so Threads::Threads must be looked up here as well
# (same reason as in benchmarks/CMakeLists.txt). The mock-broker test uses std::thread.
find_package(Threads REQUIRED)

add_library(feature_engine_kafka STATIC
  src/transport/kafka_consumer.cpp
  src/transport/kafka_producer.cpp
  src/transport/consumer_loop.cpp
)
target_link_libraries(feature_engine_kafka
  PUBLIC  feature_engine
  PRIVATE ${FE_KAFKA_LIBS} Threads::Threads)
fe_kafka_windows_defs(feature_engine_kafka)

add_executable(feature_engine_service src/app/feature_engine_service.cpp)
target_link_libraries(feature_engine_service PRIVATE feature_engine_kafka)

# Integration test against librdkafka's in-process mock broker: no external Kafka needed.
add_executable(test_consumer_loop_mock_kafka tests/integration/test_consumer_loop_mock_kafka.cpp)
target_link_libraries(test_consumer_loop_mock_kafka
  PRIVATE feature_engine_kafka GTest::gtest_main nlohmann_json::nlohmann_json
          ${FE_KAFKA_LIBS} Threads::Threads)
fe_kafka_windows_defs(test_consumer_loop_mock_kafka)
add_test(NAME test_consumer_loop_mock_kafka COMMAND test_consumer_loop_mock_kafka)
# Windows: librdkafka.dll / librdkafka++.dll (and their own DLLs) are found via PATH, not rpath.
# Run ctest from a shell where C:\msys64\ucrt64\bin is on PATH, or the test dies at load time
# with 0xC0000135 (STATUS_DLL_NOT_FOUND) before main().
