# GoogleTest, fetched at configure time and pinned to a fixed release so
# builds are reproducible. Needed only by the unit tests.
include(FetchContent)

if(POLICY CMP0135)
  cmake_policy(SET CMP0135 NEW)  # use archive extraction time for URL downloads
endif()

FetchContent_Declare(
  googletest
  URL      https://github.com/google/googletest/archive/refs/tags/v1.14.0.tar.gz
  URL_HASH SHA256=8ad598c73ad796e0d8280b082cebd82a630d73e73cd3c70057938a6501bba5d7
)

# Do not install GoogleTest as part of this project's install step.
set(INSTALL_GTEST OFF CACHE BOOL "" FORCE)

FetchContent_MakeAvailable(googletest)

 set(INSTALL_GTEST OFF CACHE BOOL "" FORCE)
 
 FetchContent_MakeAvailable(googletest)

# nlohmann/json, pinned to v3.11.2 (the official release asset, SHA-256 checked).
# Header-only; needed only by the Python<->C++ parity test, which parses the
# golden-vector fixture.
FetchContent_Declare(
  nlohmann_json
  URL      https://github.com/nlohmann/json/releases/download/v3.11.2/json.tar.xz
  URL_HASH SHA256=8c4b26bf4b422252e13f332bc5e388ec0ab5c3443d24399acb675e68278d341f
)

# nlohmann/json 3.11.2's own CMakeLists.txt declares cmake_minimum_required(VERSION 3.1),
# which CMake >= 4.0 refuses to configure. CMAKE_POLICY_VERSION_MINIMUM (understood by
# CMake >= 3.31, simply ignored by older versions) lifts that floor for this one
# dependency; it is unset again immediately afterwards.
set(CMAKE_POLICY_VERSION_MINIMUM 3.10)
FetchContent_MakeAvailable(nlohmann_json)
unset(CMAKE_POLICY_VERSION_MINIMUM)