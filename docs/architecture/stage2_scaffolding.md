# Stage 2 Scaffolding — C++ Feature Engine & Java Gateway

Status: **SUPERSEDED (historical record).** Updated at Milestone 9.

This described the initial skeleton and is kept unchanged below, apart from the "Superseded" notes.
Do not use it as a description of the current code. For current state see the root `README.md`, the
service READMEs, `inter_service_data_contract.md` and `m9_v1_scope.md`.

Original status line: skeleton only. No Kafka consumers/producers, no feature logic, no Spring controllers/services. Every file below is either an empty stub, a comment-only header, or a build-tool config file.

---

## 1. Directory Trees

> **Superseded:** the trees are the planned skeleton, not the current layout. The replay simulator now lives in the gateway's `replay/` package. The C++ `mongo_writer` is out of V1 (contract §5.5) and its source file is empty.

### 1.1 C++ Real-Time Feature Engine

```
services/feature-engine-cpp/
├── CMakeLists.txt
├── vcpkg.json
├── README.md
├── docs/
│   └── OPEN_QUESTIONS.md              # entity-key validity, frozen-vs-online, encoding form
├── cmake/
│   └── Dependencies.cmake
├── include/
│   └── feature_engine/
│       ├── version.hpp
│       ├── config/
│       │   └── engine_config.hpp
│       ├── entity/
│       │   └── proxy_entity_key.hpp   # card1+card2+card3+card5+addr1 — marked UNVALIDATED
│       ├── vector/
│       │   └── feature_vector.hpp     # schema intentionally empty — no wire format defined yet
│       ├── features/
│       │   ├── identity_presence.hpp  # has_identity_info — well-defined, safe to stub
│       │   ├── frequency_encoding.hpp # card1/2/3/5, addr1/2 — form (count/rate/smoothed) TBD
│       │   └── behavioral/
│       │       ├── amount_zscore_vs_entity_history.hpp   # BLOCKED — entity-key feasibility
│       │       ├── txn_count_recent_window.hpp           # BLOCKED — entity-key feasibility
│       │       └── time_since_entity_last_txn.hpp        # BLOCKED — entity-key feasibility
│       ├── reference_data/
│       │   └── frequency_table_provider.hpp   # neutral interface — frozen vs online UNDECIDED
│       └── transport/
│           ├── kafka_consumer.hpp     # interface stub only, no impl
│           └── mongo_writer.hpp       # interface stub only, no impl
├── src/
│   ├── config/engine_config.cpp
│   ├── entity/proxy_entity_key.cpp
│   ├── features/identity_presence.cpp
│   ├── features/frequency_encoding.cpp
│   ├── features/behavioral/amount_zscore_vs_entity_history.cpp
│   ├── features/behavioral/txn_count_recent_window.cpp
│   ├── features/behavioral/time_since_entity_last_txn.cpp
│   ├── reference_data/frequency_table_provider.cpp
│   └── transport/kafka_consumer.cpp
│   └── transport/mongo_writer.cpp
├── tests/
│   ├── CMakeLists.txt
│   ├── unit/
│   │   ├── test_identity_presence.cpp
│   │   ├── test_frequency_encoding.cpp
│   │   └── behavioral/
│   │       ├── test_amount_zscore_vs_entity_history.cpp
│   │       ├── test_txn_count_recent_window.cpp
│   │       └── test_time_since_entity_last_txn.cpp
│   └── parity/
│       └── README.md    # shared Python/C++ reference cases land here per contract §E
└── scripts/
    └── build.ps1
```

Note: no `synthetic_carriers/` directory. `ProductCD` / `card_type` / identity-based
drift carriers (contract §B) belong to the offline drift-injection procedure
(Python `training/`), not the live scoring path. Say the word if that's wrong.

### 1.2 Java / Spring Boot Gateway

```
services/transaction-gateway-java/
├── pom.xml
├── README.md
├── .gitignore
├── src/
│   ├── main/
│   │   ├── java/com/frauddetection/gateway/
│   │   │   ├── GatewayApplication.java
│   │   │   ├── config/
│   │   │   │   ├── KafkaConfig.java
│   │   │   │   ├── MongoConfig.java
│   │   │   │   └── package-info.java
│   │   │   ├── api/
│   │   │   │   └── package-info.java       # controllers deferred
│   │   │   ├── domain/
│   │   │   │   └── package-info.java       # no model classes — schema not yet defined anywhere
│   │   │   ├── orchestration/
│   │   │   │   └── package-info.java       # decision logic deferred
│   │   │   ├── kafka/
│   │   │   │   └── producer/
│   │   │   │       └── package-info.java   # producer deferred
│   │   │   └── persistence/
│   │   │       └── mongo/
│   │   │           └── package-info.java   # repositories deferred
│   │   └── resources/
│   │       ├── application.yml
│   │       ├── application-local.yml
│   │       └── logback-spring.xml
│   └── test/
│       └── java/com/frauddetection/gateway/
│           ├── config/
│           ├── api/
│           ├── orchestration/
│           └── kafka/producer/
```

Note: the replay simulator (feeds the Java service per the locked V1 diagram) is
deliberately **not** placed here. Whether it's a subpackage of this service or a
standalone script is an open decision I haven't made for you — it wasn't part of
this turn's ask.

---

## 2. Local Scaffolding Commands (PowerShell)

> **Superseded:** do not run these. `New-Item -ItemType File -Force` overwrites existing files with empty ones.

### 2.1 C++ tree

```powershell
$root = "services/feature-engine-cpp"

$dirs = @(
    "$root/docs",
    "$root/cmake",
    "$root/include/feature_engine/config",
    "$root/include/feature_engine/entity",
    "$root/include/feature_engine/vector",
    "$root/include/feature_engine/features/behavioral",
    "$root/include/feature_engine/reference_data",
    "$root/include/feature_engine/transport",
    "$root/src/config",
    "$root/src/entity",
    "$root/src/features/behavioral",
    "$root/src/reference_data",
    "$root/src/transport",
    "$root/tests/unit/behavioral",
    "$root/tests/parity",
    "$root/scripts"
)
$dirs | ForEach-Object { New-Item -ItemType Directory -Force -Path $_ | Out-Null }

$files = @(
    "$root/CMakeLists.txt",
    "$root/vcpkg.json",
    "$root/README.md",
    "$root/docs/OPEN_QUESTIONS.md",
    "$root/cmake/Dependencies.cmake",
    "$root/include/feature_engine/version.hpp",
    "$root/include/feature_engine/config/engine_config.hpp",
    "$root/include/feature_engine/entity/proxy_entity_key.hpp",
    "$root/include/feature_engine/vector/feature_vector.hpp",
    "$root/include/feature_engine/features/identity_presence.hpp",
    "$root/include/feature_engine/features/frequency_encoding.hpp",
    "$root/include/feature_engine/features/behavioral/amount_zscore_vs_entity_history.hpp",
    "$root/include/feature_engine/features/behavioral/txn_count_recent_window.hpp",
    "$root/include/feature_engine/features/behavioral/time_since_entity_last_txn.hpp",
    "$root/include/feature_engine/reference_data/frequency_table_provider.hpp",
    "$root/include/feature_engine/transport/kafka_consumer.hpp",
    "$root/include/feature_engine/transport/mongo_writer.hpp",
    "$root/src/config/engine_config.cpp",
    "$root/src/entity/proxy_entity_key.cpp",
    "$root/src/features/identity_presence.cpp",
    "$root/src/features/frequency_encoding.cpp",
    "$root/src/features/behavioral/amount_zscore_vs_entity_history.cpp",
    "$root/src/features/behavioral/txn_count_recent_window.cpp",
    "$root/src/features/behavioral/time_since_entity_last_txn.cpp",
    "$root/src/reference_data/frequency_table_provider.cpp",
    "$root/src/transport/kafka_consumer.cpp",
    "$root/src/transport/mongo_writer.cpp",
    "$root/tests/CMakeLists.txt",
    "$root/tests/unit/test_identity_presence.cpp",
    "$root/tests/unit/test_frequency_encoding.cpp",
    "$root/tests/unit/behavioral/test_amount_zscore_vs_entity_history.cpp",
    "$root/tests/unit/behavioral/test_txn_count_recent_window.cpp",
    "$root/tests/unit/behavioral/test_time_since_entity_last_txn.cpp",
    "$root/tests/parity/README.md",
    "$root/scripts/build.ps1"
)
$files | ForEach-Object { New-Item -ItemType File -Force -Path $_ | Out-Null }
```

### 2.2 Java tree

```powershell
$root = "services/transaction-gateway-java"
$base = "$root/src/main/java/com/frauddetection/gateway"
$testBase = "$root/src/test/java/com/frauddetection/gateway"

$dirs = @(
    "$base/config", "$base/api", "$base/domain", "$base/orchestration",
    "$base/kafka/producer", "$base/persistence/mongo",
    "$root/src/main/resources",
    "$testBase/config", "$testBase/api", "$testBase/orchestration", "$testBase/kafka/producer"
)
$dirs | ForEach-Object { New-Item -ItemType Directory -Force -Path $_ | Out-Null }

$files = @(
    "$root/pom.xml", "$root/README.md", "$root/.gitignore",
    "$base/GatewayApplication.java",
    "$base/config/KafkaConfig.java", "$base/config/MongoConfig.java", "$base/config/package-info.java",
    "$base/api/package-info.java",
    "$base/domain/package-info.java",
    "$base/orchestration/package-info.java",
    "$base/kafka/producer/package-info.java",
    "$base/persistence/mongo/package-info.java",
    "$root/src/main/resources/application.yml",
    "$root/src/main/resources/application-local.yml",
    "$root/src/main/resources/logback-spring.xml"
)
$files | ForEach-Object { New-Item -ItemType File -Force -Path $_ | Out-Null }
```

---

## 3. C++ Build Scaffolding

> **Superseded:** dependencies are not managed by vcpkg (`vcpkg.json` is empty). CMake fetches GoogleTest (not Catch2), nlohmann/json and Google Benchmark, and finds an installed librdkafka. No MongoDB driver is used. The wire format is JSON.

**Dependency management:** vcpkg, manifest mode (`vcpkg.json`), since this is a Windows dev machine and vcpkg integrates cleanly with CMake + MSVC/Ninja without requiring WSL. [Likely] this is the lowest-friction choice for your environment; Conan is a reasonable alternative if you already use it elsewhere.

**Required external dependencies (for later implementation, listed now so the build config is real from day one):**
- `librdkafka` (Kafka client — C API; a C++ wrapper like `cppkafka` is optional)
- `mongo-cxx-driver` (MongoDB — pulls in `bsoncxx`/`mongocxx`)
- `nlohmann-json` (only if the wire format ends up JSON — **not yet decided**, see gap noted above)
- `catch2` (test framework, test-scope only)

**`vcpkg.json`:**
```json
{
  "name": "feature-engine-cpp",
  "version": "0.1.0",
  "dependencies": [
    "rdkafka",
    "mongo-cxx-driver",
    "nlohmann-json",
    "catch2"
  ]
}
```

**`CMakeLists.txt` responsibilities:**
- Set minimum CMake version (≥ 3.21 for good vcpkg manifest support) and C++ standard (C++20 — [Guessing] fine given no legacy constraint stated; confirm you don't need C++17 for a specific dependency's ABI).
- Declare project, enable vcpkg toolchain via `CMAKE_TOOLCHAIN_FILE`.
- Define a static/shared library target `feature_engine_core` built from everything under `src/`, with `include/` as its public include directory.
- Define a thin executable target `feature_engine_app` that links `feature_engine_core` (empty `main.cpp` for now — not listed above, add when you start Kafka wiring).
- `find_package()` calls for `RdKafka`, `mongocxx`, `bsoncxx`, `nlohmann_json`.
- `add_subdirectory(tests)`, gated behind a `BUILD_TESTS` option (default ON).
- No feature logic, no Kafka/Mongo calls — this file must configure and build successfully with all-stub `.cpp` files, which is the actual acceptance test for "scaffolding is correct."

**`tests/CMakeLists.txt` responsibilities:**
- `find_package(Catch2 REQUIRED)`.
- One test executable per logical group (`unit_tests`, `parity_tests`) or one per file — your call, not contract-constrained.
- Register with CTest (`catch_discover_tests` or `add_test`).

Source/include/test layout mirrors 1:1 (`include/feature_engine/X/Y.hpp` ↔ `src/X/Y.cpp` ↔ `tests/unit/X/test_Y.cpp`) so parity with the Python reference implementation (contract §E) is traceable file-by-file later.

---

## 4. Java / Spring Boot Scaffolding

> **Superseded:** the gateway has no `spring-boot-starter-web`, validation or actuator, uses `mongodb-driver-sync` instead of Spring Data MongoDB, and has no REST controllers. See `pom.xml`.

**`pom.xml` dependency list:**
- `spring-boot-starter-web` — REST API surface
- `spring-boot-starter-data-mongodb` — persistence
- `spring-kafka` — producer (consumer, if any, lives here too)
- `spring-boot-starter-validation`
- `spring-boot-starter-actuator` — basic health/liveness only; this is not Prometheus/Grafana and doesn't violate the V1/V2 infra exclusion
- `spring-boot-starter-test` (test scope)
- `spring-kafka-test` (test scope)
- `org.testcontainers:mongodb`, `org.testcontainers:kafka` (test scope) — for integration tests against real Kafka/Mongo without hand-rolled infra
- `lombok` (optional, provided scope) — your call on whether you want it; it's not load-bearing for anything above

[Guessing] I'm not pinning exact version numbers (Spring Boot BOM version, Java target) since I have no verified-current figure to give you and fabricating one would violate the no-fabricated-facts constraint. Pull the current stable Spring Boot 3.x parent version from Maven Central when you fill this in.

**Package structure** (mirrors the tree above): `config`, `api`, `domain`, `orchestration`, `kafka.producer`, `persistence.mongo`. Each empty package gets a `package-info.java` instead of a placeholder class, specifically so no field or method signature gets invented before the data contract exists.

**Test structure:** mirrors `main` 1:1 under `src/test/java`, empty except for the directories — no test classes yet, since there's nothing to test.

**Configuration/resource files:**
- `application.yml` — shared config skeleton (empty sections for `spring.kafka`, `spring.data.mongodb`, `server.port`), no real values yet.
- `application-local.yml` — local-only overrides for Docker Compose service hostnames, once Compose exists.
- `logback-spring.xml` — standard console appender, nothing fraud-specific.

---

## 5. Service Boundaries

> **Superseded:** the feature vector format is defined by the inter-service contract. Java's transaction API is deferred to V2 (`m9_v1_scope.md` §2). V1 persists one collection, `scored_transactions`.

**C++ Feature Engine owns:**
- Point-in-time feature computation (frequency encoding; behavioral features once the entity-key question is resolved; identity presence)
- Consuming `transaction.events`, producing a feature vector for the Python inference service (format still undefined — see gap above)
- Applying whatever reference-data strategy (frozen table / online count) gets decided

**C++ must NOT contain:**
- Fraud decision/business logic (Java, per locked architecture)
- Model inference (Python)
- Synthetic drift injection (Python `training/`, offline)
- The transaction API or system of record (Java + Mongo)

**Java Gateway owns:**
- Transaction ingestion (API + eventual replay feed)
- Publishing to `transaction.events`
- Orchestration of the request path end to end
- The fraud decision layer itself (thresholding/business rules — this is *why* the single-service V1 design exists; don't let decision logic drift into C++ or Python)
- MongoDB persistence of transactions, predictions, decisions

**Java must NOT contain:**
- Feature computation (C++ — parity requirement in contract §E depends on this staying in exactly one place)
- Model inference
- Frequency-table fitting (Python `training/`, offline)
