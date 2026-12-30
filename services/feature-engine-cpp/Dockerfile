# Feature engine, linux/amd64. Build from the REPOSITORY ROOT (the root .dockerignore applies):
#   docker build -f services/feature-engine-cpp/Dockerfile -t fraud-feature-engine .
# The `build` stage is also the test image: docker build --target build, then run ctest in it.
# This is not the audited V1 Windows binary: the parity claims for that build do not carry over.
ARG BASE_IMAGE=ubuntu:24.04@sha256:541f4bc68ba6724c7bbf055e3f8e9fd1be134f690a5521a22e7904249ed82f09

FROM ${BASE_IMAGE} AS build
RUN apt-get update \
 && apt-get install -y --no-install-recommends ca-certificates cmake g++ ninja-build pkg-config librdkafka-dev \
 && rm -rf /var/lib/apt/lists/*
WORKDIR /src
COPY services/feature-engine-cpp/ ./
# Configure downloads GoogleTest and nlohmann/json (SHA-256 pinned in cmake/Dependencies.cmake).
RUN cmake -S . -B /build -G Ninja -DCMAKE_BUILD_TYPE=Release -DFEATURE_ENGINE_WITH_BENCHMARKS=OFF \
 && cmake --build /build --parallel

FROM ${BASE_IMAGE} AS runtime
RUN apt-get update \
 && apt-get install -y --no-install-recommends librdkafka++1 \
 && rm -rf /var/lib/apt/lists/*
COPY --from=build /build/feature_engine_service /usr/local/bin/feature_engine_service
# The frequency table is mounted at run time; it is never part of the image.
USER 10001:10001
ENTRYPOINT ["/usr/local/bin/feature_engine_service"]
