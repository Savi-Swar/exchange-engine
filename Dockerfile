# Build and run one exchange shard. Multi-stage: the runtime image carries only
# the server binary and the gRPC/protobuf shared libraries it links against.
FROM ubuntu:24.04 AS build
RUN apt-get update && DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends \
    build-essential cmake ninja-build pkg-config \
    libgrpc++-dev libprotobuf-dev protobuf-compiler protobuf-compiler-grpc \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /src
# Build-time knobs: scripts/ci-local.sh turns tests and -Werror on to reproduce
# the Linux GCC CI jobs; the shipped image keeps them off.
ARG EXCHANGE_WERROR=OFF
ARG EXCHANGE_BUILD_TESTS=OFF
ARG JOBS=2
COPY CMakeLists.txt .
COPY proto proto
COPY src src
COPY sdk/cpp sdk/cpp
COPY tests tests
COPY fixtures fixtures
RUN cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Release \
      -DEXCHANGE_BUILD_TESTS=${EXCHANGE_BUILD_TESTS} -DEXCHANGE_BUILD_GRPC=ON -DEXCHANGE_WERROR=${EXCHANGE_WERROR} \
    && if [ "${EXCHANGE_BUILD_TESTS}" = "ON" ]; then cmake --build build -j${JOBS}; \
       else cmake --build build -j${JOBS} --target exchange_server replay; fi


# scripts/ci-local.sh only: the grpc-build job's Python suites against this Linux
# build, so the gRPC Ubuntu ships (1.51) is exercised before a push, not only the
# Mac's Homebrew gRPC. Python 3.12 is Ubuntu 24.04's own.
FROM build AS pytest
RUN apt-get update && DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends \
    python3 python3-venv \
    && rm -rf /var/lib/apt/lists/*
COPY --from=ghcr.io/astral-sh/uv:0.13.10 /uv /usr/local/bin/uv
ENV UV_PYTHON=python3 UV_PYTHON_DOWNLOADS=never UV_LINK_MODE=copy
COPY sdk/python sdk/python
COPY tools tools
RUN cd tools && uv sync --frozen && cd ../sdk/python && uv sync --frozen

FROM ubuntu:24.04
RUN apt-get update && DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends \
    libgrpc++1.51t64 libprotobuf32t64 \
    && rm -rf /var/lib/apt/lists/* \
    && useradd -r -u 10001 exchange && mkdir -p /data && chown exchange /data
COPY --from=build /src/build/src/server/exchange_server /usr/local/bin/
COPY --from=build /src/build/src/replay/replay /usr/local/bin/
USER exchange
EXPOSE 50051
ENTRYPOINT ["exchange_server"]
CMD ["--port", "50051", "--shard", "0", "--shards", "1", "--symbols", "24", "--log-dir", "/data"]
