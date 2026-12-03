# Build and run one exchange shard. Multi-stage: the runtime image carries only
# the server binary and the gRPC/protobuf shared libraries it links against.
FROM ubuntu:24.04 AS build
RUN apt-get update && DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends \
    build-essential cmake ninja-build pkg-config \
    libgrpc++-dev libprotobuf-dev protobuf-compiler protobuf-compiler-grpc \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /src
COPY CMakeLists.txt .
COPY proto proto
COPY src src
COPY sdk/cpp sdk/cpp
RUN cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Release \
      -DEXCHANGE_BUILD_TESTS=OFF -DEXCHANGE_BUILD_GRPC=ON -DEXCHANGE_WERROR=OFF \
    && cmake --build build --target exchange_server replay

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
