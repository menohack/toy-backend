# One Dockerfile for every service: docker build --build-arg SERVICE=<name> .
# Stages: deps (toolchain + third-party libs, cached) -> build (one target) -> runtime (slim-ish).

FROM ubuntu:24.04 AS deps
ARG DEBIAN_FRONTEND=noninteractive
RUN apt-get update && apt-get install -y --no-install-recommends \
        build-essential cmake ninja-build pkg-config git ca-certificates \
        librdkafka-dev libpqxx-dev nlohmann-json3-dev libhiredis-dev \
        libmongoc-dev libbson-dev libssl-dev \
    && rm -rf /var/lib/apt/lists/*

# MongoDB C++ driver (not packaged for Ubuntu 24.04); built on the system C driver.
ARG MONGOCXX_VERSION=3.10.2
RUN git clone --depth 1 -b r${MONGOCXX_VERSION} https://github.com/mongodb/mongo-cxx-driver.git /tmp/mongocxx \
 && cmake -S /tmp/mongocxx -B /tmp/mongocxx/build -G Ninja \
        -DCMAKE_BUILD_TYPE=Release -DCMAKE_CXX_STANDARD=17 -DBUILD_SHARED_LIBS=ON \
        -DBUILD_VERSION=${MONGOCXX_VERSION} -DENABLE_TESTS=OFF -DBUILD_TESTING=OFF \
        -DCMAKE_INSTALL_PREFIX=/usr/local \
 && cmake --build /tmp/mongocxx/build && cmake --install /tmp/mongocxx/build \
 && rm -rf /tmp/mongocxx

# redis-plus-plus (not packaged); built on the system hiredis.
ARG REDISPP_VERSION=1.3.13
RUN git clone --depth 1 -b ${REDISPP_VERSION} https://github.com/sewenew/redis-plus-plus.git /tmp/redispp \
 && cmake -S /tmp/redispp -B /tmp/redispp/build -G Ninja \
        -DCMAKE_BUILD_TYPE=Release -DREDIS_PLUS_PLUS_CXX_STANDARD=17 \
        -DREDIS_PLUS_PLUS_BUILD_TEST=OFF -DREDIS_PLUS_PLUS_BUILD_STATIC=OFF \
        -DCMAKE_INSTALL_PREFIX=/usr/local \
 && cmake --build /tmp/redispp/build && cmake --install /tmp/redispp/build \
 && rm -rf /tmp/redispp \
 && ldconfig

# HTTP server for the gateway (M1), and the compilers: clang from LLVM's own archive, because Ubuntu's is
# older, and GCC 14, the first with -std=c++26, whose standard library clang uses too.
# Separate layer so the driver builds above stay cached.
ADD --checksum=sha256:8b2a587ffd672c4687e7581dad4b2f6c1bb2ad6b480cd9771ba2ff48e0b8c75d \
    https://apt.llvm.org/llvm-snapshot.gpg.key /etc/apt/keyrings/llvm.asc
RUN chmod 644 /etc/apt/keyrings/llvm.asc \
    && echo "deb [signed-by=/etc/apt/keyrings/llvm.asc] https://apt.llvm.org/noble/ llvm-toolchain-noble-23 main" \
        > /etc/apt/sources.list.d/llvm.list \
    && apt-get update && apt-get install -y --no-install-recommends libcpp-httplib-dev g++-14 clang-23 \
    && rm -rf /var/lib/apt/lists/*

FROM deps AS build
ARG SERVICE
# The other supported one is g++-14.
ARG COMPILER=clang++-23
WORKDIR /src
COPY CMakeLists.txt ./
COPY libs libs
COPY services services
COPY tools tools
# The build dir is a cache mount so rebuilds are incremental; copy the binary out of it.
# sharing=locked: compose builds services in parallel, and two builds writing one tree corrupt it.
# A build tree is tied to its compiler, so each compiler has its own, and to its checkout: ninja compares
# timestamps, so one tree shared by two checkouts would link one's objects into the other's binaries.
ARG BUILD_CACHE=toy-build
RUN --mount=type=cache,id=${BUILD_CACHE},target=/src/build,sharing=locked \
    cmake -S . -B build/${COMPILER} -G Ninja -DCMAKE_CXX_COMPILER=${COMPILER} -DCMAKE_BUILD_TYPE=RelWithDebInfo \
 && cmake --build build/${COMPILER} --target ${SERVICE} \
 && mkdir -p /out && cp build/${COMPILER}/bin/${SERVICE} /out/app

FROM ubuntu:24.04 AS runtime
ARG DEBIAN_FRONTEND=noninteractive
# The -dev packages pull in the matching runtime libs without hard-coding sonames.
RUN apt-get update && apt-get install -y --no-install-recommends \
        ca-certificates librdkafka-dev libpqxx-dev libhiredis-dev libmongoc-dev libcpp-httplib-dev \
    && rm -rf /var/lib/apt/lists/*
COPY --from=deps /usr/local/lib/ /usr/local/lib/
RUN ldconfig
COPY --from=build /out/app /usr/local/bin/app
ENTRYPOINT ["/usr/local/bin/app"]
