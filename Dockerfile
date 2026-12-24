# One Dockerfile for every service: docker build --build-arg SERVICE=<name> .
# Stages: base (pinned Ubuntu) -> deps (toolchain + third-party libs, cached) -> build (one target)
# -> runtime (slim-ish).

FROM ubuntu:24.04@sha256:541f4bc68ba6724c7bbf055e3f8e9fd1be134f690a5521a22e7904249ed82f09 AS base
ARG DEBIAN_FRONTEND=noninteractive
# Every package comes from Ubuntu's archive as it was at this time. The live archive deletes a version when
# it publishes the next, so a pinned one would stop installing, and a pin does not cover dependencies.
# To upgrade, move the time and then the versions below that apt no longer finds.
ARG SNAPSHOT=20261224T000000Z
ARG CA_CERTIFICATES=20261130ubuntu0.24.04.1
# The snapshot archive is HTTPS only and the base image trusts no authority, so the first certificates
# come from the package itself, checked by hash.
ADD --checksum=sha256:6feae1120bdccd6ed2c8895b965f83868e6d9bbe02ea95a37c1546ac86608364 \
    https://snapshot.ubuntu.com/ubuntu/${SNAPSHOT}/pool/main/c/ca-certificates/ca-certificates_${CA_CERTIFICATES}_all.deb \
    /tmp/ca-certificates.deb
RUN dpkg -x /tmp/ca-certificates.deb /tmp/ca \
    && mkdir -p /etc/ssl/certs \
    && cat /tmp/ca/usr/share/ca-certificates/mozilla/*.crt > /etc/ssl/certs/ca-certificates.crt \
    && sed -i "s#^URIs: .*#URIs: https://snapshot.ubuntu.com/ubuntu/${SNAPSHOT}/#" /etc/apt/sources.list.d/ubuntu.sources \
    && apt-get update --error-on=any \
    && apt-get install -y --no-install-recommends ca-certificates=${CA_CERTIFICATES} \
    && rm -rf /var/lib/apt/lists/* /tmp/ca /tmp/ca-certificates.deb

# Clang from LLVM's release archive, because Ubuntu's is older and LLVM's apt repository keeps only its
# latest build. The archive is x86-64 only; for another architecture take that one's archive.
FROM base AS llvm
RUN apt-get update --error-on=any && apt-get install -y --no-install-recommends zstd=1.5.5+dfsg2-2ubuntu0.1 \
    && rm -rf /var/lib/apt/lists/*
ADD --checksum=sha256:d14d3b1a4aa77813d489e79ea27c9dd8f9d560f6be416ece307dffaf8e3a4c0b \
    https://github.com/llvm/llvm-project/releases/download/llvmorg-23.1.8/LLVM-23.1.8-Linux-X64.tar.zst /tmp/llvm.tar.zst
# Only the compiler and its own headers: the whole archive unpacks to 12 GB.
RUN mkdir /opt/llvm \
    && tar -I 'zstd --long=30' -xf /tmp/llvm.tar.zst -C /opt/llvm --strip-components=1 --no-same-owner --wildcards \
        '*/bin/clang' '*/bin/clang++' '*/bin/clang-23' '*/lib/clang/23/include'

FROM base AS deps
RUN apt-get update --error-on=any && apt-get install -y --no-install-recommends \
        build-essential=12.10ubuntu1 cmake=3.28.3-1build7 ninja-build=1.11.1-2 pkg-config=1.8.1-2build1 \
        librdkafka-dev=2.3.0-1build2 libpqxx-dev=7.8.1-2.1build1 nlohmann-json3-dev=3.11.3-1 \
        libhiredis-dev=1.2.0-6ubuntu3 libmongoc-dev=1.26.0-1.1ubuntu2 libbson-dev=1.26.0-1.1ubuntu2 \
        libssl-dev=3.0.13-0ubuntu3.18 \
    && rm -rf /var/lib/apt/lists/*

# MongoDB C++ driver (not packaged for Ubuntu 24.04); built on the system C driver.
# The commit is what tag r${MONGOCXX_VERSION} names: a tag can be moved.
ARG MONGOCXX_VERSION=3.10.2
ADD https://github.com/mongodb/mongo-cxx-driver.git#3166bdb49b717ce1bc30f46cc2b274ab1de7005b /tmp/mongocxx
RUN cmake -S /tmp/mongocxx -B /tmp/mongocxx/build -G Ninja \
        -DCMAKE_BUILD_TYPE=Release -DCMAKE_CXX_STANDARD=17 -DBUILD_SHARED_LIBS=ON \
        -DBUILD_VERSION=${MONGOCXX_VERSION} -DENABLE_TESTS=OFF -DBUILD_TESTING=OFF \
        -DCMAKE_INSTALL_PREFIX=/usr/local \
 && cmake --build /tmp/mongocxx/build && cmake --install /tmp/mongocxx/build \
 && rm -rf /tmp/mongocxx

# redis-plus-plus 1.3.13 (not packaged); built on the system hiredis.
ADD https://github.com/sewenew/redis-plus-plus.git#3257aa87ca2591f0ede5d6293c47f47c6e0828bd /tmp/redispp
RUN cmake -S /tmp/redispp -B /tmp/redispp/build -G Ninja \
        -DCMAKE_BUILD_TYPE=Release -DREDIS_PLUS_PLUS_CXX_STANDARD=17 \
        -DREDIS_PLUS_PLUS_BUILD_TEST=OFF -DREDIS_PLUS_PLUS_BUILD_STATIC=OFF \
        -DCMAKE_INSTALL_PREFIX=/usr/local \
 && cmake --build /tmp/redispp/build && cmake --install /tmp/redispp/build \
 && rm -rf /tmp/redispp \
 && ldconfig

# HTTP server for the gateway (M1), and the compilers: clang, and GCC 14, the first with -std=c++26, whose
# standard library clang uses too. Separate layer so the driver builds above stay cached.
RUN apt-get update --error-on=any && apt-get install -y --no-install-recommends \
        libcpp-httplib-dev=0.14.3+ds-1.1build2 g++-14=14.2.0-4ubuntu2~24.04.2 \
    && rm -rf /var/lib/apt/lists/*
COPY --from=llvm /opt/llvm /opt/llvm
RUN ln -s /opt/llvm/bin/clang++ /usr/local/bin/clang++-23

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

FROM base AS runtime
# The -dev packages pull in the matching runtime libs without hard-coding sonames.
RUN apt-get update --error-on=any && apt-get install -y --no-install-recommends \
        librdkafka-dev=2.3.0-1build2 libpqxx-dev=7.8.1-2.1build1 libhiredis-dev=1.2.0-6ubuntu3 \
        libmongoc-dev=1.26.0-1.1ubuntu2 libcpp-httplib-dev=0.14.3+ds-1.1build2 \
    && rm -rf /var/lib/apt/lists/*
COPY --from=deps /usr/local/lib/ /usr/local/lib/
RUN ldconfig
COPY --from=build /out/app /usr/local/bin/app
ENTRYPOINT ["/usr/local/bin/app"]
