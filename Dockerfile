# ==============================================================================
# Stage 1: Builder (Ubuntu 24.04 + CMake/Ninja + AMQP-CPP + Release build)
# ==============================================================================
FROM ubuntu:24.04 AS builder

ENV DEBIAN_FRONTEND=noninteractive

RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential \
    ca-certificates \
    cmake \
    git \
    libhiredis-dev \
    libssl-dev \
    ninja-build \
    && rm -rf /var/lib/apt/lists/*

# Build and install AMQP-CPP v4.3.26 (matching CI configuration)
RUN git clone --depth 1 --branch v4.3.26 https://github.com/CopernicaMarketingSoftware/AMQP-CPP.git /tmp/AMQP-CPP \
    && cmake -S /tmp/AMQP-CPP -B /tmp/AMQP-CPP/build -G Ninja \
        -DCMAKE_POLICY_VERSION_MINIMUM=3.5 \
        -DCMAKE_BUILD_TYPE=Release \
        -DAMQP-CPP_BUILD_SHARED=OFF \
        -DAMQP-CPP_LINUX_TCP=ON \
    && cmake --build /tmp/AMQP-CPP/build --parallel \
    && cmake --install /tmp/AMQP-CPP/build \
    && rm -rf /tmp/AMQP-CPP

WORKDIR /src
COPY CMakeLists.txt ./
COPY src/ ./src/
COPY tests/ ./tests/
COPY bench/ ./bench/

RUN cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Release \
    && cmake --build build --target notification_engine engine_loadtest --parallel

# ==============================================================================
# Stage 2: Runtime (Minimal Ubuntu 24.04 with runtime shared libraries only)
# ==============================================================================
FROM ubuntu:24.04 AS runtime

ENV DEBIAN_FRONTEND=noninteractive

RUN apt-get update && apt-get install -y --no-install-recommends \
    libhiredis1.1.0 \
    libssl3t64 \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

COPY --from=builder /src/build/notification_engine /app/notification_engine
COPY --from=builder /src/build/engine_loadtest /app/engine_loadtest

EXPOSE 9090

CMD ["/app/engine_loadtest", "--scenario", "all", "--duration", "300", "--metrics-port", "9090"]
