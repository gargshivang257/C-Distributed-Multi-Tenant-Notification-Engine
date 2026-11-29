# C++20 Distributed Multi-Tenant Notification Engine

[![CI](https://github.com/gargshivang257/C-Distributed-Multi-Tenant-Notification-Engine/actions/workflows/ci.yml/badge.svg)](https://github.com/gargshivang257/C-Distributed-Multi-Tenant-Notification-Engine/actions/workflows/ci.yml)
![C++20](https://img.shields.io/badge/C%2B%2B-20-blue.svg)
![License](https://img.shields.io/badge/license-MIT-green.svg)

A high-throughput, fault-tolerant C++20 notification delivery engine built for multi-tenant workloads. Engineered with lock-free work-stealing queues, zero-allocation hot paths, sharded Redis idempotency, per-tenant noisy-neighbor isolation, circuit breakers, and Prometheus observability—verified across 23 unit/stress suites under **ASan, TSan, and UBSan**.

---

## Architecture

```mermaid
flowchart LR
    A[Incoming Notification] --> B[Per-Tenant Rate Limiter<br/>alignas64 Token Buckets + Global Ceiling]
    B -->|Throttled| X1[Drop / 429]
    B -->|Allowed| C[Idempotency Engine<br/>SHA-256 + 8-Conn Redis Pool + LRU Fallback]
    C -->|Duplicate| X2[Deduplicated]
    C -->|Unique| D[Routing Agent<br/>Zero-Copy string_view]
    D --> E{Queue Depth < 80%?}
    E -->|No| X3[Backpressure Shedding<br/>backpressure_drops_total]
    E -->|Yes| F[Lock-Free Work-Stealing Deques<br/>alignas64 Ring Buffers]
    F --> G[Worker Pool]
    G --> H{Poison Pill?<br/>retry_count >= max}
    H -->|Yes| DLQ[DLQ Manager<br/>DlqSanitizer + RabbitMQ / File Fallback]
    H -->|No| CB[Circuit Breaker<br/>CLOSED / OPEN / HALF_OPEN]
    CB -->|OPEN| DLQ
    CB -->|CLOSED / HALF_OPEN| P[Provider Adapter<br/>Send]
    P -->|Transient Failure| R[Non-Blocking Retry Scheduler<br/>Exponential Jittered Backoff]
    R --> F
    P -->|Retries Exhausted| DLQ
    G -.-> M[MetricsEngine & TelemetryServer<br/>Prometheus /metrics]
```

---

## Core Engineering Highlights

* **Lock-Free & Cache-Friendly Concurrency:** Power-of-two ring-buffer `LockFreeDeque` with `alignas(64)` cache-line padding separating `head_`, `tail_`, and read-only metadata to eliminate false sharing across worker threads.
* **Zero-Allocation Hot Paths:** `thread_local` OpenSSL `EVP_MD_CTX` reuse, compile-time LUT hex encoding, `std::string_view` case-insensitive routing, fixed-point `int64_t` millitoken atomics, and `thread_local` log buffers.
* **Distributed Idempotency:** Atomic Redis `SET NX EX` backed by an 8-connection lock-free `RedisConnectionPool`, with automatic fallback to a bounded local LRU cache if Redis is unreachable.
* **Multi-Tenant Isolation:** Dedicated per-tenant `alignas(64)` token buckets (`std::shared_mutex` map) paired with a global system ceiling so a noisy tenant cannot starve others.
* **Fault Tolerance & Graceful Shutdown:** Per-(provider, channel) `CircuitBreaker`, poison-pill detection, non-blocking delayed retry scheduler with jittered backoff, sanitized `DlqManager` (RabbitMQ + append-only fallback), 80% queue-depth backpressure shedding, and `SIGINT`/`SIGTERM` in-flight draining.
* **Hardened Observability:** Prometheus `/metrics` endpoint with `select()`-based non-blocking accept loops, 5s `SO_RCVTIMEO`/`SO_SNDTIMEO` socket timeouts, and strict path validation.

---

## Benchmarks (Before vs. After Optimization)

Measured with **Google Benchmark** (`Release` build, 5 repetitions, median latency reported) on a 12-core x86_64 host with local Redis (`127.0.0.1:6379`). Raw exports are committed in [`before.json`](before.json) and [`after.json`](after.json).

| Benchmark | Before (`before.json`) | After (`after.json`) | Speedup | Latency Reduction |
| :--- | :---: | :---: | :---: | :---: |
| **`BM_Pipeline_E2E`** | 11,182 ns | **769 ns** | **14.5×** | -93.1% |
| **`BM_SHA256_HexEncode`** | 10,270 ns | **469 ns** | **21.9×** | -95.4% |
| **`BM_TryInsert_Serialized` (4 Threads)** | 176 ns | **19.3 ns** | **9.1×** | -89.0% |
| **`BM_TryInsert_Serialized` (1 Thread)** | 179 ns | **50.1 ns** | **3.6×** | -72.0% |
| **`BM_RoutingAgent`** | 270 ns | **112 ns** | **2.4×** | -58.5% |
| **`BM_LogStringstream`** | 1,270 ns | **872 ns** | **1.5×** | -31.3% |
| **`BM_RateLimiter_MultiTenant` (8 Threads)** | 15.7 ns | **12.1 ns** | **1.3×** | -22.9% |
| **`BM_StealContention` (4 Threads)** | 29.0 ns | **24.0 ns** | **1.2×** | -17.2% |
| **`BM_PushPopModulo`** | 114 ns | **105 ns** | **1.1×** | -7.9% |

---

## Build & Test

### Linux (Ubuntu / Debian)
```bash
sudo apt-get update
sudo apt-get install -y build-essential cmake ninja-build libssl-dev libhiredis-dev

# Configure & build
cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Release
cmake --build build --target engine_tests notification_engine --parallel

# Run all 23 unit & stress tests
ctest --test-dir build --output-on-failure
```

### Windows (MSVC + vcpkg)
```cmd
cmake -B build ^
  -DOPENSSL_ROOT_DIR="C:/Program Files/OpenSSL-Win64" ^
  -DCMAKE_TOOLCHAIN_FILE="<path-to-vcpkg>/scripts/buildsystems/vcpkg.cmake"

cmake --build build --config Release
ctest --test-dir build -C Release --output-on-failure
```

### Reproducing Benchmarks
```bash
./build/Release/engine_bench \
  --benchmark_out=after.json \
  --benchmark_out_format=json \
  --benchmark_repetitions=5 \
  --benchmark_report_aggregates_only=true
```

---

## Continuous Integration & Sanitizers

Every push to `main` runs a 5-job GitHub Actions matrix on `ubuntu-latest` with a live `redis:7` service container:
* **Build & Test:** `Release` and `Debug` builds (`23/23` Google Test cases passing).
* **AddressSanitizer (`-DENABLE_ASAN=ON`):** Memory safety & leak detection (`detect_leaks=1`).
* **ThreadSanitizer (`-DENABLE_TSAN=ON`):** Data-race and deadlock verification on lock-free deques and worker pools.
* **UndefinedBehaviorSanitizer (`-DENABLE_UBSAN=ON`):** Strict UB verification.