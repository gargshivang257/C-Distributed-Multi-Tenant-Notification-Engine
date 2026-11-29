#include <benchmark/benchmark.h>
#include "gateway/IdempotencyEngine.hpp"
#include <memory>
#include <string>

static void BM_SHA256_HexEncode(benchmark::State& state) {
    IdempotencyEngine engine(std::chrono::seconds(60), "127.0.0.1", 6379);
    const std::string body = "Your OTP secure verification login token is 4921 for tenant-alpha";

    for (auto _ : state) {
        std::string hash = engine.ComputeSha256(body);
        benchmark::DoNotOptimize(hash);
    }
}
BENCHMARK(BM_SHA256_HexEncode);

static void BM_TryInsert_Serialized(benchmark::State& state) {
    static std::unique_ptr<IdempotencyEngine> engine;
    if (state.thread_index() == 0) {
        engine = std::make_unique<IdempotencyEngine>(
            std::chrono::seconds(60), "127.0.0.1", 6379,
            RedisFallbackPolicy::LOCAL_LRU, 100000);
        engine->SetRedisHookForTesting([](const std::string&, long long) -> std::optional<bool> {
            return true;
        });
    }

    const std::string key = "bench-key-" + std::to_string(state.thread_index());
    for (auto _ : state) {
        bool inserted = engine->TryInsert(key, "tenant-alpha");
        benchmark::DoNotOptimize(inserted);
    }

    if (state.thread_index() == 0) {
        engine.reset();
    }
}
BENCHMARK(BM_TryInsert_Serialized)->Threads(1)->Threads(4);
