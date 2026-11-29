#include <benchmark/benchmark.h>
#include "gateway/ShardedRateLimiter.hpp"
#include <array>
#include <memory>
#include <string>

static void BM_RateLimiter_MultiTenant(benchmark::State& state) {
    static std::unique_ptr<ShardedRateLimiter> limiter;
    if (state.thread_index() == 0) {
        limiter = std::make_unique<ShardedRateLimiter>(10000000.0, 1.0);
    }

    static constexpr std::array<const char*, 8> kTenants = {
        "tenant-alpha", "tenant-beta", "tenant-gamma", "tenant-delta",
        "tenant-epsilon", "tenant-zeta", "tenant-eta", "tenant-theta"
    };

    size_t idx = static_cast<size_t>(state.thread_index());
    for (auto _ : state) {
        bool allowed = limiter->AllowRequest(kTenants[idx % kTenants.size()]);
        benchmark::DoNotOptimize(allowed);
        ++idx;
    }

    if (state.thread_index() == 0) {
        limiter.reset();
    }
}
BENCHMARK(BM_RateLimiter_MultiTenant)->Threads(1)->Threads(4)->Threads(8);
