#include <benchmark/benchmark.h>
#include "agent/RoutingAgent.hpp"
#include <array>

static void BM_RoutingAgent_Before(benchmark::State& state) {
    const std::array<NotificationPayload, 4> payloads = {{
        {"id-1", "tenant-alpha", "+15550001", "SMS", "Your OTP secure verification login token is 4921", 0, std::chrono::steady_clock::now()},
        {"id-2", "tenant-beta", "+15550002", "SMS", "URGENT Account Security Breach Notice Action Required", 0, std::chrono::steady_clock::now()},
        {"id-3", "tenant-gamma", "+15550003", "SMS", "Standard promotional marketing bulk spam content chunk", 0, std::chrono::steady_clock::now()},
        {"id-4", "tenant-alpha", "+15550004", "EMAIL", "Monthly billing statement ready for review", 0, std::chrono::steady_clock::now()}
    }};

    size_t i = 0;
    for (auto _ : state) {
        std::string_view route = RoutingAgent::Instance().DetermineOptimalRoute(payloads[i & 3], 0.142);
        benchmark::DoNotOptimize(route);
        ++i;
    }
}
BENCHMARK(BM_RoutingAgent_Before);
