#include <benchmark/benchmark.h>
#include <cmath>
#include <sstream>
#include <string>

static void BM_LogStringstream(benchmark::State& state) {
    const size_t worker_id = 3;
    const std::string tenant_id = "tenant-alpha";
    const std::string message_id = "msg-uuid-9999";
    const std::string route = "WHATSAPP_SECURE";

    for (auto _ : state) {
        std::stringstream log_builder;
        log_builder << "[WORKER #" << worker_id << "][" << tenant_id
                    << "] Routed message: " << message_id
                    << " via Optimized Channel: -> [" << route << "]";
        std::string line = log_builder.str();
        benchmark::DoNotOptimize(line);
    }
}
BENCHMARK(BM_LogStringstream);

static void BM_ExpPriority(benchmark::State& state) {
    int64_t delta_t = 120;
    for (auto _ : state) {
        double aged_priority = 1.0 + 10.0 * (1.0 - std::exp(-0.005 * static_cast<double>(delta_t)));
        benchmark::DoNotOptimize(aged_priority);
        delta_t = (delta_t + 1) & 1023;
    }
}
BENCHMARK(BM_ExpPriority);
