#include <benchmark/benchmark.h>
#include "worker/LockFreeDeque.hpp"
#include <memory>

namespace {

NotificationPayload MakeBenchPayload() {
    return NotificationPayload{
        "msg-bench-0001",
        "tenant-alpha",
        "+15555550123",
        "SMS",
        "Your OTP secure verification login token is 4921",
        0,
        std::chrono::steady_clock::now()
    };
}

} // namespace

static void BM_PushPopModulo(benchmark::State& state) {
    LockFreeDeque deque(1024);
    NotificationPayload payload = MakeBenchPayload();

    for (auto _ : state) {
        deque.PushBack(payload);
        auto out = deque.PopBack();
        benchmark::DoNotOptimize(out);
    }
}
BENCHMARK(BM_PushPopModulo);

static void BM_PeekFront(benchmark::State& state) {
    LockFreeDeque deque(1024);
    deque.PushBack(MakeBenchPayload());

    for (auto _ : state) {
        auto out = deque.PeekFront();
        benchmark::DoNotOptimize(out);
    }
}
BENCHMARK(BM_PeekFront);

static void BM_StealContention(benchmark::State& state) {
    static std::unique_ptr<LockFreeDeque> shared_deque;
    if (state.thread_index() == 0) {
        shared_deque = std::make_unique<LockFreeDeque>(4096);
    }

    NotificationPayload payload = MakeBenchPayload();
    for (auto _ : state) {
        if (state.thread_index() == 0) {
            if (!shared_deque->PushBack(payload)) {
                auto out = shared_deque->PopBack();
                benchmark::DoNotOptimize(out);
            }
        } else {
            auto stolen = shared_deque->StealFront();
            benchmark::DoNotOptimize(stolen);
        }
    }

    if (state.thread_index() == 0) {
        shared_deque.reset();
    }
}
BENCHMARK(BM_StealContention)->Threads(4);
