#include "gateway/ShardedRateLimiter.hpp"
#include <algorithm>

ShardedRateLimiter::ShardedRateLimiter(double global_tps, double fallback_fraction) {
    const double local_tps_limit = global_tps * fallback_fraction;
    shard_tps_ = local_tps_limit / static_cast<double>(SHARD_COUNT);

    max_burst_milli_ = static_cast<int64_t>(shard_tps_ * static_cast<double>(MILLI_SCALE));
    if (max_burst_milli_ < MILLI_SCALE) {
        max_burst_milli_ = MILLI_SCALE;
    }

    uint64_t now = GetCurrentTimeMillis();
    for (size_t i = 0; i < SHARD_COUNT; ++i) {
        shards_[i].millitokens.store(max_burst_milli_, std::memory_order_relaxed);
        shards_[i].last_refill_time.store(now, std::memory_order_relaxed);
    }
}

size_t ShardedRateLimiter::GetShardIndex(const std::string& tenant_id) const {
    size_t hash = 14695981039346656037ULL;
    for (char ch : tenant_id) {
        hash ^= static_cast<size_t>(ch);
        hash *= 1099511628211ULL;
    }
    return hash & (SHARD_COUNT - 1);
}

uint64_t ShardedRateLimiter::GetCurrentTimeMillis() const {
    return static_cast<uint64_t>(
        std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::steady_clock::now().time_since_epoch()
        ).count()
    );
}

bool ShardedRateLimiter::AllowRequest(const std::string& tenant_id) {
    size_t idx = GetShardIndex(tenant_id);
    auto& shard = shards_[idx];

    uint64_t now = GetCurrentTimeMillis();
    uint64_t last = shard.last_refill_time.load(std::memory_order_relaxed);

    if (now > last) [[unlikely]] {
        if (shard.last_refill_time.compare_exchange_strong(
                last, now, std::memory_order_acq_rel, std::memory_order_relaxed)) {
            uint64_t elapsed_ms = now - last;
            // shard_tps_ (tokens/s) * elapsed_ms (ms) == millitokens added
            int64_t millitokens_to_add = static_cast<int64_t>(shard_tps_ * static_cast<double>(elapsed_ms));
            if (millitokens_to_add > 0) {
                int64_t current = shard.millitokens.load(std::memory_order_relaxed);
                while (current < max_burst_milli_) {
                    int64_t updated = std::min(max_burst_milli_, current + millitokens_to_add);
                    if (shard.millitokens.compare_exchange_weak(
                            current, updated,
                            std::memory_order_release, std::memory_order_relaxed)) {
                        break;
                    }
                }
            }
        }
    }

    int64_t current_milli = shard.millitokens.load(std::memory_order_relaxed);
    while (current_milli >= MILLI_SCALE) [[likely]] {
        if (shard.millitokens.compare_exchange_weak(
                current_milli, current_milli - MILLI_SCALE,
                std::memory_order_acq_rel, std::memory_order_relaxed)) [[likely]] {
            return true;
        }
    }

    return false;
}