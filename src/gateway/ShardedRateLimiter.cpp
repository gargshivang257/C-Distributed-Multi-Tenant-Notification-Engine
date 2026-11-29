#include "gateway/ShardedRateLimiter.hpp"
#include <algorithm>
#include <mutex>

ShardedRateLimiter::ShardedRateLimiter(double global_tps, double fallback_fraction) {
    const double local_tps_limit = std::max(1.0, global_tps * fallback_fraction);
    int64_t global_burst_milli = static_cast<int64_t>(local_tps_limit * static_cast<double>(MILLI_SCALE));
    if (global_burst_milli < MILLI_SCALE) {
        global_burst_milli = MILLI_SCALE;
    }

    uint64_t now = GetCurrentTimeMillis();
    global_bucket_.tps.store(local_tps_limit, std::memory_order_relaxed);
    global_bucket_.max_burst_milli.store(global_burst_milli, std::memory_order_relaxed);
    global_bucket_.millitokens.store(global_burst_milli, std::memory_order_relaxed);
    global_bucket_.last_refill_time.store(now, std::memory_order_relaxed);

    default_tps_.store(local_tps_limit, std::memory_order_relaxed);
    default_burst_milli_.store(global_burst_milli, std::memory_order_relaxed);
}

uint64_t ShardedRateLimiter::GetCurrentTimeMillis() {
    return static_cast<uint64_t>(
        std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::steady_clock::now().time_since_epoch()
        ).count()
    );
}

void ShardedRateLimiter::SetDefaultQuota(double tps, double burst) {
    double safe_tps = std::max(0.0, tps);
    int64_t burst_milli = static_cast<int64_t>(std::max(1.0, burst) * static_cast<double>(MILLI_SCALE));
    default_tps_.store(safe_tps, std::memory_order_relaxed);
    default_burst_milli_.store(burst_milli, std::memory_order_relaxed);
}

void ShardedRateLimiter::SetTenantQuota(const std::string& tenant_id, double tps, double burst) {
    double safe_tps = std::max(0.0, tps);
    int64_t burst_milli = static_cast<int64_t>(std::max(1.0, burst) * static_cast<double>(MILLI_SCALE));
    uint64_t now = GetCurrentTimeMillis();

    std::unique_lock<std::shared_mutex> write_lock(map_mutex_);
    auto it = tenant_buckets_.find(tenant_id);
    if (it != tenant_buckets_.end()) {
        it->second->tps.store(safe_tps, std::memory_order_relaxed);
        it->second->max_burst_milli.store(burst_milli, std::memory_order_relaxed);
        it->second->millitokens.store(burst_milli, std::memory_order_relaxed);
        it->second->last_refill_time.store(now, std::memory_order_relaxed);
        return;
    }

    auto bucket = std::make_unique<LimiterBucket>();
    bucket->tps.store(safe_tps, std::memory_order_relaxed);
    bucket->max_burst_milli.store(burst_milli, std::memory_order_relaxed);
    bucket->millitokens.store(burst_milli, std::memory_order_relaxed);
    bucket->last_refill_time.store(now, std::memory_order_relaxed);
    tenant_buckets_.emplace(tenant_id, std::move(bucket));
}

ShardedRateLimiter::LimiterBucket* ShardedRateLimiter::GetOrCreateBucket(const std::string& tenant_id) {
    {
        std::shared_lock<std::shared_mutex> read_lock(map_mutex_);
        auto it = tenant_buckets_.find(tenant_id);
        if (it != tenant_buckets_.end()) [[likely]] {
            return it->second.get();
        }
    }

    std::unique_lock<std::shared_mutex> write_lock(map_mutex_);
    auto it = tenant_buckets_.find(tenant_id);
    if (it != tenant_buckets_.end()) {
        return it->second.get();
    }

    auto bucket = std::make_unique<LimiterBucket>();
    double tps = default_tps_.load(std::memory_order_relaxed);
    int64_t burst_milli = default_burst_milli_.load(std::memory_order_relaxed);
    bucket->tps.store(tps, std::memory_order_relaxed);
    bucket->max_burst_milli.store(burst_milli, std::memory_order_relaxed);
    bucket->millitokens.store(burst_milli, std::memory_order_relaxed);
    bucket->last_refill_time.store(GetCurrentTimeMillis(), std::memory_order_relaxed);

    LimiterBucket* ptr = bucket.get();
    tenant_buckets_.emplace(tenant_id, std::move(bucket));
    return ptr;
}

bool ShardedRateLimiter::TryConsume(LimiterBucket& bucket, uint64_t now) {
    uint64_t last = bucket.last_refill_time.load(std::memory_order_relaxed);

    if (now > last) [[unlikely]] {
        if (bucket.last_refill_time.compare_exchange_strong(
                last, now, std::memory_order_acq_rel, std::memory_order_relaxed)) {
            uint64_t elapsed_ms = now - last;
            double rate_tps = bucket.tps.load(std::memory_order_relaxed);
            int64_t max_burst = bucket.max_burst_milli.load(std::memory_order_relaxed);
            // rate_tps (tokens/s) * elapsed_ms (ms) == millitokens added
            int64_t millitokens_to_add = static_cast<int64_t>(rate_tps * static_cast<double>(elapsed_ms));
            if (millitokens_to_add > 0) {
                int64_t current = bucket.millitokens.load(std::memory_order_relaxed);
                while (current < max_burst) {
                    int64_t updated = std::min(max_burst, current + millitokens_to_add);
                    if (bucket.millitokens.compare_exchange_weak(
                            current, updated,
                            std::memory_order_release, std::memory_order_relaxed)) {
                        break;
                    }
                }
            }
        }
    }

    int64_t current_milli = bucket.millitokens.load(std::memory_order_relaxed);
    while (current_milli >= MILLI_SCALE) [[likely]] {
        if (bucket.millitokens.compare_exchange_weak(
                current_milli, current_milli - MILLI_SCALE,
                std::memory_order_acq_rel, std::memory_order_relaxed)) [[likely]] {
            return true;
        }
    }

    return false;
}

bool ShardedRateLimiter::AllowRequest(const std::string& tenant_id) {
    uint64_t now = GetCurrentTimeMillis();
    LimiterBucket* tenant_bucket = GetOrCreateBucket(tenant_id);

    if (!TryConsume(*tenant_bucket, now)) {
        return false;
    }

    if (!TryConsume(global_bucket_, now)) {
        tenant_bucket->millitokens.fetch_add(MILLI_SCALE, std::memory_order_relaxed);
        return false;
    }

    return true;
}
