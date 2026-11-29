#ifndef SHARDED_RATE_LIMITER_HPP
#define SHARDED_RATE_LIMITER_HPP

#include <atomic>
#include <chrono>
#include <cstdint>
#include <memory>
#include <shared_mutex>
#include <string>
#include <unordered_map>

class ShardedRateLimiter {
public:
    ShardedRateLimiter(double global_tps, double fallback_fraction);
    ~ShardedRateLimiter() = default;

    ShardedRateLimiter(const ShardedRateLimiter&) = delete;
    ShardedRateLimiter& operator=(const ShardedRateLimiter&) = delete;

    bool AllowRequest(const std::string& tenant_id);

    void SetTenantQuota(const std::string& tenant_id, double tps, double burst);
    void SetDefaultQuota(double tps, double burst);

private:
    static constexpr int64_t MILLI_SCALE = 1000;

    struct alignas(64) LimiterBucket {
        std::atomic<int64_t> millitokens{0};
        std::atomic<uint64_t> last_refill_time{0};
        std::atomic<double> tps{0.0};
        std::atomic<int64_t> max_burst_milli{MILLI_SCALE};
    };

    LimiterBucket* GetOrCreateBucket(const std::string& tenant_id);
    bool TryConsume(LimiterBucket& bucket, uint64_t now);
    static uint64_t GetCurrentTimeMillis();

    LimiterBucket global_bucket_;
    std::atomic<double> default_tps_{100.0};
    std::atomic<int64_t> default_burst_milli_{100 * MILLI_SCALE};

    mutable std::shared_mutex map_mutex_;
    std::unordered_map<std::string, std::unique_ptr<LimiterBucket>> tenant_buckets_;
};

using PerTenantRateLimiter = ShardedRateLimiter;

#endif
