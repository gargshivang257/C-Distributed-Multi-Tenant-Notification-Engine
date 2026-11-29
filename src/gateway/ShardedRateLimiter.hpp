#ifndef SHARDED_RATE_LIMITER_HPP
#define SHARDED_RATE_LIMITER_HPP

#include <array>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <string>

class ShardedRateLimiter {
public:
    ShardedRateLimiter(double global_tps, double fallback_fraction);
    ~ShardedRateLimiter() = default;

    ShardedRateLimiter(const ShardedRateLimiter&) = delete;
    ShardedRateLimiter& operator=(const ShardedRateLimiter&) = delete;

    bool AllowRequest(const std::string& tenant_id);

private:
    static constexpr int64_t MILLI_SCALE = 1000;

    struct alignas(64) LimiterBucket {
        std::atomic<int64_t> millitokens{0};
        std::atomic<uint64_t> last_refill_time{0};
    };

    static constexpr size_t SHARD_COUNT = 32;
    std::array<LimiterBucket, SHARD_COUNT> shards_;

    double shard_tps_;
    int64_t max_burst_milli_;

    size_t GetShardIndex(const std::string& tenant_id) const;
    uint64_t GetCurrentTimeMillis() const;
};

#endif 