#include <gtest/gtest.h>
#include "gateway/IdempotencyEngine.hpp"
#include "gateway/MetricsEngine.hpp"
#include <thread>
#include <unordered_set>

class IdempotencyTest : public ::testing::Test {
protected:
    void SetUp() override {
        MetricsEngine::Instance().ResetForTesting();
    }
};

TEST_F(IdempotencyTest, SetNxExAtomicBehaviorViaHook) {
    IdempotencyEngine engine(std::chrono::seconds(60), "127.0.0.1", 6399);

    std::unordered_set<std::string> simulated_redis;
    long long observed_ttl = -1;
    std::string observed_key;

    engine.SetRedisHookForTesting([&](const std::string& composite_key, long long ttl_seconds) -> std::optional<bool> {
        observed_key = composite_key;
        observed_ttl = ttl_seconds;
        auto [_, inserted] = simulated_redis.insert(composite_key);
        return inserted;
    });

    EXPECT_TRUE(engine.TryInsert("key-1", "tenant-a"));
    EXPECT_EQ(observed_key, "idempotency:tenant-a:key-1");
    EXPECT_EQ(observed_ttl, 60);

    // Duplicate key returns false
    EXPECT_FALSE(engine.TryInsert("key-1", "tenant-a"));
    // Different tenant with same key is isolated
    EXPECT_TRUE(engine.TryInsert("key-1", "tenant-b"));
    EXPECT_EQ(MetricsEngine::Instance().GetRedisDownCount(), 0u);
}

TEST_F(IdempotencyTest, FailClosedWhenRedisDownIncrements503Metric) {
    // Port 6399 has no Redis; FAIL_CLOSED is default
    IdempotencyEngine engine(std::chrono::seconds(60), "127.0.0.1", 6399, RedisFallbackPolicy::FAIL_CLOSED);
    engine.SetRedisHookForTesting([](const std::string&, long long) -> std::optional<bool> {
        return std::nullopt; // Simulate Redis unavailable
    });

    EXPECT_FALSE(engine.TryInsert("key-1", "tenant-alpha"));
    EXPECT_FALSE(engine.TryInsert("key-2", "tenant-alpha"));
    EXPECT_EQ(MetricsEngine::Instance().GetRedisDownCount(), 2u);
    EXPECT_EQ(MetricsEngine::Instance().GetIngestionCount("tenant-alpha", 503), 2u);
}

TEST_F(IdempotencyTest, LocalLruFallbackDeduplicatesAndEvictsAtCapacity) {
    constexpr size_t kCapacity = 3;
    IdempotencyEngine engine(
        std::chrono::seconds(60),
        "127.0.0.1",
        6399,
        RedisFallbackPolicy::LOCAL_LRU,
        kCapacity
    );
    engine.SetRedisHookForTesting([](const std::string&, long long) -> std::optional<bool> {
        return std::nullopt; // Simulate Redis unavailable
    });

    // Insert 3 unique keys -> all succeed, LRU size = 3
    EXPECT_TRUE(engine.TryInsert("k1", "t1"));
    EXPECT_TRUE(engine.TryInsert("k2", "t1"));
    EXPECT_TRUE(engine.TryInsert("k3", "t1"));
    EXPECT_EQ(engine.LocalCacheSize(), 3u);

    // Duplicate k1 -> rejected and refreshes k1 to MRU (so k2 is now LRU)
    EXPECT_FALSE(engine.TryInsert("k1", "t1"));

    // Insert k4 -> evicts k2 (LRU), capacity remains 3
    EXPECT_TRUE(engine.TryInsert("k4", "t1"));
    EXPECT_EQ(engine.LocalCacheSize(), 3u);

    // k1 and k3 are still cached (rejected as duplicates)
    EXPECT_FALSE(engine.TryInsert("k1", "t1"));
    EXPECT_FALSE(engine.TryInsert("k3", "t1"));

    // k2 was evicted, so it can be inserted again
    EXPECT_TRUE(engine.TryInsert("k2", "t1"));

    EXPECT_EQ(MetricsEngine::Instance().GetRedisDownCount(), 8u);
}

TEST_F(IdempotencyTest, LocalLruFallbackExpiresAfterTtl) {
    IdempotencyEngine engine(
        std::chrono::seconds(1),
        "127.0.0.1",
        6399,
        RedisFallbackPolicy::LOCAL_LRU,
        10
    );
    engine.SetRedisHookForTesting([](const std::string&, long long) -> std::optional<bool> {
        return std::nullopt;
    });

    EXPECT_TRUE(engine.TryInsert("exp-key", "t1"));
    EXPECT_FALSE(engine.TryInsert("exp-key", "t1"));

    std::this_thread::sleep_for(std::chrono::milliseconds(1100));
    EXPECT_TRUE(engine.TryInsert("exp-key", "t1"));
}
