#include <gtest/gtest.h>
#include "gateway/MetricsEngine.hpp"
#include <cmath>
#include <thread>
#include <vector>

class MetricsTest : public ::testing::Test {
protected:
    void SetUp() override {
        MetricsEngine::Instance().ResetForTesting();
    }
};

TEST_F(MetricsTest, ConcurrentLatencyAccumulationNoLostUpdates) {
    constexpr int kThreads = 8;
    constexpr int kSamplesPerThread = 2500;
    constexpr double kLatencyPerSample = 0.001; // 1 ms

    std::vector<std::thread> threads;
    for (int t = 0; t < kThreads; ++t) {
        threads.emplace_back([&]() {
            for (int i = 0; i < kSamplesPerThread; ++i) {
                MetricsEngine::Instance().RecordDeliveryLatency(kLatencyPerSample);
            }
        });
    }
    for (auto& th : threads) {
        th.join();
    }

    uint64_t expected_samples = static_cast<uint64_t>(kThreads) * kSamplesPerThread;
    double expected_total = static_cast<double>(expected_samples) * kLatencyPerSample;

    EXPECT_EQ(MetricsEngine::Instance().GetLatencySampleCount(), expected_samples);
    EXPECT_NEAR(MetricsEngine::Instance().GetTotalDeliveryLatency(), expected_total, 1e-6);
    EXPECT_NEAR(MetricsEngine::Instance().GetAverageDeliveryLatency(), kLatencyPerSample, 1e-9);
}

TEST_F(MetricsTest, DynamicUnknownTenantIsolation) {
    MetricsEngine::Instance().IncrementIngestionCount("tenant-alpha", 200);
    MetricsEngine::Instance().IncrementIngestionCount("tenant-unknown-xyz", 200);
    MetricsEngine::Instance().IncrementIngestionCount("tenant-unknown-xyz", 429);
    MetricsEngine::Instance().IncrementIngestionCount("tenant-custom-99", 503);

    EXPECT_EQ(MetricsEngine::Instance().GetIngestionCount("tenant-alpha", 200), 1u);
    EXPECT_EQ(MetricsEngine::Instance().GetIngestionCount("tenant-alpha", 429), 0u);
    EXPECT_EQ(MetricsEngine::Instance().GetIngestionCount("tenant-unknown-xyz", 200), 1u);
    EXPECT_EQ(MetricsEngine::Instance().GetIngestionCount("tenant-unknown-xyz", 429), 1u);
    EXPECT_EQ(MetricsEngine::Instance().GetIngestionCount("tenant-custom-99", 503), 1u);
    EXPECT_EQ(MetricsEngine::Instance().GetRedisDownCount(), 1u);

    std::string prom = MetricsEngine::Instance().GeneratePrometheusFormat();
    EXPECT_NE(prom.find("tenant=\"tenant-unknown-xyz\""), std::string::npos);
    EXPECT_NE(prom.find("tenant=\"tenant-custom-99\""), std::string::npos);
    EXPECT_NE(prom.find("notification_idempotency_redis_down_total 1"), std::string::npos);
}

TEST_F(MetricsTest, ConcurrentDynamicTenantsRespectMaxCap) {
    constexpr int kThreads = 4;
    constexpr int kTenantsPerThread = 400; // 1600 > MAX_TENANTS (1024)

    std::vector<std::thread> threads;
    for (int t = 0; t < kThreads; ++t) {
        threads.emplace_back([t]() {
            for (int i = 0; i < kTenantsPerThread; ++i) {
                std::string tenant = "dyn-tenant-" + std::to_string(t) + "-" + std::to_string(i);
                MetricsEngine::Instance().IncrementIngestionCount(tenant, 200);
            }
        });
    }
    for (auto& th : threads) {
        th.join();
    }

    EXPECT_LE(MetricsEngine::Instance().GetTenantCount(), MetricsEngine::MAX_TENANTS);
}
