#include <gtest/gtest.h>
#include "queue/RabbitClient.hpp"
#include <atomic>
#include <thread>
#include <vector>

TEST(RabbitClientTest, ConnectionStateReflectsUri) {
    RabbitClient connected_client("amqp://localhost:5672");
    EXPECT_TRUE(connected_client.IsConnected());

    RabbitClient disconnected_client("");
    EXPECT_FALSE(disconnected_client.IsConnected());
    EXPECT_FALSE(disconnected_client.ConsumeMessage("default-priority").has_value());

    NotificationPayload payload{"id-1", "tenant-alpha", "user@test.com", "SMS", "hello", 0, std::chrono::steady_clock::now()};
    EXPECT_TRUE(connected_client.PublishMessage("default-priority", payload));
    EXPECT_FALSE(disconnected_client.PublishMessage("default-priority", payload));
}

TEST(RabbitClientTest, InstanceIsolationNoSharedStatics) {
    RabbitClient client_a("amqp://localhost:5672");
    RabbitClient client_b("amqp://localhost:5672");

    // Each client has its own independent counter starting at 0;
    // every 5th ConsumeMessage call on a given instance yields a payload.
    for (int i = 1; i <= 4; ++i) {
        EXPECT_FALSE(client_a.ConsumeMessage("q-a").has_value());
    }
    // client_b's counter is still at 0, so its 1st call must NOT hit % 5 == 0
    EXPECT_FALSE(client_b.ConsumeMessage("q-b").has_value());
    // client_a's 5th call hits % 5 == 0
    EXPECT_TRUE(client_a.ConsumeMessage("q-a").has_value());
}

TEST(RabbitClientTest, MultiThreadedConsumeAndPublishSafe) {
    RabbitClient client("amqp://localhost:5672");
    constexpr int kThreads = 6;
    constexpr int kOpsPerThread = 20;

    std::atomic<int> consumed_count{0};
    std::vector<std::thread> threads;

    for (int t = 0; t < kThreads; ++t) {
        threads.emplace_back([&, t]() {
            for (int i = 0; i < kOpsPerThread; ++i) {
                NotificationPayload payload{
                    "msg-" + std::to_string(t) + "-" + std::to_string(i),
                    "tenant-alpha",
                    "+15550001111",
                    "SMS",
                    "concurrent payload",
                    0,
                    std::chrono::steady_clock::now()
                };
                EXPECT_TRUE(client.PublishMessage("critical-priority", payload));
                if (client.ConsumeMessage("critical-priority").has_value()) {
                    consumed_count.fetch_add(1, std::memory_order_relaxed);
                }
            }
        });
    }

    for (auto& th : threads) {
        th.join();
    }

    EXPECT_GT(consumed_count.load(), 0);
}
