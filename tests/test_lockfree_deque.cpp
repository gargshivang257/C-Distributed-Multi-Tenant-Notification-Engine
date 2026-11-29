#include <gtest/gtest.h>
#include "worker/LockFreeDeque.hpp"
#include <atomic>
#include <set>
#include <thread>
#include <vector>

namespace {

NotificationPayload MakePayload(const std::string& id) {
    return NotificationPayload{
        id,
        "tenant-alpha",
        "user@example.com",
        "SMS",
        "test body",
        0,
        std::chrono::steady_clock::now()
    };
}

} // namespace

TEST(LockFreeDequeTest, PushPopSingleThreadLIFO) {
    LockFreeDeque deque(8);
    EXPECT_TRUE(deque.Empty());
    EXPECT_FALSE(deque.PopBack().has_value());
    EXPECT_FALSE(deque.StealFront().has_value());

    EXPECT_TRUE(deque.PushBack(MakePayload("1")));
    EXPECT_TRUE(deque.PushBack(MakePayload("2")));
    EXPECT_TRUE(deque.PushBack(MakePayload("3")));
    EXPECT_FALSE(deque.Empty());

    auto p3 = deque.PopBack();
    ASSERT_TRUE(p3.has_value());
    EXPECT_EQ(p3->message_id, "3");

    auto p1 = deque.StealFront();
    ASSERT_TRUE(p1.has_value());
    EXPECT_EQ(p1->message_id, "1");

    auto p2 = deque.PopBack();
    ASSERT_TRUE(p2.has_value());
    EXPECT_EQ(p2->message_id, "2");

    EXPECT_TRUE(deque.Empty());
    EXPECT_FALSE(deque.PopBack().has_value());
    EXPECT_FALSE(deque.StealFront().has_value());

    // Push again after draining to verify monotonic indices don't corrupt state
    EXPECT_TRUE(deque.PushBack(MakePayload("4")));
    auto p4 = deque.PopBack();
    ASSERT_TRUE(p4.has_value());
    EXPECT_EQ(p4->message_id, "4");
    EXPECT_TRUE(deque.Empty());
}

TEST(LockFreeDequeTest, SingleElementPopStealRaceExactlyOnce) {
    constexpr int kIterations = 2000;
    LockFreeDeque deque(4);

    for (int i = 0; i < kIterations; ++i) {
        ASSERT_TRUE(deque.PushBack(MakePayload("item-" + std::to_string(i))));

        std::atomic<bool> start{false};
        std::optional<NotificationPayload> popped;
        std::optional<NotificationPayload> stolen;

        std::thread stealer([&]() {
            while (!start.load(std::memory_order_acquire)) {}
            stolen = deque.StealFront();
        });

        start.store(true, std::memory_order_release);
        popped = deque.PopBack();
        stealer.join();

        // Exactly one of popped or stolen must succeed, never both and never neither
        EXPECT_NE(popped.has_value(), stolen.has_value()) << "Iteration " << i;
        if (popped.has_value()) {
            EXPECT_EQ(popped->message_id, "item-" + std::to_string(i));
        } else {
            EXPECT_EQ(stolen->message_id, "item-" + std::to_string(i));
        }
        EXPECT_TRUE(deque.Empty());
    }
}

TEST(LockFreeDequeTest, MultiThreadedStressNoDuplicatesOrLosses) {
    constexpr int kTotalItems = 5000;
    constexpr int kStealers = 4;
    LockFreeDeque deque(4096);

    std::atomic<int> consumed_count{0};
    std::atomic<bool> owner_done{false};
    std::vector<std::vector<int>> stealer_ids(kStealers);
    std::vector<int> owner_ids;
    owner_ids.reserve(kTotalItems);

    std::vector<std::thread> stealers;
    for (int s = 0; s < kStealers; ++s) {
        stealers.emplace_back([&, s]() {
            while (!owner_done.load(std::memory_order_acquire) || !deque.Empty()) {
                auto item = deque.StealFront();
                if (item.has_value()) {
                    stealer_ids[s].push_back(std::stoi(item->message_id));
                    consumed_count.fetch_add(1, std::memory_order_relaxed);
                } else {
                    std::this_thread::yield();
                }
            }
        });
    }

    for (int i = 0; i < kTotalItems; ++i) {
        while (!deque.PushBack(MakePayload(std::to_string(i)))) {
            auto popped = deque.PopBack();
            if (popped.has_value()) {
                owner_ids.push_back(std::stoi(popped->message_id));
                consumed_count.fetch_add(1, std::memory_order_relaxed);
            }
        }
        if (i % 3 == 0) {
            auto popped = deque.PopBack();
            if (popped.has_value()) {
                owner_ids.push_back(std::stoi(popped->message_id));
                consumed_count.fetch_add(1, std::memory_order_relaxed);
            }
        }
    }

    while (auto popped = deque.PopBack()) {
        owner_ids.push_back(std::stoi(popped->message_id));
        consumed_count.fetch_add(1, std::memory_order_relaxed);
    }

    owner_done.store(true, std::memory_order_release);
    for (auto& th : stealers) {
        th.join();
    }

    std::set<int> all_seen;
    size_t total_collected = owner_ids.size();
    for (int id : owner_ids) {
        EXPECT_TRUE(all_seen.insert(id).second) << "Duplicate id: " << id;
    }
    for (const auto& vec : stealer_ids) {
        total_collected += vec.size();
        for (int id : vec) {
            EXPECT_TRUE(all_seen.insert(id).second) << "Duplicate id: " << id;
        }
    }

    EXPECT_EQ(total_collected, static_cast<size_t>(kTotalItems));
    EXPECT_EQ(all_seen.size(), static_cast<size_t>(kTotalItems));
}
