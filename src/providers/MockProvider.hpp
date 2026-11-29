#ifndef MOCK_PROVIDER_HPP
#define MOCK_PROVIDER_HPP

#include "providers/NotificationProvider.hpp"
#include <atomic>
#include <cstdint>
#include <string>

class MockProvider : public NotificationProvider {
public:
    explicit MockProvider(bool simulate_network_failure = false)
        : fail_mode_(simulate_network_failure) {}

    ~MockProvider() override = default;

    std::string Name() const override { return "mock_provider"; }
    bool Send(const NotificationPayload& payload) override;

    uint64_t GetProcessedCount() const {
        return total_attempts_processed_.load(std::memory_order_relaxed);
    }

    void SetFailMode(bool fail) {
        fail_mode_.store(fail, std::memory_order_relaxed);
    }

private:
    std::atomic<bool> fail_mode_;
    std::atomic<uint64_t> total_attempts_processed_{0};
};

#endif
