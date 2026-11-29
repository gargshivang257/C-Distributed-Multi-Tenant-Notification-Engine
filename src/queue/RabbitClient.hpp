#ifndef RABBIT_CLIENT_HPP
#define RABBIT_CLIENT_HPP

#include "gateway/NotificationPayload.hpp"
#include <atomic>
#include <chrono>
#include <string>
#include <optional>
#include <mutex>

class RabbitClient {
public:
    RabbitClient(const std::string& connection_string);
    ~RabbitClient();

    RabbitClient(const RabbitClient&) = delete;
    RabbitClient& operator=(const RabbitClient&) = delete;

    bool IsConnected() const {
        return is_connected_.load(std::memory_order_acquire);
    }

    bool PublishMessage(const std::string& queue_name, const NotificationPayload& payload);

    std::optional<NotificationPayload> ConsumeMessage(const std::string& queue_name);

private:
    std::string connection_uri_;
    std::mutex connection_mutex_;
    std::atomic<bool> is_connected_{false};
    std::chrono::steady_clock::time_point start_time_;
    std::atomic<int> simulation_counter_{0};

    bool InitializeMockConnection();
};

#endif 