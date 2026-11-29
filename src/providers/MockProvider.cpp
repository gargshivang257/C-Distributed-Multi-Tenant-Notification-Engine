#include "providers/MockProvider.hpp"
#include <iostream>

bool MockProvider::Send(const NotificationPayload& payload) {
    total_attempts_processed_.fetch_add(1, std::memory_order_relaxed);

    if (fail_mode_.load(std::memory_order_relaxed)) {
        std::cerr << "[MOCK PROVIDER] Simulating transient downstream network 5XX failure for message: "
                  << payload.message_id << "\n";
        return false;
    }

    std::cout << "[MOCK PROVIDER] Successfully delivered payload over simulated network. Channel: "
              << payload.channel << " | Recipient: " << payload.recipient << "\n";
    return true;
}
