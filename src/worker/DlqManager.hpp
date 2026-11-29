#ifndef DLQ_MANAGER_HPP
#define DLQ_MANAGER_HPP

#include "gateway/NotificationPayload.hpp"
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <mutex>
#include <string>
#include <vector>

class RabbitClient;

struct DlqRecord {
    NotificationPayload payload;
    ErrorCategory category{ErrorCategory::NONE};
    std::string error_detail;
    std::string sanitized_json;
};

class DlqManager {
public:
    explicit DlqManager(RabbitClient* rabbit_client = nullptr,
                        std::string fallback_file_path = "",
                        std::string dlq_queue_name = "notifications.dlq");

    static std::string ErrorCategoryToString(ErrorCategory category);

    bool RouteToDeadLetter(const NotificationPayload& payload,
                           ErrorCategory category,
                           const std::string& error_detail);

    std::vector<DlqRecord> DrainDlq(size_t max_batch);

    size_t GetPendingFallbackCount() const;
    uint64_t GetTotalRoutedCount() const;

private:
    RabbitClient* rabbit_client_;
    std::string fallback_file_path_;
    std::string dlq_queue_name_;

    mutable std::mutex mutex_;
    std::deque<DlqRecord> local_fallback_;
    std::atomic<uint64_t> total_routed_{0};
};

#endif
