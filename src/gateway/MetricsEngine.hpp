#ifndef METRICS_ENGINE_HPP
#define METRICS_ENGINE_HPP

#include <string>
#include <atomic>
#include <unordered_map>
#include <memory>
#include <shared_mutex>
#include <mutex>
#include <vector>
#include <iostream>
#include <sstream>

class MetricsEngine {
public:
    static constexpr size_t MAX_TENANTS = 1024;

    struct alignas(64) TenantCounters {
        std::atomic<uint64_t> success{0};
        std::atomic<uint64_t> duplicate{0};
        std::atomic<uint64_t> ratelimit{0};
        std::atomic<uint64_t> failure{0};
        std::atomic<uint64_t> redis_down{0};
    };

    static MetricsEngine& Instance() {
        static MetricsEngine instance;
        return instance;
    }

    void IncrementIngestionCount(const std::string& tenant_id, int status_code) {
        TenantCounters* counters = GetOrCreateTenantCounters(tenant_id);

        if (status_code >= 200 && status_code < 300) [[likely]] {
            counters->success.fetch_add(1, std::memory_order_relaxed);
        } else if (status_code == 409) {
            counters->duplicate.fetch_add(1, std::memory_order_relaxed);
        } else if (status_code == 429) {
            counters->ratelimit.fetch_add(1, std::memory_order_relaxed);
        } else if (status_code == 503) [[unlikely]] {
            counters->redis_down.fetch_add(1, std::memory_order_relaxed);
            redis_down_total_.fetch_add(1, std::memory_order_relaxed);
        } else {
            counters->failure.fetch_add(1, std::memory_order_relaxed);
        }
    }

    void IncrementRedisDownCount(const std::string& tenant_id = "") {
        if (!tenant_id.empty()) {
            TenantCounters* counters = GetOrCreateTenantCounters(tenant_id);
            counters->redis_down.fetch_add(1, std::memory_order_relaxed);
        }
        redis_down_total_.fetch_add(1, std::memory_order_relaxed);
    }

    void UpdateQueueDepth(int64_t current_depth) {
        queue_depth_current_.store(current_depth, std::memory_order_relaxed);
    }

    void RecordDeliveryLatency(double seconds) {
        double current_total = total_latency_accumulated_.load(std::memory_order_relaxed);
        while (!total_latency_accumulated_.compare_exchange_weak(
            current_total, current_total + seconds,
            std::memory_order_relaxed, std::memory_order_relaxed)) {
        }
        latency_sample_count_.fetch_add(1, std::memory_order_relaxed);
    }

    uint64_t GetIngestionCount(const std::string& tenant_id, int status_code) const {
        std::shared_lock<std::shared_mutex> lock(tenant_mutex_);
        auto it = tenant_metrics_.find(tenant_id);
        if (it == tenant_metrics_.end()) {
            return 0;
        }
        const auto& c = *it->second;
        if (status_code >= 200 && status_code < 300) return c.success.load(std::memory_order_relaxed);
        if (status_code == 409) return c.duplicate.load(std::memory_order_relaxed);
        if (status_code == 429) return c.ratelimit.load(std::memory_order_relaxed);
        if (status_code == 503) return c.redis_down.load(std::memory_order_relaxed);
        return c.failure.load(std::memory_order_relaxed);
    }

    uint64_t GetRedisDownCount() const {
        return redis_down_total_.load(std::memory_order_relaxed);
    }

    uint64_t GetLatencySampleCount() const {
        return latency_sample_count_.load(std::memory_order_relaxed);
    }

    double GetTotalDeliveryLatency() const {
        return total_latency_accumulated_.load(std::memory_order_relaxed);
    }

    double GetAverageDeliveryLatency() const {
        uint64_t samples = latency_sample_count_.load(std::memory_order_relaxed);
        return (samples > 0) ? (total_latency_accumulated_.load(std::memory_order_relaxed) / static_cast<double>(samples)) : 0.0;
    }

    size_t GetTenantCount() const {
        std::shared_lock<std::shared_mutex> lock(tenant_mutex_);
        return tenant_metrics_.size();
    }

    void ResetForTesting() {
        std::unique_lock<std::shared_mutex> lock(tenant_mutex_);
        tenant_metrics_.clear();
        overflow_counters_.success.store(0, std::memory_order_relaxed);
        overflow_counters_.duplicate.store(0, std::memory_order_relaxed);
        overflow_counters_.ratelimit.store(0, std::memory_order_relaxed);
        overflow_counters_.failure.store(0, std::memory_order_relaxed);
        overflow_counters_.redis_down.store(0, std::memory_order_relaxed);
        queue_depth_current_.store(0, std::memory_order_relaxed);
        total_latency_accumulated_.store(0.0, std::memory_order_relaxed);
        latency_sample_count_.store(0, std::memory_order_relaxed);
        redis_down_total_.store(0, std::memory_order_relaxed);
    }

    void DumpMetricsReport() {
        std::cout << "\n=== PRODUCTION METRICS MATRIX SYSTEM REPORT ===\n";
        std::cout << "queue_depth_current: " << queue_depth_current_.load() << "\n";
        std::cout << "notification_idempotency_redis_down_total: " << redis_down_total_.load() << "\n";

        {
            std::shared_lock<std::shared_mutex> lock(tenant_mutex_);
            for (const auto& [tenant, counters] : tenant_metrics_) {
                std::cout << "notification_ingestion_rate_total{tenant=\"" << tenant
                          << "\", status=\"2xx\"}: " << counters->success.load() << "\n";
                std::cout << "notification_ingestion_rate_total{tenant=\"" << tenant
                          << "\", status=\"409\"}: " << counters->duplicate.load() << "\n";
                std::cout << "notification_ingestion_rate_total{tenant=\"" << tenant
                          << "\", status=\"429\"}: " << counters->ratelimit.load() << "\n";
                std::cout << "notification_ingestion_rate_total{tenant=\"" << tenant
                          << "\", status=\"503\"}: " << counters->redis_down.load() << "\n";
                std::cout << "notification_ingestion_rate_total{tenant=\"" << tenant
                          << "\", status=\"5xx\"}: " << counters->failure.load() << "\n";
            }
        }

        double avg_latency = GetAverageDeliveryLatency();
        std::cout << "notification_delivery_latency_seconds (average): " << avg_latency << "s\n";
        std::cout << "================================================\n\n";
    }

    std::string GeneratePrometheusFormat() {
        std::stringstream ss;

        ss << "# HELP queue_depth_current Current number of backlogged messages in engine storage.\n"
           << "# TYPE queue_depth_current gauge\n"
           << "queue_depth_current " << queue_depth_current_.load(std::memory_order_relaxed) << "\n\n";

        double avg_latency = GetAverageDeliveryLatency();

        ss << "# HELP notification_delivery_latency_seconds Average system delivery time metrics.\n"
           << "# TYPE notification_delivery_latency_seconds gauge\n"
           << "notification_delivery_latency_seconds " << avg_latency << "\n\n";

        ss << "# HELP notification_idempotency_redis_down_total Total requests rejected or fallen back due to Redis unavailability.\n"
           << "# TYPE notification_idempotency_redis_down_total counter\n"
           << "notification_idempotency_redis_down_total " << redis_down_total_.load(std::memory_order_relaxed) << "\n\n";

        ss << "# HELP notification_ingestion_rate_total Cumulative count of notification events processed.\n"
           << "# TYPE notification_ingestion_rate_total counter\n";

        std::shared_lock<std::shared_mutex> lock(tenant_mutex_);
        for (const auto& [tenant, counters] : tenant_metrics_) {
            ss << "notification_ingestion_rate_total{tenant=\"" << tenant << "\",status=\"200\"} "
               << counters->success.load(std::memory_order_relaxed) << "\n";
            ss << "notification_ingestion_rate_total{tenant=\"" << tenant << "\",status=\"409\"} "
               << counters->duplicate.load(std::memory_order_relaxed) << "\n";
            ss << "notification_ingestion_rate_total{tenant=\"" << tenant << "\",status=\"429\"} "
               << counters->ratelimit.load(std::memory_order_relaxed) << "\n";
            ss << "notification_ingestion_rate_total{tenant=\"" << tenant << "\",status=\"503\"} "
               << counters->redis_down.load(std::memory_order_relaxed) << "\n";
            ss << "notification_ingestion_rate_total{tenant=\"" << tenant << "\",status=\"500\"} "
               << counters->failure.load(std::memory_order_relaxed) << "\n";
        }

        return ss.str();
    }

private:
    MetricsEngine() = default;

    TenantCounters* GetOrCreateTenantCounters(const std::string& tenant_id) {
        {
            std::shared_lock<std::shared_mutex> read_lock(tenant_mutex_);
            auto it = tenant_metrics_.find(tenant_id);
            if (it != tenant_metrics_.end()) [[likely]] {
                return it->second.get();
            }
        }

        std::unique_lock<std::shared_mutex> write_lock(tenant_mutex_);
        auto it = tenant_metrics_.find(tenant_id);
        if (it != tenant_metrics_.end()) {
            return it->second.get();
        }
        if (tenant_metrics_.size() >= MAX_TENANTS) {
            return &overflow_counters_;
        }
        auto [inserted_it, _] = tenant_metrics_.emplace(tenant_id, std::make_unique<TenantCounters>());
        return inserted_it->second.get();
    }

    mutable std::shared_mutex tenant_mutex_;
    std::unordered_map<std::string, std::unique_ptr<TenantCounters>> tenant_metrics_;
    TenantCounters overflow_counters_;

    std::atomic<int64_t> queue_depth_current_{0};
    std::atomic<double> total_latency_accumulated_{0.0};
    std::atomic<uint64_t> latency_sample_count_{0};
    std::atomic<uint64_t> redis_down_total_{0};
};

#endif 