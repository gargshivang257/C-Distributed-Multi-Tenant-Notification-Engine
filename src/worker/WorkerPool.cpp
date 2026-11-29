#include "worker/WorkerPool.hpp"
#include <iostream>
#include <chrono>
#include <charconv>
#include <mutex>
#include <string_view>
#include <utility>
#include "gateway/Logger.hpp"
#include "queue/RabbitClient.hpp"
#include "agent/RoutingAgent.hpp"

namespace {

inline void AppendNumber(std::string& dst, size_t value) {
    char buf[32];
    auto [ptr, ec] = std::to_chars(buf, buf + sizeof(buf), value);
    if (ec == std::errc{}) {
        dst.append(buf, static_cast<size_t>(ptr - buf));
    }
}

inline void AppendSignedNumber(std::string& dst, long long value) {
    char buf[32];
    auto [ptr, ec] = std::to_chars(buf, buf + sizeof(buf), value);
    if (ec == std::errc{}) {
        dst.append(buf, static_cast<size_t>(ptr - buf));
    }
}

} // namespace 

WorkerPool::WorkerPool(size_t total_threads, RabbitClient& rabbit_client)
    : total_threads_(total_threads), client_(rabbit_client) {
    
    critical_count_ = static_cast<size_t>(static_cast<double>(total_threads_) * 0.70);
    if (critical_count_ == 0) critical_count_ = 1;
    dynamic_count_ = total_threads_ - critical_count_;

    local_caches_.reserve(total_threads_);
    for (size_t i = 0; i < total_threads_; ++i) {
        
        local_caches_.push_back(std::make_unique<LockFreeDeque>(1024));
    }
}

WorkerPool::~WorkerPool() {
    Stop();
}

void WorkerPool::Start() {
    running_.store(true);
    workers_.reserve(total_threads_);

    size_t worker_id = 0;

    for (size_t i = 0; i < critical_count_; ++i) {
        workers_.emplace_back([this, worker_id](std::stop_token st) {
            CriticalWorkerLoop(st, worker_id);
        });
        worker_id++;
    }

    for (size_t i = 0; i < dynamic_count_; ++i) {
        workers_.emplace_back([this, worker_id](std::stop_token st) {
            DynamicWorkerLoop(st, worker_id);
        });
        worker_id++;
    }

    std::cout << "[WORKER POOL] Initialized Lock-Free Atomic Work-Stealing Pool. Critical: " << critical_count_
              << " | Dynamic Stealing: " << dynamic_count_ << "\n";
}

void WorkerPool::Stop() {
    if (running_.exchange(false)) {
        std::cout << "[WORKER POOL] Signaling all execution loops for defensive teardown...\n";
        cv_.notify_all();
        workers_.clear();
    }
}

void WorkerPool::ProcessPayload(const NotificationPayload& payload, size_t worker_id) {
    double mock_current_sms_latency = 0.142;

    std::string_view dynamic_route = RoutingAgent::Instance().DetermineOptimalRoute(payload, mock_current_sms_latency);

    thread_local std::string log_buf;
    log_buf.clear();
    log_buf.append("[WORKER #");
    AppendNumber(log_buf, worker_id);
    log_buf.append("][");
    log_buf.append(payload.tenant_id);
    log_buf.append("] Routed message: ");
    log_buf.append(payload.message_id);
    log_buf.append(" via Optimized Channel: -> [");
    log_buf.append(dynamic_route);
    log_buf.push_back(']');

    SafeLogger::Instance().LogLine(log_buf);
}

void WorkerPool::CriticalWorkerLoop(std::stop_token stop_token, size_t worker_id) {
    while (!stop_token.stop_requested()) {

        std::optional<NotificationPayload> payload = local_caches_[worker_id]->PopBack();

        if (!payload) {
            auto network_payload = client_.ConsumeMessage("critical-priority");
            if (network_payload) [[likely]] {
                payload = std::move(*network_payload);
                payload->enqueued_at = std::chrono::steady_clock::now();
            }
        }

        if (payload) [[likely]] {
            ProcessPayload(*payload, worker_id);
        } else {
            std::unique_lock<std::mutex> lock(pool_mutex_);
            cv_.wait_for(lock, stop_token, std::chrono::milliseconds(5), [this]() {
                return !running_.load();
            });
        }
    }
}

void WorkerPool::DynamicWorkerLoop(std::stop_token stop_token, size_t worker_id) {
    thread_local std::string steal_log_buf;

    while (!stop_token.stop_requested()) {
        std::optional<NotificationPayload> payload = local_caches_[worker_id]->PopBack();

        if (!payload) {
            auto now = std::chrono::steady_clock::now();
            bool stole_any = false;

            for (size_t victim_id = 0; victim_id < critical_count_; ++victim_id) {
                auto oldest_ts = local_caches_[victim_id]->PeekFrontTimestamp();

                if (oldest_ts) {
                    auto delta_t = std::chrono::duration_cast<std::chrono::milliseconds>(now - *oldest_ts).count();

                    if (delta_t > 10) [[unlikely]] {
                        payload = local_caches_[victim_id]->StealFront();

                        if (payload) [[likely]] {
                            steal_log_buf.clear();
                            steal_log_buf.append("[ATOMIC LOCK-FREE SCHEDULER] Dynamic Thread #");
                            AppendNumber(steal_log_buf, worker_id);
                            steal_log_buf.append(" STOLE aged message ");
                            steal_log_buf.append(payload->message_id);
                            steal_log_buf.append(" (Latency: ");
                            AppendSignedNumber(steal_log_buf, delta_t);
                            steal_log_buf.append("ms) lock-free from Thread #");
                            AppendNumber(steal_log_buf, victim_id);
                            SafeLogger::Instance().LogLine(steal_log_buf);
                            stole_any = true;
                            break;
                        }
                    }
                }
            }

            if (!stole_any) {
                payload = std::nullopt;
            }
        }

        if (!payload) {
            auto network_payload = client_.ConsumeMessage("default-priority");
            if (network_payload) [[likely]] {
                payload = std::move(*network_payload);
                payload->enqueued_at = std::chrono::steady_clock::now();
            }
        }

        if (payload) [[likely]] {
            ProcessPayload(*payload, worker_id);
        } else {
            std::unique_lock<std::mutex> lock(pool_mutex_);
            cv_.wait_for(lock, stop_token, std::chrono::milliseconds(10), [this]() {
                return !running_.load();
            });
        }
    }
}