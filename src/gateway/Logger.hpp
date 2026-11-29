#ifndef LOGGER_HPP
#define LOGGER_HPP

#include <atomic>
#include <iostream>
#include <mutex>
#include <string>

class SafeLogger {
public:
    static SafeLogger& Instance() {
        static SafeLogger instance;
        return instance;
    }

    void SetEnabled(bool enabled) noexcept {
        enabled_.store(enabled, std::memory_order_relaxed);
    }

    bool IsEnabled() const noexcept {
        return enabled_.load(std::memory_order_relaxed);
    }

    void LogLine(const std::string& accurate_log_line) {
        if (!enabled_.load(std::memory_order_relaxed)) {
            return;
        }
        std::lock_guard<std::mutex> lock(mutex_);
        std::cout << accurate_log_line << std::endl;
    }

private:
    SafeLogger() = default;
    std::atomic<bool> enabled_{true};
    std::mutex mutex_;
};

#endif 