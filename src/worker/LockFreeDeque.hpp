#ifndef LOCK_FREE_DEQUE_HPP
#define LOCK_FREE_DEQUE_HPP

#include <atomic>
#include <bit>
#include <chrono>
#include <optional>
#include <utility>
#include <vector>
#include "gateway/NotificationPayload.hpp"

class LockFreeDeque {
public:
    explicit LockFreeDeque(size_t capacity = 1024)
        : capacity_(NextPowerOfTwo(capacity)),
          mask_(capacity_ - 1),
          ring_buffer_(capacity_),
          head_(0),
          tail_(0) {}

    // Owner Thread: Pushes elements onto the tail (copy)
    bool PushBack(const NotificationPayload& payload) {
        size_t t = tail_.load(std::memory_order_relaxed);
        size_t h = head_.load(std::memory_order_acquire); // Acquire to observe stealer progress

        if ((t - h) >= capacity_) [[unlikely]] {
            return false;
        }

        ring_buffer_[t & mask_] = payload;

        // Release semantics ensure the payload write is visible before tail increment propagates
        tail_.store(t + 1, std::memory_order_release);
        return true;
    }

    // Owner Thread: Pushes elements onto the tail (move)
    bool PushBack(NotificationPayload&& payload) {
        size_t t = tail_.load(std::memory_order_relaxed);
        size_t h = head_.load(std::memory_order_acquire); // Acquire to observe stealer progress

        if ((t - h) >= capacity_) [[unlikely]] {
            return false;
        }

        ring_buffer_[t & mask_] = std::move(payload);

        // Release semantics ensure the payload write is visible before tail increment propagates
        tail_.store(t + 1, std::memory_order_release);
        return true;
    }

    // Owner Thread: Pops elements from the tail
    std::optional<NotificationPayload> PopBack() {
        size_t t = tail_.load(std::memory_order_relaxed);
        size_t h_check = head_.load(std::memory_order_relaxed);
        if (t <= h_check) [[unlikely]] return std::nullopt;

        t--;
        tail_.store(t, std::memory_order_seq_cst); // Strong barrier to announce intentional pull

        size_t h = head_.load(std::memory_order_seq_cst);
        if (h < t) [[likely]] {
            return std::move(ring_buffer_[t & mask_]);
        } else if (h == t) {
            // Race condition window with a concurrent stealer targeting the last item:
            // copy before CAS so a winning stealer never observes a moved-from slot.
            NotificationPayload payload = ring_buffer_[t & mask_];
            bool won = head_.compare_exchange_strong(h, h + 1, std::memory_order_seq_cst, std::memory_order_relaxed);
            tail_.store(t + 1, std::memory_order_relaxed);
            if (!won) [[unlikely]] {
                return std::nullopt;
            }
            return payload;
        } else {
            // Sibling stealer already shifted the head forward past this tail target
            tail_.store(t + 1, std::memory_order_relaxed);
            return std::nullopt;
        }
    }

    // Concurrent Sibling Threads: Steal elements from the head via sequential consistency loops
    std::optional<NotificationPayload> StealFront() {
        while (true) {
            size_t h = head_.load(std::memory_order_seq_cst);
            size_t t = tail_.load(std::memory_order_seq_cst);

            if (h >= t) [[unlikely]] {
                return std::nullopt;
            }

            // Data read must clear boundaries before index updates
            NotificationPayload payload = ring_buffer_[h & mask_];

            // Core CAS Barrier: Atomic modification with Sequential Consistency constraints
            if (head_.compare_exchange_strong(h, h + 1, std::memory_order_seq_cst, std::memory_order_relaxed)) [[likely]] {
                return payload;
            }
        }
    }

    bool Empty() const {
        return head_.load(std::memory_order_relaxed) >= tail_.load(std::memory_order_relaxed);
    }

    size_t Size() const noexcept {
        size_t h = head_.load(std::memory_order_acquire);
        size_t t = tail_.load(std::memory_order_acquire);
        return (t >= h) ? (t - h) : 0;
    }

    size_t Capacity() const noexcept {
        return capacity_;
    }

    std::optional<NotificationPayload> PeekFront() {
        size_t h = head_.load(std::memory_order_acquire);
        size_t t = tail_.load(std::memory_order_acquire);
        if (h >= t) [[unlikely]] return std::nullopt;
        return ring_buffer_[h & mask_];
    }

    // Zero-copy timestamp peek for aged-steal threshold checks without copying 5 std::strings
    std::optional<std::chrono::steady_clock::time_point> PeekFrontTimestamp() const {
        size_t h = head_.load(std::memory_order_acquire);
        size_t t = tail_.load(std::memory_order_acquire);
        if (h >= t) [[unlikely]] return std::nullopt;
        return ring_buffer_[h & mask_].enqueued_at;
    }

private:
    static size_t NextPowerOfTwo(size_t n) noexcept {
        return (n <= 1) ? 1 : std::bit_ceil(n);
    }

    size_t capacity_;
    size_t mask_;
    std::vector<NotificationPayload> ring_buffer_;
    alignas(64) std::atomic<size_t> head_;
    alignas(64) std::atomic<size_t> tail_;
};

#endif