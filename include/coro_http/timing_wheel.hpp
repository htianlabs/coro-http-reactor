#ifndef CORO_HTTP_TIMING_WHEEL_HPP_
#define CORO_HTTP_TIMING_WHEEL_HPP_

#include <array>
#include <cstddef>
#include <cstdint>
#include <unordered_map>
#include <vector>

namespace coro_http {

/// O(1) Hashed Timing Wheel (Varghese & Lauck) for managing tens of thousands of HTTP Keep-Alive
/// connection idle timeouts without O(log N) min-heap re-indexing on every socket read/write.
///
/// Refreshing an active connection's timeout simply increments its generation counter and appends
/// a lightweight 24-byte entry to the target tick bucket; stale entries from earlier generations
/// are discarded lazily in O(1) when their wheel slot expires.
template <typename ConnId = std::uint64_t, std::size_t WheelSlots = 256>
class HashedTimingWheel {
    static_assert((WheelSlots & (WheelSlots - 1)) == 0, "WheelSlots must be a power of two");

public:
    void schedule_or_refresh(ConnId id, std::size_t timeout_ticks) {
        const std::size_t clamped_ticks = (timeout_ticks == 0) ? 1 : timeout_ticks;
        const std::uint64_t gen = ++latest_gen_[id];
        const std::size_t target_tick = current_tick_ + clamped_ticks;
        const std::size_t slot = target_tick & (WheelSlots - 1);
        const std::size_t rounds = (clamped_ticks - 1) / WheelSlots;

        buckets_[slot].push_back(WheelEntry{id, gen, rounds});
    }

    void cancel(ConnId id) noexcept {
        latest_gen_.erase(id);
    }

    /// Advances the timing wheel by 1 tick and returns all connection IDs whose latest
    /// idle deadline expired on this tick.
    [[nodiscard]] std::vector<ConnId> advance_tick() {
        ++current_tick_;
        const std::size_t slot = current_tick_ & (WheelSlots - 1);
        auto& bucket = buckets_[slot];

        std::vector<ConnId> expired;
        std::size_t write_idx = 0;

        for (std::size_t i = 0; i < bucket.size(); ++i) {
            WheelEntry entry = bucket[i];
            const auto it = latest_gen_.find(entry.id);
            if (it == latest_gen_.end() || it->second != entry.generation) {
                // Stale or cancelled timer entry -> drop in O(1)
                continue;
            }

            if (entry.remaining_rounds > 0) {
                --entry.remaining_rounds;
                bucket[write_idx++] = entry;
            } else {
                expired.push_back(entry.id);
                latest_gen_.erase(it);
            }
        }

        bucket.resize(write_idx);
        return expired;
    }

    [[nodiscard]] std::size_t tracked_connections() const noexcept {
        return latest_gen_.size();
    }

    [[nodiscard]] std::size_t current_tick() const noexcept {
        return current_tick_;
    }

private:
    struct WheelEntry {
        ConnId id;
        std::uint64_t generation;
        std::size_t remaining_rounds;
    };

    std::size_t current_tick_{0};
    std::array<std::vector<WheelEntry>, WheelSlots> buckets_{};
    std::unordered_map<ConnId, std::uint64_t> latest_gen_{};
};

} // namespace coro_http

#endif // CORO_HTTP_TIMING_WHEEL_HPP_
