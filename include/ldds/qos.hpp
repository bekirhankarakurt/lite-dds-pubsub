#pragma once

#include <chrono>
#include <cstdint>

namespace ldds {

enum class Reliability : std::uint8_t {
    BestEffort = 0,  ///< fire and forget; gaps are counted but never repaired
    Reliable = 1     ///< in-order delivery, gaps repaired via NACK + retransmit
};

enum class Durability : std::uint8_t {
    Volatile = 0,       ///< a late joiner starts at the first sample it sees
    TransientLocal = 1  ///< a late joiner first receives what the writer still holds in its history
};

/// Per-endpoint quality of service.
struct Qos {
    Reliability reliability{Reliability::BestEffort};
    /// Writer: samples retained for retransmit. Reader: samples queued for take().
    std::uint16_t history_depth{16};
    /// Reader only: maximum silence per matched writer; zero disables the check.
    std::chrono::milliseconds deadline{0};
    /// Reader only: TransientLocal requires Reliable. It is not announced, so remote endpoints
    /// always show Volatile.
    Durability durability{Durability::Volatile};

    [[nodiscard]] static Qos best_effort(std::uint16_t depth = 16) {
        return Qos{Reliability::BestEffort, depth, std::chrono::milliseconds{0}, Durability::Volatile};
    }

    [[nodiscard]] static Qos reliable(std::uint16_t depth = 16) {
        return Qos{Reliability::Reliable, depth, std::chrono::milliseconds{0}, Durability::Volatile};
    }

    [[nodiscard]] Qos with_deadline(std::chrono::milliseconds d) const {
        Qos q = *this;
        q.deadline = d;
        return q;
    }

    [[nodiscard]] Qos with_durability(Durability d) const {
        Qos q = *this;
        q.durability = d;
        return q;
    }
};

[[nodiscard]] inline const char* to_string(Reliability r) noexcept {
    return r == Reliability::Reliable ? "reliable" : "best-effort";
}

}  // namespace ldds
