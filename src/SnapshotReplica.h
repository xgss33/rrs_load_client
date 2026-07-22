#pragma once

#include <array>
#include <cstdint>
#include <optional>
#include <string_view>
#include <unordered_map>
#include <vector>

namespace rrs_load_client {

struct SnapshotPosition {
    std::int16_t x{0};
    std::int16_t y{0};
};

struct SnapshotBallState {
    SnapshotPosition position;
    std::uint16_t radius{0};
};

class SnapshotReplica {
public:
    [[nodiscard]] bool Apply(std::string_view payload, bool require_full_reset);
    bool match_over() const;

private:
    struct PlayerState {
        std::uint16_t visible_ball_mask{0};
        std::array<SnapshotBallState, 16> balls{};
    };

    struct FoodState {
        SnapshotPosition position;
    };

    std::unordered_map<std::uint64_t, PlayerState> players_;
    std::vector<FoodState> foods_;
    std::optional<std::uint64_t> winner_player_id_;
    std::uint16_t tick_seq_{0};
};

} // namespace rrs_load_client
