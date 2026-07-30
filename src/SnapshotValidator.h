#pragma once

#include <cstddef>
#include <cstdint>
#include <string_view>
#include <vector>

namespace rrs_load_client {

class SnapshotValidator {
public:
    bool Apply(std::string_view payload, bool full_snapshot);
    bool match_over() const;

private:
    struct PlayerBaseline {
        std::uint64_t player_id{0};
        std::uint16_t ball_mask{0};
    };

    std::vector<PlayerBaseline> players_;
    std::size_t food_count_{0};
    bool match_over_{false};
};

} // namespace rrs_load_client
