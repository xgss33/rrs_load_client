#include "SnapshotValidator.h"

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <string_view>

namespace rrs_load_client {

namespace {

constexpr std::uint8_t kWinnerPresentFlag = 1U << 0U;
constexpr std::uint8_t kKnownFlags = kWinnerPresentFlag;
constexpr std::size_t kMaxBallsPerPlayer = 16;

class PayloadReader {
public:
    explicit PayloadReader(std::string_view payload) : payload_(payload) {}

    bool ReadU8(std::uint8_t& value)
    {
        if (offset_ + 1 > payload_.size()) {
            return false;
        }
        value = static_cast<std::uint8_t>(static_cast<unsigned char>(payload_[offset_++]));
        return true;
    }

    bool ReadU16(std::uint16_t& value)
    {
        if (offset_ + 2 > payload_.size()) {
            return false;
        }
        value = static_cast<std::uint16_t>(
            (static_cast<std::uint16_t>(static_cast<unsigned char>(payload_[offset_])) << 8U)
            | static_cast<std::uint16_t>(static_cast<unsigned char>(payload_[offset_ + 1])));
        offset_ += 2;
        return true;
    }

    bool ReadI16(std::int16_t& value)
    {
        std::uint16_t encoded = 0;
        if (!ReadU16(encoded)) {
            return false;
        }
        value = static_cast<std::int16_t>(encoded);
        return true;
    }

    bool ReadU64(std::uint64_t& value)
    {
        if (offset_ + 8 > payload_.size()) {
            return false;
        }
        value = 0;
        for (std::size_t byte_index = 0; byte_index < 8; ++byte_index) {
            value = (value << 8U)
                | static_cast<std::uint64_t>(static_cast<unsigned char>(payload_[offset_ + byte_index]));
        }
        offset_ += 8;
        return true;
    }

    bool empty() const { return offset_ == payload_.size(); }

private:
    std::string_view payload_;
    std::size_t offset_{0};
};

} // namespace

bool SnapshotValidator::Apply(std::string_view payload, bool full_snapshot)
{
    auto reader = PayloadReader{payload};
    std::uint16_t tick_seq = 0;
    std::uint8_t flags = 0;
    std::uint8_t player_count = 0;
    if (!reader.ReadU16(tick_seq)
        || !reader.ReadU8(flags)
        || (flags & static_cast<std::uint8_t>(~kKnownFlags)) != 0
        || !reader.ReadU8(player_count)) {
        return false;
    }

    if (full_snapshot) {
        players_.clear();
        players_.reserve(player_count);
        match_over_ = false;
    }

    for (std::uint16_t player_index = 0; player_index < player_count; ++player_index) {
        std::uint64_t player_id = 0;
        std::uint16_t ball_mask = 0;
        std::uint16_t changed_ball_mask = 0;
        if (!reader.ReadU64(player_id)
            || !reader.ReadU16(ball_mask)
            || !reader.ReadU16(changed_ball_mask)
            || (changed_ball_mask & static_cast<std::uint16_t>(~ball_mask)) != 0
            || (full_snapshot && changed_ball_mask != ball_mask)) {
            return false;
        }

        auto previous = std::ranges::lower_bound(players_, player_id, {}, &PlayerBaseline::player_id);
        const auto player_exists = previous != players_.end() && previous->player_id == player_id;
        if ((full_snapshot && player_exists)
            || (!full_snapshot && !player_exists && changed_ball_mask != ball_mask)) {
            return false;
        }
        if (!full_snapshot && player_exists) {
            const auto unchanged_ball_mask = static_cast<std::uint16_t>(
                ball_mask & static_cast<std::uint16_t>(~changed_ball_mask));
            if ((unchanged_ball_mask & static_cast<std::uint16_t>(~previous->ball_mask)) != 0) {
                return false;
            }
        }

        if (player_exists) {
            previous->ball_mask = ball_mask;
        } else {
            players_.insert(previous, PlayerBaseline{.player_id = player_id, .ball_mask = ball_mask});
        }
        for (std::size_t ball_index = 0; ball_index < kMaxBallsPerPlayer; ++ball_index) {
            const auto current_ball_mask = static_cast<std::uint16_t>(1U << ball_index);
            if ((changed_ball_mask & current_ball_mask) == 0) {
                continue;
            }
            std::int16_t position_x = 0;
            std::int16_t position_y = 0;
            std::uint16_t radius = 0;
            if (!reader.ReadI16(position_x) || !reader.ReadI16(position_y) || !reader.ReadU16(radius)) {
                return false;
            }
        }
    }

    std::uint8_t removal_count = 0;
    if (!reader.ReadU8(removal_count) || (full_snapshot && removal_count != 0)) {
        return false;
    }
    for (std::uint16_t removal_index = 0; removal_index < removal_count; ++removal_index) {
        std::uint64_t player_id = 0;
        if (!reader.ReadU64(player_id)) {
            return false;
        }
        const auto player = std::ranges::lower_bound(players_, player_id, {}, &PlayerBaseline::player_id);
        if (player != players_.end() && player->player_id == player_id) {
            players_.erase(player);
        }
    }

    std::uint16_t food_update_count = 0;
    if (!reader.ReadU16(food_update_count)) {
        return false;
    }
    if (full_snapshot) {
        food_count_ = food_update_count;
    }
    for (std::uint32_t update_index = 0; update_index < food_update_count; ++update_index) {
        std::uint16_t food_index = 0;
        std::int16_t position_x = 0;
        std::int16_t position_y = 0;
        if (!reader.ReadU16(food_index)
            || !reader.ReadI16(position_x)
            || !reader.ReadI16(position_y)
            || food_index >= food_count_
            || (full_snapshot && food_index != update_index)) {
            return false;
        }
    }

    if ((flags & kWinnerPresentFlag) != 0) {
        std::uint64_t winner_player_id = 0;
        if (!reader.ReadU64(winner_player_id)) {
            return false;
        }
        match_over_ = true;
    }
    return reader.empty();
}

bool SnapshotValidator::match_over() const
{
    return match_over_;
}

} // namespace rrs_load_client
