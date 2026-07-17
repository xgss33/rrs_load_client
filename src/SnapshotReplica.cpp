#include "SnapshotReplica.h"

#include <array>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <string_view>
#include <utility>
#include <vector>

namespace rrs_load_client {

namespace {

constexpr std::uint8_t kFullResetFlag = 1U << 0U;
constexpr std::uint8_t kWinnerPresentFlag = 1U << 1U;
constexpr std::uint8_t kKnownFlags = kFullResetFlag | kWinnerPresentFlag;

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

struct PlayerUpdate {
    std::uint64_t player_id{0};
    std::uint16_t visible_ball_mask{0};
    std::uint16_t changed_ball_mask{0};
    std::array<SnapshotBallState, 16> balls{};
};

struct FoodUpdate {
    std::uint16_t food_id{0};
    SnapshotPosition position;
};

struct DecodedSnapshotUpdate {
    std::uint16_t tick_seq{0};
    bool full_reset{false};
    std::vector<PlayerUpdate> player_updates;
    std::vector<std::uint64_t> removed_player_ids;
    std::vector<FoodUpdate> food_updates;
    std::vector<std::uint16_t> removed_food_ids;
    std::optional<std::uint64_t> winner_player_id;
};

bool DecodePlayerUpdates(PayloadReader& reader, DecodedSnapshotUpdate& update)
{
    std::uint8_t player_count = 0;
    if (!reader.ReadU8(player_count)) {
        return false;
    }
    update.player_updates.reserve(player_count);
    for (std::uint16_t player_index = 0; player_index < player_count; ++player_index) {
        auto player = PlayerUpdate{};
        if (!reader.ReadU64(player.player_id)
            || !reader.ReadU16(player.visible_ball_mask)
            || !reader.ReadU16(player.changed_ball_mask)
            || (player.changed_ball_mask & static_cast<std::uint16_t>(~player.visible_ball_mask)) != 0) {
            return false;
        }

        for (std::size_t ball_index = 0; ball_index < player.balls.size(); ++ball_index) {
            const auto ball_mask = static_cast<std::uint16_t>(1U << ball_index);
            if ((player.changed_ball_mask & ball_mask) == 0) {
                continue;
            }
            auto& ball = player.balls[ball_index];
            if (!reader.ReadI16(ball.position.x)
                || !reader.ReadI16(ball.position.y)
                || !reader.ReadU16(ball.radius)) {
                return false;
            }
        }
        update.player_updates.push_back(std::move(player));
    }
    return true;
}

bool DecodePlayerRemovals(PayloadReader& reader, DecodedSnapshotUpdate& update)
{
    std::uint8_t removal_count = 0;
    if (!reader.ReadU8(removal_count)) {
        return false;
    }
    update.removed_player_ids.reserve(removal_count);
    for (std::uint16_t removal_index = 0; removal_index < removal_count; ++removal_index) {
        std::uint64_t player_id = 0;
        if (!reader.ReadU64(player_id)) {
            return false;
        }
        update.removed_player_ids.push_back(player_id);
    }
    return true;
}

bool DecodeFoodUpdates(PayloadReader& reader, DecodedSnapshotUpdate& update)
{
    std::uint16_t food_count = 0;
    if (!reader.ReadU16(food_count)) {
        return false;
    }
    update.food_updates.reserve(food_count);
    for (std::uint32_t food_index = 0; food_index < food_count; ++food_index) {
        auto food = FoodUpdate{};
        if (!reader.ReadU16(food.food_id)
            || !reader.ReadI16(food.position.x)
            || !reader.ReadI16(food.position.y)) {
            return false;
        }
        update.food_updates.push_back(food);
    }
    return true;
}

bool DecodeFoodRemovals(PayloadReader& reader, DecodedSnapshotUpdate& update)
{
    std::uint16_t removal_count = 0;
    if (!reader.ReadU16(removal_count)) {
        return false;
    }
    update.removed_food_ids.reserve(removal_count);
    for (std::uint32_t removal_index = 0; removal_index < removal_count; ++removal_index) {
        std::uint16_t food_id = 0;
        if (!reader.ReadU16(food_id)) {
            return false;
        }
        update.removed_food_ids.push_back(food_id);
    }
    return true;
}

std::optional<DecodedSnapshotUpdate> DecodeSnapshotUpdate(std::string_view payload)
{
    auto reader = PayloadReader{payload};
    auto update = DecodedSnapshotUpdate{};
    std::uint8_t flags = 0;
    if (!reader.ReadU16(update.tick_seq)
        || !reader.ReadU8(flags)
        || (flags & static_cast<std::uint8_t>(~kKnownFlags)) != 0) {
        return std::nullopt;
    }
    update.full_reset = (flags & kFullResetFlag) != 0;

    if (!DecodePlayerUpdates(reader, update)
        || !DecodePlayerRemovals(reader, update)
        || !DecodeFoodUpdates(reader, update)
        || !DecodeFoodRemovals(reader, update)) {
        return std::nullopt;
    }

    if ((flags & kWinnerPresentFlag) != 0) {
        std::uint64_t winner_player_id = 0;
        if (!reader.ReadU64(winner_player_id)) {
            return std::nullopt;
        }
        update.winner_player_id = winner_player_id;
    }
    if (!reader.empty()) {
        return std::nullopt;
    }
    return update;
}

} // namespace

bool SnapshotReplica::Apply(std::string_view payload, bool require_full_reset)
{
    auto decoded = DecodeSnapshotUpdate(payload);
    if (!decoded || decoded->full_reset != require_full_reset) {
        return false;
    }
    if (decoded->full_reset
        && (!decoded->removed_player_ids.empty() || !decoded->removed_food_ids.empty())) {
        return false;
    }

    for (const auto& player : decoded->player_updates) {
        if (decoded->full_reset && player.changed_ball_mask != player.visible_ball_mask) {
            return false;
        }
        const auto previous = players_.find(player.player_id);
        if (!decoded->full_reset && previous == players_.end()
            && player.changed_ball_mask != player.visible_ball_mask) {
            return false;
        }
        if (!decoded->full_reset && previous != players_.end()) {
            const auto unchanged_visible_mask = static_cast<std::uint16_t>(
                player.visible_ball_mask & static_cast<std::uint16_t>(~player.changed_ball_mask));
            if ((unchanged_visible_mask & static_cast<std::uint16_t>(~previous->second.visible_ball_mask)) != 0) {
                return false;
            }
        }
    }

    if (decoded->full_reset) {
        players_.clear();
        foods_.clear();
        winner_player_id_.reset();
    }

    for (const auto& player : decoded->player_updates) {
        auto& state = players_[player.player_id];
        state.visible_ball_mask = player.visible_ball_mask;
        for (std::size_t ball_index = 0; ball_index < state.balls.size(); ++ball_index) {
            const auto ball_mask = static_cast<std::uint16_t>(1U << ball_index);
            if ((player.changed_ball_mask & ball_mask) != 0) {
                state.balls[ball_index] = player.balls[ball_index];
            }
        }
    }
    for (const auto player_id : decoded->removed_player_ids) {
        players_.erase(player_id);
    }
    for (const auto& food : decoded->food_updates) {
        foods_[food.food_id] = FoodState{.position = food.position};
    }
    for (const auto food_id : decoded->removed_food_ids) {
        foods_.erase(food_id);
    }
    if (decoded->winner_player_id) {
        winner_player_id_ = decoded->winner_player_id;
    }
    tick_seq_ = decoded->tick_seq;
    return true;
}

} // namespace rrs_load_client
