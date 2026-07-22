#include "SnapshotReplica.h"

#include <algorithm>
#include <arpa/inet.h>
#include <cerrno>
#include <chrono>
#include <cmath>
#include <csignal>
#include <cstdint>
#include <cstring>
#include <deque>
#include <filesystem>
#include <fstream>
#include <iomanip>
#include <iostream>
#include <limits>
#include <map>
#include <netinet/in.h>
#include <optional>
#include <random>
#include <sstream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <sys/epoll.h>
#include <sys/socket.h>
#include <unistd.h>
#include <utility>
#include <vector>

namespace rrs_load_client {

volatile std::sig_atomic_t g_stop_requested = 0;

constexpr std::size_t kLengthFieldSize = 4;
constexpr std::size_t kMessageTypeSize = 1;
constexpr std::uint32_t kMaxFrameLength = 64 * 1024;
constexpr std::uint64_t kDefaultPlayerIdStart = 1'000'000;
constexpr std::int16_t kInputScale = 10'000;
constexpr std::uint8_t kSplitInputFlag = 1U << 0U;
constexpr auto kMatchRestartDelay = std::chrono::seconds{2};

enum class ClientMessageType : std::uint8_t {
    kJoin = 1,
    kReconnect = 2,
    kInput = 3,
    kLeave = 4,
};

enum class ServerMessageType : std::uint8_t {
    kJoinOk = 101,
    kReconnectOk = 102,
    kSnapshot = 103,
    kError = 104,
};

enum class ClientState {
    kConnecting,
    kConnected,
    kJoinSent,
    kJoined,
    kReconnecting,
    kLeaving,
    kClosed,
};

enum class CloseKind {
    kNormal,
    kAbnormal,
};

struct Config {
    std::uint32_t client_count{0};
    std::string host{"127.0.0.1"};
    std::uint16_t port{9000};
    std::uint32_t input_hz{30};
    std::uint32_t connect_batch{64};
    std::chrono::seconds report_interval{5};
    std::chrono::milliseconds shutdown_grace{2000};
    std::optional<std::chrono::seconds> duration;
};

struct ServerFrame {
    std::uint8_t message_type{0};
    std::string payload;
};

struct Stats {
    std::uint64_t connect_started{0};
    std::uint64_t connect_ok{0};
    std::uint64_t connect_failed{0};
    std::uint64_t join_sent{0};
    std::uint64_t join_ok{0};
    std::uint64_t reconnect_started{0};
    std::uint64_t reconnect_ok{0};
    std::uint64_t reconnect_failed{0};
    std::uint64_t input_sent{0};
    std::uint64_t split_sent{0};
    std::uint64_t leave_sent{0};
    std::uint64_t matches_completed{0};
    std::uint64_t match_restarts_started{0};
    std::uint64_t match_restarts_joined{0};
    std::uint64_t snapshot_received{0};
    std::uint64_t server_error_received{0};
    std::uint64_t bytes_in_total{0};
    std::uint64_t bytes_out_total{0};
    std::map<std::string, std::uint64_t> normal_close_summary;
    std::map<std::string, std::uint64_t> abnormal_close_summary;
};

struct Client {
    std::uint32_t index{0};
    int fd{-1};
    bool awaiting_connect{false};
    ClientState state{ClientState::kClosed};
    std::uint64_t player_id{0};
    std::uint64_t session_id{0};
    std::uint64_t generation{0};
    std::string read_buffer;
    std::deque<std::string> write_queue;
    std::size_t write_offset{0};
    std::chrono::steady_clock::time_point next_input_at{};
    std::chrono::steady_clock::time_point last_direction_at{};
    std::chrono::steady_clock::time_point pause_until{};
    std::chrono::steady_clock::time_point next_turn_change_at{};
    std::chrono::steady_clock::time_point next_split_at{};
    std::chrono::steady_clock::time_point next_reconnect_at{};
    std::chrono::steady_clock::time_point next_match_start_at{};
    double angle{0.0};
    double turn_rate{0.0};
    bool leave_enqueued{false};
    bool restart_after_match{false};
    std::uint64_t bytes_in_total{0};
    std::uint64_t bytes_out_total{0};
    std::uint8_t last_server_message_type{0};
    SnapshotReplica snapshot_replica;
};

class ProtocolError : public std::runtime_error {
public:
    explicit ProtocolError(const std::string& message)
        : std::runtime_error(message)
    {
    }
};

class FileLogger {
public:
    FileLogger(const Config& config, std::string timezone)
        : timezone_(std::move(timezone))
    {
        std::filesystem::create_directories("logs");
        path_ = std::filesystem::path{"logs"} / BuildLogFileName(config);
        stream_.open(path_, std::ios::out | std::ios::trunc);
        if (!stream_) {
            throw std::runtime_error("failed to open log file " + path_.string());
        }
    }

    void WriteSummary(const Config& config,
                      const std::vector<Client>& clients,
                      const Stats& stats,
                      std::uint64_t bytes_in_per_sec,
                      std::uint64_t bytes_out_per_sec,
                      std::uint64_t snapshot_per_sec,
                      std::uint64_t input_sent_per_sec)
    {
        stream_ << "summary"
                << " ts=" << CurrentTimestamp()
                << " timezone=" << timezone_
                << " target_connections=" << config.client_count
                << " active_connections=" << CountActiveConnections(clients)
                << " joined_connections=" << CountState(clients, ClientState::kJoined)
                << " reconnecting_connections=" << CountState(clients, ClientState::kReconnecting)
                << " closed_connections=" << CountState(clients, ClientState::kClosed)
                << " join_ok_total=" << stats.join_ok
                << " reconnect_ok_total=" << stats.reconnect_ok
                << " matches_completed_total=" << stats.matches_completed
                << " match_restarts_started_total=" << stats.match_restarts_started
                << " match_restarts_joined_total=" << stats.match_restarts_joined
                << " snapshot_total=" << stats.snapshot_received
                << " input_sent_total=" << stats.input_sent
                << " split_sent_total=" << stats.split_sent
                << " bytes_in_per_sec=" << bytes_in_per_sec
                << " bytes_out_per_sec=" << bytes_out_per_sec
                << " snapshot_per_sec=" << snapshot_per_sec
                << " input_sent_per_sec=" << input_sent_per_sec
                << '\n';
        stream_.flush();
    }

    void WriteAbnormalEvent(const Client& client, std::string_view reason, int error_number)
    {
        stream_ << "abnormal_event"
                << " ts=" << CurrentTimestamp()
                << " client_index=" << client.index
                << " fd=" << client.fd
                << " state=" << ToString(client.state)
                << " reason=" << reason
                << " errno=" << error_number
                << " session_id=" << client.session_id
                << " generation=" << client.generation
                << " bytes_in_total=" << client.bytes_in_total
                << " bytes_out_total=" << client.bytes_out_total
                << " last_server_message_type=" << static_cast<unsigned>(client.last_server_message_type)
                << '\n';
        stream_.flush();
    }

    void WriteFinalSummary(const Config& config, const Stats& stats)
    {
        stream_ << "final_summary"
                << " ts=" << CurrentTimestamp()
                << " timezone=" << timezone_
                << " target_connections=" << config.client_count
                << " connect_started=" << stats.connect_started
                << " connect_ok=" << stats.connect_ok
                << " connect_failed=" << stats.connect_failed
                << " join_sent=" << stats.join_sent
                << " join_ok=" << stats.join_ok
                << " reconnect_started=" << stats.reconnect_started
                << " reconnect_ok=" << stats.reconnect_ok
                << " reconnect_failed=" << stats.reconnect_failed
                << " input_sent=" << stats.input_sent
                << " split_sent=" << stats.split_sent
                << " leave_sent=" << stats.leave_sent
                << " matches_completed=" << stats.matches_completed
                << " match_restarts_started=" << stats.match_restarts_started
                << " match_restarts_joined=" << stats.match_restarts_joined
                << " snapshot_received=" << stats.snapshot_received
                << " server_error_received=" << stats.server_error_received
                << " bytes_in_total=" << stats.bytes_in_total
                << " bytes_out_total=" << stats.bytes_out_total
                << " normal_close_summary=" << FormatSummaryMap(stats.normal_close_summary)
                << " abnormal_close_summary=" << FormatSummaryMap(stats.abnormal_close_summary)
                << '\n';
        stream_.flush();
    }

    const std::filesystem::path& path() const
    {
        return path_;
    }

private:
    static std::string BuildLogFileName(const Config& config)
    {
        std::ostringstream output;
        output << FileTimestamp()
               << "_conn" << config.client_count
               << "_host" << SanitizeFilePart(config.host)
               << "_port" << config.port
               << ".log";
        return output.str();
    }

    static std::string SanitizeFilePart(const std::string& input)
    {
        std::string output;
        output.reserve(input.size());
        for (const char ch : input) {
            if ((ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') || (ch >= '0' && ch <= '9') || ch == '.' || ch == '_' || ch == '-') {
                output.push_back(ch);
            } else {
                output.push_back('_');
            }
        }
        return output;
    }

    static std::string FileTimestamp()
    {
        return FormatTime("%Y%m%d_%H%M%S");
    }

    static std::string CurrentTimestamp()
    {
        return FormatTime("%Y-%m-%dT%H:%M:%S%z");
    }

    static std::string FormatTime(const char* format)
    {
        const auto now = std::time(nullptr);
        std::tm local_time{};
        localtime_r(&now, &local_time);

        char buffer[64]{};
        if (std::strftime(buffer, sizeof(buffer), format, &local_time) == 0) {
            return "time_format_failed";
        }
        return buffer;
    }

    static std::uint64_t CountState(const std::vector<Client>& clients, ClientState state)
    {
        std::uint64_t count = 0;
        for (const auto& client : clients) {
            if (client.state == state) {
                ++count;
            }
        }
        return count;
    }

    static std::uint64_t CountActiveConnections(const std::vector<Client>& clients)
    {
        std::uint64_t count = 0;
        for (const auto& client : clients) {
            if (client.fd >= 0) {
                ++count;
            }
        }
        return count;
    }

    static std::string FormatSummaryMap(const std::map<std::string, std::uint64_t>& values)
    {
        if (values.empty()) {
            return "-";
        }

        std::ostringstream output;
        bool first = true;
        for (const auto& [key, value] : values) {
            if (!first) {
                output << ',';
            }
            first = false;
            output << key << ':' << value;
        }
        return output.str();
    }

    static std::string ToString(ClientState state)
    {
        switch (state) {
        case ClientState::kConnecting:
            return "CONNECTING";
        case ClientState::kConnected:
            return "CONNECTED";
        case ClientState::kJoinSent:
            return "JOIN_SENT";
        case ClientState::kJoined:
            return "JOINED";
        case ClientState::kReconnecting:
            return "RECONNECTING";
        case ClientState::kLeaving:
            return "LEAVING";
        case ClientState::kClosed:
            return "CLOSED";
        }
        return "UNKNOWN";
    }

    std::string timezone_;
    std::filesystem::path path_;
    std::ofstream stream_;
};

void HandleStopSignal(int)
{
    g_stop_requested = 1;
}

std::string CurrentTimezoneLabel()
{
    const auto now = std::time(nullptr);
    std::tm local_time{};
    localtime_r(&now, &local_time);

    char zone_name[32]{};
    char zone_offset[32]{};
    const auto name_ok = std::strftime(zone_name, sizeof(zone_name), "%Z", &local_time) != 0;
    const auto offset_ok = std::strftime(zone_offset, sizeof(zone_offset), "%z", &local_time) != 0;
    if (name_ok && offset_ok) {
        return std::string{zone_name} + zone_offset;
    }
    return "unknown";
}

std::string StateToString(ClientState state)
{
    switch (state) {
    case ClientState::kConnecting:
        return "CONNECTING";
    case ClientState::kConnected:
        return "CONNECTED";
    case ClientState::kJoinSent:
        return "JOIN_SENT";
    case ClientState::kJoined:
        return "JOINED";
    case ClientState::kReconnecting:
        return "RECONNECTING";
    case ClientState::kLeaving:
        return "LEAVING";
    case ClientState::kClosed:
        return "CLOSED";
    }
    return "UNKNOWN";
}

void AppendU8(std::string& output, std::uint8_t value)
{
    output.push_back(static_cast<char>(value));
}

void AppendU16(std::string& output, std::uint16_t value)
{
    output.push_back(static_cast<char>((value >> 8U) & 0xFFU));
    output.push_back(static_cast<char>(value & 0xFFU));
}

void AppendU32(std::string& output, std::uint32_t value)
{
    output.push_back(static_cast<char>((value >> 24U) & 0xFFU));
    output.push_back(static_cast<char>((value >> 16U) & 0xFFU));
    output.push_back(static_cast<char>((value >> 8U) & 0xFFU));
    output.push_back(static_cast<char>(value & 0xFFU));
}

void AppendU64(std::string& output, std::uint64_t value)
{
    for (int shift = 56; shift >= 0; shift -= 8) {
        output.push_back(static_cast<char>((value >> static_cast<unsigned>(shift)) & 0xFFU));
    }
}

void AppendI16(std::string& output, std::int16_t value)
{
    AppendU16(output, static_cast<std::uint16_t>(value));
}

std::uint32_t ReadU32At(const std::string& input, std::size_t offset)
{
    return (static_cast<std::uint32_t>(static_cast<unsigned char>(input[offset])) << 24U)
        | (static_cast<std::uint32_t>(static_cast<unsigned char>(input[offset + 1])) << 16U)
        | (static_cast<std::uint32_t>(static_cast<unsigned char>(input[offset + 2])) << 8U)
        | static_cast<std::uint32_t>(static_cast<unsigned char>(input[offset + 3]));
}

std::uint64_t ReadU64At(const std::string& input, std::size_t offset)
{
    std::uint64_t value = 0;
    for (std::size_t index = 0; index < 8; ++index) {
        value = (value << 8U) | static_cast<std::uint64_t>(static_cast<unsigned char>(input[offset + index]));
    }
    return value;
}

std::string EncodeFrame(ClientMessageType message_type, const std::string& payload)
{
    const auto length = static_cast<std::uint32_t>(kMessageTypeSize + payload.size());
    std::string output;
    output.reserve(kLengthFieldSize + length);
    AppendU32(output, length);
    AppendU8(output, static_cast<std::uint8_t>(message_type));
    output.append(payload);
    return output;
}

std::string EncodeJoin(std::uint64_t player_id)
{
    std::string payload;
    payload.reserve(8);
    AppendU64(payload, player_id);
    return EncodeFrame(ClientMessageType::kJoin, payload);
}

std::string EncodeReconnect(std::uint64_t session_id)
{
    std::string payload;
    payload.reserve(8);
    AppendU64(payload, session_id);
    return EncodeFrame(ClientMessageType::kReconnect, payload);
}

std::string EncodeInput(std::int16_t move_x, std::int16_t move_y, std::uint8_t input_flags)
{
    std::string payload;
    payload.reserve(5);
    AppendI16(payload, move_x);
    AppendI16(payload, move_y);
    AppendU8(payload, input_flags);
    return EncodeFrame(ClientMessageType::kInput, payload);
}

std::string EncodeLeave()
{
    return EncodeFrame(ClientMessageType::kLeave, {});
}

std::optional<ServerFrame> TryDecodeFrame(std::string& buffer)
{
    if (buffer.size() < kLengthFieldSize) {
        return std::nullopt;
    }

    const auto length = ReadU32At(buffer, 0);
    if (length < kMessageTypeSize || length > kMaxFrameLength) {
        throw ProtocolError("invalid frame length");
    }

    const auto frame_size = kLengthFieldSize + static_cast<std::size_t>(length);
    if (buffer.size() < frame_size) {
        return std::nullopt;
    }

    ServerFrame frame{
        .message_type = static_cast<std::uint8_t>(buffer[kLengthFieldSize]),
        .payload = buffer.substr(kLengthFieldSize + kMessageTypeSize, static_cast<std::size_t>(length) - kMessageTypeSize),
    };
    buffer.erase(0, frame_size);
    return frame;
}

void PrintUsage(std::string_view program)
{
    std::cerr
        << "Usage: " << program << " <connection_count> [--host <ip>] [--port <port>] "
        << "[--input-hz <hz>] [--connect-batch <n>] [--report-sec <sec>] "
        << "[--shutdown-grace-ms <ms>] [--duration-sec <sec>]\n";
}

std::uint32_t ParseU32(std::string_view value, std::string_view name)
{
    const auto parsed = std::stoull(std::string{value});
    if (parsed > std::numeric_limits<std::uint32_t>::max()) {
        throw std::runtime_error(std::string{name} + " is too large");
    }
    return static_cast<std::uint32_t>(parsed);
}

std::uint16_t ParseU16(std::string_view value, std::string_view name)
{
    const auto parsed = std::stoull(std::string{value});
    if (parsed > std::numeric_limits<std::uint16_t>::max()) {
        throw std::runtime_error(std::string{name} + " is too large");
    }
    return static_cast<std::uint16_t>(parsed);
}

Config ParseConfig(int argc, char* argv[])
{
    if (argc < 2) {
        PrintUsage(argv[0]);
        throw std::runtime_error("missing connection_count");
    }

    Config config;
    config.client_count = ParseU32(argv[1], "connection_count");
    if (config.client_count == 0) {
        throw std::runtime_error("connection_count must be positive");
    }

    for (int index = 2; index < argc; ++index) {
        const auto option = std::string_view{argv[index]};
        const auto require_value = [&]() -> std::string_view {
            if (index + 1 >= argc) {
                throw std::runtime_error("missing value for " + std::string{option});
            }
            ++index;
            return argv[index];
        };

        if (option == "--host") {
            config.host = std::string{require_value()};
        } else if (option == "--port") {
            config.port = ParseU16(require_value(), "port");
        } else if (option == "--input-hz") {
            config.input_hz = ParseU32(require_value(), "input_hz");
        } else if (option == "--connect-batch") {
            config.connect_batch = ParseU32(require_value(), "connect_batch");
        } else if (option == "--report-sec") {
            config.report_interval = std::chrono::seconds{ParseU32(require_value(), "report_sec")};
        } else if (option == "--shutdown-grace-ms") {
            config.shutdown_grace = std::chrono::milliseconds{ParseU32(require_value(), "shutdown_grace_ms")};
        } else if (option == "--duration-sec") {
            config.duration = std::chrono::seconds{ParseU32(require_value(), "duration_sec")};
        } else {
            throw std::runtime_error("unknown option " + std::string{option});
        }
    }

    if (config.input_hz == 0 || config.connect_batch == 0 || config.report_interval.count() <= 0) {
        throw std::runtime_error("input_hz, connect_batch and report_sec must be positive");
    }

    return config;
}

bool UpdateEpollInterest(int epoll_fd, const Client& client)
{
    if (client.fd < 0) {
        return true;
    }

    epoll_event event{};
    event.events = EPOLLIN | EPOLLRDHUP | EPOLLERR | EPOLLHUP;
    if (client.awaiting_connect || !client.write_queue.empty()) {
        event.events |= EPOLLOUT;
    }
    event.data.fd = client.fd;
    return ::epoll_ctl(epoll_fd, EPOLL_CTL_MOD, client.fd, &event) == 0;
}

bool RegisterClient(int epoll_fd, const Client& client)
{
    epoll_event event{};
    event.events = EPOLLIN | EPOLLOUT | EPOLLRDHUP | EPOLLERR | EPOLLHUP;
    event.data.fd = client.fd;
    return ::epoll_ctl(epoll_fd, EPOLL_CTL_ADD, client.fd, &event) == 0;
}

int StartConnect(const Config& config, int& error_number)
{
    error_number = 0;
    const auto fd = ::socket(AF_INET, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0);
    if (fd < 0) {
        error_number = errno;
        return -1;
    }

    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_port = htons(config.port);
    if (::inet_pton(AF_INET, config.host.c_str(), &address.sin_addr) != 1) {
        error_number = EINVAL;
        ::close(fd);
        return -1;
    }

    const auto result = ::connect(fd, reinterpret_cast<const sockaddr*>(&address), sizeof(address));
    if (result < 0 && errno != EINPROGRESS) {
        error_number = errno;
        ::close(fd);
        return -1;
    }

    return fd;
}

void RecordCloseSummary(Stats& stats, CloseKind kind, std::string_view reason)
{
    auto& summary = kind == CloseKind::kNormal ? stats.normal_close_summary : stats.abnormal_close_summary;
    ++summary[std::string{reason}];
}

void RecordAbnormalWithoutFd(Client& client, Stats& stats, FileLogger& logger, std::string_view reason, int error_number)
{
    client.state = ClientState::kClosed;
    RecordCloseSummary(stats, CloseKind::kAbnormal, reason);
    logger.WriteAbnormalEvent(client, reason, error_number);
}

void CloseClientFd(int epoll_fd,
                   std::map<int, std::uint32_t>& fd_to_client,
                   Client& client,
                   Stats& stats,
                   FileLogger& logger,
                   CloseKind kind,
                   std::string_view reason,
                   int error_number,
                   bool mark_closed)
{
    if (client.fd >= 0) {
        ::epoll_ctl(epoll_fd, EPOLL_CTL_DEL, client.fd, nullptr);
        fd_to_client.erase(client.fd);
        ::close(client.fd);
        client.fd = -1;
    }

    client.awaiting_connect = false;
    client.read_buffer.clear();
    client.write_queue.clear();
    client.write_offset = 0;
    client.leave_enqueued = false;
    RecordCloseSummary(stats, kind, reason);
    if (kind == CloseKind::kAbnormal) {
        logger.WriteAbnormalEvent(client, reason, error_number);
    }
    if (mark_closed) {
        client.state = ClientState::kClosed;
    }
}

bool StartClientConnection(const Config& config,
                           int epoll_fd,
                           std::map<int, std::uint32_t>& fd_to_client,
                           Client& client,
                           Stats& stats,
                           FileLogger& logger,
                           bool reconnect)
{
    int connect_error = 0;
    const auto fd = StartConnect(config, connect_error);
    ++stats.connect_started;
    if (fd < 0) {
        ++stats.connect_failed;
        if (reconnect) {
            ++stats.reconnect_failed;
            RecordAbnormalWithoutFd(client, stats, logger, "reconnect_failed", connect_error);
        } else {
            RecordAbnormalWithoutFd(client, stats, logger, "connect_failed", connect_error);
        }
        return false;
    }

    client.fd = fd;
    client.awaiting_connect = true;
    client.state = reconnect ? ClientState::kReconnecting : ClientState::kConnecting;
    if (!RegisterClient(epoll_fd, client)) {
        const auto error_number = errno;
        ++stats.connect_failed;
        if (reconnect) {
            ++stats.reconnect_failed;
            CloseClientFd(epoll_fd, fd_to_client, client, stats, logger, CloseKind::kAbnormal, "reconnect_failed", error_number, true);
        } else {
            CloseClientFd(epoll_fd, fd_to_client, client, stats, logger, CloseKind::kAbnormal, "connect_failed", error_number, true);
        }
        return false;
    }

    fd_to_client.emplace(fd, client.index);
    return true;
}

bool FinishConnect(Client& client, Stats& stats)
{
    int socket_error = 0;
    socklen_t length = sizeof(socket_error);
    if (::getsockopt(client.fd, SOL_SOCKET, SO_ERROR, &socket_error, &length) < 0) {
        return false;
    }
    if (socket_error != 0) {
        errno = socket_error;
        return false;
    }

    client.awaiting_connect = false;
    ++stats.connect_ok;
    if (client.state == ClientState::kReconnecting) {
        client.write_queue.push_back(EncodeReconnect(client.session_id));
        return true;
    }

    client.state = ClientState::kConnected;
    client.write_queue.push_back(EncodeJoin(client.player_id));
    client.state = ClientState::kJoinSent;
    ++stats.join_sent;
    return true;
}

std::chrono::steady_clock::time_point ScheduleReconnectAt(std::mt19937_64& rng,
                                                           std::chrono::steady_clock::time_point now,
                                                           bool after_success)
{
    std::exponential_distribution<double> reconnect_delay{1.0 / 300.0};
    const auto base_delay = after_success ? 60.0 : 10.0;
    const auto seconds = base_delay + reconnect_delay(rng);
    return now + std::chrono::duration_cast<std::chrono::steady_clock::duration>(std::chrono::duration<double>{seconds});
}

std::chrono::steady_clock::time_point ScheduleSplitAt(std::mt19937_64& rng,
                                                       std::chrono::steady_clock::time_point now)
{
    std::uniform_int_distribution<int> split_delay_seconds{5, 15};
    return now + std::chrono::seconds{split_delay_seconds(rng)};
}

void InitializeMovement(Client& client, std::mt19937_64& rng, std::chrono::steady_clock::time_point now)
{
    std::uniform_real_distribution<double> angle_dist{0.0, 6.283185307179586};
    std::uniform_real_distribution<double> turn_dist{-0.8, 0.8};
    client.angle = angle_dist(rng);
    client.turn_rate = turn_dist(rng);
    client.last_direction_at = now;
    client.pause_until = now;
    client.next_turn_change_at = now;
    client.next_split_at = ScheduleSplitAt(rng, now);
    client.next_reconnect_at = ScheduleReconnectAt(rng, now, false);
}

std::pair<std::int16_t, std::int16_t> MakeInputDirection(Client& client,
                                                          std::mt19937_64& rng,
                                                          std::chrono::steady_clock::time_point now)
{
    if (client.last_direction_at.time_since_epoch().count() == 0) {
        client.last_direction_at = now;
    }

    const auto elapsed = std::chrono::duration<double>(now - client.last_direction_at).count();
    client.last_direction_at = now;

    if (now >= client.next_turn_change_at) {
        std::uniform_real_distribution<double> turn_dist{-1.2, 1.2};
        std::uniform_int_distribution<int> next_change_ms{600, 2500};
        client.turn_rate = turn_dist(rng);
        client.next_turn_change_at = now + std::chrono::milliseconds{next_change_ms(rng)};
    }

    if (now >= client.pause_until) {
        std::uniform_real_distribution<double> chance{0.0, 1.0};
        if (chance(rng) < 0.003) {
            std::uniform_int_distribution<int> pause_ms{120, 600};
            client.pause_until = now + std::chrono::milliseconds{pause_ms(rng)};
        }
    }

    client.angle += client.turn_rate * elapsed;
    if (now < client.pause_until) {
        return {0, 0};
    }

    const auto move_x = static_cast<std::int16_t>(std::lround(std::cos(client.angle) * kInputScale));
    const auto move_y = static_cast<std::int16_t>(std::lround(std::sin(client.angle) * kInputScale));
    return {move_x, move_y};
}

void EnqueueLeaveIfNeeded(int epoll_fd, Client& client, Stats& stats)
{
    if (client.fd < 0 || client.leave_enqueued || client.state != ClientState::kJoined) {
        return;
    }

    client.write_queue.push_back(EncodeLeave());
    client.leave_enqueued = true;
    client.state = ClientState::kLeaving;
    ++stats.leave_sent;
    UpdateEpollInterest(epoll_fd, client);
}

void EnqueueLeaves(int epoll_fd, std::vector<Client>& clients, Stats& stats)
{
    for (auto& client : clients) {
        EnqueueLeaveIfNeeded(epoll_fd, client, stats);
    }
}

void ScheduleNextMatch(int epoll_fd,
                       Client& client,
                       Stats& stats,
                       std::chrono::steady_clock::time_point now)
{
    if (client.restart_after_match || client.state != ClientState::kJoined) {
        return;
    }

    client.restart_after_match = true;
    client.next_match_start_at = now + kMatchRestartDelay;
    ++stats.matches_completed;
    EnqueueLeaveIfNeeded(epoll_fd, client, stats);
}

void StartScheduledMatchRestarts(const Config& config,
                                 int epoll_fd,
                                 std::map<int, std::uint32_t>& fd_to_client,
                                 std::vector<Client>& clients,
                                 Stats& stats,
                                 FileLogger& logger,
                                 std::chrono::steady_clock::time_point now)
{
    std::uint32_t started = 0;
    for (auto& client : clients) {
        if (started >= config.connect_batch) {
            return;
        }
        if (!client.restart_after_match
            || client.fd >= 0
            || client.state != ClientState::kClosed
            || now < client.next_match_start_at) {
            continue;
        }

        client.session_id = 0;
        client.generation = 0;
        client.next_match_start_at = now + kMatchRestartDelay;
        ++stats.match_restarts_started;
        StartClientConnection(config, epoll_fd, fd_to_client, client, stats, logger, false);
        ++started;
    }
}

bool HasPendingMatchRestarts(const std::vector<Client>& clients)
{
    return std::any_of(clients.begin(), clients.end(), [](const Client& client) {
        return client.restart_after_match;
    });
}

void EnqueueInputs(int epoll_fd,
                   std::vector<Client>& clients,
                   Stats& stats,
                   std::mt19937_64& rng,
                   std::chrono::steady_clock::duration input_interval,
                   std::chrono::steady_clock::time_point now)
{
    for (auto& client : clients) {
        if (client.fd < 0 || client.state != ClientState::kJoined || now < client.next_input_at) {
            continue;
        }

        const auto [move_x, move_y] = MakeInputDirection(client, rng, now);
        auto input_flags = std::uint8_t{0};
        if (now >= client.next_split_at) {
            input_flags |= kSplitInputFlag;
            client.next_split_at = ScheduleSplitAt(rng, now);
            ++stats.split_sent;
        }
        client.write_queue.push_back(EncodeInput(move_x, move_y, input_flags));
        client.next_input_at = now + input_interval;
        ++stats.input_sent;
        UpdateEpollInterest(epoll_fd, client);
    }
}

void TriggerReconnects(const Config& config,
                       int epoll_fd,
                       std::map<int, std::uint32_t>& fd_to_client,
                       std::vector<Client>& clients,
                       Stats& stats,
                       FileLogger& logger,
                       std::chrono::steady_clock::time_point now)
{
    for (auto& client : clients) {
        if (client.fd < 0 || client.state != ClientState::kJoined || client.session_id == 0 || now < client.next_reconnect_at) {
            continue;
        }

        ++stats.reconnect_started;
        client.state = ClientState::kReconnecting;
        CloseClientFd(epoll_fd, fd_to_client, client, stats, logger, CloseKind::kNormal, "normal_reconnect_old_fd", 0, false);
        StartClientConnection(config, epoll_fd, fd_to_client, client, stats, logger, true);
    }
}

bool FlushWrites(int epoll_fd,
                 std::map<int, std::uint32_t>& fd_to_client,
                 Client& client,
                 Stats& stats,
                 FileLogger& logger)
{
    while (!client.write_queue.empty()) {
        auto& frame = client.write_queue.front();
        const auto bytes_sent = ::send(
            client.fd,
            frame.data() + client.write_offset,
            frame.size() - client.write_offset,
            MSG_NOSIGNAL);
        if (bytes_sent < 0) {
            if (errno == EAGAIN || errno == EWOULDBLOCK) {
                UpdateEpollInterest(epoll_fd, client);
                return true;
            }
            const auto error_number = errno;
            CloseClientFd(epoll_fd, fd_to_client, client, stats, logger, CloseKind::kAbnormal, "send_error", error_number, true);
            return false;
        }

        if (bytes_sent == 0) {
            UpdateEpollInterest(epoll_fd, client);
            return true;
        }

        client.write_offset += static_cast<std::size_t>(bytes_sent);
        const auto bytes_count = static_cast<std::uint64_t>(bytes_sent);
        client.bytes_out_total += bytes_count;
        stats.bytes_out_total += bytes_count;
        if (client.write_offset >= frame.size()) {
            client.write_queue.pop_front();
            client.write_offset = 0;
        }
    }

    if (client.state == ClientState::kLeaving) {
        const auto reason = client.restart_after_match ? "normal_match_end" : "normal_leave";
        CloseClientFd(epoll_fd, fd_to_client, client, stats, logger, CloseKind::kNormal, reason, 0, true);
        return false;
    }

    if (!UpdateEpollInterest(epoll_fd, client)) {
        const auto error_number = errno;
        CloseClientFd(epoll_fd, fd_to_client, client, stats, logger, CloseKind::kAbnormal, "epoll_error", error_number, true);
        return false;
    }
    return true;
}

void HandleSnapshotLifecycle(int epoll_fd,
                             Client& client,
                             Stats& stats,
                             std::chrono::steady_clock::time_point now,
                             bool shutting_down)
{
    if (shutting_down) {
        EnqueueLeaveIfNeeded(epoll_fd, client, stats);
        return;
    }
    if (client.snapshot_replica.match_over()) {
        ScheduleNextMatch(epoll_fd, client, stats, now);
    }
}

bool HandleServerFrame(int epoll_fd,
                       std::map<int, std::uint32_t>& fd_to_client,
                       Client& client,
                       const ServerFrame& frame,
                       Stats& stats,
                       FileLogger& logger,
                       std::mt19937_64& rng,
                       std::chrono::steady_clock::duration input_interval,
                       bool shutting_down)
{
    client.last_server_message_type = frame.message_type;
    const auto now = std::chrono::steady_clock::now();
    switch (static_cast<ServerMessageType>(frame.message_type)) {
    case ServerMessageType::kJoinOk:
        if (frame.payload.size() < 16
            || client.state != ClientState::kJoinSent
            || !client.snapshot_replica.Apply(std::string_view{frame.payload}.substr(16), true)) {
            CloseClientFd(epoll_fd, fd_to_client, client, stats, logger, CloseKind::kAbnormal, "decode_error", 0, true);
            return false;
        }
        client.session_id = ReadU64At(frame.payload, 0);
        client.generation = ReadU64At(frame.payload, 8);
        client.state = ClientState::kJoined;
        client.next_input_at = now + input_interval;
        InitializeMovement(client, rng, now);
        ++stats.join_ok;
        if (client.restart_after_match) {
            client.restart_after_match = false;
            ++stats.match_restarts_joined;
        }
        HandleSnapshotLifecycle(epoll_fd, client, stats, now, shutting_down);
        return true;
    case ServerMessageType::kReconnectOk:
        if (frame.payload.size() < 16
            || client.state != ClientState::kReconnecting
            || !client.snapshot_replica.Apply(std::string_view{frame.payload}.substr(16), true)) {
            CloseClientFd(epoll_fd, fd_to_client, client, stats, logger, CloseKind::kAbnormal, "decode_error", 0, true);
            return false;
        }
        client.session_id = ReadU64At(frame.payload, 0);
        client.generation = ReadU64At(frame.payload, 8);
        client.state = ClientState::kJoined;
        client.next_input_at = now + input_interval;
        client.next_reconnect_at = ScheduleReconnectAt(rng, now, true);
        ++stats.reconnect_ok;
        HandleSnapshotLifecycle(epoll_fd, client, stats, now, shutting_down);
        return true;
    case ServerMessageType::kSnapshot:
        if (!client.snapshot_replica.Apply(frame.payload, false)) {
            CloseClientFd(epoll_fd, fd_to_client, client, stats, logger, CloseKind::kAbnormal, "decode_error", 0, true);
            return false;
        }
        ++stats.snapshot_received;
        HandleSnapshotLifecycle(epoll_fd, client, stats, now, shutting_down);
        return true;
    case ServerMessageType::kError:
        ++stats.server_error_received;
        if (client.state == ClientState::kReconnecting) {
            ++stats.reconnect_failed;
        }
        CloseClientFd(epoll_fd, fd_to_client, client, stats, logger, CloseKind::kAbnormal, "server_error", 0, true);
        return false;
    }

    CloseClientFd(epoll_fd, fd_to_client, client, stats, logger, CloseKind::kAbnormal, "decode_error", 0, true);
    return false;
}

bool ReadFrames(int epoll_fd,
                std::map<int, std::uint32_t>& fd_to_client,
                Client& client,
                Stats& stats,
                FileLogger& logger,
                std::mt19937_64& rng,
                std::chrono::steady_clock::duration input_interval,
                bool shutting_down)
{
    char buffer[8192];
    while (true) {
        const auto bytes_read = ::recv(client.fd, buffer, sizeof(buffer), 0);
        if (bytes_read > 0) {
            client.read_buffer.append(buffer, static_cast<std::size_t>(bytes_read));
            const auto bytes_count = static_cast<std::uint64_t>(bytes_read);
            client.bytes_in_total += bytes_count;
            stats.bytes_in_total += bytes_count;
            continue;
        }

        if (bytes_read == 0) {
            const auto normal_shutdown = shutting_down || client.state == ClientState::kLeaving;
            CloseClientFd(
                epoll_fd,
                fd_to_client,
                client,
                stats,
                logger,
                normal_shutdown ? CloseKind::kNormal : CloseKind::kAbnormal,
                normal_shutdown ? "normal_shutdown" : "recv_eof",
                0,
                true);
            return false;
        }

        if (errno == EAGAIN || errno == EWOULDBLOCK) {
            break;
        }

        const auto error_number = errno;
        CloseClientFd(epoll_fd, fd_to_client, client, stats, logger, CloseKind::kAbnormal, "recv_error", error_number, true);
        return false;
    }

    try {
        while (auto frame = TryDecodeFrame(client.read_buffer)) {
            if (!HandleServerFrame(epoll_fd, fd_to_client, client, *frame, stats, logger, rng, input_interval, shutting_down)) {
                return false;
            }
        }
    } catch (const ProtocolError&) {
        CloseClientFd(epoll_fd, fd_to_client, client, stats, logger, CloseKind::kAbnormal, "decode_error", 0, true);
        return false;
    }

    return true;
}

std::uint64_t CountActiveConnections(const std::vector<Client>& clients)
{
    std::uint64_t count = 0;
    for (const auto& client : clients) {
        if (client.fd >= 0) {
            ++count;
        }
    }
    return count;
}

void WritePeriodicSummary(const Config& config,
                          const std::vector<Client>& clients,
                          const Stats& stats,
                          FileLogger& logger,
                          std::uint64_t& previous_bytes_in,
                          std::uint64_t& previous_bytes_out,
                          std::uint64_t& previous_snapshot,
                          std::uint64_t& previous_input,
                          std::chrono::steady_clock::time_point& previous_report_time)
{
    const auto now = std::chrono::steady_clock::now();
    const auto elapsed = std::chrono::duration<double>(now - previous_report_time).count();
    const auto bytes_in_per_sec = elapsed > 0.0 ? static_cast<std::uint64_t>((stats.bytes_in_total - previous_bytes_in) / elapsed) : 0;
    const auto bytes_out_per_sec = elapsed > 0.0 ? static_cast<std::uint64_t>((stats.bytes_out_total - previous_bytes_out) / elapsed) : 0;
    const auto snapshot_per_sec = elapsed > 0.0 ? static_cast<std::uint64_t>((stats.snapshot_received - previous_snapshot) / elapsed) : 0;
    const auto input_per_sec = elapsed > 0.0 ? static_cast<std::uint64_t>((stats.input_sent - previous_input) / elapsed) : 0;

    logger.WriteSummary(config, clients, stats, bytes_in_per_sec, bytes_out_per_sec, snapshot_per_sec, input_per_sec);
    previous_bytes_in = stats.bytes_in_total;
    previous_bytes_out = stats.bytes_out_total;
    previous_snapshot = stats.snapshot_received;
    previous_input = stats.input_sent;
    previous_report_time = now;
}

void HandleSocketEvent(const Config& config,
                       int epoll_fd,
                       std::map<int, std::uint32_t>& fd_to_client,
                       std::vector<Client>& clients,
                       Stats& stats,
                       FileLogger& logger,
                       std::mt19937_64& rng,
                       std::chrono::steady_clock::duration input_interval,
                       int fd,
                       std::uint32_t events,
                       bool shutting_down)
{
    const auto map_iterator = fd_to_client.find(fd);
    if (map_iterator == fd_to_client.end()) {
        return;
    }

    auto& client = clients[map_iterator->second];
    if (client.fd != fd) {
        return;
    }

    if (client.awaiting_connect && (events & (EPOLLOUT | EPOLLERR | EPOLLHUP | EPOLLRDHUP)) != 0U) {
        if (!FinishConnect(client, stats)) {
            const auto error_number = errno;
            ++stats.connect_failed;
            if (client.state == ClientState::kReconnecting) {
                ++stats.reconnect_failed;
                CloseClientFd(epoll_fd, fd_to_client, client, stats, logger, CloseKind::kAbnormal, "reconnect_failed", error_number, true);
            } else {
                CloseClientFd(epoll_fd, fd_to_client, client, stats, logger, CloseKind::kAbnormal, "connect_failed", error_number, true);
            }
            return;
        }
        if (!UpdateEpollInterest(epoll_fd, client)) {
            const auto error_number = errno;
            CloseClientFd(epoll_fd, fd_to_client, client, stats, logger, CloseKind::kAbnormal, "epoll_error", error_number, true);
            return;
        }
    }

    if (client.fd < 0) {
        return;
    }

    if ((events & EPOLLIN) != 0U) {
        if (!ReadFrames(epoll_fd, fd_to_client, client, stats, logger, rng, input_interval, shutting_down)) {
            return;
        }
    }

    if (client.fd >= 0 && (events & EPOLLOUT) != 0U) {
        if (!FlushWrites(epoll_fd, fd_to_client, client, stats, logger)) {
            return;
        }
    }

    if (client.fd >= 0 && (events & (EPOLLERR | EPOLLHUP | EPOLLRDHUP)) != 0U) {
        const auto normal_shutdown = shutting_down || client.state == ClientState::kLeaving;
        const auto reason = normal_shutdown ? "normal_shutdown" : ((events & EPOLLERR) != 0U ? "epoll_error" : "recv_eof");
        const auto kind = normal_shutdown ? CloseKind::kNormal : CloseKind::kAbnormal;
        CloseClientFd(epoll_fd, fd_to_client, client, stats, logger, kind, reason, 0, true);
    }

    (void)config;
}

int Run(const Config& config)
{
    const auto epoll_fd = ::epoll_create1(EPOLL_CLOEXEC);
    if (epoll_fd < 0) {
        throw std::runtime_error("epoll_create1 failed");
    }

    FileLogger logger{config, CurrentTimezoneLabel()};
    Stats stats;
    std::vector<Client> clients;
    clients.reserve(config.client_count);
    for (std::uint32_t index = 0; index < config.client_count; ++index) {
        Client client;
        client.index = index;
        client.fd = -1;
        client.awaiting_connect = false;
        client.state = ClientState::kClosed;
        client.player_id = kDefaultPlayerIdStart + index;
        clients.push_back(std::move(client));
    }

    std::map<int, std::uint32_t> fd_to_client;
    std::mt19937_64 rng{std::random_device{}()};
    const auto input_interval = std::chrono::duration_cast<std::chrono::steady_clock::duration>(std::chrono::duration<double>{1.0 / static_cast<double>(config.input_hz)});
    const auto started_at = std::chrono::steady_clock::now();
    auto shutdown_started_at = std::optional<std::chrono::steady_clock::time_point>{};
    auto next_client_index = std::uint32_t{0};
    auto previous_report_time = started_at;
    auto next_report_at = started_at + config.report_interval;
    auto previous_bytes_in = std::uint64_t{0};
    auto previous_bytes_out = std::uint64_t{0};
    auto previous_snapshot = std::uint64_t{0};
    auto previous_input = std::uint64_t{0};

    while (true) {
        const auto now = std::chrono::steady_clock::now();
        if (!shutdown_started_at && (g_stop_requested != 0 || (config.duration && now - started_at >= *config.duration))) {
            shutdown_started_at = now;
            EnqueueLeaves(epoll_fd, clients, stats);
        }

        if (!shutdown_started_at) {
            std::uint32_t started_this_loop = 0;
            while (next_client_index < config.client_count && started_this_loop < config.connect_batch) {
                auto& client = clients[next_client_index];
                StartClientConnection(config, epoll_fd, fd_to_client, client, stats, logger, false);
                ++next_client_index;
                ++started_this_loop;
            }

            StartScheduledMatchRestarts(config, epoll_fd, fd_to_client, clients, stats, logger, now);
            EnqueueInputs(epoll_fd, clients, stats, rng, input_interval, now);
            TriggerReconnects(config, epoll_fd, fd_to_client, clients, stats, logger, now);
        }

        constexpr int kMaxEvents = 256;
        std::vector<epoll_event> events(kMaxEvents);
        const auto event_count = ::epoll_wait(epoll_fd, events.data(), static_cast<int>(events.size()), 10);
        if (event_count < 0) {
            if (errno == EINTR) {
                continue;
            }
            throw std::runtime_error("epoll_wait failed");
        }

        for (int event_index = 0; event_index < event_count; ++event_index) {
            HandleSocketEvent(
                config,
                epoll_fd,
                fd_to_client,
                clients,
                stats,
                logger,
                rng,
                input_interval,
                events[static_cast<std::size_t>(event_index)].data.fd,
                events[static_cast<std::size_t>(event_index)].events,
                shutdown_started_at.has_value());
        }

        if (shutdown_started_at) {
            EnqueueLeaves(epoll_fd, clients, stats);
        }

        const auto after_events = std::chrono::steady_clock::now();
        if (after_events >= next_report_at) {
            WritePeriodicSummary(
                config,
                clients,
                stats,
                logger,
                previous_bytes_in,
                previous_bytes_out,
                previous_snapshot,
                previous_input,
                previous_report_time);
            next_report_at = after_events + config.report_interval;
        }

        if (shutdown_started_at && after_events - *shutdown_started_at >= config.shutdown_grace) {
            for (auto& client : clients) {
                if (client.fd >= 0) {
                    CloseClientFd(epoll_fd, fd_to_client, client, stats, logger, CloseKind::kAbnormal, "shutdown_timeout", 0, true);
                }
            }
            break;
        }

        if (shutdown_started_at && CountActiveConnections(clients) == 0) {
            break;
        }

        if (!shutdown_started_at
            && next_client_index >= config.client_count
            && CountActiveConnections(clients) == 0
            && !HasPendingMatchRestarts(clients)) {
            break;
        }
    }

    for (auto& client : clients) {
        if (client.fd >= 0) {
            CloseClientFd(epoll_fd, fd_to_client, client, stats, logger, CloseKind::kNormal, "normal_shutdown", 0, true);
        }
    }

    WritePeriodicSummary(
        config,
        clients,
        stats,
        logger,
        previous_bytes_in,
        previous_bytes_out,
        previous_snapshot,
        previous_input,
        previous_report_time);
    logger.WriteFinalSummary(config, stats);
    ::close(epoll_fd);

    std::cout << "log_file=" << logger.path().string() << '\n';
    return stats.abnormal_close_summary.empty() && stats.server_error_received == 0 && stats.reconnect_failed == 0 ? 0 : 1;
}

} // namespace rrs_load_client

int main(int argc, char* argv[])
{
    try {
        std::signal(SIGINT, rrs_load_client::HandleStopSignal);
        std::signal(SIGTERM, rrs_load_client::HandleStopSignal);

        const auto config = rrs_load_client::ParseConfig(argc, argv);
        return rrs_load_client::Run(config);
    } catch (const std::exception& ex) {
        std::cerr << "[rrs_load_client] fatal: " << ex.what() << '\n';
        return 1;
    }
}
