# rrs_load_client 最终职责文档

## 项目定位

`rrs_load_client` 是 `rrs` 的独立真实 TCP 压测与诊断客户端。

它不是游戏客户端，不负责渲染、不负责玩家交互、不负责完整玩法展示。它的目标是用大量真实 TCP 连接模拟最终确定的客户端网络行为，并在压测过程中提供足够证据判断问题来自服务端、客户端还是公网链路。

客户端项目必须与 `rrs` 服务端源码解耦。客户端可以实现相同二进制协议，但不能直接依赖服务端头文件。

## 核心职责

1. 启动指定数量的真实 TCP 连接。
2. 每个逻辑客户端持续执行真实生命周期：`JOIN -> INPUT loop -> random RECONNECT -> match LEAVE -> next match JOIN`，直到压测结束。
3. 按固定网络输入频率产生移动输入。
4. 持续接收并应用服务端 snapshot，验证 full reset、delta 和删除语义，同时避免客户端不读导致服务端发送堆积。
5. 记录周期 summary、异常事件、最终 summary。
6. 在真实压测中随机体现断线重连，而不是只提供独立重连 demo。

## 非职责

1. 不实现图形界面。
2. 不实现真实玩家决策 AI。
3. 不追食物、不躲玩家、不根据 snapshot 决策。
4. 不根据 snapshot 做移动、分裂或其他玩法决策。
5. 不参与服务端房间、session、worker 逻辑。
6. 不做多进程调度。
7. 不做服务端性能采集。服务端 CPU、内存、tick、火焰图仍由服务端工具负责。
8. 不做旧协议兼容。

## 协议职责

客户端实现当前服务端已经确定的最小二进制协议。

通用 frame：

```text
uint32 length
uint8  message_type
bytes  payload
```

客户端发送：

```text
JOIN(player_id)
RECONNECT(session_id)
INPUT(move_x, move_y, input_flags)
LEAVE()
```

`INPUT` 使用大端字节序，payload 为 `move_x:int16 + move_y:int16 + input_flags:uint8`。`input_flags` 的 bit 0 表示分裂，bit 1～7 当前忽略。

服务端返回：

```text
JOIN_OK(session_id, generation, snapshot)
RECONNECT_OK(session_id, generation, snapshot)
SNAPSHOT(snapshot)
ERROR(message)
```

客户端保存 `session_id` 和 `generation`，但不理解它们的服务端内部含义。它们只用于重连状态维护和日志诊断。

客户端为每个连接维护独立的可见状态副本。`JOIN_OK` 和 `RECONNECT_OK` 的 snapshot 必须是 full reset，普通 `SNAPSHOT` 必须是 delta；字段越界、非法 mask、截断数据或多余尾部数据均记为 `decode_error`。

Snapshot payload 使用大端字节序：

```text
tick_seq:uint16
flags:uint8                    // bit0 full_reset, bit1 winner_present
player_update_count:uint8
player updates:
    player_id:uint64
    visible_ball_mask:uint16
    changed_ball_mask:uint16
    changed balls: position_x:int16 + position_y:int16 + radius:uint16
removed_player_count:uint8
removed player ids:uint64[]
food_update_count:uint16
food updates: food_id:uint16 + position_x:int16 + position_y:int16
removed_food_count:uint16
removed food ids:uint16[]
winner_player_id:uint64        // 仅 winner_present 时存在
```

客户端只使用该状态副本验证同步链完整性，不将其发展为游戏客户端状态或 AI 输入。

## 连接生命周期

每个逻辑客户端维护独立状态：

```text
CONNECTING
CONNECTED
JOIN_SENT
JOINED
RECONNECTING
LEAVING
CLOSED
```

正常连接流程：

```text
create nonblocking socket
connect server
send JOIN(player_id)
wait JOIN_OK
save session_id and generation
enter INPUT loop
continuously receive SNAPSHOT
```

比赛结束后的下一局流程：

```text
receive snapshot with winner
send LEAVE and flush it
close the finished match connection
wait 2 seconds for room cleanup
start a fresh connection under connect_batch limit
send JOIN with the same player_id
resume INPUT loop after JOIN_OK
```

比赛结束属于正常生命周期，不得写入 `abnormal_close_summary`。客户端进程不会因为换局间隙所有连接暂时关闭而提前退出。

随机重连流程：

```text
selected joined client triggers reconnect
close old fd
create new nonblocking socket
connect server
send RECONNECT(session_id)
wait RECONNECT_OK
update generation
resume INPUT loop
```

退出流程：

```text
stop creating new connections
stop normal INPUT
send LEAVE for joined clients
flush pending writes before shutdown_grace timeout
close remaining sockets
write final summary
```

## 输入行为

默认输入频率：

```text
input_hz = 30
```

每个已 JOIN 的客户端在每个输入周期最多发送一个最新 `INPUT`。

客户端主循环卡顿时不补历史 input。错过的输入周期直接跳过，只发送当前最新方向。

输入方向由每个客户端独立维护：

```text
client has angle
angle changes smoothly over time
occasionally pauses briefly
direction is normalized
move_x/move_y encoded as int16 fixed-point
```

每个客户端独立安排分裂请求，首次及后续请求间隔均在 5～15 秒之间随机选择。分裂请求复用正常 `INPUT`，仅在对应帧的 `input_flags` bit 0 置位，不产生额外输入帧，也不改变 `input_hz`。

客户端不做 AI，不根据 snapshot 选择目标，不追食物，不躲玩家。

## 随机重连职责

正式压测必须包含随机重连。

重连必须发生在真实压测主流程中，而不是独立测试模式。

每个客户端在 `JOINED` 后可以按低概率触发重连。重连触发必须满足：

```text
client has valid session_id
client is not leaving
client is not already reconnecting
```

重连行为：

```text
old fd is closed
client keeps session_id
new fd connects to server
client sends RECONNECT(session_id)
client waits RECONNECT_OK
client updates generation
client resumes INPUT
```

重连失败属于异常事件，必须记录原因。

## 断连诊断职责

正式客户端必须能回答“连接为什么掉”。

每个非正常关闭都必须记录明确 close reason：

```text
connect_failed
recv_eof
recv_error
send_error
epoll_error
decode_error
server_error
reconnect_failed
shutdown_timeout
```

正常关闭原因：

```text
normal_leave
normal_match_end
normal_reconnect_old_fd
normal_shutdown
```

异常事件日志字段：

```text
client_index
fd
state
reason
errno
session_id
generation
bytes_in_total
bytes_out_total
last_server_message_type
```

正常批量退出不能产生大量 warning。手动停止导致的关闭必须归类为正常关闭或 shutdown timeout，不能污染压测期间异常断连判断。

## 日志职责

客户端日志必须落盘。

日志目录：

```text
logs/
```

日志文件名：

```text
YYYYMMDD_HHMMSS_conn<N>_host<ip>_port<P>.log
```

日志只记录三类内容：

```text
periodic summary
abnormal event
final summary
```

不记录每个正常连接事件。

不记录每个 `JOIN_OK`。

不记录每个 `SNAPSHOT`。

不记录每个 `INPUT`。

周期 summary 字段：

```text
target_connections
active_connections
joined_connections
reconnecting_connections
closed_connections
join_ok_total
reconnect_ok_total
matches_completed_total
match_restarts_started_total
match_restarts_joined_total
snapshot_total
input_sent_total
split_sent_total
bytes_in_per_sec
bytes_out_per_sec
snapshot_per_sec
input_sent_per_sec
```

最终 summary 字段：

```text
target_connections
connect_started
connect_ok
connect_failed
join_sent
join_ok
reconnect_started
reconnect_ok
reconnect_failed
input_sent
split_sent
leave_sent
matches_completed
match_restarts_started
match_restarts_joined
snapshot_received
server_error_received
bytes_in_total
bytes_out_total
normal_close_summary
abnormal_close_summary
```

## 启动参数

最终客户端使用一个统一压测模式。

命令格式：

```text
rrs_load_client <connection_count>
  --host <ip>
  --port <port>
  --input-hz <hz>
  --connect-batch <n>
  --report-sec <sec>
  --shutdown-grace-ms <ms>
  --duration-sec <sec>
```

默认值：

```text
host = 127.0.0.1
port = 9000
input_hz = 30
connect_batch = 64
report_sec = 5
shutdown_grace_ms = 2000
duration_sec = unset
```

如果没有传 `--duration-sec`，客户端无限运行，直到收到 `SIGINT` 或 `SIGTERM`。

如果传入 `--duration-sec`，到期后客户端自动执行优雅退出流程。

## 网络模型

客户端使用单进程多连接模型。

网络模型：

```text
epoll
nonblocking socket
length-prefixed binary frame
```

一个客户端进程负责管理大量真实 TCP 连接。

客户端本体不做多进程协调。如果需要多进程压测，由外部 shell、tmux、systemd 或人工启动多个进程。

客户端必须持续读取服务端数据，否则会影响服务端发送路径，导致压测结果失真。

## 关闭行为

收到 `SIGINT`、`SIGTERM` 或达到 `--duration-sec` 后：

1. 停止创建新连接。
2. 停止触发随机重连。
3. 停止发送普通 input。
4. 对已 JOIN 的连接发送 `LEAVE`。
5. 在 `shutdown_grace_ms` 内尽量 flush。
6. 超时后关闭剩余 socket。
7. 输出 final summary。

正常关闭产生的服务端 reset 不属于压测期间异常。

## 与服务端压测的关系

服务端负责：

```text
connections_current
bytes_in/out_per_sec
worker_tick_cost_us
process_cpu_percent
process_memory_rss_bytes
flamegraph
```

客户端负责：

```text
真实连接
真实输入
随机重连
持续接收并验证 snapshot
断连原因
客户端侧吞吐
```

两边日志需要能按时间对齐。云服务器默认可能使用 UTC，本地可能使用北京时间。正式压测前必须确认时区，或在日志中明确记录当前时区。

## 验收标准

1. 能启动 128、512、1024 个真实连接。
2. 所有正常连接能完成 `JOIN`。
3. `JOIN` 后按 30Hz 发送 `INPUT`。
4. 每个输入周期最多发送一个最新 `INPUT`，不补历史 input。
5. 每个已加入客户端每隔随机 5～15 秒通过 `input_flags` bit 0 请求一次分裂。
6. 持续读取并应用服务端 `SNAPSHOT`，协议或增量链错误能够记录为异常关闭。
7. 压测过程中能随机触发 `RECONNECT`。
8. `RECONNECT` 成功后继续发送 `INPUT`。
9. 手动停止或 duration 到期后尽量发送 `LEAVE`。
10. 日志只包含周期 summary、异常事件、最终 summary。
11. 如果连接中途掉线，日志能指出具体 close reason。
12. 客户端不依赖服务端源码。

## 旧客户端参考价值

现有客户端可以作为参考代码，但正式客户端不需要兼容旧实现。

可复用思路：

```text
epoll
nonblocking socket
多连接管理
二进制协议编码
JOIN
INPUT loop
LEAVE
summary
```

必须重做的部分：

```text
单连接关闭原因
errno 记录
异常事件日志
日志落盘
随机重连
不补历史 input
平滑输入方向
duration 自动退出
final summary
```
