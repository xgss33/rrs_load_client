# rrs_load_client

Standalone real TCP load and diagnostics client for `rrs`.

The client does not include or link server source files. It implements the current minimal binary protocol locally and focuses on connection lifecycle, movement and split input traffic, reconnect behavior, receive draining, and client-side diagnostics.

When a snapshot announces a winner, each logical client waits for the server to close the finished match connection, waits two seconds, and starts a fresh JOIN with the same player ID. The process therefore continues across matches until its configured duration expires or it receives a stop signal.

## Build

```bash
cmake -S . -B build -G Ninja
cmake --build build
```

## Run

```bash
./build/rrs_load_client 128
./build/rrs_load_client 1024 --host 127.0.0.1 --port 9000 --duration-sec 60
```

Supported options:

- `--host <ip>`: server IPv4 address. Default: `127.0.0.1`.
- `--port <port>`: server TCP port. Default: `9000`.
- `--input-hz <hz>`: input frequency per joined client. Default: `30`.
- `--connect-batch <n>`: max initial or next-match connections started per loop. Default: `64`.
- `--report-sec <sec>`: summary interval. Default: `5`.
- `--shutdown-grace-ms <ms>`: LEAVE flush grace after shutdown starts. Default: `2000`.
- `--duration-sec <sec>`: optional automatic graceful shutdown time.

## Logs

Logs are written under `logs/` with file names like:

```text
YYYYMMDD_HHMMSS_conn<N>_host<ip>_port<P>.log
```

The log contains only:

- `summary`
- `abnormal_event`
- `final_summary`
