# Hamza's Radish

A lightweight, multi-threaded, Redis-compatible TCP key-value server written from scratch in C++17 using POSIX sockets. Supports strings, lists, hashes, key expirations (TTL), RESP and inline command parsing with pipelining, and atomic binary-safe snapshot persistence.

## Features

- **RESP & inline protocol parsing** — Handles binary-safe RESP multibulk arrays (up to 64 MiB per bulk string, 1,048,576 elements per command) and quoted/escaped inline commands (up to 64 KiB per line).
- **Pipelining & fragmented reads** — Buffers partial TCP reads per connection and processes multiple pipelined commands in a single `recv` buffer.
- **Concurrent client handling** — Thread-per-connection server with a `poll()`-based accept loop, thread-safe `RedisDatabase` singleton, `SIGPIPE` protection, and graceful signal-safe shutdown (`SIGINT` / `SIGTERM`).
- **Key expirations (TTL)** — Monotonic clock (`std::chrono::steady_clock`) tracking in memory with lazy expiration on access and proactive sweeps on `KEYS` and snapshots.
- **Atomic binary-safe persistence** — Custom length-prefixed snapshot format (`MYRDB1`) written to `<db_file>.tmp` and atomically moved into place with `rename()`. Auto-saves every 5 minutes, loads on startup, and saves cleanly on shutdown.
- **Type safety** — Returns standard Redis `WRONGTYPE` errors when a command targets a key holding a different data type, and auto-removes empty list/hash keys.

## Project Structure

```text
include/
  RedisCommandHandler.h   # RESP/inline parser and command dispatcher interface
  RedisDatabase.h         # Thread-safe in-memory store and persistence interface
  RedisServer.h           # TCP listener, client lifecycle, and persistence loop
src/
  main.cpp                # CLI parsing (port, snapshot path) and server entrypoint
  RedisCommandHandler.cpp # Protocol parsing and execution for 29 commands
  RedisDatabase.cpp       # KV, list, hash, TTL, glob matching, and MYRDB1 I/O
  RedisServer.cpp         # POSIX socket server, signal handling, thread reaping
Makefile                  # Build configuration
test_redis.py             # End-to-end integration and concurrency test suite
.gitignore
README.md
```

## Prerequisites

- Linux or macOS (POSIX sockets, `poll`, `pthreads`)
- `g++` with C++17 support
- Python 3 (only required to run `test_redis.py`)
- Optional: `redis-cli` for interactive testing

## Build & Run

Build with `make`, or compile directly with `g++`:

```bash
# Release build
g++ -std=c++17 -Wall -Wextra -Wpedantic -pthread -O2 -Iinclude src/*.cpp -o my_redis_server
```

Optional sanitizer builds for debugging:

```bash
# AddressSanitizer + UndefinedBehaviorSanitizer
g++ -std=c++17 -Wall -Wextra -Wpedantic -pthread -O1 -g -fsanitize=address,undefined -Iinclude src/*.cpp -o my_redis_server

# ThreadSanitizer
g++ -std=c++17 -Wall -Wextra -Wpedantic -pthread -O1 -g -fsanitize=thread -Iinclude src/*.cpp -o my_redis_server
```

Run the server:

```bash
./my_redis_server [port] [db_file]
```

| Argument | Default | Notes |
| --- | --- | --- |
| `port` | `6379` | Valid range: `1`–`65535` |
| `db_file` | `dump.my_rdb` | Snapshot loaded on startup and updated periodically / on shutdown |

Send `SIGINT` (`Ctrl+C`) or `SIGTERM` for a clean shutdown that closes client sockets and flushes the database to disk.

## Quick Example

With the server running on the default port:

```bash
redis-cli -p 6379
127.0.0.1:6379> PING
PONG
127.0.0.1:6379> SET greeting "hello world"
OK
127.0.0.1:6379> GET greeting
"hello world"
127.0.0.1:6379> EXPIRE greeting 60
(integer) 1
127.0.0.1:6379> RPUSH tasks build test ship
(integer) 3
127.0.0.1:6379> LINDEX tasks -1
"ship"
127.0.0.1:6379> HSET user:1 name Alice age 30
(integer) 2
127.0.0.1:6379> HGETALL user:1
1) "name"
2) "Alice"
3) "age"
4) "30"
```

## Supported Commands (29)

Command names are case-insensitive.

### General

| Command | Syntax | Description |
| --- | --- | --- |
| `PING` | `PING [message]` | Returns `+PONG`, or echoes `message` as a bulk string |
| `ECHO` | `ECHO message` | Returns `message` as a bulk string |
| `FLUSHALL` | `FLUSHALL` | Clears all keys and expirations |

### Keys & Strings

| Command | Syntax | Description |
| --- | --- | --- |
| `SET` | `SET key value` | Sets a string value, overwriting any existing type and clearing its TTL |
| `GET` | `GET key` | Returns the string value, or nil if missing |
| `KEYS` | `KEYS pattern` | Returns live keys matching a glob pattern (`*`, `?`, `[...]`, `\` escapes) |
| `TYPE` | `TYPE key` | Returns `string`, `list`, `hash`, or `none` |
| `DEL` | `DEL key [key ...]` | Deletes one or more keys and returns the deleted count |
| `UNLINK` | `UNLINK key [key ...]` | Alias for `DEL` (deletes synchronously) |
| `EXPIRE` | `EXPIRE key seconds` | Sets TTL in seconds (clamped to 100 years; `<= 0` deletes immediately) |
| `RENAME` | `RENAME oldKey newKey` | Renames a key, preserving its type and TTL |

### Lists

| Command | Syntax | Description |
| --- | --- | --- |
| `LGET` | `LGET key` | Custom command returning all list elements as an array |
| `LLEN` | `LLEN key` | Returns the length of the list (`0` if missing) |
| `LPUSH` | `LPUSH key value [value ...]` | Prepends one or more values and returns the new length |
| `RPUSH` | `RPUSH key value [value ...]` | Appends one or more values and returns the new length |
| `LPOP` | `LPOP key` | Removes and returns the first element, or nil if missing |
| `RPOP` | `RPOP key` | Removes and returns the last element, or nil if missing |
| `LREM` | `LREM key count value` | Removes occurrences matching `value` (`> 0` head, `< 0` tail, `0` all) |
| `LINDEX` | `LINDEX key index` | Returns element at `index` (supports negative indices), or nil |
| `LSET` | `LSET key index value` | Replaces element at `index` (supports negative indices) |

### Hashes

| Command | Syntax | Description |
| --- | --- | --- |
| `HSET` | `HSET key field value [field value ...]` | Sets field/value pairs; returns count of newly added fields |
| `HMSET` | `HMSET key field value [field value ...]` | Sets field/value pairs; returns `+OK` |
| `HGET` | `HGET key field` | Returns the field value, or nil if missing |
| `HEXISTS` | `HEXISTS key field` | Returns `1` if the field exists, `0` otherwise |
| `HDEL` | `HDEL key field [field ...]` | Deletes fields and returns the count removed |
| `HLEN` | `HLEN key` | Returns the number of fields (`0` if missing) |
| `HKEYS` | `HKEYS key` | Returns all field names |
| `HVALS` | `HVALS key` | Returns all field values |
| `HGETALL` | `HGETALL key` | Returns flat `[field, value, ...]` array |

## Persistence Format (`MYRDB1`)

Snapshots use a custom length-prefixed format (not compatible with Redis's native `.rdb` format) that safely preserves embedded newlines, null bytes, and quotes:

- Header: `MYRDB1`
- Entries: `K` (string), `L` (list), `H` (hash), `E` (expiration timestamp in Unix epoch milliseconds)
- Footer: `END`

On load, any record whose expiration timestamp has already passed is discarded. While running, a background thread snapshots the database every 300 seconds using a deep copy under `db_mutex` so disk I/O runs without blocking client reads or writes.

## Testing

Compile `./my_redis_server` first, then run the integration suite from the repo root:

```bash
python3 test_redis.py
```

The suite starts a temporary server on port `16379` using `test_dump.my_rdb` and verifies:

- `PING`, `ECHO`, `FLUSHALL`, and binary-safe `SET`/`GET` (including `\r\n`, `\x00`, and quotes)
- List operations, negative indexing, hash operations, and `WRONGTYPE` enforcement
- Inline command pipelining and split/fragmented RESP frames
- 8 concurrent client threads issuing parallel reads and writes
- Error responses on malformed RESP input without crashing
- Graceful `SIGTERM` / `SIGINT` shutdown and snapshot survival (including expired vs. live TTL keys) across restart

## Limitations

- Single-node in-memory server with snapshot persistence only (no AOF, replication, or clustering).
- `UNLINK` executes synchronously, identical to `DEL`.
- `LGET` is a custom extension; `LRANGE` is not yet implemented.
- Thread-per-connection model rather than an `epoll`/`kqueue` event loop.