# minredis

A lightweight Redis-compatible in-memory database server written in Go. It speaks **RESP2**, so standard Redis clients and `redis-cli` can connect without a custom protocol adapter.

- Standard library only; no third-party Go dependencies
- Strings, lists, hashes and sets
- Key expiration with lazy and active cleanup
- Atomic `MULTI` / `EXEC` transactions
- Pub/Sub
- Append-only-file (AOF) persistence, replay and rewrite
- Versioned JSON RDB snapshots with atomic replacement and restore
- Small interactive CLI
- Optional shared-password authentication with constant-time hash comparison
- Optional TLS transport (TLS 1.2 minimum)
- Graceful shutdown and bounded protocol input

> **Security:** minredis supports optional shared-password AUTH, but per-user ACLs are not implemented. Passwords sent over plain TCP can be intercepted. Keep it on localhost or a trusted private network; use a private encrypted tunnel when connecting across networks. Do not expose it directly to the public internet.

## Requirements

- Go 1.22 or newer
- Optional: the official `redis-cli` for interoperability checks

## Run locally

Start the server:

```sh
MINREDIS_PASSWORD="change-this-to-a-long-random-secret" go run . -addr 127.0.0.1:6380 -tls-cert server.crt -tls-key server.key -aof data.aof -rdb dump.rdb -fsync everysec
```

In another terminal, start the bundled client:

```sh
MINREDIS_PASSWORD="change-this-to-a-long-random-secret" go run ./cmd/cli -tls -addr 127.0.0.1:6380
```

Or run a single command:

```sh
go run ./cmd/cli -addr 127.0.0.1:6380 PING
go run ./cmd/cli -addr 127.0.0.1:6380 SET greeting "hello world"
go run ./cmd/cli -addr 127.0.0.1:6380 GET greeting
```

If you have Redis tools installed:

```sh
redis-cli -h 127.0.0.1 -p 6380 PING
```

### Configuration

| Flag | Default | Description |
|---|---|---|
| `-addr` | `127.0.0.1:6380` | TCP listen address |
| `-aof` | disabled | Append-only persistence file |\n| `-rdb` | disabled | Snapshot file loaded at startup and written by `SAVE` |
| `-fsync` | `everysec` | AOF durability: `always`, `everysec`, or `no` |
| `-tls-cert` / `-tls-key` | disabled | PEM certificate chain and matching private key |

Set `MINREDIS_PASSWORD` on the server to require `AUTH`. Set the same variable on the bundled CLI, or pass `-password` (avoid command-line passwords on shared machines). Without this variable, authentication is disabled for local development.

With `-rdb dump.rdb`, minredis loads the last snapshot at startup; the `SAVE` command writes a consistent point-in-time snapshot through a temporary file and atomic rename. Expiration timestamps are preserved. AOF replay runs after snapshot loading, so the AOF can continue to record writes between snapshots. With AOF enabled, successful writes are replayed at startup. The server truncates an incomplete final command after a crash. `everysec` is the default balance between throughput and durability; `always` is slower but syncs before acknowledging each write.

## Docker

Build and run:

```sh
docker build -t minredis .
docker run --rm --name minredis -p 6380:6380 minredis
```

The container listens on `0.0.0.0:6380` so Docker port forwarding works. Add a persistent volume and an AOF path if you need data to survive container replacement. Authentication is enabled by setting `MINREDIS_PASSWORD` in the container environment. Enable TLS with `-tls-cert` and `-tls-key`; clients must trust the certificate. Keep the server on a trusted network even with TLS until per-user ACLs and additional hardening are available.

## Supported commands

| Group | Commands |
|---|---|
| Strings | `SET` (`EX`, `PX`, `NX`, `XX`, `KEEPTTL`), `GET`, `MSET`, `MGET`, `APPEND`, `STRLEN`, `INCR`, `DECR`, `INCRBY`, `DECRBY` |
| Keys | `DEL`, `EXISTS`, `KEYS`, `SCAN`, `TYPE`, `DBSIZE`, `FLUSHALL` |
| Expiry | `EXPIRE`, `PEXPIRE`, `PEXPIREAT`, `TTL`, `PTTL`, `PERSIST` |
| Lists | `LPUSH`, `RPUSH`, `LPOP`, `RPOP`, `LRANGE`, `LLEN` |
| Hashes | `HSET`, `HGET`, `HDEL`, `HGETALL`, `HLEN` |
| Sets | `SADD`, `SREM`, `SMEMBERS`, `SISMEMBER`, `SCARD` |
| Transactions | `MULTI`, `EXEC`, `DISCARD` |
| Pub/Sub | `SUBSCRIBE`, `UNSUBSCRIBE`, `PUBLISH` |
| Server | `PING`, `ECHO`, `INFO`, `SAVE`, `BGREWRITEAOF`, `COMMAND`, `QUIT` |

## Development

Format and validate:

```sh
gofmt -w .
go vet ./...
go test ./...
go test -race ./...
```

The tests exercise RESP parsing, command behavior, expiry, transaction atomicity, concurrent clients, Pub/Sub, AOF replay/rewrite/recovery and graceful shutdown.

## Architecture

```
main.go                 server entry point
cmd/cli                 bundled interactive client
internal/resp           RESP2 parser and encoder
internal/store          typed keyspace and expiry
internal/aof            append-only persistence
internal/server         TCP connections, commands, Pub/Sub and lifecycle
```

## Current limitations

This is an educational, lightweight Redis-compatible server, not a drop-in replacement for every Redis deployment. It currently uses one global keyspace lock; `KEYS` scans the keyspace; AOF rewrite and `SAVE` are synchronous; and features such as `WATCH`, Lua, sorted sets, streams, replication, replication and per-user ACLs are not implemented.

## Roadmap

- Add `SCAN` and keyspace iteration
- Add per-user ACLs and additional network hardening before considering untrusted network access
- Add background snapshots and replication
- Benchmark and evaluate sharded locking
