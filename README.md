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
- Optional shared-password authentication and named ACL users with command allowlists
- Optional TLS transport (TLS 1.2 minimum)
- Primary-to-replica synchronization with a bounded partial-resynchronization backlog
- Graceful shutdown and bounded protocol input

> **Security:** Passwords are stored as SHA-256 digests in memory after loading. Use TLS for network connections and keep the service on a trusted private network. ACLs provide named users, command allowlists, key-pattern restrictions and admin-only runtime user management. Runtime ACL changes are atomically saved to the configured ACL file; stored runtime credentials are SHA-256 digests, never plaintext. Do not expose the service directly to the public internet.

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
| `-aof` | disabled | Append-only persistence file |
| `-rdb` | disabled | Snapshot file loaded at startup and written by `SAVE` or `BGSAVE` |
| `-replicaof` | disabled | Upstream primary address; enables read-only replica mode; an administrator can detach it with `REPLICAOF NO ONE` |
| `-replica-user` / `-replica-password` | optional | Credentials used to authenticate to the upstream primary |
| `-fsync` | `everysec` | AOF durability: `always`, `everysec`, or `no` |
| `-tls-cert` / `-tls-key` | disabled | PEM certificate chain and matching private key |
| `-aclfile` | disabled | JSON file defining named users and command allowlists |

Set `MINREDIS_PASSWORD` on the server to require shared-password `AUTH`. For named users, provide `-aclfile users.json` with this structure:

```json
{
  "users": {
    "reader": { "password": "replace-this", "commands": ["GET", "MGET", "PING"], "keys": ["tenant:42:*"] },
    "app": { "password": "another-secret", "commands": ["GET", "SET", "DEL", "PING"], "keys": ["app:*"] },
    "admin": { "password": "admin-secret", "commands": ["*"] }
  }
}
```

Connect with `go run ./cmd/cli -user reader -password replace-this`. The CLI also reads `MINREDIS_PASSWORD` for the default user. A user with `"*"` may run every command. The optional `keys` array restricts key arguments using `*` and `?` glob patterns; a user may access only keys matching at least one pattern. Keyspace-wide commands such as `KEYS`, `SCAN`, `DBSIZE`, `INFO`, `FLUSHALL`, `SAVE`, `BGSAVE` and `BGREWRITEAOF` require the explicit `"*"` key pattern. Omitting `keys` preserves unrestricted key access for compatibility. ACL users are loaded at startup. An authenticated user with both all-command and unrestricted-key access is an administrator. Administrators can run `ACL USERS`, `ACL LIST`, `ACL GETUSER username`, `ACL WHOAMI`, `ACL SETUSER username rules...` and `ACL DELUSER username...`. For example, `ACL SETUSER analyst >new-secret +GET +PING ~reports:*` creates a user restricted to reading report keys; `ACL SETUSER analyst +SET` grants another command, and `ACL SETUSER analyst resetkeys ~reports:*` replaces its key patterns. Supported SETUSER rules are `>password`, `+command`, `-command`, `allcommands`, `nocommands`, `~pattern` and `resetkeys`. A newly created user needs a password rule and explicit command permissions. Runtime changes are written atomically to the ACL file with hashed credentials; keep that file private and back it up. At least one unrestricted administrator must remain. The legacy shared password remains supported as the `default` administrator. Without either authentication option, authentication is disabled for local development.

### Primary and replica

Start a primary (shared-password example):

```sh
MINREDIS_PASSWORD="change-this-secret" go run . -addr 127.0.0.1:6380 -aof primary.aof -rdb primary.rdb
```

Start a replica in another process:

```sh
MINREDIS_PASSWORD="change-this-secret" go run . -addr 127.0.0.1:6381 -replicaof 127.0.0.1:6380 -replica-password "change-this-secret" -aof replica.aof -rdb replica.rdb
```

For a primary using named ACL users, configure an unrestricted administrator and pass its credentials with `-replica-user` and `-replica-password`. The replication handshake is administrator-only because it transfers the entire keyspace.

A replica requests partial synchronization using the upstream replication ID and last applied command offset. If that offset remains in the primary's bounded backlog (up to 4,096 commands and approximately 4 MiB of RESP argument payload), only missed writes are streamed. The byte cap prevents a small number of very large commands from retaining unbounded history; a command larger than the cap is not retained for partial synchronization, so reconnecting replicas must full-sync. Otherwise, the replica receives a consistent full keyspace snapshot and then streams subsequent successful write commands. Replication IDs and offsets are held in memory; restarting either server resets the primary's replication history and requires a full sync. Replicas reject client write commands with `READONLY`; inspect `INFO` for `role` and the primary's `connected_replicas`. An authenticated administrator can run `REPLICAOF NO ONE` on a replica to stop upstream synchronization and promote it to a writable standalone primary. The command is idempotent. Promotion is manual: it does not elect a leader, fence the old primary, or prevent split-brain if the old primary is still writable. Reconfigure clients and the old primary deliberately before routing production writes.

Replication is one-way. Partial resynchronization is available while the replica's offset remains in the primary's in-memory backlog, bounded by 4,096 commands and approximately 4 MiB of RESP argument payload; otherwise a full sync is required. Replication history is not persisted across restarts. Automatic failover, quorum, and conflict resolution are not implemented; manual `REPLICAOF NO ONE` promotion is supported. Use a trusted network and TLS termination/network controls. The upstream connection currently uses plain TCP, so do not send replication credentials across an untrusted network.

With `-rdb dump.rdb`, minredis loads the last snapshot at startup. `SAVE` writes a consistent point-in-time snapshot synchronously. `BGSAVE` copies the keyspace while holding the database lock, then writes that immutable copy in the background so ordinary commands can continue during disk I/O. Only one snapshot operation can run at a time; `INFO` reports `rdb_bgsave_in_progress`, `rdb_last_save_time` and `rdb_last_bgsave_status`. The server waits for a background snapshot to finish during graceful shutdown. Snapshot files are written through a temporary file and atomic rename. Expiration timestamps are preserved. AOF replay runs after snapshot loading, so the AOF can continue to record writes between snapshots. With AOF enabled, successful writes are replayed at startup. The server truncates an incomplete final command after a crash. `everysec` is the default balance between throughput and durability; `always` is slower but syncs before acknowledging each write.

## Docker

Build and run:

```sh
docker build -t minredis .
docker run --rm --name minredis -p 6380:6380 minredis
```

The container listens on `0.0.0.0:6380` so Docker port forwarding works. Add a persistent volume and an AOF path if you need data to survive container replacement. Authentication is enabled by setting `MINREDIS_PASSWORD` in the container environment. Enable TLS with `-tls-cert` and `-tls-key`; clients must trust the certificate. Keep the server on a trusted network even with TLS; ACL key patterns are an application-level isolation aid, not a substitute for network boundaries.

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
| Server | `PING`, `ECHO`, `INFO`, `SAVE`, `BGSAVE`, `BGREWRITEAOF`, `COMMAND`, `ACL`, `REPLICAOF NO ONE`, `QUIT` |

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

This is an educational, lightweight Redis-compatible server, not a drop-in replacement for every Redis deployment. It currently uses one global keyspace lock; `KEYS` scans the keyspace; AOF rewrite and `SAVE` are synchronous; `BGSAVE` writes asynchronously after taking a consistent in-memory copy; and features such as `WATCH`, Lua, sorted sets and streams are not implemented. Replication history is bounded in memory and requires full resynchronization when a replica falls behind the retained backlog; automatic failover is not provided.

## Roadmap

- Add `SCAN` and keyspace iteration (implemented)
- Add key-pattern ACLs and runtime ACL administration (implemented)
- Add primary-to-replica synchronization and partial resynchronization (implemented)
- Add automatic promotion/failover and replication history persistence
- Benchmark and evaluate sharded locking
