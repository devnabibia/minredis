# minired

A Redis-compatible in-memory database server written from scratch in Go.
**Standard library only: no dependencies, no Docker, no database to install.**

It speaks the real Redis protocol (RESP2), so the official `redis-cli` and client libraries can
talk to it, and it comes with its own small CLI so you do not need Redis installed.

## Run it (Windows PowerShell, macOS, Linux)

Open two terminals in this folder.

```powershell
# terminal 1: the server (add -aof data.aof to persist to disk)
go run . -aof data.aof

# terminal 2: the client
go run ./cmd/cli
```

Then try:

```
127.0.0.1:6380> SET name alice
OK
127.0.0.1:6380> GET name
"alice"
127.0.0.1:6380> SET session abc EX 30
127.0.0.1:6380> TTL session
(integer) 30
127.0.0.1:6380> RPUSH queue job1 job2 job3
127.0.0.1:6380> LRANGE queue 0 -1
127.0.0.1:6380> HSET user:1 name Bob age 30
127.0.0.1:6380> MULTI
127.0.0.1:6380> INCR visits
127.0.0.1:6380> INCR visits
127.0.0.1:6380> EXEC
```

Pub/sub: run `go run ./cmd/cli SUBSCRIBE news` in one terminal, then in another
`go run ./cmd/cli PUBLISH news "hello"`.

Stop the server with Ctrl+C: it shuts down gracefully and flushes the log.
Restart it with the same `-aof` file and your data is back.

Flags: `-addr 127.0.0.1:6380` · `-aof <file>` · `-fsync always|everysec|no`

## Supported commands

| Group | Commands |
|---|---|
| Strings | `SET` (`EX` `PX` `NX` `XX` `KEEPTTL`), `GET`, `MSET`, `MGET`, `APPEND`, `STRLEN`, `INCR`, `DECR`, `INCRBY`, `DECRBY` |
| Keys | `DEL`, `EXISTS`, `KEYS` (glob), `TYPE`, `DBSIZE`, `FLUSHALL` |
| Expiry | `EXPIRE`, `PEXPIRE`, `PEXPIREAT`, `TTL`, `PTTL`, `PERSIST` |
| Lists | `LPUSH`, `RPUSH`, `LPOP`, `RPOP`, `LRANGE`, `LLEN` |
| Hashes | `HSET`, `HGET`, `HDEL`, `HGETALL`, `HLEN` |
| Sets | `SADD`, `SREM`, `SMEMBERS`, `SISMEMBER`, `SCARD` |
| Transactions | `MULTI`, `EXEC`, `DISCARD` |
| Pub/Sub | `SUBSCRIBE`, `UNSUBSCRIBE`, `PUBLISH` |
| Server | `PING`, `ECHO`, `INFO`, `BGREWRITEAOF`, `COMMAND`, `QUIT` |

## What makes it advanced (and where to read it)

| Concept | How it works | Code |
|---|---|---|
| **RESP parser** | Streaming, binary-safe, accepts inline (telnet) commands, enforces size limits, tracks byte offsets | `internal/resp` |
| **Pipelining** | Replies to pipelined commands are batched into one write by flushing only when the read buffer is empty | `conn.flushIfIdle` |
| **Expiry** | *Lazy* (checked on access) plus *active* (a background sweeper samples keys that have TTLs and repeats while >25% are expired, Redis' heuristic) | `store.SweepExpired`, `Server.sweepLoop` |
| **Atomic transactions** | `EXEC` runs every queued command under a single lock hold, so no client can interleave. A bad command while queuing aborts with `EXECABORT`; runtime errors do not roll back (Redis semantics) | `conn.exec` |
| **Append-only persistence** | Every successful write is logged in RESP form and replayed on boot. Relative TTLs are logged as absolute `PEXPIREAT` so replay does not restart the clock | `internal/aof`, `Server.run` |
| **Crash safety** | A torn final command (crash mid-write) is detected via byte offsets and truncated on startup | `aof.replay` |
| **fsync policies** | `always` (durable before the reply), `everysec` (default), `no` | `aof.Log.Append` |
| **Log compaction** | `BGREWRITEAOF` writes a minimal log from the live dataset, then atomically swaps it in (closing the old handle first so it also works on Windows) | `aof.Log.Rewrite` |
| **Pub/Sub** | Hub of channel to subscribers; a slow subscriber hits a write deadline and is dropped instead of stalling publishers | `pubsub.go` |
| **Graceful shutdown** | Stop accepting, let in-flight commands finish, sync and close the log | `Server.Serve` |
| **Empty collections vanish** | Popping the last list element (etc.) deletes the key, like Redis | `commands.go` |

## Tests

```powershell
go test ./...            # unit + integration tests
go test -race ./...      # with the race detector (needs a C compiler on Windows)
go test -bench . ./internal/server
```

The suite starts real servers on random ports and covers: protocol edge cases, every data type,
error replies, **expiry with a fake clock**, transactions (including a test that proves `EXEC`
is atomic under contention), pub/sub, 2000-command pipelining, 4000 concurrent `INCR`s landing exactly,
**AOF replay, rewrite, and recovery from a torn tail**, and graceful shutdown.

## Design notes and known limits

- **One global lock.** Simple and obviously correct (it is what makes `EXEC` atomic), but it limits
  scaling across cores. A natural next step is sharding the keyspace and locking only the shards a
  transaction touches.
- **`BGREWRITEAOF` blocks** while it runs; real Redis forks a child process.
- `KEYS` is O(N). Real Redis offers `SCAN` for this.
- Not implemented: `WATCH`, Lua scripting, sorted sets, streams, replication, `AUTH`/TLS, RDB snapshots.
- Active expiry deletions are not logged; replay recomputes them from the absolute `PEXPIREAT` times.

## Layout

```
main.go                 server entry point (go run .)
cmd/cli                 interactive client
internal/resp           protocol reader/writer
internal/store          keyspace, types, expiry, glob matching
internal/aof            append-only file: replay, fsync, rewrite
internal/server         connections, command table, pub/sub, shutdown
```

## Ideas to extend it

1. Shard the keyspace and make `EXEC` lock only the shards involved.
2. Add `SCAN`, sorted sets (skip list), and `WATCH` (optimistic locking via per-key versions).
3. Add replication: a follower connects, receives a snapshot, then streams the write log.
4. Add an RDB-style binary snapshot for faster restarts than replaying the AOF.
