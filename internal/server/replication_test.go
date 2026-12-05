package server

import (
	"bufio"
	"net"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/devnabibia/minredis/internal/resp"
)

func waitForReplica(t *testing.T, c *client, command []string, expected string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		got := c.do(command...).String()
		if got == expected {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("replica did not converge: %s", command[0])
}

func TestPrimaryReplicaFullAndLiveSync(t *testing.T) {
	primary, stopPrimary := start(t, Config{Password: "replication-secret"})
	defer stopPrimary()
	writer := dial(t, primary.Addr())
	writer.want("+OK", "AUTH", "replication-secret")
	writer.want("+OK", "SET", "profile:name", "Dennis")
	writer.want(":3", "RPUSH", "queue", "one", "two", "three")
	writer.want(":2", "HSET", "account", "owner", "Dennis", "status", "active")
	writer.want(":2", "SADD", "roles", "admin", "operator")

	replica, stopReplica := start(t, Config{
		ReplicaOf: primary.Addr(), ReplicaPassword: "replication-secret",
	})
	defer stopReplica()
	reader := dial(t, replica.Addr())
	waitForReplica(t, reader, []string{"SISMEMBER", "roles", "admin"}, ":1")
	reader.want("\"Dennis\"", "GET", "profile:name")
	reader.want("[\"one\", \"two\", \"three\"]", "LRANGE", "queue", "0", "-1")
	reader.want("\"Dennis\"", "HGET", "account", "owner")

	writer.want("+OK", "SET", "profile:name", "Updated")
	waitForReplica(t, reader, []string{"GET", "profile:name"}, "\"Updated\"")
	reader.want("-READONLY replica instances reject writes", "SET", "profile:name", "local-write")
}

func TestReplicaRequiresPrimaryAndReportsRole(t *testing.T) {
	s, stop := start(t, Config{ReplicaOf: "127.0.0.1:1"})
	defer stop()
	c := dial(t, s.Addr())
	info := c.do("INFO").Str
	if !contains(info, "role:replica") || !contains(info, "connected_replicas:0") {
		t.Fatalf("unexpected replication INFO: %s", info)
	}
	c.want("-READONLY replica instances reject writes", "SET", "x", "1")
}

func contains(value, fragment string) bool {
	return strings.Contains(value, fragment)
}

func TestPrimarySupportsPartialResynchronization(t *testing.T) {
	primary, stop := start(t, Config{})
	defer stop()
	writer := dial(t, primary.Addr())
	writer.want("+OK", "SET", "before", "sync")

	connect := func(id, offset string) (net.Conn, *resp.Reader, *bufio.Writer, string) {
		t.Helper()
		nc, err := net.Dial("tcp", primary.Addr())
		if err != nil {
			t.Fatal(err)
		}
		reader := resp.NewReader(nc)
		out := bufio.NewWriter(nc)
		resp.Write(out, resp.Strings([]string{"PSYNC", id, offset}))
		if err := out.Flush(); err != nil {
			t.Fatal(err)
		}
		reply, err := reader.ReadValue()
		if err != nil {
			t.Fatal(err)
		}
		return nc, reader, out, reply.Str
	}

	nc, reader, _, mode := connect("", "-1")
	if mode != "FULLRESYNC" {
		t.Fatalf("expected full sync, got %q", mode)
	}
	if args, err := reader.ReadCommand(); err != nil || len(args) != 1 || args[0] != "FLUSHALL" {
		t.Fatalf("expected FLUSHALL, got %v, %v", args, err)
	}
	if args, err := reader.ReadCommand(); err != nil || len(args) != 3 || args[0] != "SET" {
		t.Fatalf("expected snapshot SET, got %v, %v", args, err)
	}
	state, err := reader.ReadCommand()
	if err != nil || len(state) != 3 || state[0] != "REPLSTATE" {
		t.Fatalf("expected replication state marker, got %v, %v", state, err)
	}
	offset, err := strconv.ParseInt(state[2], 10, 64)
	if err != nil {
		t.Fatal(err)
	}
	_ = nc.Close()

	writer.want("+OK", "SET", "after", "disconnect")
	nc, reader, _, mode = connect(state[1], strconv.FormatInt(offset, 10))
	defer nc.Close()
	if mode != "CONTINUE" {
		t.Fatalf("expected partial sync, got %q", mode)
	}
	args, err := reader.ReadCommand()
	if err != nil || len(args) != 3 || args[0] != "SET" || args[1] != "after" || args[2] != "disconnect" {
		t.Fatalf("expected missed write from backlog, got %v, %v", args, err)
	}
}


func TestReplicationBacklogIsBoundedByBytes(t *testing.T) {
	s, err := New(Config{})
	if err != nil {
		t.Fatal(err)
	}
	value := strings.Repeat("x", 1<<20)
	for i := 0; i < 5; i++ {
		s.publishReplication([][]string{{"SET", "large", value}})
	}
	if s.replicationBacklogBytes > maxReplicationBacklogBytes {
		t.Fatalf("backlog retained %d bytes, limit is %d", s.replicationBacklogBytes, maxReplicationBacklogBytes)
	}
	if len(s.replicationBacklog) != 4 || s.replicationBacklog[0].offset != 2 {
		t.Fatalf("expected oldest 1 MiB record to be trimmed, backlog=%d first offset=%d", len(s.replicationBacklog), s.replicationBacklog[0].offset)
	}

	// A single oversized command cannot remain eligible for partial sync.
	s.publishReplication([][]string{{"SET", "oversized", strings.Repeat("y", 5<<20)}})
	if len(s.replicationBacklog) != 0 || s.replicationBacklogBytes != 0 {
		t.Fatalf("oversized record should evict itself from the backlog: entries=%d bytes=%d", len(s.replicationBacklog), s.replicationBacklogBytes)
	}
}
