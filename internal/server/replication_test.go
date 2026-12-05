package server

import (
	"strings"
	"testing"
	"time"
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
