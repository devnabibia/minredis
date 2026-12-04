package server

import (
	"path/filepath"
	"strings"
	"testing"

	"github.com/devnabibia/minredis/internal/resp"
)

func TestRDBSaveAndRestore(t *testing.T) {
	cfg := Config{RDBPath: filepath.Join(t.TempDir(), "dump.rdb")}
	s, stop := start(t, cfg)
	c := dial(t, s.Addr())
	c.want("+OK", "SET", "name", "minredis")
	c.want(":3", "RPUSH", "queue", "one", "two", "three")
	c.want(":2", "HSET", "profile", "name", "Ada", "role", "admin")
	c.want(":2", "SADD", "tags", "go", "database")
	c.want("+OK", "SET", "temporary", "alive", "PX", "60000")
	c.want("+OK", "SAVE")
	stop()

	s2, stop2 := start(t, cfg)
	defer stop2()
	c2 := dial(t, s2.Addr())
	c2.want(`"minredis"`, "GET", "name")
	c2.want(`["one", "two", "three"]`, "LRANGE", "queue", "0", "-1")
	c2.want(`"Ada"`, "HGET", "profile", "name")
	c2.want(`["database", "go"]`, "SMEMBERS", "tags")
	c2.want(`"alive"`, "GET", "temporary")
	if ttl := c2.do("PTTL", "temporary").Int; ttl <= 0 || ttl > 60000 {
		t.Fatalf("restored TTL = %d, want a positive value up to 60000ms", ttl)
	}
	info := c2.do("INFO").Str
	if !strings.Contains(info, "rdb_enabled:1") {
		t.Fatalf("INFO does not report RDB enabled: %s", info)
	}
}

func TestSaveRequiresConfiguredPath(t *testing.T) {
	s, stop := start(t, Config{})
	defer stop()
	c := dial(t, s.Addr())
	if got := c.do("SAVE"); got.Kind != resp.Error || !strings.Contains(got.Str, "use -rdb") {
		t.Fatalf("SAVE without RDB path = %v", got)
	}
}

func TestRDBAndAOFPathsMustDiffer(t *testing.T) {
	path := filepath.Join(t.TempDir(), "shared.data")
	if _, err := New(Config{AOFPath: path, RDBPath: path}); err == nil {
		t.Fatal("expected startup to reject identical AOF and RDB paths")
	}
}
