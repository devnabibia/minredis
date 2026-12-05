package server

import (
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/devnabibia/minredis/internal/resp"
)

func TestBGSAVERunsAndRestoresSnapshot(t *testing.T) {
	path := filepath.Join(t.TempDir(), "background.rdb")
	cfg := Config{RDBPath: path}
	s, stop := start(t, cfg)
	c := dial(t, s.Addr())

	for i := 0; i < 300; i++ {
		c.want("+OK", "SET", fmt.Sprintf("key:%04d", i), strings.Repeat("v", 128))
	}
	c.want("+Background saving started", "BGSAVE")

	deadline := time.Now().Add(5 * time.Second)
	for {
		info := c.do("INFO").Str
		if strings.Contains(info, "rdb_last_bgsave_status:ok") {
			break
		}
		if strings.Contains(info, "rdb_last_bgsave_status:err") {
			t.Fatalf("background snapshot failed: %s", info)
		}
		if time.Now().After(deadline) {
			t.Fatalf("background snapshot did not finish: %s", info)
		}
		time.Sleep(10 * time.Millisecond)
	}
	info := c.do("INFO").Str
	if !strings.Contains(info, "rdb_bgsave_in_progress:0") || !strings.Contains(info, "rdb_last_save_time:") {
		t.Fatalf("INFO missing snapshot status: %s", info)
	}
	stop()

	s2, stop2 := start(t, cfg)
	defer stop2()
	c2 := dial(t, s2.Addr())
	c2.want(fmt.Sprintf("%q", strings.Repeat("v", 128)), "GET", "key:0299")
}

func TestBGSAVERequiresConfiguredPath(t *testing.T) {
	s, stop := start(t, Config{})
	defer stop()
	c := dial(t, s.Addr())
	got := c.do("BGSAVE")
	if got.Kind != resp.Error || !strings.Contains(got.Str, "use -rdb") {
		t.Fatalf("BGSAVE without RDB path = %v", got)
	}
}

func TestBGSAVERejectsConcurrentSnapshot(t *testing.T) {
	s, stop := start(t, Config{RDBPath: filepath.Join(t.TempDir(), "dump.rdb")}, func(s *Server) {
		s.snapshotMu.Lock()
		s.snapshotInProgress = true
		s.snapshotMu.Unlock()
	})
	defer stop()
	c := dial(t, s.Addr())
	c.want("-ERR background save already in progress", "BGSAVE")
	c.want("-ERR background save already in progress", "SAVE")
}
