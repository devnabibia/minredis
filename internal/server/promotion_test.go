package server

import (
	"strings"
	"testing"
	"time"
)

func TestReplicaCanBePromotedToWritablePrimary(t *testing.T) {
	s, stop := start(t, Config{ReplicaOf: "127.0.0.1:1"})
	defer stop()
	c := dial(t, s.Addr())

	c.want("-READONLY replica instances reject writes", "SET", "promoted:key", "before")
	c.want("+OK", "REPLICAOF", "NO", "ONE")
	c.want("+OK", "SET", "promoted:key", "after")
	c.want("\"after\"", "GET", "promoted:key")

	info := c.do("INFO").Str
	if !strings.Contains(info, "role:master") || !strings.Contains(info, "master_link_status:none") {
		t.Fatalf("unexpected INFO after promotion: %s", info)
	}

	// Repeating the promotion is safe and must not restore replica mode.
	c.want("+OK", "REPLICAOF", "NO", "ONE")
	c.want("+OK", "SET", "promoted:again", "yes")
}

func TestReplicaPromotionRequiresAdministrator(t *testing.T) {
	s, stop := start(t, Config{ReplicaOf: "127.0.0.1:1", Password: "promotion-secret"})
	defer stop()
	c := dial(t, s.Addr())

	c.want("-NOAUTH Authentication required.", "REPLICAOF", "NO", "ONE")
	c.want("+OK", "AUTH", "promotion-secret")
	c.want("-READONLY replica instances reject writes", "SET", "x", "1")
	c.want("+OK", "REPLICAOF", "NO", "ONE")
	c.want("+OK", "SET", "x", "1")
}

func TestPrimaryReplicaOfNoOneIsIdempotent(t *testing.T) {
	s, stop := start(t, Config{})
	defer stop()
	c := dial(t, s.Addr())
	c.want("+OK", "REPLICAOF", "NO", "ONE")
	c.want("+OK", "SET", "still-primary", "yes")
}

func TestPromotionStopsReconnectLoop(t *testing.T) {
	s, stop := start(t, Config{ReplicaOf: "127.0.0.1:1"})
	defer stop()
	c := dial(t, s.Addr())
	c.want("+OK", "REPLICAOF", "NO", "ONE")
	time.Sleep(1100 * time.Millisecond)
	if got := s.replicationStatus(); got != "master" {
		t.Fatalf("expected promoted master, got %q", got)
	}
	if got := s.replicationLinkStatus(); got != "none" {
		t.Fatalf("expected no upstream link after promotion, got %q", got)
	}
}
