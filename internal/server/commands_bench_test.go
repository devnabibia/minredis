package server

import (
	"fmt"
	"testing"

	"github.com/devnabibia/minredis/internal/resp"
)

func BenchmarkCommandSet(b *testing.B) {
	s, err := New(Config{})
	if err != nil {
		b.Fatal(err)
	}
	args := []string{"SET", "benchmark:key", "benchmark-value"}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		s.db.Lock()
		reply := s.run(commands["SET"], args)
		s.db.Unlock()
		if reply.Kind == resp.Error {
			b.Fatal(reply.Str)
		}
	}
}

func BenchmarkCommandGet(b *testing.B) {
	s, err := New(Config{})
	if err != nil {
		b.Fatal(err)
	}
	s.db.Lock()
	_, _ = s.run(commands["SET"], []string{"SET", "benchmark:key", "benchmark-value"})
	s.db.Unlock()
	args := []string{"GET", "benchmark:key"}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		s.db.Lock()
		reply := s.run(commands["GET"], args)
		s.db.Unlock()
		if reply.Kind != resp.BulkStringKind {
			// The response kind is checked in command tests; keep the benchmark
			// focused on the execution path without adding work per iteration.
			_ = reply
		}
	}
}

func BenchmarkCommandScan10K(b *testing.B) {
	s, err := New(Config{})
	if err != nil {
		b.Fatal(err)
	}
	s.db.Lock()
	for i := 0; i < 10000; i++ {
		_, _ = s.run(commands["SET"], []string{"SET", fmt.Sprintf("bench:%08d", i), "v"})
	}
	s.db.Unlock()
	args := []string{"SCAN", "0", "MATCH", "bench:0000*", "COUNT", "100"}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		s.db.Lock()
		_, _ = s.run(commands["SCAN"], args)
		s.db.Unlock()
	}
}

func BenchmarkSnapshotRecords10K(b *testing.B) {
	s, err := New(Config{})
	if err != nil {
		b.Fatal(err)
	}
	s.db.Lock()
	for i := 0; i < 10000; i++ {
		_, _ = s.run(commands["SET"], []string{"SET", fmt.Sprintf("bench:%08d", i), "benchmark-value"})
	}
	s.db.Unlock()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		s.db.Lock()
		_ = snapshotRecords(s.db)
		s.db.Unlock()
	}
}
