package rdb

import (
	"fmt"
	"path/filepath"
	"testing"

	"github.com/devnabibia/minredis/internal/store"
)

func BenchmarkSnapshotSave10K(b *testing.B) {
	entries := make([]Record, 10000)
	for i := range entries {
		entries[i] = Record{
			Key:  fmt.Sprintf("bench:%08d", i),
			Kind: store.String,
			Str:  "benchmark-value",
		}
	}
	path := filepath.Join(b.TempDir(), "benchmark.rdb")
	b.ReportAllocs()
	b.SetBytes(int64(len(entries) * 64))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := Save(path, entries); err != nil {
			b.Fatal(err)
		}
	}
}
