package store

import (
	"fmt"
	"testing"
	"time"
)

func benchmarkStore(b *testing.B, size int) *Store {
	b.Helper()
	s := New(func() int64 { return time.Now().UnixMilli() })
	s.Lock()
	for i := 0; i < size; i++ {
		s.Put(fmt.Sprintf("bench:%08d", i), &Entry{Kind: String, Str: "benchmark-value"})
	}
	s.Unlock()
	return s
}

func BenchmarkStoreGet(b *testing.B) {
	s := benchmarkStore(b, 10000)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		s.Lock()
		_ = s.Get(fmt.Sprintf("bench:%08d", i%10000))
		s.Unlock()
	}
}

func BenchmarkStorePut(b *testing.B) {
	s := benchmarkStore(b, 10000)
	entry := &Entry{Kind: String, Str: "updated-value"}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		s.Lock()
		s.Put(fmt.Sprintf("bench:%08d", i%10000), entry)
		s.Unlock()
	}
}

func BenchmarkStoreKeys10K(b *testing.B) {
	s := benchmarkStore(b, 10000)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		s.Lock()
		_ = s.Keys("bench:0000*")
		s.Unlock()
	}
}
