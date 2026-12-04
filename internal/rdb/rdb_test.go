package rdb

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/devnabibia/minredis/internal/store"
)

func TestSaveLoadRoundTrip(t *testing.T) {
	path := filepath.Join(t.TempDir(), "dump.rdb")
	entries := []Record{
		{Key: "text", Kind: store.String, Str: "hello", ExpireAt: 123456},
		{Key: "list", Kind: store.List, List: []string{"a", "b"}},
		{Key: "hash", Kind: store.Hash, Hash: map[string]string{"field": "value"}},
		{Key: "set", Kind: store.Set, Set: []string{"one", "two"}},
	}
	if err := Save(path, entries); err != nil {
		t.Fatal(err)
	}
	got, err := Load(path)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != len(entries) {
		t.Fatalf("loaded %d entries, want %d", len(got), len(entries))
	}
	if got[0].Key != "text" || got[0].Str != "hello" || got[0].ExpireAt != 123456 {
		t.Fatalf("string record did not round-trip: %#v", got[0])
	}
	if got[1].Kind != store.List || len(got[1].List) != 2 {
		t.Fatalf("list record did not round-trip: %#v", got[1])
	}
	if got[2].Hash["field"] != "value" {
		t.Fatalf("hash record did not round-trip: %#v", got[2])
	}
	if len(got[3].Set) != 2 {
		t.Fatalf("set record did not round-trip: %#v", got[3])
	}
}

func TestLoadRejectsUnsupportedAndCorruptSnapshots(t *testing.T) {
	path := filepath.Join(t.TempDir(), "bad.rdb")
	for _, body := range []string{
		`{"version":99,"entries":[]}`,
		`{"version":1,"entries":[{"key":"x","kind":99}]}`,
		`{"version":1,"entries":[{"key":"x","kind":1},{"key":"x","kind":1}]}`,
		`not-json`,
		`{"version":1,"entries":[]} {"version":1,"entries":[]}`,
		`{"version":1,"entries":[]} trailing-bytes`,
	} {
		if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := Load(path); err == nil {
			t.Fatalf("Load accepted invalid snapshot %q", body)
		}
	}
}
