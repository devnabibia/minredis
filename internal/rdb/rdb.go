// Package rdb stores portable JSON snapshots of the minredis keyspace.
package rdb

import (
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/devnabibia/minredis/internal/store"
)

const formatVersion = 1

type Record struct {
	Key      string            `json:"key"`
	Kind     store.Kind        `json:"kind"`
	Str      string            `json:"str,omitempty"`
	List     []string          `json:"list,omitempty"`
	Hash     map[string]string `json:"hash,omitempty"`
	Set      []string          `json:"set,omitempty"`
	ExpireAt int64             `json:"expire_at,omitempty"`
}

type file struct {
	Version int      `json:"version"`
	Entries []Record `json:"entries"`
}

// Save writes a complete snapshot through a temporary file and atomically
// renames it into place. The caller must provide a consistent point-in-time view.
func Save(path string, entries []Record) error {
	if path == "" {
		return fmt.Errorf("rdb: snapshot path is empty")
	}
	dir := filepath.Dir(path)
	tmp, err := os.CreateTemp(dir, ".minredis-rdb-*")
	if err != nil {
		return fmt.Errorf("rdb: create temporary snapshot: %w", err)
	}
	tmpPath := tmp.Name()
	defer os.Remove(tmpPath)

	enc := json.NewEncoder(tmp)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(file{Version: formatVersion, Entries: entries}); err != nil {
		tmp.Close()
		return fmt.Errorf("rdb: encode snapshot: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		tmp.Close()
		return fmt.Errorf("rdb: sync snapshot: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("rdb: close snapshot: %w", err)
	}
	if err := os.Rename(tmpPath, path); err != nil {
		return fmt.Errorf("rdb: replace snapshot: %w", err)
	}
	if d, err := os.Open(dir); err == nil {
		_ = d.Sync()
		_ = d.Close()
	}
	return nil
}

// Load validates a snapshot before returning records for restoration.
func Load(path string) ([]Record, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()

	var snap file
	dec := json.NewDecoder(io.LimitReader(f, 512<<20))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&snap); err != nil {
		return nil, fmt.Errorf("rdb: decode snapshot: %w", err)
	}
	var trailing any
	if err := dec.Decode(&trailing); err != io.EOF {
		if err == nil {
			return nil, fmt.Errorf("rdb: snapshot contains multiple JSON values")
		}
		return nil, fmt.Errorf("rdb: invalid trailing data: %w", err)
	}
	if snap.Version != formatVersion {
		return nil, fmt.Errorf("rdb: unsupported snapshot version %d", snap.Version)
	}
	seen := make(map[string]struct{}, len(snap.Entries))
	for i, e := range snap.Entries {
		if e.Kind < store.String || e.Kind > store.Set {
			return nil, fmt.Errorf("rdb: entry %d has invalid type %d", i, e.Kind)
		}
		if _, ok := seen[e.Key]; ok {
			return nil, fmt.Errorf("rdb: duplicate key %q", e.Key)
		}
		seen[e.Key] = struct{}{}
	}
	return snap.Entries, nil
}
