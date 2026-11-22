// Package store is the in-memory keyspace: typed values with optional expiry.
// A Store is NOT internally synchronised; callers hold Lock() around every
// operation. That lets a MULTI/EXEC block run many operations atomically.
package store

import "sync"

type Kind uint8

const (
	String Kind = iota + 1
	List
	Hash
	Set
)

func (k Kind) String() string {
	switch k {
	case String:
		return "string"
	case List:
		return "list"
	case Hash:
		return "hash"
	case Set:
		return "set"
	}
	return "none"
}

// Entry is one value. Only the field matching Kind is used.
type Entry struct {
	Kind     Kind
	Str      string
	List     []string
	Hash     map[string]string
	Set      map[string]struct{}
	ExpireAt int64 // unix milliseconds; 0 = no expiry
}

type Store struct {
	mu      sync.Mutex
	data    map[string]*Entry
	expires map[string]struct{} // keys that have a TTL, so sweeping never scans the whole keyspace

	// Now returns the current unix time in ms. Replaceable for deterministic tests.
	Now func() int64
}

func New(now func() int64) *Store {
	return &Store{data: map[string]*Entry{}, expires: map[string]struct{}{}, Now: now}
}

func (s *Store) Lock()   { s.mu.Lock() }
func (s *Store) Unlock() { s.mu.Unlock() }

// Get returns the live entry for key, lazily deleting it if it has expired.
func (s *Store) Get(key string) *Entry {
	e := s.data[key]
	if e == nil {
		return nil
	}
	if e.ExpireAt != 0 && e.ExpireAt <= s.Now() {
		s.remove(key)
		return nil
	}
	return e
}

// Put stores e under key, replacing any previous value (and its TTL, unless e carries one).
func (s *Store) Put(key string, e *Entry) {
	s.data[key] = e
	if e.ExpireAt != 0 {
		s.expires[key] = struct{}{}
	} else {
		delete(s.expires, key)
	}
}

func (s *Store) remove(key string) {
	delete(s.data, key)
	delete(s.expires, key)
}

// Delete removes key and reports whether a live key existed.
func (s *Store) Delete(key string) bool {
	if s.Get(key) == nil {
		return false
	}
	s.remove(key)
	return true
}

// SetExpireAt sets an absolute expiry (unix ms) on an existing key.
func (s *Store) SetExpireAt(key string, ms int64) bool {
	e := s.Get(key)
	if e == nil {
		return false
	}
	e.ExpireAt = ms
	s.expires[key] = struct{}{}
	return true
}

// Persist clears a key's TTL and reports whether it had one.
func (s *Store) Persist(key string) bool {
	e := s.Get(key)
	if e == nil || e.ExpireAt == 0 {
		return false
	}
	e.ExpireAt = 0
	delete(s.expires, key)
	return true
}

func (s *Store) Len() int     { return len(s.data) }
func (s *Store) Expires() int { return len(s.expires) }

func (s *Store) Flush() {
	s.data = map[string]*Entry{}
	s.expires = map[string]struct{}{}
}

// Keys returns live keys matching a glob pattern.
func (s *Store) Keys(pattern string) []string {
	now := s.Now()
	out := make([]string, 0)
	for k, e := range s.data {
		if e.ExpireAt != 0 && e.ExpireAt <= now {
			continue
		}
		if Match(pattern, k) {
			out = append(out, k)
		}
	}
	return out
}

// Range visits every live entry (used to snapshot the dataset for AOF rewrite).
func (s *Store) Range(fn func(key string, e *Entry)) {
	now := s.Now()
	for k, e := range s.data {
		if e.ExpireAt != 0 && e.ExpireAt <= now {
			continue
		}
		fn(k, e)
	}
}

// SweepExpired is the active-expiry step: it inspects up to sample keys that
// have a TTL and deletes the expired ones. Go's randomised map iteration gives
// a cheap random sample. Returns how many were checked and deleted.
func (s *Store) SweepExpired(sample int) (checked, deleted int) {
	now := s.Now()
	for k := range s.expires {
		if checked >= sample {
			break
		}
		checked++
		e := s.data[k]
		if e == nil || (e.ExpireAt != 0 && e.ExpireAt <= now) {
			s.remove(k)
			deleted++
		}
	}
	return
}

// Match reports whether s matches a glob pattern supporting '*', '?' and '\' escapes.
func Match(pattern, s string) bool {
	p, i, star, mark := 0, 0, -1, 0
	for i < len(s) {
		if p < len(pattern) {
			c := pattern[p]
			switch {
			case c == '*':
				star, mark = p, i
				p++
				continue
			case c == '?':
				p++
				i++
				continue
			case c == '\\' && p+1 < len(pattern) && pattern[p+1] == s[i]:
				p += 2
				i++
				continue
			case c != '\\' && c == s[i]:
				p++
				i++
				continue
			}
		}
		if star >= 0 { // backtrack: let the last '*' swallow one more byte
			mark++
			i, p = mark, star+1
			continue
		}
		return false
	}
	for p < len(pattern) && pattern[p] == '*' {
		p++
	}
	return p == len(pattern)
}
