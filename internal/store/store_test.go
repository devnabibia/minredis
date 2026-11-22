package store

import "testing"

func TestMatch(t *testing.T) {
	cases := []struct {
		pat, s string
		want   bool
	}{
		{"*", "", true}, {"*", "anything", true}, {"user:*", "user:42", true}, {"user:*", "usr:42", false},
		{"h?llo", "hello", true}, {"h?llo", "hllo", false}, {"*:*:x", "a:b:x", true}, {"*:*:x", "a:b:y", false},
		{"a*b*c", "aXXbYYc", true}, {"a*b*c", "aXXbYY", false}, {`a\*b`, "a*b", true}, {`a\*b`, "aXb", false},
		{"", "", true}, {"", "a", false}, {"**a", "xxa", true},
	}
	for _, c := range cases {
		if got := Match(c.pat, c.s); got != c.want {
			t.Errorf("Match(%q,%q)=%v want %v", c.pat, c.s, got, c.want)
		}
	}
}

func TestLazyAndActiveExpiry(t *testing.T) {
	now := int64(1000)
	s := New(func() int64 { return now })
	s.Put("a", &Entry{Kind: String, Str: "1", ExpireAt: 1500})
	s.Put("b", &Entry{Kind: String, Str: "2", ExpireAt: 1500})
	s.Put("c", &Entry{Kind: String, Str: "3"})

	if s.Get("a") == nil {
		t.Fatal("a should be alive")
	}
	now = 1500
	if s.Get("a") != nil {
		t.Fatal("a should be lazily expired")
	}
	if checked, deleted := s.SweepExpired(10); checked != 1 || deleted != 1 {
		t.Fatalf("sweep checked=%d deleted=%d, want 1/1 (only b left with a TTL)", checked, deleted)
	}
	if s.Len() != 1 || s.Get("c") == nil {
		t.Fatalf("only c should remain, len=%d", s.Len())
	}
}

func TestPutClearsTTLAndPersist(t *testing.T) {
	s := New(func() int64 { return 0 })
	s.Put("k", &Entry{Kind: String, ExpireAt: 99})
	if s.Expires() != 1 {
		t.Fatal("expected one TTL key")
	}
	s.Put("k", &Entry{Kind: String}) // overwrite drops the TTL
	if s.Expires() != 0 {
		t.Fatal("overwrite must clear TTL")
	}
	s.SetExpireAt("k", 50)
	if !s.Persist("k") || s.Persist("k") {
		t.Fatal("persist should succeed once")
	}
}
