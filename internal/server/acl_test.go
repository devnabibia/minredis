package server

import (
	"os"
	"path/filepath"
	"testing"
)

func TestNamedACLUserAndCommandPermissions(t *testing.T) {
	path := filepath.Join(t.TempDir(), "users.json")
	data := `{"users":{"reader":{"password":"read-secret","commands":["GET","PING"]},"admin":{"password":"admin-secret","commands":["*"]}}}`
	if err := os.WriteFile(path, []byte(data), 0600); err != nil {
		t.Fatal(err)
	}
	s, stop := start(t, Config{ACLFile: path})
	defer stop()

	reader := dial(t, s.Addr())
	reader.want("-NOAUTH Authentication required.", "PING")
	reader.want("-WRONGPASS invalid username-password pair or user is disabled.", "AUTH", "reader", "wrong")
	reader.want("+OK", "AUTH", "reader", "read-secret")
	reader.want("+PONG", "PING")
	reader.want("-NOPERM this user has no permissions to run the 'set' command", "SET", "blocked", "1")
	reader.want("nil", "GET", "blocked")

	admin := dial(t, s.Addr())
	admin.want("+OK", "AUTH", "admin", "admin-secret")
	admin.want("+OK", "SET", "allowed", "1")
	admin.want("\"1\"", "GET", "allowed")
}

func TestACLFileRejectsInvalidUser(t *testing.T) {
	path := filepath.Join(t.TempDir(), "users.json")
	if err := os.WriteFile(path, []byte(`{"users":{"broken":{"password":"","commands":["GET"]}}}`), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := New(Config{ACLFile: path}); err == nil {
		t.Fatal("expected invalid ACL user to be rejected")
	}
}

func TestACLKeyPatternsRestrictAllCommandKeys(t *testing.T) {
	path := filepath.Join(t.TempDir(), "users.json")
	data := `{"users":{"tenant":{"password":"tenant-secret","commands":["GET","SET","MGET","MSET","DEL","KEYS","SCAN","DBSIZE"],"keys":["tenant:42:*"]}}}`
	if err := os.WriteFile(path, []byte(data), 0600); err != nil {
		t.Fatal(err)
	}
	s, stop := start(t, Config{ACLFile: path})
	defer stop()
	c := dial(t, s.Addr())
	c.want("+OK", "AUTH", "tenant", "tenant-secret")
	c.want("+OK", "SET", "tenant:42:name", "Dennis")
	c.want("\"Dennis\"", "GET", "tenant:42:name")
	c.want("-NOPERM this user has no permissions to access one of the keys used as arguments", "SET", "tenant:43:name", "Mallory")
	c.want("-NOPERM this user has no permissions to access one of the keys used as arguments", "MGET", "tenant:42:name", "tenant:43:name")
	c.want("-NOPERM this user has no permissions to access one of the keys used as arguments", "MSET", "tenant:42:city", "Nakuru", "tenant:43:city", "Nairobi")
	c.want("nil", "GET", "tenant:42:city")
	c.want("-NOPERM this user has no permissions to access one of the keys used as arguments", "DEL", "tenant:43:name")
	c.want("-NOPERM this user has no permissions to access one of the keys used as arguments", "KEYS", "*")
	c.want("-NOPERM this user has no permissions to access one of the keys used as arguments", "SCAN", "0")
	c.want("-NOPERM this user has no permissions to access one of the keys used as arguments", "DBSIZE")
}
