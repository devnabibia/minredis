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
	reader.want("\"(nil)\"", "GET", "blocked")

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
