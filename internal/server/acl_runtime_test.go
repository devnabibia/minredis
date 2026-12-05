package server

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestRuntimeACLAdministrationPersistsHashedCredentials(t *testing.T) {
	path := filepath.Join(t.TempDir(), "users.json")
	data := `{"users":{"admin":{"password":"admin-secret","commands":["*"]}}}`
	if err := os.WriteFile(path, []byte(data), 0600); err != nil {
		t.Fatal(err)
	}
	s, stop := start(t, Config{ACLFile: path})
	defer stop()

	admin := dial(t, s.Addr())
	admin.want("\"admin\"", "AUTH", "admin", "admin-secret")
	admin.want("\"admin\"", "ACL", "WHOAMI")
	admin.want("[\"admin\"]", "ACL", "USERS")
	admin.want("+OK", "ACL", "SETUSER", "app", ">app-secret", "+GET", "+SET", "~app:*")
	admin.want("[\"admin\", \"app\"]", "ACL", "USERS")
	admin.want("+1", "ACL", "GETUSER", "app") // RESP array is checked below as a typed value.
	if got := admin.do("ACL", "GETUSER", "app"); got.Kind != '\u002a' {
		// The preceding assertion intentionally consumes one response; this is
		// unreachable for valid ACL output and keeps malformed replies obvious.
		t.Fatalf("unexpected ACL GETUSER reply: %s", got.String())
	}
	admin.want("-ERR cannot remove the last ACL administrator", "ACL", "DELUSER", "admin")

	app := dial(t, s.Addr())
	app.want("+OK", "AUTH", "app", "app-secret")
	app.want("+OK", "SET", "app:profile", "Dennis")
	app.want("\"Dennis\"", "GET", "app:profile")
	app.want("-NOPERM this user has no permissions to access one of the keys used as arguments", "GET", "other:profile")
	admin.want("+OK", "ACL", "SETUSER", "app", "resetkeys")
	app.want("-NOPERM this user has no permissions to access one of the keys used as arguments", "GET", "app:profile")
	admin.want("+OK", "ACL", "SETUSER", "app", "~app:*")
	app.want("\"Dennis\"", "GET", "app:profile")

	saved, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(saved), "app-secret") || !strings.Contains(string(saved), "password_hash") {
		t.Fatalf("ACL file must store a digest, not plaintext: %s", saved)
	}
	reloaded, err := New(Config{ACLFile: path})
	if err != nil {
		t.Fatalf("reload persisted ACL file: %v", err)
	}
	user, ok := reloaded.aclUser("app")
	if !ok || user.passwordHash != passwordDigest("app-secret") {
		t.Fatal("runtime user or password digest did not survive restart")
	}
	admin.want(":1", "ACL", "DELUSER", "app")
	admin.want("[\"admin\"]", "ACL", "USERS")
}

func TestRuntimeACLRequiresAdministratorAndACLFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "users.json")
	data := `{"users":{"admin":{"password":"admin-secret","commands":["*"]},"reader":{"password":"reader-secret","commands":["GET"]}}}`
	if err := os.WriteFile(path, []byte(data), 0600); err != nil {
		t.Fatal(err)
	}
	s, stop := start(t, Config{ACLFile: path})
	defer stop()

	reader := dial(t, s.Addr())
	reader.want("+OK", "AUTH", "reader", "reader-secret")
	reader.want("-NOPERM this user has no permissions to run the 'acl' command", "ACL", "USERS")

	plain, plainStop := start(t, Config{Password: "shared-secret"})
	defer plainStop()
	shared := dial(t, plain.Addr())
	shared.want("+OK", "AUTH", "shared-secret")
	shared.want("-ERR could not persist ACL changes: runtime ACL changes require an ACL file configured with -aclfile", "ACL", "SETUSER", "new-user", ">secret", "+GET", "~*")
}
