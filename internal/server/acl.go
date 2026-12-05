package server

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"github.com/devnabibia/minredis/internal/store"
)

// aclFile stores password digests, never plaintext passwords, after runtime updates.
type aclFile struct {
	Users map[string]aclUserDefinition `json:"users"`
}

type aclUserDefinition struct {
	Password     string   `json:"password,omitempty"`
	PasswordHash string   `json:"password_hash,omitempty"`
	Commands     []string `json:"commands"`
	Keys         []string `json:"keys"`
}

type aclUser struct {
	passwordHash [32]byte
	commands     map[string]struct{}
	allCommands  bool
	keyPatterns  []string
}

func (u aclUser) allows(command string) bool {
	if u.allCommands {
		return true
	}
	_, ok := u.commands[command]
	return ok
}

func (u aclUser) allowsKey(key string) bool {
	for _, pattern := range u.keyPatterns {
		if store.Match(pattern, key) {
			return true
		}
	}
	return false
}

func (u aclUser) allowsAllKeys() bool {
	for _, pattern := range u.keyPatterns {
		if pattern == "*" {
			return true
		}
	}
	return false
}

// allowsCommandKeys prevents access outside the user's patterns. Keyspace-wide
// commands require the explicit "*" pattern.
func (u aclUser) allowsCommandKeys(command string, args []string) bool {
	var keys []string
	switch command {
	case "SET", "GET", "EXPIRE", "PEXPIRE", "PEXPIREAT", "TTL", "PTTL", "PERSIST",
		"INCR", "DECR", "INCRBY", "DECRBY", "APPEND", "STRLEN", "TYPE",
		"LPUSH", "RPUSH", "LPOP", "RPOP", "LRANGE", "LLEN", "HSET", "HGET", "HDEL",
		"HGETALL", "HLEN", "SADD", "SREM", "SMEMBERS", "SISMEMBER", "SCARD":
		if len(args) < 2 {
			return false
		}
		keys = []string{args[1]}
	case "DEL", "EXISTS", "MGET":
		keys = args[1:]
	case "MSET":
		for i := 1; i < len(args); i += 2 {
			keys = append(keys, args[i])
		}
	case "KEYS", "SCAN", "DBSIZE", "INFO", "FLUSHALL", "SAVE", "BGSAVE", "BGREWRITEAOF":
		return u.allowsAllKeys()
	default:
		return true
	}
	for _, key := range keys {
		if !u.allowsKey(key) {
			return false
		}
	}
	return true
}

func passwordDigest(password string) [32]byte {
	return sha256.Sum256([]byte(password))
}

func parseACLUser(name string, definition aclUserDefinition) (aclUser, error) {
	if name == "" || (definition.Password == "") == (definition.PasswordHash == "") {
		return aclUser{}, fmt.Errorf("ACL user %q must define exactly one password or password_hash", name)
	}
	var digest [32]byte
	if definition.PasswordHash != "" {
		if !strings.HasPrefix(definition.PasswordHash, "sha256:") {
			return aclUser{}, fmt.Errorf("ACL user %q has an unsupported password_hash format", name)
		}
		value := strings.TrimPrefix(definition.PasswordHash, "sha256:")
		decoded, err := hex.DecodeString(value)
		if err != nil || len(decoded) != len(digest) {
			return aclUser{}, fmt.Errorf("ACL user %q has an invalid password_hash", name)
		}
		copy(digest[:], decoded)
	} else {
		digest = passwordDigest(definition.Password)
	}
	user := aclUser{passwordHash: digest, commands: map[string]struct{}{}}
	if definition.Keys == nil {
		user.keyPatterns = []string{"*"}
	} else {
		user.keyPatterns = make([]string, len(definition.Keys))
		copy(user.keyPatterns, definition.Keys)
	}
	for _, command := range definition.Commands {
		command = strings.ToUpper(strings.TrimSpace(command))
		if command == "*" {
			user.allCommands = true
		}
		if command != "" {
			user.commands[command] = struct{}{}
		}
	}
	return user, nil
}

func (s *Server) aclUser(name string) (aclUser, bool) {
	s.aclMu.RLock()
	defer s.aclMu.RUnlock()
	user, ok := s.users[name]
	if !ok {
		return aclUser{}, false
	}
	return cloneACLUser(user), true
}

func (s *Server) aclSnapshot() map[string]aclUser {
	s.aclMu.RLock()
	defer s.aclMu.RUnlock()
	users := make(map[string]aclUser, len(s.users))
	for name, user := range s.users {
		users[name] = cloneACLUser(user)
	}
	return users
}

func cloneACLUser(user aclUser) aclUser {
	copyUser := aclUser{
		passwordHash: user.passwordHash,
		commands:     make(map[string]struct{}, len(user.commands)),
		allCommands:  user.allCommands,
		keyPatterns:  nil,
	}
	if user.keyPatterns != nil {
		copyUser.keyPatterns = make([]string, len(user.keyPatterns))
		copy(copyUser.keyPatterns, user.keyPatterns)
	}
	for command := range user.commands {
		copyUser.commands[command] = struct{}{}
	}
	return copyUser
}

func (s *Server) isACLAdmin(username string) bool {
	s.aclMu.RLock()
	defer s.aclMu.RUnlock()
	user, ok := s.users[username]
	return ok && user.allCommands && user.allowsAllKeys()
}

func (s *Server) persistACL(users map[string]aclUser) error {
	if s.cfg.ACLFile == "" {
		return fmt.Errorf("runtime ACL changes require an ACL file configured with -aclfile")
	}
	definitions := aclFile{Users: make(map[string]aclUserDefinition, len(users))}
	for name, user := range users {
		commands := make([]string, 0, len(user.commands)+1)
		if user.allCommands {
			commands = append(commands, "*")
		} else {
			for command := range user.commands {
				commands = append(commands, command)
			}
			sort.Strings(commands)
		}
		keys := make([]string, len(user.keyPatterns))
		copy(keys, user.keyPatterns)
		sort.Strings(keys)
		definitions.Users[name] = aclUserDefinition{
			PasswordHash: "sha256:" + hex.EncodeToString(user.passwordHash[:]),
			Commands:     commands,
			Keys:         keys,
		}
	}
	data, err := json.MarshalIndent(definitions, "", "  ")
	if err != nil {
		return err
	}
	dir := filepath.Dir(s.cfg.ACLFile)
	tmp, err := os.CreateTemp(dir, ".minredis-acl-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	defer os.Remove(tmpName)
	if err := tmp.Chmod(0600); err != nil {
		tmp.Close()
		return err
	}
	if _, err := tmp.Write(append(data, '\n')); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpName, s.cfg.ACLFile); err != nil {
		return err
	}
	if directory, err := os.Open(dir); err == nil {
		_ = directory.Sync()
		_ = directory.Close()
	}
	return nil
}
