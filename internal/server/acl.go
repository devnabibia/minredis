package server

import (
	"crypto/sha256"

	"github.com/devnabibia/minredis/internal/store"
)

// aclFile is loaded once at startup. Passwords are never retained after hashing.
type aclFile struct {
	Users map[string]aclUserDefinition `json:"users"`
}

type aclUserDefinition struct {
	Password string   `json:"password"`
	Commands []string `json:"commands"`
	Keys     []string `json:"keys"`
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
