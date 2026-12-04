package server

import "crypto/sha256"

// aclFile is loaded once at startup. Passwords are never retained after hashing.
type aclFile struct {
	Users map[string]aclUserDefinition `json:"users"`
}

type aclUserDefinition struct {
	Password string   `json:"password"`
	Commands []string `json:"commands"`
}

type aclUser struct {
	passwordHash [32]byte
	commands     map[string]struct{}
	allCommands  bool
}

func (u aclUser) allows(command string) bool {
	if u.allCommands {
		return true
	}
	_, ok := u.commands[command]
	return ok
}

func passwordDigest(password string) [32]byte {
	return sha256.Sum256([]byte(password))
}
