package server

import (
	"fmt"
	"sort"
	"strings"

	"github.com/devnabibia/minredis/internal/resp"
)

func (c *conn) handleACL(args []string) {
	if len(args) < 2 {
		c.send(resp.Err("ERR wrong number of arguments for 'acl' command"))
		return
	}
	if c.inMulti {
		c.fail(resp.Err("ERR ACL commands are not allowed inside MULTI"))
		return
	}
	if !c.authenticated || !c.srv.isACLAdmin(c.username) {
		c.fail(resp.Err("NOPERM ACL administration requires an authenticated administrator"))
		return
	}

	s := c.srv
	sub := strings.ToUpper(args[1])
	switch sub {
	case "WHOAMI":
		if len(args) != 2 {
			c.send(wrongArgs("ACL WHOAMI"))
			return
		}
		c.send(resp.BulkString(c.username))
	case "USERS":
		if len(args) != 2 {
			c.send(wrongArgs("ACL USERS"))
			return
		}
		users := s.aclSnapshot()
		names := make([]string, 0, len(users))
		for name := range users {
			names = append(names, name)
		}
		sort.Strings(names)
		c.send(resp.Strings(names))
	case "LIST":
		if len(args) != 2 {
			c.send(wrongArgs("ACL LIST"))
			return
		}
		users := s.aclSnapshot()
		names := make([]string, 0, len(users))
		for name := range users {
			names = append(names, name)
		}
		sort.Strings(names)
		lines := make([]string, 0, len(names))
		for _, name := range names {
			user := users[name]
			commands := aclCommandList(user)
			keys := append([]string(nil), user.keyPatterns...)
			sort.Strings(keys)
			tokens := []string{"user", name, "on"}
			for _, key := range keys {
				tokens = append(tokens, "~"+key)
			}
			tokens = append(tokens, commands...)
			lines = append(lines, strings.Join(tokens, " "))
		}
		c.send(resp.Strings(lines))
	case "GETUSER":
		if len(args) != 3 {
			c.send(wrongArgs("ACL GETUSER"))
			return
		}
		users := s.aclSnapshot()
		user, ok := users[args[2]]
		if !ok {
			c.send(resp.NullBulk())
			return
		}
		commands := aclCommandList(user)
		keys := append([]string(nil), user.keyPatterns...)
		sort.Strings(keys)
		c.send(resp.Arr(
			resp.BulkString("flags"), resp.Arr(resp.BulkString("on")),
			resp.BulkString("passwords"), resp.Arr(),
			resp.BulkString("commands"), resp.Strings(commands),
			resp.BulkString("keys"), resp.Strings(keys),
		))
	case "SETUSER":
		if len(args) < 3 {
			c.send(wrongArgs("ACL SETUSER"))
			return
		}
		reply := s.aclSetUser(args[2], args[3:])
		c.send(reply)
	case "DELUSER":
		if len(args) < 3 {
			c.send(wrongArgs("ACL DELUSER"))
			return
		}
		deleted := 0
		s.aclMu.Lock()
		updated := make(map[string]aclUser, len(s.users))
		for name, user := range s.users {
			updated[name] = cloneACLUser(user)
		}
		for _, name := range args[2:] {
			if _, exists := updated[name]; exists {
				delete(updated, name)
				deleted++
			}
		}
		if deleted > 0 {
			if !hasACLAdmin(updated) {
				s.aclMu.Unlock()
				c.send(resp.Err("ERR cannot remove the last ACL administrator"))
				return
			}
			if err := s.persistACL(updated); err != nil {
				s.aclMu.Unlock()
				c.send(resp.Err("ERR could not persist ACL changes: " + err.Error()))
				return
			}
			s.users = updated
		}
		s.aclMu.Unlock()
		c.send(resp.Int(int64(deleted)))
	default:
		c.send(resp.Err("ERR unknown ACL subcommand '" + strings.ToLower(sub) + "'"))
	}
}

func aclCommandList(user aclUser) []string {
	if user.allCommands {
		return []string{"*"}
	}
	commands := make([]string, 0, len(user.commands))
	for command := range user.commands {
		commands = append(commands, "+"+strings.ToLower(command))
	}
	sort.Strings(commands)
	return commands
}

func (s *Server) aclSetUser(name string, rules []string) resp.Value {
	if name == "" || strings.ContainsAny(name, " \t\r\n") {
		return resp.Err("ERR invalid ACL username")
	}
	s.aclMu.Lock()
	defer s.aclMu.Unlock()

	updated := make(map[string]aclUser, len(s.users)+1)
	for username, user := range s.users {
		updated[username] = cloneACLUser(user)
	}
	user, exists := updated[name]
	if !exists {
		user = aclUser{commands: map[string]struct{}{}, keyPatterns: []string{}}
	}
	passwordChanged := false
	for _, rule := range rules {
		switch {
		case strings.HasPrefix(rule, ">"):
			password := strings.TrimPrefix(rule, ">")
			if password == "" {
				return resp.Err("ERR ACL passwords cannot be empty")
			}
			user.passwordHash = passwordDigest(password)
			passwordChanged = true
		case rule == "resetpass":
			user.passwordHash = [32]byte{}
			passwordChanged = true
		case rule == "reset":
			user.commands = map[string]struct{}{}
			user.allCommands = false
			user.keyPatterns = []string{}
			user.passwordHash = [32]byte{}
			passwordChanged = true
		case rule == "allcommands":
			user.allCommands = true
			user.commands = map[string]struct{}{}
		case rule == "nocommands":
			user.allCommands = false
			user.commands = map[string]struct{}{}
		case rule == "resetkeys":
			user.keyPatterns = []string{}
		case strings.HasPrefix(rule, "~"):
			pattern := strings.TrimPrefix(rule, "~")
			if pattern == "" {
				return resp.Err("ERR ACL key patterns cannot be empty")
			}
			user.keyPatterns = append(user.keyPatterns, pattern)
		case strings.HasPrefix(rule, "+"):
			command := strings.ToUpper(strings.TrimPrefix(rule, "+"))
			if command == "" {
				return resp.Err("ERR ACL command cannot be empty")
			}
			if command == "*" {
				user.allCommands = true
				user.commands = map[string]struct{}{}
			} else if !knownACLCommand(command) {
				return resp.Err("ERR unknown command '" + strings.ToLower(command) + "' in ACL rule")
			} else {
				if user.commands == nil {
					user.commands = map[string]struct{}{}
				}
				user.commands[command] = struct{}{}
			}
		case strings.HasPrefix(rule, "-"):
			command := strings.ToUpper(strings.TrimPrefix(rule, "-"))
			if command == "*" {
				user.allCommands = false
				user.commands = map[string]struct{}{}
			} else {
				delete(user.commands, command)
			}
		default:
			return resp.Err("ERR unsupported ACL rule '" + rule + "'")
		}
	}
	if passwordChanged && user.passwordHash == ([32]byte{}) {
		return resp.Err("ERR ACL user must have a password")
	}
	if !exists && user.passwordHash == ([32]byte{}) {
		return resp.Err("ERR new ACL user must be created with >password")
	}
	if len(user.keyPatterns) == 0 {
		user.keyPatterns = []string{"*"}
	}
	updated[name] = user
	if !hasACLAdmin(updated) {
		return resp.Err("ERR at least one ACL administrator must remain")
	}
	if err := s.persistACL(updated); err != nil {
		return resp.Err("ERR could not persist ACL changes: " + err.Error())
	}
	s.users = updated
	return resp.OK
}

func hasACLAdmin(users map[string]aclUser) bool {
	for _, user := range users {
		if user.allCommands && user.allowsAllKeys() {
			return true
		}
	}
	return false
}

func knownACLCommand(name string) bool {
	switch name {
	case "AUTH", "QUIT", "MULTI", "EXEC", "DISCARD", "SUBSCRIBE", "UNSUBSCRIBE", "PUBLISH", "ACL", "PING", "PUBSUB":
		return true
	default:
		_, ok := commands[name]
		return ok
	}
}
