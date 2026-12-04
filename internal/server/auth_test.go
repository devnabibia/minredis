package server

import "testing"

func TestAuthentication(t *testing.T) {
	s, stop := start(t, Config{Password: "correct-horse-battery"})
	defer stop()
	c := dial(t, s.Addr())

	c.want("-NOAUTH Authentication required.", "PING")
	c.want("-ERR wrong number of arguments for 'auth' command", "AUTH")
	c.want("-WRONGPASS invalid username-password pair or user is disabled.", "AUTH", "incorrect")
	c.want("-NOAUTH Authentication required.", "SET", "blocked", "1")
	c.want("+OK", "AUTH", "correct-horse-battery")
	c.want("+PONG", "PING")
	c.want("+OK", "SET", "allowed", "1")
	c.want(`"1"`, "GET", "allowed")
}

func TestAuthWithoutConfiguredPassword(t *testing.T) {
	s, stop := start(t, Config{})
	defer stop()
	c := dial(t, s.Addr())
	c.want("-ERR AUTH called without any password configured", "AUTH", "anything")
	c.want("+PONG", "PING")
}
