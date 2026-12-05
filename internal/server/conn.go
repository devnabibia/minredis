package server

import (
	"bufio"
	"crypto/subtle"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/devnabibia/minredis/internal/resp"
)

const writeTimeout = 5 * time.Second

type queued struct {
	cmd  *command
	args []string
}

type conn struct {
	srv *Server
	nc  net.Conn
	r   *resp.Reader

	mu sync.Mutex // guards w: the pub/sub publisher writes to this conn from other goroutines
	w  *bufio.Writer

	// Session state, touched only by this connection's goroutine.
	inMulti       bool
	dirty         bool // a queued command was invalid, so EXEC must abort
	queue         []queued
	subs          map[string]struct{}
	authenticated bool
	username      string
}

func newConn(s *Server, nc net.Conn) *conn {
	return &conn{
		srv:           s,
		nc:            nc,
		r:             resp.NewReader(nc),
		w:             bufio.NewWriterSize(nc, 16<<10),
		subs:          map[string]struct{}{},
		authenticated: !s.authEnabled,
		username:      "default",
	}
}

// send buffers a reply; it is flushed once the client has no more pipelined input.
func (c *conn) send(v resp.Value) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.nc.SetWriteDeadline(time.Now().Add(writeTimeout))
	resp.Write(c.w, v)
}

// flushIfIdle batches replies to pipelined commands into as few writes as possible.
func (c *conn) flushIfIdle() error {
	if c.r.Buffered() > 0 {
		return nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.nc.SetWriteDeadline(time.Now().Add(writeTimeout))
	return c.w.Flush()
}

// push writes immediately; used for pub/sub messages from other goroutines.
func (c *conn) push(v resp.Value) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.nc.SetWriteDeadline(time.Now().Add(writeTimeout))
	resp.Write(c.w, v)
	if err := c.w.Flush(); err != nil {
		c.nc.Close()
		return err
	}
	return nil
}

func (c *conn) serve() {
	defer c.cleanup()
	for {
		args, err := c.r.ReadCommand()
		if err != nil {
			var pe resp.ProtocolError
			if errors.As(err, &pe) {
				c.send(resp.Err("ERR Protocol error: " + pe.Error()))
				_ = c.flushIfIdle()
			} else if !errors.Is(err, io.EOF) && !errors.Is(err, io.ErrUnexpectedEOF) && !isClosedOrTimeout(err) {
				slog.Debug("read error", "err", err)
			}
			return
		}
		if len(args) == 0 {
			continue
		}
		c.srv.totalCmds.Add(1)
		quit := c.handle(args)
		if err := c.flushIfIdle(); err != nil || quit {
			return
		}
	}
}

func isClosedOrTimeout(err error) bool {
	var ne net.Error
	return errors.Is(err, net.ErrClosed) || (errors.As(err, &ne) && ne.Timeout())
}

func (c *conn) cleanup() {
	for ch := range c.subs {
		c.srv.hub.unsubscribe(ch, c)
	}
	c.srv.forget(c)
	c.nc.Close()
}

// handle processes one command and reports whether the connection should close.
func (c *conn) handle(args []string) (quit bool) {
	name := strings.ToUpper(args[0])
	s := c.srv

	if s.authEnabled && !c.authenticated && name != "AUTH" && name != "QUIT" {
		c.send(resp.Err("NOAUTH Authentication required."))
		return false
	}
	if c.authenticated && s.authEnabled && name != "AUTH" && name != "QUIT" && name != "MULTI" && name != "EXEC" && name != "DISCARD" {
		user, ok := s.aclUser(c.username)
		if !ok || !user.allows(name) {
			c.fail(resp.Err("NOPERM this user has no permissions to run the '" + strings.ToLower(name) + "' command"))
			return false
		}
		if !user.allowsCommandKeys(name, args) {
			c.fail(resp.Err("NOPERM this user has no permissions to access one of the keys used as arguments"))
			return false
		}
	}

	switch name {
	case "REPLICAOF":
		if len(args) != 3 || !strings.EqualFold(args[1], "NO") || !strings.EqualFold(args[2], "ONE") {
			c.send(resp.Err("ERR only REPLICAOF NO ONE is supported"))
			return false
		}
		if c.inMulti {
			c.fail(resp.Err("ERR REPLICAOF is not allowed inside MULTI"))
			return false
		}
		if s.authEnabled && !s.isACLAdmin(c.username) {
			c.fail(resp.Err("NOPERM replica promotion requires an authenticated administrator"))
			return false
		}
		if err := s.promoteReplica(); err != nil {
			c.send(resp.Err("ERR " + err.Error()))
			return false
		}
		c.send(resp.OK)
		return false
	case "PSYNC":
		if len(args) != 3 {
			c.send(wrongArgs(name))
			return false
		}
		if c.inMulti {
			c.fail(resp.Err("ERR PSYNC is not allowed inside MULTI"))
			return false
		}
		if s.authEnabled && !s.isACLAdmin(c.username) {
			c.fail(resp.Err("NOPERM replication requires an authenticated administrator"))
			return false
		}
		offset, err := strconv.ParseInt(args[2], 10, 64)
		if err != nil || offset < -1 {
			c.send(resp.Err("ERR invalid replication offset"))
			return false
		}
		s.registerReplica(c, args[1], offset)
		return false
	case "ACL":
		c.handleACL(args)
		return false
	case "AUTH":
		if len(args) != 2 && len(args) != 3 {
			c.send(wrongArgs(name))
			return false
		}
		if !s.authEnabled {
			c.send(resp.Err("ERR AUTH called without any password configured"))
			return false
		}
		username, password := "default", args[1]
		if len(args) == 3 {
			username, password = args[1], args[2]
		}
		user, ok := s.aclUser(username)
		candidate := passwordDigest(password)
		if !ok || subtle.ConstantTimeCompare(candidate[:], user.passwordHash[:]) != 1 {
			c.send(resp.Err("WRONGPASS invalid username-password pair or user is disabled."))
			return false
		}
		c.username = username
		c.authenticated = true
		c.send(resp.OK)
		return false
	case "QUIT":
		c.send(resp.OK)
		return true
	case "MULTI":
		if c.inMulti {
			c.send(resp.Err("ERR MULTI calls can not be nested"))
		} else {
			c.inMulti, c.dirty, c.queue = true, false, nil
			c.send(resp.OK)
		}
		return false
	case "DISCARD":
		if !c.inMulti {
			c.send(resp.Err("ERR DISCARD without MULTI"))
		} else {
			c.inMulti, c.queue = false, nil
			c.send(resp.OK)
		}
		return false
	case "EXEC":
		c.exec()
		return false
	case "SUBSCRIBE":
		if len(args) < 2 {
			c.send(wrongArgs(name))
			return false
		}
		for _, ch := range args[1:] {
			s.hub.subscribe(ch, c)
			c.subs[ch] = struct{}{}
			c.send(resp.Arr(resp.BulkString("subscribe"), resp.BulkString(ch), resp.Int(int64(len(c.subs)))))
		}
		return false
	case "UNSUBSCRIBE":
		chans := args[1:]
		if len(chans) == 0 {
			for ch := range c.subs {
				chans = append(chans, ch)
			}
		}
		if len(chans) == 0 {
			c.send(resp.Arr(resp.BulkString("unsubscribe"), resp.NullBulk(), resp.Int(0)))
		}
		for _, ch := range chans {
			s.hub.unsubscribe(ch, c)
			delete(c.subs, ch)
			c.send(resp.Arr(resp.BulkString("unsubscribe"), resp.BulkString(ch), resp.Int(int64(len(c.subs)))))
		}
		return false
	case "PUBLISH":
		if len(args) != 3 {
			c.send(wrongArgs(name))
			return false
		}
		c.send(resp.Int(int64(s.hub.publish(args[1], args[2]))))
		return false
	}

	if len(c.subs) > 0 { // subscribed connections may only run a few commands
		if name == "PING" {
			c.send(resp.Arr(resp.BulkString("pong"), resp.BulkString("")))
		} else {
			c.send(resp.Err(fmt.Sprintf("ERR Can't execute '%s': only SUBSCRIBE / UNSUBSCRIBE / PING / QUIT are allowed in this context", strings.ToLower(name))))
		}
		return false
	}

	cmd := commands[name]
	switch {
	case cmd == nil:
		c.fail(resp.Err(fmt.Sprintf("ERR unknown command '%s'", truncate(args[0], 64))))
		return false
	case !arityOK(cmd, len(args)):
		c.fail(wrongArgs(name))
		return false
	}

	if s.isReplicaRole() && cmd.write {
		c.fail(resp.Err("READONLY replica instances reject writes"))
		return false
	}
	if c.inMulti {
		c.queue = append(c.queue, queued{cmd, args})
		c.send(resp.SimpleString("QUEUED"))
		return false
	}

	s.db.Lock()
	reply := s.run(cmd, args)
	s.db.Unlock()
	c.send(reply) // sent after unlock, but only after the AOF append (and fsync under "always")
	return false
}

// fail replies with an error and poisons an open MULTI block.
func (c *conn) fail(v resp.Value) {
	if c.inMulti {
		c.dirty = true
	}
	c.send(v)
}

// exec runs the queued commands under one lock hold: no other client can
// interleave, which is what makes MULTI/EXEC atomic.
func (c *conn) exec() {
	if !c.inMulti {
		c.send(resp.Err("ERR EXEC without MULTI"))
		return
	}
	q, dirty := c.queue, c.dirty
	c.inMulti, c.dirty, c.queue = false, false, nil
	if dirty {
		c.send(resp.Err("EXECABORT Transaction discarded because of previous errors."))
		return
	}
	replies := make([]resp.Value, 0, len(q))
	c.srv.db.Lock()
	for _, it := range q {
		replies = append(replies, c.srv.run(it.cmd, it.args))
	}
	c.srv.db.Unlock()
	c.send(resp.Arr(replies...))
}

func arityOK(cmd *command, n int) bool {
	if cmd.arity >= 0 {
		return n == cmd.arity
	}
	return n >= -cmd.arity
}

func wrongArgs(name string) resp.Value {
	return resp.Err(fmt.Sprintf("ERR wrong number of arguments for '%s' command", strings.ToLower(name)))
}

func truncate(s string, n int) string {
	if len(s) > n {
		return s[:n]
	}
	return s
}
