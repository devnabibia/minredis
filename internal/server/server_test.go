package server

import (
	"bufio"
	"context"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/devnabibia/minredis/internal/resp"
)

type client struct {
	t  *testing.T
	nc net.Conn
	r  *resp.Reader
}

func dial(t *testing.T, addr string) *client {
	t.Helper()
	nc, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { nc.Close() })
	return &client{t: t, nc: nc, r: resp.NewReader(nc)}
}

func (c *client) send(args ...string) {
	c.t.Helper()
	if _, err := c.nc.Write(resp.EncodeCommand(args)); err != nil {
		c.t.Fatal(err)
	}
}

func (c *client) read() resp.Value {
	c.t.Helper()
	c.nc.SetReadDeadline(time.Now().Add(5 * time.Second))
	v, err := c.r.ReadValue()
	if err != nil {
		c.t.Fatalf("read: %v", err)
	}
	return v
}

func (c *client) do(args ...string) resp.Value {
	c.t.Helper()
	c.send(args...)
	return c.read()
}

// want runs a command and compares the compact rendering of the reply.
func (c *client) want(expected string, args ...string) {
	c.t.Helper()
	if got := c.do(args...).String(); got != expected {
		c.t.Fatalf("%s\n  got  %s\n  want %s", strings.Join(args, " "), got, expected)
	}
}

// start launches a server on a random port; stop() shuts it down gracefully.
func start(t *testing.T, cfg Config, opts ...func(*Server)) (*Server, func()) {
	t.Helper()
	cfg.Addr = "127.0.0.1:0"
	s, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	for _, o := range opts {
		o(s)
	}
	if err := s.Listen(); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- s.Serve(ctx) }()
	var once sync.Once
	stop := func() {
		once.Do(func() {
			cancel()
			select {
			case err := <-done:
				if err != nil {
					t.Errorf("serve: %v", err)
				}
			case <-time.After(5 * time.Second):
				t.Error("server did not shut down in time")
			}
		})
	}
	t.Cleanup(stop)
	return s, stop
}

func TestStrings(t *testing.T) {
	s, _ := start(t, Config{})
	c := dial(t, s.Addr())
	c.want("+PONG", "PING")
	c.want(`"hi"`, "PING", "hi")
	c.want("+OK", "SET", "k", "v")
	c.want(`"v"`, "GET", "k")
	c.want("nil", "GET", "missing")
	c.want(":7", "APPEND", "k", "world!")
	c.want(`"vworld!"`, "GET", "k")
	c.want(":1", "EXISTS", "k")
	c.want(":1", "DEL", "k", "nope")
	c.want("nil", "SET", "x", "1", "XX") // XX: only if it exists... it does not
	c.want("+OK", "SET", "x", "1", "NX")
	c.want("nil", "SET", "x", "2", "NX")
	c.want(":2", "INCR", "x")
	c.want(":-8", "DECRBY", "x", "10")
	c.want("+OK", "MSET", "a", "1", "b", "2")
	c.want(`["1", nil, "2"]`, "MGET", "a", "zz", "b")
	c.want(`["a", "b", "x"]`, "KEYS", "*")
	c.want(`["a", "b", "x"]`, "KEYS", "?")
	c.want("[]", "KEYS", "??")
	c.want("+string", "TYPE", "a")
	c.want("+none", "TYPE", "zz")
	c.want("+OK", "FLUSHALL")
	c.want(":0", "DBSIZE")
}

func TestErrors(t *testing.T) {
	s, _ := start(t, Config{})
	c := dial(t, s.Addr())
	c.want("-ERR unknown command 'FOO'", "FOO")
	c.want("-ERR wrong number of arguments for 'get' command", "GET")
	c.want("-ERR syntax error", "SET", "k", "v", "BOGUS")
	c.want("+OK", "SET", "s", "abc")
	c.want("-ERR value is not an integer or out of range", "INCR", "s")
	c.want(":1", "RPUSH", "l", "a")
	c.want("-WRONGTYPE Operation against a key holding the wrong kind of value", "GET", "l")
	c.want("-WRONGTYPE Operation against a key holding the wrong kind of value", "HSET", "l", "f", "v")
	c.want("+OK", "SET", "big", "9223372036854775807")
	c.want("-ERR increment or decrement would overflow", "INCR", "big")
}

func TestLists(t *testing.T) {
	s, _ := start(t, Config{})
	c := dial(t, s.Addr())
	c.want(":3", "RPUSH", "l", "a", "b", "c")
	c.want(":5", "LPUSH", "l", "x", "y") // y x a b c
	c.want(`["y", "x", "a", "b", "c"]`, "LRANGE", "l", "0", "-1")
	c.want(`["x", "a"]`, "LRANGE", "l", "1", "2")
	c.want(`["b", "c"]`, "LRANGE", "l", "-2", "-1")
	c.want("[]", "LRANGE", "l", "10", "20")
	c.want(`"y"`, "LPOP", "l")
	c.want(`"c"`, "RPOP", "l")
	c.want(":3", "LLEN", "l")
	c.do("LPOP", "l")
	c.do("LPOP", "l")
	c.do("LPOP", "l")
	c.want("+none", "TYPE", "l") // emptied lists disappear
	c.want("nil", "LPOP", "l")
}

func TestHashesAndSets(t *testing.T) {
	s, _ := start(t, Config{})
	c := dial(t, s.Addr())
	c.want(":2", "HSET", "h", "name", "ann", "age", "30")
	c.want(":0", "HSET", "h", "age", "31")
	c.want(`"31"`, "HGET", "h", "age")
	c.want("nil", "HGET", "h", "zip")
	c.want(`["age", "31", "name", "ann"]`, "HGETALL", "h")
	c.want(":2", "HLEN", "h")
	c.want(":1", "HDEL", "h", "age", "nope")
	c.do("HDEL", "h", "name")
	c.want("+none", "TYPE", "h")

	c.want(":3", "SADD", "s", "b", "a", "c", "a")
	c.want(`["a", "b", "c"]`, "SMEMBERS", "s")
	c.want(":1", "SISMEMBER", "s", "a")
	c.want(":0", "SISMEMBER", "s", "z")
	c.want(":2", "SREM", "s", "a", "b")
	c.want(":1", "SCARD", "s")
}

func TestExpiryWithFakeClock(t *testing.T) {
	var clock atomic.Int64
	clock.Store(1_000_000)
	s, _ := start(t, Config{}, func(s *Server) { s.db.Now = clock.Load })
	c := dial(t, s.Addr())

	c.want("+OK", "SET", "a", "1", "EX", "10")
	c.want("+OK", "SET", "b", "2", "PX", "500")
	c.want("+OK", "SET", "forever", "3")
	c.want(":10", "TTL", "a")
	c.want(":500", "PTTL", "b")
	c.want(":-1", "TTL", "forever")
	c.want(":-2", "TTL", "missing")

	clock.Add(600) // b expires, a does not
	c.want("nil", "GET", "b")
	c.want(`"1"`, "GET", "a")

	c.want(":1", "PERSIST", "a")
	c.want(":-1", "TTL", "a")
	c.want(":1", "EXPIRE", "a", "5")
	c.want("+OK", "SET", "a", "reset") // overwriting clears the TTL
	c.want(":-1", "TTL", "a")

	c.want(":1", "PEXPIRE", "forever", "100")
	clock.Add(101)
	s.db.Lock()
	checked, deleted := s.db.SweepExpired(10) // active expiry, with no client touching the key
	s.db.Unlock()
	if deleted != 1 || checked < 1 {
		t.Fatalf("active sweep checked=%d deleted=%d", checked, deleted)
	}
	c.want(":1", "DBSIZE") // only "a" left
}

func TestTransactions(t *testing.T) {
	s, _ := start(t, Config{})
	c := dial(t, s.Addr())
	c.want("+OK", "MULTI")
	c.want("+QUEUED", "SET", "a", "1")
	c.want("+QUEUED", "INCR", "a")
	c.want("+QUEUED", "GET", "a")
	c.want(`[+OK, :2, "2"]`, "EXEC")

	c.want("+OK", "MULTI")
	c.want("+QUEUED", "SET", "b", "x")
	c.want("+OK", "DISCARD")
	c.want("nil", "GET", "b")

	// An invalid command inside MULTI aborts the whole transaction.
	c.want("+OK", "MULTI")
	c.want("+QUEUED", "SET", "c", "1")
	c.want("-ERR unknown command 'BOGUS'", "BOGUS")
	c.want("-EXECABORT Transaction discarded because of previous errors.", "EXEC")
	c.want("nil", "GET", "c")

	// Runtime errors inside EXEC do not roll back the other commands (Redis semantics).
	c.want("+OK", "SET", "str", "abc")
	c.want("+OK", "MULTI")
	c.want("+QUEUED", "INCR", "str")
	c.want("+QUEUED", "SET", "d", "ok")
	c.want("[-ERR value is not an integer or out of range, +OK]", "EXEC")
	c.want(`"ok"`, "GET", "d")

	c.want("-ERR EXEC without MULTI", "EXEC")
}

func TestPubSub(t *testing.T) {
	s, _ := start(t, Config{})
	sub1, sub2, pub := dial(t, s.Addr()), dial(t, s.Addr()), dial(t, s.Addr())

	sub1.send("SUBSCRIBE", "news", "sport")
	if got := sub1.read().String(); got != `["subscribe", "news", :1]` {
		t.Fatal(got)
	}
	if got := sub1.read().String(); got != `["subscribe", "sport", :2]` {
		t.Fatal(got)
	}
	sub2.want(`["subscribe", "news", :1]`, "SUBSCRIBE", "news")

	pub.want(":2", "PUBLISH", "news", "hello")
	pub.want(":1", "PUBLISH", "sport", "goal")
	pub.want(":0", "PUBLISH", "nobody", "x")

	if got := sub1.read().String(); got != `["message", "news", "hello"]` {
		t.Fatal(got)
	}
	if got := sub1.read().String(); got != `["message", "sport", "goal"]` {
		t.Fatal(got)
	}
	if got := sub2.read().String(); got != `["message", "news", "hello"]` {
		t.Fatal(got)
	}

	sub1.want(`["pong", ""]`, "PING")
	if got := sub1.do("GET", "k").String(); !strings.HasPrefix(got, "-ERR Can't execute 'get'") {
		t.Fatal(got)
	}
	sub1.want(`["unsubscribe", "news", :1]`, "UNSUBSCRIBE", "news")
	pub.want(":1", "PUBLISH", "news", "again") // only sub2 left
}

func TestPipelining(t *testing.T) {
	s, _ := start(t, Config{})
	c := dial(t, s.Addr())
	const n = 2000
	var batch []byte
	for i := 0; i < n; i++ {
		batch = append(batch, resp.EncodeCommand([]string{"INCR", "ctr"})...)
	}
	if _, err := c.nc.Write(batch); err != nil { // one write, 2000 commands
		t.Fatal(err)
	}
	for i := 1; i <= n; i++ {
		if v := c.read(); v.Int != int64(i) {
			t.Fatalf("reply %d = %v", i, v)
		}
	}
}

func TestInlineCommandsLikeTelnet(t *testing.T) {
	s, _ := start(t, Config{})
	nc, _ := net.Dial("tcp", s.Addr())
	defer nc.Close()
	fmt.Fprint(nc, "SET greeting hello\r\nGET greeting\r\n")
	r := bufio.NewReader(nc)
	nc.SetReadDeadline(time.Now().Add(3 * time.Second))
	for _, want := range []string{"+OK\r\n", "$5\r\n", "hello\r\n"} {
		line, err := r.ReadString('\n')
		if err != nil || line != want {
			t.Fatalf("got %q (%v), want %q", line, err, want)
		}
	}
}

func TestProtocolErrorClosesConnection(t *testing.T) {
	s, _ := start(t, Config{})
	c := dial(t, s.Addr())
	c.nc.Write([]byte("*1\r\n+oops\r\n"))
	if got := c.read().String(); !strings.HasPrefix(got, "-ERR Protocol error") {
		t.Fatal(got)
	}
	c.nc.SetReadDeadline(time.Now().Add(2 * time.Second))
	if _, err := c.r.ReadValue(); err == nil {
		t.Fatal("connection should be closed after a protocol error")
	}
}

func TestConcurrentIncrIsExact(t *testing.T) {
	s, _ := start(t, Config{})
	const workers, each = 20, 200
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			c := dial(t, s.Addr())
			for i := 0; i < each; i++ {
				c.do("INCR", "n")
			}
		}()
	}
	wg.Wait()
	dial(t, s.Addr()).want(fmt.Sprintf(`"%d"`, workers*each), "GET", "n")
}

func TestTransactionIsAtomicUnderContention(t *testing.T) {
	// Each transaction moves 1 from a to b. If EXEC were not atomic, a reader
	// could observe a+b != total. Readers use MULTI too so they see a consistent view.
	s, _ := start(t, Config{})
	dial(t, s.Addr()).do("MSET", "a", "1000", "b", "0")

	var wg sync.WaitGroup
	stop := make(chan struct{})
	var bad atomic.Int64
	wg.Add(1)
	go func() {
		defer wg.Done()
		c := dial(t, s.Addr())
		for {
			select {
			case <-stop:
				return
			default:
			}
			c.do("MULTI")
			c.do("GET", "a")
			c.do("GET", "b")
			v := c.do("EXEC")
			var a, b int
			fmt.Sscan(v.Elems[0].Str, &a)
			fmt.Sscan(v.Elems[1].Str, &b)
			if a+b != 1000 {
				bad.Add(1)
			}
		}
	}()
	w := dial(t, s.Addr())
	for i := 0; i < 500; i++ {
		w.do("MULTI")
		w.do("DECR", "a")
		w.do("INCR", "b")
		w.do("EXEC")
	}
	close(stop)
	wg.Wait()
	if bad.Load() != 0 {
		t.Fatalf("observed %d inconsistent snapshots", bad.Load())
	}
}

func TestAOFPersistenceAndRewrite(t *testing.T) {
	path := filepath.Join(t.TempDir(), "t.aof")
	cfg := Config{AOFPath: path, Fsync: "always"}

	s1, stop1 := start(t, cfg)
	c := dial(t, s1.Addr())
	c.want("+OK", "SET", "name", "ann")
	c.want("+OK", "SET", "temp", "x", "EX", "3600")
	c.want(":3", "RPUSH", "l", "a", "b", "c")
	c.want(":4", "LPUSH", "l", "z")
	c.want(":2", "HSET", "h", "f1", "v1", "f2", "v2")
	c.want(":2", "SADD", "s", "m1", "m2")
	c.want(":5", "INCRBY", "n", "5")
	c.do("SET", "gone", "bye")
	c.want(":1", "DEL", "gone")
	c.want("+OK", "SET", "short", "x", "PX", "50") // will have expired by the time we restart
	c.want("nil", "SET", "name", "bob", "NX")      // failed writes must not be logged
	stop1()
	time.Sleep(100 * time.Millisecond)

	verify := func(c *client) {
		t.Helper()
		c.want(`"ann"`, "GET", "name")
		c.want(`["z", "a", "b", "c"]`, "LRANGE", "l", "0", "-1")
		c.want(`["f1", "v1", "f2", "v2"]`, "HGETALL", "h")
		c.want(`["m1", "m2"]`, "SMEMBERS", "s")
		c.want(`"5"`, "GET", "n")
		c.want("nil", "GET", "gone")
		c.want("nil", "GET", "short")
		if ttl := c.do("TTL", "temp"); ttl.Int < 3500 || ttl.Int > 3600 {
			t.Fatalf("TTL must survive restart as an absolute time, got %v", ttl)
		}
	}

	s2, stop2 := start(t, cfg) // restart #1: replay the raw log
	c2 := dial(t, s2.Addr())
	verify(c2)

	before, _ := os.Stat(path)
	c2.want("+OK", "FLUSHALL")
	c2.want("+OK", "SET", "name", "ann")
	c2.want("+OK", "SET", "temp", "x", "EX", "3600")
	for i := 0; i < 50; i++ {
		c2.do("INCR", "n") // pad the log with history that a rewrite will collapse
	}
	c2.want(":3", "RPUSH", "l", "a", "b", "c")
	c2.do("LPUSH", "l", "z")
	c2.do("HSET", "h", "f1", "v1", "f2", "v2")
	c2.do("SADD", "s", "m1", "m2")
	c2.want("+Append only file rewritten", "BGREWRITEAOF")
	after, _ := os.Stat(path)
	t.Logf("log size before=%d after rewrite=%d", before.Size(), after.Size())
	c2.want(":51", "INCR", "n") // appending still works after the rewrite
	stop2()

	s3, _ := start(t, cfg) // restart #2: replay the rewritten log
	c3 := dial(t, s3.Addr())
	c3.want(`"ann"`, "GET", "name")
	c3.want(`["z", "a", "b", "c"]`, "LRANGE", "l", "0", "-1")
	c3.want(`"51"`, "GET", "n")
}

func TestAOFTornTailIsTruncated(t *testing.T) {
	path := filepath.Join(t.TempDir(), "torn.aof")
	cfg := Config{AOFPath: path, Fsync: "always"}

	s1, stop1 := start(t, cfg)
	c := dial(t, s1.Addr())
	c.want("+OK", "SET", "a", "1")
	c.want("+OK", "SET", "b", "2")
	stop1()

	// Simulate a crash mid-write: half of a SET command at the end of the file.
	f, _ := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0o644)
	f.WriteString("*3\r\n$3\r\nSET\r\n$1\r\nz\r\n$10\r\nabc")
	f.Close()

	s2, stop2 := start(t, cfg)
	c2 := dial(t, s2.Addr())
	c2.want(`"1"`, "GET", "a")
	c2.want(`"2"`, "GET", "b")
	c2.want("nil", "GET", "z")
	c2.want("+OK", "SET", "c", "3") // new writes land after the repaired tail
	stop2()

	s3, _ := start(t, cfg)
	c3 := dial(t, s3.Addr())
	c3.want(`"3"`, "GET", "c")
	c3.want(`"2"`, "GET", "b")
}

func TestInfoAndGracefulShutdown(t *testing.T) {
	s, stop := start(t, Config{})
	c := dial(t, s.Addr())
	info := c.do("INFO").Str
	for _, want := range []string{"connected_clients:1", "keys:0", "aof_enabled:0"} {
		if !strings.Contains(info, want) {
			t.Errorf("INFO missing %q:\n%s", want, info)
		}
	}
	stop() // must return promptly even with an open idle client
}

func BenchmarkSetGetParallel(b *testing.B) {
	s, err := New(Config{Addr: "127.0.0.1:0"})
	if err != nil {
		b.Fatal(err)
	}
	if err := s.Listen(); err != nil {
		b.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- s.Serve(ctx) }()
	defer func() { cancel(); <-done }()

	b.RunParallel(func(pb *testing.PB) {
		nc, err := net.Dial("tcp", s.Addr())
		if err != nil {
			b.Error(err)
			return
		}
		defer nc.Close()
		r := resp.NewReader(nc)
		set := resp.EncodeCommand([]string{"SET", "bench", "value"})
		get := resp.EncodeCommand([]string{"GET", "bench"})
		for pb.Next() {
			nc.Write(set)
			r.ReadValue()
			nc.Write(get)
			r.ReadValue()
		}
	})
}

func TestScan(t *testing.T) {
	s, stop := start(t, Config{})
	defer stop()
	c := dial(t, s.Addr())
	c.do("MSET", "user:1", "a", "user:2", "b", "session:1", "c", "user:3", "d")

	first := c.do("SCAN", "0", "MATCH", "user:*", "COUNT", "2")
	if first.Kind != resp.Array || len(first.Elems) != 2 || first.Elems[0].Str != "2" {
		t.Fatalf("unexpected first SCAN page: %v", first)
	}
	if got := first.Elems[1].String(); got != `["user:1", "user:2"]` {
		t.Fatalf("first page = %s", got)
	}
	second := c.do("SCAN", first.Elems[0].Str, "MATCH", "user:*", "COUNT", "2")
	if second.Elems[0].Str != "0" || second.Elems[1].String() != `["user:3"]` {
		t.Fatalf("second page = %v", second)
	}

	c.want("-ERR invalid cursor", "SCAN", "not-a-number")
	c.want("-ERR COUNT must be a positive integer", "SCAN", "0", "COUNT", "0")
	c.want("-ERR syntax error", "SCAN", "0", "UNKNOWN", "x")
	c.want("-ERR syntax error", "SCAN", "0", "MATCH")
	c.want("[\"0\", []]", "SCAN", "999", "COUNT", "2")
}
