package server

import (
	"fmt"
	"log/slog"
	"math"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/devnabibia/minredis/internal/rdb"
	"github.com/devnabibia/minredis/internal/resp"
	"github.com/devnabibia/minredis/internal/store"
)

// A handler runs with the DB lock held. It returns the reply and, optionally,
// the commands to append to the AOF: nil means "log the command as received",
// noLog means "log nothing", anything else replaces it. Replacements exist so
// the AOF stays deterministic: relative TTLs (SET .. EX 10) are logged as
// absolute timestamps (PEXPIREAT), otherwise replay would restart the clock.
type handler func(s *Server, a []string) (resp.Value, [][]string)

type command struct {
	name  string
	arity int // n>0: exactly n args including the name; n<0: at least -n
	write bool
	fn    handler
}

var (
	commands = map[string]*command{}

	errSyntax    = resp.Err("ERR syntax error")
	errNotInt    = resp.Err("ERR value is not an integer or out of range")
	errWrongType = resp.Err("WRONGTYPE Operation against a key holding the wrong kind of value")
	noLog        = [][]string{}
)

func init() {
	for _, c := range []*command{
		{"PING", -1, false, cmdPing}, {"ECHO", 2, false, cmdEcho},
		{"SET", -3, true, cmdSet}, {"GET", 2, false, cmdGet},
		{"DEL", -2, true, cmdDel}, {"EXISTS", -2, false, cmdExists},
		{"EXPIRE", 3, true, cmdExpire}, {"PEXPIRE", 3, true, cmdPExpire}, {"PEXPIREAT", 3, true, cmdPExpireAt},
		{"TTL", 2, false, cmdTTL}, {"PTTL", 2, false, cmdPTTL}, {"PERSIST", 2, true, cmdPersist},
		{"INCR", 2, true, cmdIncr}, {"DECR", 2, true, cmdDecr},
		{"INCRBY", 3, true, cmdIncrBy}, {"DECRBY", 3, true, cmdDecrBy},
		{"APPEND", 3, true, cmdAppend}, {"STRLEN", 2, false, cmdStrlen},
		{"MGET", -2, false, cmdMGet}, {"MSET", -3, true, cmdMSet},
		{"KEYS", 2, false, cmdKeys}, {"SCAN", -2, false, cmdScan}, {"TYPE", 2, false, cmdType},
		{"DBSIZE", 1, false, cmdDBSize}, {"FLUSHALL", -1, true, cmdFlushAll},
		{"LPUSH", -3, true, cmdLPush}, {"RPUSH", -3, true, cmdRPush},
		{"LPOP", 2, true, cmdLPop}, {"RPOP", 2, true, cmdRPop},
		{"LRANGE", 4, false, cmdLRange}, {"LLEN", 2, false, cmdLLen},
		{"HSET", -4, true, cmdHSet}, {"HGET", 3, false, cmdHGet}, {"HDEL", -3, true, cmdHDel},
		{"HGETALL", 2, false, cmdHGetAll}, {"HLEN", 2, false, cmdHLen},
		{"SADD", -3, true, cmdSAdd}, {"SREM", -3, true, cmdSRem}, {"SMEMBERS", 2, false, cmdSMembers},
		{"SISMEMBER", 3, false, cmdSIsMember}, {"SCARD", 2, false, cmdSCard},
		{"INFO", -1, false, cmdInfo}, {"SAVE", 1, false, cmdSave}, {"BGSAVE", 1, false, cmdBGSave}, {"BGREWRITEAOF", 1, false, cmdRewriteAOF}, {"COMMAND", -1, false, cmdCommand},
	} {
		commands[c.name] = c
	}
}

func bulk(s string) resp.Value { return resp.BulkString(s) }
func integer(n int) resp.Value { return resp.Int(int64(n)) }

// typed fetches key and checks its type. (nil, nil) means the key is missing;
// a non-nil second result is the WRONGTYPE error to return.
func (s *Server) typed(key string, k store.Kind) (*store.Entry, *resp.Value) {
	e := s.db.Get(key)
	if e != nil && e.Kind != k {
		v := errWrongType
		return nil, &v
	}
	return e, nil
}

// ---------- connection / generic ----------

func cmdPing(s *Server, a []string) (resp.Value, [][]string) {
	if len(a) > 1 {
		return bulk(a[1]), nil
	}
	return resp.SimpleString("PONG"), nil
}

func cmdEcho(s *Server, a []string) (resp.Value, [][]string) { return bulk(a[1]), nil }

func cmdCommand(s *Server, a []string) (resp.Value, [][]string) { return resp.Arr(), nil }

func cmdDBSize(s *Server, a []string) (resp.Value, [][]string) { return integer(s.db.Len()), nil }

func cmdFlushAll(s *Server, a []string) (resp.Value, [][]string) {
	s.db.Flush()
	return resp.OK, nil
}

func cmdKeys(s *Server, a []string) (resp.Value, [][]string) {
	keys := s.db.Keys(a[1])
	sort.Strings(keys)
	return resp.Strings(keys), nil
}

// SCAN returns a page of keys using an integer offset cursor. The key list is
// sorted for deterministic paging; concurrent writes may shift offsets between calls.
func cmdScan(s *Server, a []string) (resp.Value, [][]string) {
	cursor, err := strconv.ParseUint(a[1], 10, 64)
	if err != nil {
		return resp.Err("ERR invalid cursor"), nil
	}
	pattern, count := "*", 10
	for i := 2; i < len(a); i++ {
		switch strings.ToUpper(a[i]) {
		case "MATCH":
			if i+1 >= len(a) {
				return errSyntax, nil
			}
			pattern = a[i+1]
			i++
		case "COUNT":
			if i+1 >= len(a) {
				return errSyntax, nil
			}
			n, parseErr := strconv.Atoi(a[i+1])
			if parseErr != nil || n < 1 {
				return resp.Err("ERR COUNT must be a positive integer"), nil
			}
			count = n
			i++
		default:
			return errSyntax, nil
		}
	}
	keys := s.db.Keys(pattern)
	sort.Strings(keys)
	if cursor >= uint64(len(keys)) {
		return resp.Arr(bulk("0"), resp.Arr()), nil
	}
	start := int(cursor)
	end := len(keys)
	if count < len(keys)-start {
		end = start + count
	}
	next := "0"
	if end < len(keys) {
		next = strconv.Itoa(end)
	}
	return resp.Arr(bulk(next), resp.Strings(keys[start:end])), nil
}

func cmdType(s *Server, a []string) (resp.Value, [][]string) {
	e := s.db.Get(a[1])
	if e == nil {
		return resp.SimpleString("none"), nil
	}
	return resp.SimpleString(e.Kind.String()), nil
}

func cmdDel(s *Server, a []string) (resp.Value, [][]string) {
	n := 0
	for _, k := range a[1:] {
		if s.db.Delete(k) {
			n++
		}
	}
	return integer(n), nil
}

func cmdExists(s *Server, a []string) (resp.Value, [][]string) {
	n := 0
	for _, k := range a[1:] {
		if s.db.Get(k) != nil {
			n++
		}
	}
	return integer(n), nil
}

func cmdInfo(s *Server, a []string) (resp.Value, [][]string) {
	var b strings.Builder
	fmt.Fprintf(&b, "# Server\r\nminired_version:1.0\r\ntcp_addr:%s\r\nuptime_in_seconds:%d\r\n\r\n",
		s.Addr(), int(time.Since(s.start).Seconds()))
	fmt.Fprintf(&b, "# Clients\r\nconnected_clients:%d\r\n\r\n", s.clients())
	fmt.Fprintf(&b, "# Stats\r\ntotal_connections_received:%d\r\ntotal_commands_processed:%d\r\n\r\n",
		s.totalConns.Load(), s.totalCmds.Load())
	fmt.Fprintf(&b, "# Persistence\r\naof_enabled:%d\r\nrdb_enabled:%d\r\n", btoi(s.aof != nil), btoi(s.cfg.RDBPath != ""))
	s.snapshotMu.Lock()
	fmt.Fprintf(&b, "rdb_bgsave_in_progress:%d\r\nrdb_last_save_time:%d\r\nrdb_last_bgsave_status:%s\r\n", btoi(s.snapshotInProgress), s.lastSaveTime, s.lastSaveStatus)
	s.snapshotMu.Unlock()
	if s.aof != nil {
		fmt.Fprintf(&b, "aof_current_size:%d\r\n", s.aof.Size())
	}
	fmt.Fprintf(&b, "\r\n# Replication\r\nrole:%s\r\nmaster_link_status:%s\r\nconnected_replicas:%d\r\n", s.replicationStatus(), s.replicationLinkStatus(), s.replicaCount())
	fmt.Fprintf(&b, "\r\n# Keyspace\r\nkeys:%d\r\nexpires:%d\r\n", s.db.Len(), s.db.Expires())
	return bulk(b.String()), nil
}

func btoi(b bool) int {
	if b {
		return 1
	}
	return 0
}

// cmdSave writes a consistent snapshot while the command's DB lock is held.
func cmdSave(s *Server, a []string) (resp.Value, [][]string) {
	if s.cfg.RDBPath == "" {
		return resp.Err("ERR RDB snapshots are not configured (use -rdb)"), nil
	}
	s.snapshotMu.Lock()
	if s.snapshotInProgress {
		s.snapshotMu.Unlock()
		return resp.Err("ERR background save already in progress"), nil
	}
	s.snapshotInProgress = true
	s.lastSaveStatus = "in-progress"
	s.snapshotMu.Unlock()

	err := rdb.Save(s.cfg.RDBPath, snapshotRecords(s.db))
	s.finishSnapshot(err)
	if err != nil {
		return resp.Err("ERR snapshot failed: " + err.Error()), nil
	}
	return resp.OK, nil
}

// cmdBGSave captures a consistent copy under the DB lock, then writes it without
// holding that lock so normal commands can continue during disk I/O.
func cmdBGSave(s *Server, a []string) (resp.Value, [][]string) {
	if s.cfg.RDBPath == "" {
		return resp.Err("ERR RDB snapshots are not configured (use -rdb)"), nil
	}
	s.snapshotMu.Lock()
	if s.snapshotInProgress {
		s.snapshotMu.Unlock()
		return resp.Err("ERR background save already in progress"), nil
	}
	s.snapshotInProgress = true
	s.lastSaveStatus = "in-progress"
	records := snapshotRecords(s.db)
	s.snapshotWG.Add(1)
	s.snapshotMu.Unlock()

	go func() {
		defer s.snapshotWG.Done()
		err := rdb.Save(s.cfg.RDBPath, records)
		s.finishSnapshot(err)
		if err != nil {
			slog.Error("background snapshot failed", "path", s.cfg.RDBPath, "err", err)
		} else {
			slog.Info("background snapshot completed", "path", s.cfg.RDBPath, "keys", len(records))
		}
	}()
	return resp.SimpleString("Background saving started"), nil
}

func (s *Server) finishSnapshot(err error) {
	s.snapshotMu.Lock()
	defer s.snapshotMu.Unlock()
	s.snapshotInProgress = false
	if err != nil {
		s.lastSaveStatus = "err"
		return
	}
	s.lastSaveStatus = "ok"
	s.lastSaveTime = time.Now().Unix()
}

func (s *Server) isSnapshotInProgress() bool {
	s.snapshotMu.Lock()
	defer s.snapshotMu.Unlock()
	return s.snapshotInProgress
}

func snapshotRecords(db *store.Store) []rdb.Record {
	records := make([]rdb.Record, 0, db.Len())
	db.Range(func(key string, entry *store.Entry) {
		record := rdb.Record{Key: key, Kind: entry.Kind, Str: entry.Str, ExpireAt: entry.ExpireAt}
		record.List = append([]string(nil), entry.List...)
		if entry.Hash != nil {
			record.Hash = make(map[string]string, len(entry.Hash))
			for field, value := range entry.Hash {
				record.Hash[field] = value
			}
		}
		for member := range entry.Set {
			record.Set = append(record.Set, member)
		}
		sort.Strings(record.Set)
		records = append(records, record)
	})
	sort.Slice(records, func(i, j int) bool { return records[i].Key < records[j].Key })
	return records
}

// BGREWRITEAOF compacts the log to the minimal commands that rebuild the dataset.
// (Synchronous here; real Redis forks a child so the server keeps serving.)
func cmdRewriteAOF(s *Server, a []string) (resp.Value, [][]string) {
	if s.aof == nil {
		return resp.Err("ERR AOF is not enabled"), nil
	}
	err := s.aof.Rewrite(func(emit func([]string) error) error {
		var werr error
		s.db.Range(func(k string, e *store.Entry) {
			if werr != nil {
				return
			}
			for _, c := range snapshotCommands(k, e) {
				if werr = emit(c); werr != nil {
					return
				}
			}
		})
		return werr
	})
	if err != nil {
		return resp.Err("ERR rewrite failed: " + err.Error()), nil
	}
	return resp.SimpleString("Append only file rewritten"), noLog
}

func snapshotCommands(k string, e *store.Entry) [][]string {
	var out [][]string
	switch e.Kind {
	case store.String:
		out = append(out, []string{"SET", k, e.Str})
	case store.List:
		out = append(out, append([]string{"RPUSH", k}, e.List...))
	case store.Hash:
		args := []string{"HSET", k}
		for f, v := range e.Hash {
			args = append(args, f, v)
		}
		out = append(out, args)
	case store.Set:
		args := []string{"SADD", k}
		for m := range e.Set {
			args = append(args, m)
		}
		out = append(out, args)
	}
	if e.ExpireAt != 0 {
		out = append(out, []string{"PEXPIREAT", k, strconv.FormatInt(e.ExpireAt, 10)})
	}
	return out
}

// ---------- strings ----------

func cmdSet(s *Server, a []string) (resp.Value, [][]string) {
	key, val := a[1], a[2]
	var expireAt int64
	var nx, xx, keep bool
	for i := 3; i < len(a); i++ {
		switch opt := strings.ToUpper(a[i]); opt {
		case "NX":
			nx = true
		case "XX":
			xx = true
		case "KEEPTTL":
			keep = true
		case "EX", "PX":
			if i+1 >= len(a) {
				return errSyntax, nil
			}
			n, err := strconv.ParseInt(a[i+1], 10, 64)
			if err != nil {
				return errNotInt, nil
			}
			if n <= 0 || n > 1<<40 {
				return resp.Err("ERR invalid expire time in 'set' command"), nil
			}
			if opt == "EX" {
				n *= 1000
			}
			expireAt = s.db.Now() + n
			i++
		default:
			return errSyntax, nil
		}
	}
	if (nx && xx) || (keep && expireAt != 0) {
		return errSyntax, nil
	}
	old := s.db.Get(key)
	if (nx && old != nil) || (xx && old == nil) {
		return resp.NullBulk(), noLog
	}
	e := &store.Entry{Kind: store.String, Str: val, ExpireAt: expireAt}
	if keep && old != nil {
		e.ExpireAt = old.ExpireAt
	}
	s.db.Put(key, e)
	logs := [][]string{{"SET", key, val}}
	if e.ExpireAt != 0 {
		logs = append(logs, []string{"PEXPIREAT", key, strconv.FormatInt(e.ExpireAt, 10)})
	}
	return resp.OK, logs
}

func cmdGet(s *Server, a []string) (resp.Value, [][]string) {
	e, bad := s.typed(a[1], store.String)
	if bad != nil {
		return *bad, nil
	}
	if e == nil {
		return resp.NullBulk(), nil
	}
	return bulk(e.Str), nil
}

func cmdMGet(s *Server, a []string) (resp.Value, [][]string) {
	out := make([]resp.Value, 0, len(a)-1)
	for _, k := range a[1:] {
		if e := s.db.Get(k); e != nil && e.Kind == store.String {
			out = append(out, bulk(e.Str))
		} else {
			out = append(out, resp.NullBulk())
		}
	}
	return resp.Arr(out...), nil
}

func cmdMSet(s *Server, a []string) (resp.Value, [][]string) {
	if len(a)%2 != 1 {
		return wrongArgs("mset"), nil
	}
	for i := 1; i < len(a); i += 2 {
		s.db.Put(a[i], &store.Entry{Kind: store.String, Str: a[i+1]})
	}
	return resp.OK, nil
}

func cmdAppend(s *Server, a []string) (resp.Value, [][]string) {
	e, bad := s.typed(a[1], store.String)
	if bad != nil {
		return *bad, nil
	}
	if e == nil {
		e = &store.Entry{Kind: store.String}
		s.db.Put(a[1], e)
	}
	e.Str += a[2]
	return integer(len(e.Str)), nil
}

func cmdStrlen(s *Server, a []string) (resp.Value, [][]string) {
	e, bad := s.typed(a[1], store.String)
	if bad != nil {
		return *bad, nil
	}
	if e == nil {
		return integer(0), nil
	}
	return integer(len(e.Str)), nil
}

func incrBy(s *Server, key string, delta int64) resp.Value {
	e, bad := s.typed(key, store.String)
	if bad != nil {
		return *bad
	}
	var cur int64
	if e != nil {
		n, err := strconv.ParseInt(e.Str, 10, 64)
		if err != nil {
			return errNotInt
		}
		cur = n
	}
	if (delta > 0 && cur > math.MaxInt64-delta) || (delta < 0 && cur < math.MinInt64-delta) {
		return resp.Err("ERR increment or decrement would overflow")
	}
	cur += delta
	if e == nil {
		s.db.Put(key, &store.Entry{Kind: store.String, Str: strconv.FormatInt(cur, 10)})
	} else {
		e.Str = strconv.FormatInt(cur, 10) // in place: keeps the TTL
	}
	return resp.Int(cur)
}

func cmdIncr(s *Server, a []string) (resp.Value, [][]string) { return incrBy(s, a[1], 1), nil }
func cmdDecr(s *Server, a []string) (resp.Value, [][]string) { return incrBy(s, a[1], -1), nil }

func cmdIncrBy(s *Server, a []string) (resp.Value, [][]string) {
	n, err := strconv.ParseInt(a[2], 10, 64)
	if err != nil {
		return errNotInt, nil
	}
	return incrBy(s, a[1], n), nil
}

func cmdDecrBy(s *Server, a []string) (resp.Value, [][]string) {
	n, err := strconv.ParseInt(a[2], 10, 64)
	if err != nil || n == math.MinInt64 {
		return errNotInt, nil
	}
	return incrBy(s, a[1], -n), nil
}

// ---------- expiry ----------

// setExpire applies an absolute expiry. A time in the past deletes the key.
func setExpire(s *Server, key string, abs int64) (resp.Value, [][]string) {
	if s.db.Get(key) == nil {
		return integer(0), noLog
	}
	if abs <= s.db.Now() {
		s.db.Delete(key)
		return integer(1), [][]string{{"DEL", key}}
	}
	s.db.SetExpireAt(key, abs)
	return integer(1), [][]string{{"PEXPIREAT", key, strconv.FormatInt(abs, 10)}}
}

func expireCmd(s *Server, a []string, unitMs int64) (resp.Value, [][]string) {
	n, err := strconv.ParseInt(a[2], 10, 64)
	if err != nil {
		return errNotInt, nil
	}
	if n > math.MaxInt32*1000 || n < -math.MaxInt32*1000 {
		return resp.Err("ERR invalid expire time"), nil
	}
	return setExpire(s, a[1], s.db.Now()+n*unitMs)
}

func cmdExpire(s *Server, a []string) (resp.Value, [][]string)  { return expireCmd(s, a, 1000) }
func cmdPExpire(s *Server, a []string) (resp.Value, [][]string) { return expireCmd(s, a, 1) }

func cmdPExpireAt(s *Server, a []string) (resp.Value, [][]string) {
	n, err := strconv.ParseInt(a[2], 10, 64)
	if err != nil {
		return errNotInt, nil
	}
	return setExpire(s, a[1], n)
}

func ttl(s *Server, key string, seconds bool) resp.Value {
	e := s.db.Get(key)
	switch {
	case e == nil:
		return resp.Int(-2)
	case e.ExpireAt == 0:
		return resp.Int(-1)
	}
	rem := e.ExpireAt - s.db.Now()
	if seconds {
		rem = (rem + 500) / 1000
	}
	return resp.Int(rem)
}

func cmdTTL(s *Server, a []string) (resp.Value, [][]string)  { return ttl(s, a[1], true), nil }
func cmdPTTL(s *Server, a []string) (resp.Value, [][]string) { return ttl(s, a[1], false), nil }

func cmdPersist(s *Server, a []string) (resp.Value, [][]string) {
	if s.db.Persist(a[1]) {
		return integer(1), nil
	}
	return integer(0), noLog
}

// ---------- lists ----------

func push(s *Server, a []string, left bool) (resp.Value, [][]string) {
	e, bad := s.typed(a[1], store.List)
	if bad != nil {
		return *bad, nil
	}
	if e == nil {
		e = &store.Entry{Kind: store.List}
		s.db.Put(a[1], e)
	}
	vals := a[2:]
	if left { // LPUSH k a b c => c b a, as each value is pushed to the head in turn
		n := make([]string, 0, len(vals)+len(e.List))
		for i := len(vals) - 1; i >= 0; i-- {
			n = append(n, vals[i])
		}
		e.List = append(n, e.List...)
	} else {
		e.List = append(e.List, vals...)
	}
	return integer(len(e.List)), nil
}

func cmdLPush(s *Server, a []string) (resp.Value, [][]string) { return push(s, a, true) }
func cmdRPush(s *Server, a []string) (resp.Value, [][]string) { return push(s, a, false) }

func pop(s *Server, a []string, left bool) (resp.Value, [][]string) {
	e, bad := s.typed(a[1], store.List)
	if bad != nil {
		return *bad, nil
	}
	if e == nil || len(e.List) == 0 {
		return resp.NullBulk(), noLog
	}
	var v string
	if left {
		v, e.List = e.List[0], e.List[1:]
	} else {
		v, e.List = e.List[len(e.List)-1], e.List[:len(e.List)-1]
	}
	if len(e.List) == 0 {
		s.db.Delete(a[1]) // empty collections do not exist
	}
	return bulk(v), nil
}

func cmdLPop(s *Server, a []string) (resp.Value, [][]string) { return pop(s, a, true) }
func cmdRPop(s *Server, a []string) (resp.Value, [][]string) { return pop(s, a, false) }

func cmdLLen(s *Server, a []string) (resp.Value, [][]string) {
	e, bad := s.typed(a[1], store.List)
	if bad != nil {
		return *bad, nil
	}
	if e == nil {
		return integer(0), nil
	}
	return integer(len(e.List)), nil
}

func cmdLRange(s *Server, a []string) (resp.Value, [][]string) {
	start, err1 := strconv.Atoi(a[2])
	stop, err2 := strconv.Atoi(a[3])
	if err1 != nil || err2 != nil {
		return errNotInt, nil
	}
	e, bad := s.typed(a[1], store.List)
	if bad != nil {
		return *bad, nil
	}
	if e == nil {
		return resp.Arr(), nil
	}
	n := len(e.List)
	if start < 0 {
		start += n
	}
	if stop < 0 {
		stop += n
	}
	start = max(start, 0)
	stop = min(stop, n-1)
	if start > stop {
		return resp.Arr(), nil
	}
	return resp.Strings(e.List[start : stop+1]), nil
}

// ---------- hashes ----------

func cmdHSet(s *Server, a []string) (resp.Value, [][]string) {
	if len(a)%2 != 0 {
		return wrongArgs("hset"), nil
	}
	e, bad := s.typed(a[1], store.Hash)
	if bad != nil {
		return *bad, nil
	}
	if e == nil {
		e = &store.Entry{Kind: store.Hash, Hash: map[string]string{}}
		s.db.Put(a[1], e)
	}
	added := 0
	for i := 2; i < len(a); i += 2 {
		if _, ok := e.Hash[a[i]]; !ok {
			added++
		}
		e.Hash[a[i]] = a[i+1]
	}
	return integer(added), nil
}

func cmdHGet(s *Server, a []string) (resp.Value, [][]string) {
	e, bad := s.typed(a[1], store.Hash)
	if bad != nil {
		return *bad, nil
	}
	if e != nil {
		if v, ok := e.Hash[a[2]]; ok {
			return bulk(v), nil
		}
	}
	return resp.NullBulk(), nil
}

func cmdHDel(s *Server, a []string) (resp.Value, [][]string) {
	e, bad := s.typed(a[1], store.Hash)
	if bad != nil {
		return *bad, nil
	}
	if e == nil {
		return integer(0), noLog
	}
	n := 0
	for _, f := range a[2:] {
		if _, ok := e.Hash[f]; ok {
			delete(e.Hash, f)
			n++
		}
	}
	if len(e.Hash) == 0 {
		s.db.Delete(a[1])
	}
	return integer(n), nil
}

func cmdHGetAll(s *Server, a []string) (resp.Value, [][]string) {
	e, bad := s.typed(a[1], store.Hash)
	if bad != nil {
		return *bad, nil
	}
	if e == nil {
		return resp.Arr(), nil
	}
	fields := make([]string, 0, len(e.Hash))
	for f := range e.Hash {
		fields = append(fields, f)
	}
	sort.Strings(fields) // stable output (Redis itself uses insertion order)
	out := make([]resp.Value, 0, 2*len(fields))
	for _, f := range fields {
		out = append(out, bulk(f), bulk(e.Hash[f]))
	}
	return resp.Arr(out...), nil
}

func cmdHLen(s *Server, a []string) (resp.Value, [][]string) {
	e, bad := s.typed(a[1], store.Hash)
	if bad != nil {
		return *bad, nil
	}
	if e == nil {
		return integer(0), nil
	}
	return integer(len(e.Hash)), nil
}

// ---------- sets ----------

func cmdSAdd(s *Server, a []string) (resp.Value, [][]string) {
	e, bad := s.typed(a[1], store.Set)
	if bad != nil {
		return *bad, nil
	}
	if e == nil {
		e = &store.Entry{Kind: store.Set, Set: map[string]struct{}{}}
		s.db.Put(a[1], e)
	}
	n := 0
	for _, m := range a[2:] {
		if _, ok := e.Set[m]; !ok {
			e.Set[m] = struct{}{}
			n++
		}
	}
	return integer(n), nil
}

func cmdSRem(s *Server, a []string) (resp.Value, [][]string) {
	e, bad := s.typed(a[1], store.Set)
	if bad != nil {
		return *bad, nil
	}
	if e == nil {
		return integer(0), noLog
	}
	n := 0
	for _, m := range a[2:] {
		if _, ok := e.Set[m]; ok {
			delete(e.Set, m)
			n++
		}
	}
	if len(e.Set) == 0 {
		s.db.Delete(a[1])
	}
	return integer(n), nil
}

func cmdSMembers(s *Server, a []string) (resp.Value, [][]string) {
	e, bad := s.typed(a[1], store.Set)
	if bad != nil {
		return *bad, nil
	}
	if e == nil {
		return resp.Arr(), nil
	}
	members := make([]string, 0, len(e.Set))
	for m := range e.Set {
		members = append(members, m)
	}
	sort.Strings(members)
	return resp.Strings(members), nil
}

func cmdSIsMember(s *Server, a []string) (resp.Value, [][]string) {
	e, bad := s.typed(a[1], store.Set)
	if bad != nil {
		return *bad, nil
	}
	if e != nil {
		if _, ok := e.Set[a[2]]; ok {
			return integer(1), nil
		}
	}
	return integer(0), nil
}

func cmdSCard(s *Server, a []string) (resp.Value, [][]string) {
	e, bad := s.typed(a[1], store.Set)
	if bad != nil {
		return *bad, nil
	}
	if e == nil {
		return integer(0), nil
	}
	return integer(len(e.Set)), nil
}
