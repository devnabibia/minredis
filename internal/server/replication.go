package server

import (
	"bufio"
	"context"
	"fmt"
	"log/slog"
	"net"
	"strconv"
	"strings"
	"time"

	"github.com/devnabibia/minredis/internal/rdb"
	"github.com/devnabibia/minredis/internal/resp"
	"github.com/devnabibia/minredis/internal/store"
)

// replicaPeer is a primary-side connection with a bounded write queue.
type replicationRecord struct {
	offset int64
	args   []string
}

const (
	maxReplicationBacklogEntries = 4096
	maxReplicationBacklogBytes   = int64(4 << 20)
)

// replicationRecordSize estimates retained RESP payload bytes, including a
// conservative per-argument framing allowance. It is a memory bound, not an
// exact measurement of Go heap allocation.
func replicationRecordSize(entry replicationRecord) int64 {
	size := int64(32)
	for _, arg := range entry.args {
		size += int64(len(arg)) + 32
	}
	return size
}

type replicaPeer struct {
	conn  *conn
	queue chan []replicationRecord
}

func (s *Server) registerReplica(c *conn, requestedID string, requestedOffset int64) {
	s.db.Lock()
	s.replicationMu.Lock()
	currentOffset := s.replicationOffset
	partial := requestedID == s.replicationID && requestedOffset >= 0 && requestedOffset <= currentOffset
	var backlog []replicationRecord
	if partial {
		oldest := currentOffset + 1
		if len(s.replicationBacklog) > 0 {
			oldest = s.replicationBacklog[0].offset
		}
		partial = requestedOffset >= oldest-1
	}
	if partial {
		for _, entry := range s.replicationBacklog {
			if entry.offset > requestedOffset {
				backlog = append(backlog, cloneReplicationRecord(entry))
			}
		}
	}
	peer := &replicaPeer{conn: c, queue: make(chan []replicationRecord, 4096)}
	s.replicas[peer] = struct{}{}
	var records []rdb.Record
	if !partial {
		records = snapshotRecords(s.db)
	}
	s.replicationMu.Unlock()
	s.db.Unlock()
	go s.streamReplica(peer, records, partial, backlog, currentOffset)
}

func cloneReplicationRecord(entry replicationRecord) replicationRecord {
	return replicationRecord{offset: entry.offset, args: append([]string(nil), entry.args...)}
}

func (s *Server) streamReplica(peer *replicaPeer, records []rdb.Record, partial bool, backlog []replicationRecord, snapshotOffset int64) {
	defer func() {
		s.replicationMu.Lock()
		delete(s.replicas, peer)
		s.replicationMu.Unlock()
		peer.conn.nc.Close()
	}()
	if partial {
		if err := peer.conn.push(resp.SimpleString("CONTINUE")); err != nil {
			return
		}
		for _, entry := range backlog {
			if err := peer.conn.push(resp.Strings(entry.args)); err != nil {
				return
			}
		}
	} else {
		if err := peer.conn.push(resp.SimpleString("FULLRESYNC")); err != nil {
			return
		}
		if err := peer.conn.push(resp.Strings([]string{"FLUSHALL"})); err != nil {
			return
		}
		for _, record := range records {
			for _, command := range recordCommands(record) {
				if err := peer.conn.push(resp.Strings(command)); err != nil {
					return
				}
			}
		}
		if err := peer.conn.push(resp.Strings([]string{"REPLSTATE", s.replicationID, strconv.FormatInt(snapshotOffset, 10)})); err != nil {
			return
		}
	}
	for batch := range peer.queue {
		for _, entry := range batch {
			if err := peer.conn.push(resp.Strings(entry.args)); err != nil {
				return
			}
		}
	}
}

func recordCommands(record rdb.Record) [][]string {
	var out [][]string
	switch record.Kind {
	case store.String:
		out = append(out, []string{"SET", record.Key, record.Str})
	case store.List:
		if len(record.List) > 0 {
			args := append([]string{"RPUSH", record.Key}, record.List...)
			out = append(out, args)
		}
	case store.Hash:
		if len(record.Hash) > 0 {
			args := []string{"HSET", record.Key}
			keys := make([]string, 0, len(record.Hash))
			for key := range record.Hash {
				keys = append(keys, key)
			}
			sortStrings(keys)
			for _, key := range keys {
				args = append(args, key, record.Hash[key])
			}
			out = append(out, args)
		}
	case store.Set:
		if len(record.Set) > 0 {
			args := append([]string{"SADD", record.Key}, record.Set...)
			out = append(out, args)
		}
	}
	if record.ExpireAt > 0 {
		out = append(out, []string{"PEXPIREAT", record.Key, strconv.FormatInt(record.ExpireAt, 10)})
	}
	return out
}

func sortStrings(values []string) {
	for i := 1; i < len(values); i++ {
		for j := i; j > 0 && values[j] < values[j-1]; j-- {
			values[j], values[j-1] = values[j-1], values[j]
		}
	}
}

// publishReplication is called while the database lock is held. A slow or
// disconnected replica is dropped rather than blocking primary writes.
func (s *Server) publishReplication(commands [][]string) {
	if len(commands) == 0 {
		return
	}
	s.replicationMu.Lock()
	defer s.replicationMu.Unlock()
	batch := make([]replicationRecord, 0, len(commands))
	for _, command := range commands {
		s.replicationOffset++
		entry := replicationRecord{offset: s.replicationOffset, args: append([]string(nil), command...)}
		batch = append(batch, entry)
		s.replicationBacklog = append(s.replicationBacklog, entry)
		s.replicationBacklogBytes += replicationRecordSize(entry)
	}
	for len(s.replicationBacklog) > maxReplicationBacklogEntries || s.replicationBacklogBytes > maxReplicationBacklogBytes {
		oldest := s.replicationBacklog[0]
		s.replicationBacklogBytes -= replicationRecordSize(oldest)
		s.replicationBacklog = s.replicationBacklog[1:]
	}
	for peer := range s.replicas {
		copyBatch := make([]replicationRecord, len(batch))
		for i, entry := range batch {
			copyBatch[i] = cloneReplicationRecord(entry)
		}
		select {
		case peer.queue <- copyBatch:
		default:
			delete(s.replicas, peer)
			peer.conn.nc.Close()
		}
	}
}

func (s *Server) replicaLoop(ctx context.Context) {
	for {
		if ctx.Err() != nil {
			return
		}
		if err := s.replicateOnce(ctx); err != nil && ctx.Err() == nil {
			slog.Warn("replication connection failed; retrying synchronization", "upstream", s.cfg.ReplicaOf, "err", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(time.Second):
		}
	}
}

func (s *Server) replicateOnce(ctx context.Context) error {
	dialer := net.Dialer{Timeout: 5 * time.Second}
	nc, err := dialer.DialContext(ctx, "tcp", s.cfg.ReplicaOf)
	if err != nil {
		return err
	}
	defer nc.Close()
	closed := make(chan struct{})
	go func() {
		select {
		case <-ctx.Done():
			nc.Close()
		case <-closed:
		}
	}()
	defer close(closed)
	defer s.replicationState.Store("disconnected")
	reader := resp.NewReader(nc)
	writer := bufio.NewWriter(nc)
	nc.SetDeadline(time.Now().Add(30 * time.Second))
	if s.replicaPassword != "" {
		username := s.cfg.ReplicaUser
		if username == "" {
			username = "default"
		}
		resp.Write(writer, resp.Strings([]string{"AUTH", username, s.replicaPassword}))
		if err := writer.Flush(); err != nil {
			return err
		}
		reply, err := reader.ReadValue()
		if err != nil {
			return err
		}
		if reply.Kind == resp.Error {
			return fmt.Errorf("upstream authentication rejected: %s", reply.Str)
		}
	}
	resp.Write(writer, resp.Strings([]string{"PSYNC", s.replicaReplID, strconv.FormatInt(s.replicaOffset, 10)}))
	if err := writer.Flush(); err != nil {
		return err
	}
	reply, err := reader.ReadValue()
	if err != nil {
		return err
	}
	if reply.Kind != resp.Simple || (reply.Str != "FULLRESYNC" && reply.Str != "CONTINUE") {
		return fmt.Errorf("upstream did not accept partial or full sync: %s", reply.String())
	}
	fullSync := reply.Str == "FULLRESYNC"
	if fullSync {
		s.replicaReplID = ""
		s.replicaOffset = 0
	}
	s.replicationState.Store("connected")
	for {
		nc.SetReadDeadline(time.Time{})
		args, err := reader.ReadCommand()
		if err != nil {
			return err
		}
		if len(args) == 0 {
			continue
		}
		if strings.EqualFold(args[0], "REPLSTATE") {
			if len(args) != 3 || !fullSync {
				return fmt.Errorf("invalid replication state marker")
			}
			offset, parseErr := strconv.ParseInt(args[2], 10, 64)
			if parseErr != nil || offset < 0 {
				return fmt.Errorf("invalid replication offset")
			}
			s.replicaReplID = args[1]
			s.replicaOffset = offset
			fullSync = false
			continue
		}
		if err := s.applyReplicated(args); err != nil {
			return err
		}
		if !fullSync {
			s.replicaOffset++
		}
	}
}

func (s *Server) applyReplicated(args []string) error {
	name := strings.ToUpper(args[0])
	cmd := commands[name]
	if cmd == nil || !cmd.write || !arityOK(cmd, len(args)) {
		return fmt.Errorf("invalid replicated command %q", name)
	}
	s.db.Lock()
	defer s.db.Unlock()
	reply := s.run(cmd, args)
	if reply.Kind == resp.Error {
		return fmt.Errorf("replicated %s failed: %s", name, reply.Str)
	}
	return nil
}

func (s *Server) isReplicaRole() bool {
	s.roleMu.RLock()
	defer s.roleMu.RUnlock()
	return s.isReplica
}

// promoteReplica stops upstream synchronization before changing the runtime role.
// The role lock prevents new writes from being admitted until the sync goroutine exits.
func (s *Server) promoteReplica() error {
	s.roleMu.Lock()
	defer s.roleMu.Unlock()
	if !s.isReplica {
		return nil
	}
	if s.replicaCancel != nil {
		s.replicaCancel()
	}
	if s.replicaDone != nil {
		<-s.replicaDone
	}
	s.isReplica = false
	s.cfg.ReplicaOf = ""
	s.replicaCancel = nil
	s.replicaDone = nil
	s.replicationState.Store("disconnected")
	return nil
}

func (s *Server) replicationStatus() string {
	if !s.isReplicaRole() {
		return "master"
	}
	return "replica"
}

func (s *Server) replicationLinkStatus() string {
	if !s.isReplicaRole() {
		return "none"
	}
	return s.replicationState.Load().(string)
}

func (s *Server) replicaCount() int {
	s.replicationMu.Lock()
	defer s.replicationMu.Unlock()
	return len(s.replicas)
}
