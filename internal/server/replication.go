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
type replicaPeer struct {
	conn  *conn
	queue chan [][]string
}

func (s *Server) registerReplica(c *conn) {
	// Keep the DB lock until the peer is registered. Every subsequent write
	// takes this lock before publishing, so no write can fall between the
	// initial snapshot and the live command stream.
	s.db.Lock()
	s.replicationMu.Lock()
	records := snapshotRecords(s.db)
	peer := &replicaPeer{conn: c, queue: make(chan [][]string, 1024)}
	s.replicas[peer] = struct{}{}
	s.replicationMu.Unlock()
	s.db.Unlock()

	go s.streamReplica(peer, records)
}

func (s *Server) streamReplica(peer *replicaPeer, records []rdb.Record) {
	defer func() {
		s.replicationMu.Lock()
		delete(s.replicas, peer)
		s.replicationMu.Unlock()
		peer.conn.nc.Close()
	}()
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
	for batch := range peer.queue {
		for _, command := range batch {
			if err := peer.conn.push(resp.Strings(command)); err != nil {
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
	for peer := range s.replicas {
		batch := make([][]string, len(commands))
		for i, command := range commands {
			batch[i] = append([]string(nil), command...)
		}
		select {
		case peer.queue <- batch:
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
			slog.Warn("replication connection failed; retrying full sync", "upstream", s.cfg.ReplicaOf, "err", err)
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
	resp.Write(writer, resp.Strings([]string{"SYNC"}))
	if err := writer.Flush(); err != nil {
		return err
	}
	reply, err := reader.ReadValue()
	if err != nil {
		return err
	}
	if reply.Kind != resp.Simple || reply.Str != "FULLRESYNC" {
		return fmt.Errorf("upstream did not offer full sync: %s", reply.String())
	}
	s.replicationState.Store("connected")
	for {
		nc.SetReadDeadline(time.Time{})
		args, err := reader.ReadCommand()
		if err != nil {
			s.replicationState.Store("disconnected")
			return err
		}
		if len(args) == 0 {
			continue
		}
		if err := s.applyReplicated(args); err != nil {
			return err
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

func (s *Server) replicationStatus() string {
	if s.cfg.ReplicaOf == "" {
		return "master"
	}
	return "replica"
}

func (s *Server) replicationLinkStatus() string {
	if s.cfg.ReplicaOf == "" {
		return "none"
	}
	return s.replicationState.Load().(string)
}

func (s *Server) replicaCount() int {
	s.replicationMu.Lock()
	defer s.replicationMu.Unlock()
	return len(s.replicas)
}
