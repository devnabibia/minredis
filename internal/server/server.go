// Package server is a Redis-compatible TCP server.
package server

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/devnabibia/minredis/internal/aof"
	"github.com/devnabibia/minredis/internal/rdb"
	"github.com/devnabibia/minredis/internal/resp"
	"github.com/devnabibia/minredis/internal/store"
)

type Config struct {
	Addr            string
	Password        string // optional shared password; prefer MINREDIS_PASSWORD environment variable
	ACLFile         string // optional JSON file defining named users and command allowlists
	AOFPath         string // empty disables append-only persistence
	RDBPath         string // empty disables snapshots
	ReplicaOf       string // upstream primary address; empty makes this server a primary
	ReplicaUser     string // optional upstream ACL username
	ReplicaPassword string // optional upstream password
	Fsync           string // always | everysec | no
	TLSCertFile     string // optional PEM certificate chain
	TLSKeyFile      string // optional PEM private key
}

type Server struct {
	cfg                Config
	passwordHash       [32]byte
	replicaPassword    string
	replicationMu      sync.Mutex
	replicationID      string
	replicationOffset  int64
	replicaReplID      string
	replicaOffset      int64
	replicationBacklog      []replicationRecord
	replicationBacklogBytes int64
	replicas           map[*replicaPeer]struct{}
	replicationState   atomic.Value
	replicationWG      sync.WaitGroup
	roleMu             sync.RWMutex
	isReplica          bool
	replicaCancel      context.CancelFunc
	replicaDone        chan struct{}
	authEnabled        bool
	aclMu              sync.RWMutex
	users              map[string]aclUser
	db                 *store.Store
	aof                *aof.Log
	hub                *hub
	ln                 net.Listener
	start              time.Time

	mu    sync.Mutex
	conns map[*conn]struct{}
	wg    sync.WaitGroup

	totalConns atomic.Int64
	totalCmds  atomic.Int64

	snapshotMu         sync.Mutex
	snapshotInProgress bool
	lastSaveTime       int64
	lastSaveStatus     string
	snapshotWG         sync.WaitGroup
}

// New builds a server and, if configured, replays the append-only file.
func New(cfg Config) (*Server, error) {
	if cfg.AOFPath != "" && cfg.RDBPath != "" {
		aofPath, err := filepath.Abs(cfg.AOFPath)
		if err != nil {
			return nil, fmt.Errorf("resolve AOF path: %w", err)
		}
		rdbPath, err := filepath.Abs(cfg.RDBPath)
		if err != nil {
			return nil, fmt.Errorf("resolve RDB path: %w", err)
		}
		if aofPath == rdbPath {
			return nil, fmt.Errorf("AOF and RDB paths must be different")
		}
	}
	if (cfg.TLSCertFile == "") != (cfg.TLSKeyFile == "") {
		return nil, fmt.Errorf("both TLS certificate and key files must be configured")
	}
	passwordHash := sha256.Sum256([]byte(cfg.Password))
	replicaPassword := cfg.ReplicaPassword
	if replicaPassword == "" {
		replicaPassword = cfg.Password
	}
	authEnabled := cfg.Password != "" || cfg.ACLFile != ""
	users := map[string]aclUser{}
	if cfg.Password != "" {
		users["default"] = aclUser{passwordHash: passwordHash, allCommands: true, keyPatterns: []string{"*"}}
	}
	if cfg.ACLFile != "" {
		data, err := os.ReadFile(cfg.ACLFile)
		if err != nil {
			return nil, fmt.Errorf("read ACL file: %w", err)
		}
		var file aclFile
		if err := json.Unmarshal(data, &file); err != nil {
			return nil, fmt.Errorf("parse ACL file: %w", err)
		}
		for name, definition := range file.Users {
			user, err := parseACLUser(name, definition)
			if err != nil {
				return nil, err
			}
			users[name] = user

		}
	}
	if authEnabled && len(users) == 0 {
		return nil, fmt.Errorf("authentication is enabled but no ACL users are configured")
	}
	cfg.Password = "" // do not retain the plaintext password in server configuration
	s := &Server{
		cfg:             cfg,
		passwordHash:    passwordHash,
		replicaPassword: replicaPassword,
		replicas:        map[*replicaPeer]struct{}{},
		isReplica:       cfg.ReplicaOf != "",
		authEnabled:     authEnabled,
		users:           users,
		db:              store.New(func() int64 { return time.Now().UnixMilli() }),
		hub:             newHub(),
		conns:           map[*conn]struct{}{},
		start:           time.Now(),
	}
	s.replicationState.Store("disconnected")
	var replID [20]byte
	if _, err := rand.Read(replID[:]); err != nil {
		return nil, fmt.Errorf("generate replication ID: %w", err)
	}
	s.replicationID = hex.EncodeToString(replID[:])
	if cfg.RDBPath != "" {
		records, err := rdb.Load(cfg.RDBPath)
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			return nil, err
		}
		if err == nil {
			for _, record := range records {
				entry := &store.Entry{
					Kind: record.Kind, Str: record.Str,
					List: append([]string(nil), record.List...),
					Hash: record.Hash, Set: make(map[string]struct{}, len(record.Set)),
					ExpireAt: record.ExpireAt,
				}
				if record.Hash != nil {
					entry.Hash = make(map[string]string, len(record.Hash))
					for field, value := range record.Hash {
						entry.Hash[field] = value
					}
				}
				for _, member := range record.Set {
					entry.Set[member] = struct{}{}
				}
				s.db.Put(record.Key, entry)
			}
			s.db.SweepExpired(len(records))
			slog.Info("RDB snapshot loaded", "path", cfg.RDBPath, "keys", s.db.Len())
		}
	}
	if cfg.AOFPath != "" {
		pol, err := aof.ParsePolicy(cfg.Fsync)
		if err != nil {
			return nil, err
		}
		// s.aof is still nil while replaying, so replayed commands are not logged again.
		l, err := aof.Open(cfg.AOFPath, pol, s.replay)
		if err != nil {
			return nil, err
		}
		s.aof = l
		slog.Info("AOF loaded", "path", cfg.AOFPath, "keys", s.db.Len(), "bytes", l.Size())
	}
	return s, nil
}

func (s *Server) replay(args []string) error {
	cmd := commands[strings.ToUpper(args[0])]
	if cmd == nil {
		return fmt.Errorf("unknown command %q", args[0])
	}
	if r := s.run(cmd, args); r.Kind == resp.Error {
		return fmt.Errorf("%s: %s", args[0], r.Str)
	}
	return nil
}

// run executes one command; the caller must hold the DB lock (or be single-threaded
// replay). Successful write commands are appended to the AOF before the reply is released.
func (s *Server) run(cmd *command, args []string) resp.Value {
	reply, logs := cmd.fn(s, args)
	if cmd.write && reply.Kind != resp.Error {
		if logs == nil {
			logs = [][]string{args}
		}
		if s.aof != nil {
			for _, l := range logs {
				if err := s.aof.Append(l); err != nil {
					slog.Error("aof append failed", "err", err)
					return resp.Err("MISCONF failed to persist write: " + err.Error())
				}
			}
		}
		s.publishReplication(logs)
	}
	return reply
}

// Listen binds the TCP socket (use ":0" for a random port, then read Addr()).
func (s *Server) Listen() error {
	var ln net.Listener
	var err error
	if s.cfg.TLSCertFile != "" {
		cert, certErr := tls.LoadX509KeyPair(s.cfg.TLSCertFile, s.cfg.TLSKeyFile)
		if certErr != nil {
			return fmt.Errorf("load TLS certificate: %w", certErr)
		}
		ln, err = tls.Listen("tcp", s.cfg.Addr, &tls.Config{
			Certificates: []tls.Certificate{cert},
			MinVersion:   tls.VersionTLS12,
		})
	} else {
		ln, err = net.Listen("tcp", s.cfg.Addr)
	}
	if err != nil {
		return err
	}
	s.ln = ln
	return nil
}

func (s *Server) Addr() string { return s.ln.Addr().String() }

// Serve accepts connections until ctx is cancelled, then shuts down gracefully:
// stop accepting, let in-flight commands finish, flush the AOF.
func (s *Server) Serve(ctx context.Context) error {
	if s.ln == nil {
		if err := s.Listen(); err != nil {
			return err
		}
	}
	if s.isReplica {
		replicaCtx, cancel := context.WithCancel(ctx)
		done := make(chan struct{})
		s.roleMu.Lock()
		s.replicaCancel, s.replicaDone = cancel, done
		s.roleMu.Unlock()
		s.replicationWG.Add(1)
		go func() {
			defer s.replicationWG.Done()
			defer close(done)
			s.replicaLoop(replicaCtx)
		}()
	}
	sweepDone := make(chan struct{})
	go func() { defer close(sweepDone); s.sweepLoop(ctx) }()

	go func() {
		<-ctx.Done()
		s.ln.Close()
		s.mu.Lock()
		for c := range s.conns {
			c.nc.SetReadDeadline(time.Now()) // unblock the read loop; current command still completes
		}
		s.mu.Unlock()
	}()

	var acceptErr error
	for {
		nc, err := s.ln.Accept()
		if err != nil {
			if ctx.Err() == nil && !errors.Is(err, net.ErrClosed) {
				acceptErr = err
			}
			break
		}
		c := newConn(s, nc)
		s.mu.Lock()
		s.conns[c] = struct{}{}
		s.mu.Unlock()
		s.totalConns.Add(1)
		s.wg.Add(1)
		go func() {
			defer s.wg.Done()
			c.serve()
		}()
	}

	s.wg.Wait()
	s.snapshotWG.Wait()
	s.replicationWG.Wait()
	<-sweepDone
	if s.aof != nil {
		if err := s.aof.Close(); err != nil && acceptErr == nil {
			acceptErr = err
		}
	}
	return acceptErr
}

func (s *Server) forget(c *conn) {
	s.mu.Lock()
	delete(s.conns, c)
	s.mu.Unlock()
}

func (s *Server) clients() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.conns)
}

// sweepLoop is active expiry: every 100ms delete a sample of expired keys, and
// keep going while more than 25% of the sample was expired (Redis' heuristic).
func (s *Server) sweepLoop(ctx context.Context) {
	t := time.NewTicker(100 * time.Millisecond)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			for round := 0; round < 16; round++ {
				s.db.Lock()
				checked, deleted := s.db.SweepExpired(20)
				s.db.Unlock()
				if checked == 0 || deleted*4 <= checked {
					break
				}
			}
		}
	}
}
