// minired: a Redis-compatible in-memory database server.
//
//	go run . -aof data.aof
//	go run ./cmd/cli          (in another terminal)
package main

import (
	"context"
	"flag"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/devnabibia/minredis/internal/server"
)

func main() {
	addr := flag.String("addr", "127.0.0.1:6380", "listen address")
	aofPath := flag.String("aof", "", "append-only file for persistence")
	rdbPath := flag.String("rdb", "", "snapshot file for SAVE and startup restore")
	replicaOf := flag.String("replicaof", "", "upstream primary address for read-only replica mode")
	replicaUser := flag.String("replica-user", "", "upstream ACL username (optional)")
	replicaPassword := flag.String("replica-password", os.Getenv("MINREDIS_PASSWORD"), "upstream password (optional)")
	fsync := flag.String("fsync", "everysec", "AOF fsync policy: always | everysec | no")
	tlsCert := flag.String("tls-cert", "", "TLS certificate PEM file")
	tlsKey := flag.String("tls-key", "", "TLS private key PEM file")
	password := os.Getenv("MINREDIS_PASSWORD")
	aclFile := flag.String("aclfile", "", "JSON file containing named ACL users and command allowlists")
	flag.Parse()

	srv, err := server.New(server.Config{Addr: *addr, AOFPath: *aofPath, RDBPath: *rdbPath, ReplicaOf: *replicaOf, ReplicaUser: *replicaUser, ReplicaPassword: *replicaPassword, Fsync: *fsync, Password: password, ACLFile: *aclFile, TLSCertFile: *tlsCert, TLSKeyFile: *tlsKey})
	if err != nil {
		slog.Error("startup failed", "err", err)
		os.Exit(1)
	}
	if err := srv.Listen(); err != nil {
		slog.Error("listen failed", "err", err)
		os.Exit(1)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	slog.Info("minired listening", "addr", srv.Addr(), "aof", *aofPath, "fsync", *fsync)
	if err := srv.Serve(ctx); err != nil {
		slog.Error("server stopped with error", "err", err)
		os.Exit(1)
	}
	slog.Info("shut down cleanly")
}
