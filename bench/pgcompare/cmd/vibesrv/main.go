// Command vibesrv serves a durable VibeDB database over PGv3 TCP for
// apples-to-apples subprocess benchmarking in bench/pgcompare.
package main

import (
	"flag"
	"fmt"
	"net"
	"os"
	"os/signal"
	"path/filepath"
	"runtime/debug"
	"syscall"

	"github.com/thesyncim/vibedb/internal/pageio"
	"github.com/thesyncim/vibedb/pgwire"
	vibedriver "github.com/thesyncim/vibedb/sql/driver"
)

func main() {
	if _, set := os.LookupEnv("GOGC"); !set {
		debug.SetGCPercent(25)
	}
	addr := flag.String("addr", "127.0.0.1:15432", "TCP listen address")
	dir := flag.String("dir", "", "database directory")
	walSyncMethod := flag.String("wal-sync-method", "auto", "WAL sync method: auto, fsync, fdatasync, or fsync_writethrough")
	flag.Parse()
	if m, err := pageio.ParseWALSyncMethod(*walSyncMethod); err != nil {
		fmt.Fprintf(os.Stderr, "vibesrv: %v\n", err)
		os.Exit(2)
	} else if err := pageio.SetDefaultWALSyncMethod(m); err != nil {
		fmt.Fprintf(os.Stderr, "vibesrv: %v\n", err)
		os.Exit(2)
	}
	if *dir == "" {
		fmt.Fprintln(os.Stderr, "vibesrv: -dir is required")
		os.Exit(2)
	}
	if err := os.MkdirAll(*dir, 0o700); err != nil {
		fmt.Fprintf(os.Stderr, "vibesrv: mkdir: %v\n", err)
		os.Exit(1)
	}
	dbPath := filepath.Join(*dir, "catalog.db")
	db, err := vibedriver.Open(dbPath)
	if err != nil {
		fmt.Fprintf(os.Stderr, "vibesrv: open: %v\n", err)
		os.Exit(1)
	}
	srv, err := pgwire.NewServer(db, pgwire.Options{
		Auth:                pgwire.Trust(),
		Database:            "bench",
		DefaultTypedResults: true,
	})
	if err != nil {
		_ = db.Close()
		fmt.Fprintf(os.Stderr, "vibesrv: pgwire.NewServer: %v\n", err)
		os.Exit(1)
	}
	ln, err := net.Listen("tcp", *addr)
	if err != nil {
		_ = srv.Close()
		_ = db.Close()
		fmt.Fprintf(os.Stderr, "vibesrv: listen: %v\n", err)
		os.Exit(1)
	}
	sigCh := make(chan os.Signal, 2)
	signal.Notify(sigCh, syscall.SIGTERM, syscall.SIGINT)
	go func() {
		<-sigCh
		_ = srv.Close()
		_ = ln.Close()
	}()
	_ = srv.Serve(ln)
	_ = db.Close()
}
