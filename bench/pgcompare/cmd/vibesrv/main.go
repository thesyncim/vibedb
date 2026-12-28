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
	"runtime/pprof"
	"sync"
	"syscall"

	"github.com/thesyncim/vibedb/internal/pageio"
	"github.com/thesyncim/vibedb/internal/runtimeopt"
	"github.com/thesyncim/vibedb/pgwire"
	vibedriver "github.com/thesyncim/vibedb/sql/driver"
)

func main() {
	_ = runtimeopt.Tune(runtimeopt.Config{})
	addr := flag.String("addr", "127.0.0.1:15432", "TCP listen address")
	unixSock := flag.String("unix-sock", "", "optional AF_UNIX socket listen path")
	dir := flag.String("dir", "", "database directory")
	walSyncMethod := flag.String("wal-sync-method", "auto", "WAL sync method: auto, fsync, fdatasync, or fsync_writethrough")
	cpuProfile := flag.String("cpuprofile", "", "write a CPU profile of the serving phase to this file")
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
		UseIOUringReactor:   true,
		PinReactorCores:     true,
	})
	if err != nil {
		_ = db.Close()
		fmt.Fprintf(os.Stderr, "vibesrv: pgwire.NewServer: %v\n", err)
		os.Exit(1)
	}
	var tcpLns []net.Listener
	if _, port, splitErr := net.SplitHostPort(*addr); splitErr == nil && port != "0" {
		if shards := srv.ReactorShardCount(); shards > 0 {
			tcpLns, err = pgwire.ListenReusePort("tcp", *addr, shards)
			if err != nil {
				tcpLns = nil
			}
		}
	}
	if len(tcpLns) == 0 {
		var ln net.Listener
		ln, err = net.Listen("tcp", *addr)
		if err == nil {
			tcpLns = []net.Listener{ln}
		}
	}
	if err != nil {
		_ = srv.Close()
		_ = db.Close()
		fmt.Fprintf(os.Stderr, "vibesrv: listen: %v\n", err)
		os.Exit(1)
	}
	closeTCPLns := func() {
		for _, ln := range tcpLns {
			_ = ln.Close()
		}
	}
	var unixLn net.Listener
	if *unixSock != "" {
		if err := os.MkdirAll(filepath.Dir(*unixSock), 0o700); err != nil {
			closeTCPLns()
			_ = srv.Close()
			_ = db.Close()
			fmt.Fprintf(os.Stderr, "vibesrv: unix sock dir: %v\n", err)
			os.Exit(1)
		}
		_ = os.Remove(*unixSock)
		unixLn, err = net.Listen("unix", *unixSock)
		if err != nil {
			closeTCPLns()
			_ = srv.Close()
			_ = db.Close()
			fmt.Fprintf(os.Stderr, "vibesrv: unix listen: %v\n", err)
			os.Exit(1)
		}
		defer os.Remove(*unixSock)
	}
	if *cpuProfile != "" {
		f, err := os.Create(*cpuProfile)
		if err != nil {
			fmt.Fprintf(os.Stderr, "vibesrv: cpuprofile: %v\n", err)
			os.Exit(1)
		}
		defer f.Close()
		if err := pprof.StartCPUProfile(f); err != nil {
			fmt.Fprintf(os.Stderr, "vibesrv: cpuprofile: %v\n", err)
			os.Exit(1)
		}
		defer pprof.StopCPUProfile()
	}
	sigCh := make(chan os.Signal, 2)
	signal.Notify(sigCh, syscall.SIGTERM, syscall.SIGINT)
	go func() {
		<-sigCh
		_ = srv.Close()
		closeTCPLns()
		if unixLn != nil {
			_ = unixLn.Close()
		}
	}()
	var wg sync.WaitGroup
	if unixLn != nil {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_ = srv.Serve(unixLn)
		}()
	}
	if len(tcpLns) > 1 {
		_ = srv.ServeListeners(tcpLns)
	} else {
		_ = srv.Serve(tcpLns[0])
	}
	wg.Wait()
	_ = db.Close()
}
