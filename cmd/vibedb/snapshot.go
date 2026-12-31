package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"github.com/thesyncim/vibedb/snapshot"
)

func runSnapshot(args []string) int {
	fs := flag.NewFlagSet("snapshot", flag.ContinueOnError)
	src := fs.String("db", "", "offline local catalog")
	root := fs.String("root", "", "snapshot repository")
	restore := fs.String("restore", "", "new output directory")
	version := fs.String("version", "", "snapshot ID (defaults to latest)")
	from := fs.String("from", "", "trusted HTTPS snapshot publisher")
	every := fs.Duration("every", 0, "repeat capture or pull and take over after coordinator exit")
	listen := fs.String("listen", "", "serve published snapshots over HTTPS")
	cert := fs.String("cert", "", "TLS certificate")
	key := fs.String("key", "", "TLS private key")
	if !parseCommandFlags(os.Stderr, fs, "snapshot", args) {
		return 2
	}
	if *root == "" {
		return usageError(os.Stderr, "snapshot", "--root is required")
	}
	if *every < 0 {
		return usageError(os.Stderr, "snapshot", "--every must not be negative")
	}
	modes := 0
	for _, v := range []string{*src, *restore, *from, *listen} {
		if v != "" {
			modes++
		}
	}
	switch {
	case modes != 1:
		return usageError(os.Stderr, "snapshot", "specify exactly one of --db, --from, --listen or --restore")
	case *version != "" && *restore == "":
		return usageError(os.Stderr, "snapshot", "--version requires --restore")
	case *every > 0 && (*restore != "" || *listen != ""):
		return usageError(os.Stderr, "snapshot", "--every applies only to --db or --from")
	case *listen == "" && (*cert != "" || *key != ""):
		return usageError(os.Stderr, "snapshot", "--cert and --key apply only to --listen")
	}
	token := os.Getenv("VIBEDB_SNAPSHOT_TOKEN")
	abs, err := filepath.Abs(*root)
	if err != nil {
		return usageError(os.Stderr, "snapshot", "--root: %v", err)
	}
	switch {
	case *restore != "":
		err = snapshot.Restore(abs, *version, *restore)
		if err == nil {
			fmt.Println(filepath.Join(*restore, "data.vdb"))
		}
	case *listen != "":
		if token == "" || *cert == "" || *key == "" {
			return usageError(os.Stderr, "snapshot", "--listen requires --cert, --key and VIBEDB_SNAPSHOT_TOKEN")
		}
		ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		defer stop()
		err = serveSnapshotTLS(ctx, *listen, *cert, *key, snapshot.Handler(abs, token))
	default:
		ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		defer stop()
		err = snapshot.Source{Path: *src, URL: *from, Token: token, OnError: func(e error) { fmt.Fprintln(os.Stderr, "snapshot retry", e) }}.Run(ctx, abs, *every, func(id string) { fmt.Println(id) })
		if errors.Is(err, context.Canceled) {
			return 0
		}
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "snapshot", err)
		return 1
	}
	return 0
}

func serveSnapshotTLS(ctx context.Context, addr, cert, key string, handler http.Handler) error {
	server := &http.Server{Addr: addr, Handler: handler, ReadHeaderTimeout: 10 * time.Second, IdleTimeout: time.Minute}
	errCh := make(chan error, 1)
	go func() { errCh <- server.ListenAndServeTLS(cert, key) }()
	select {
	case err := <-errCh:
		return err
	case <-ctx.Done():
		shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		shutErr := server.Shutdown(shutCtx)
		serveErr := <-errCh
		if serveErr != nil && !errors.Is(serveErr, http.ErrServerClosed) {
			return serveErr
		}
		return shutErr
	}
}
