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
	if fs.Parse(args) != nil || fs.NArg() != 0 || *root == "" || *every < 0 {
		return 2
	}
	modes := 0
	for _, v := range []string{*src, *restore, *from, *listen} {
		if v != "" {
			modes++
		}
	}
	if modes != 1 || *version != "" && *restore == "" || *every > 0 && (*restore != "" || *listen != "") || *listen == "" && (*cert != "" || *key != "") {
		return 2
	}
	token := os.Getenv("VIBEDB_SNAPSHOT_TOKEN")
	abs, err := filepath.Abs(*root)
	if err != nil {
		return 2
	}
	switch {
	case *restore != "":
		err = snapshot.Restore(abs, *version, *restore)
		if err == nil {
			fmt.Println(filepath.Join(*restore, "data.vdb"))
		}
	case *listen != "":
		if token == "" || *cert == "" || *key == "" {
			fmt.Fprintln(os.Stderr, "require --cert, --key and VIBEDB_SNAPSHOT_TOKEN")
			return 2
		}
		server := http.Server{Addr: *listen, Handler: snapshot.Handler(abs, token), ReadHeaderTimeout: 10 * time.Second, IdleTimeout: time.Minute}
		err = server.ListenAndServeTLS(*cert, *key)
	default:
		ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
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
