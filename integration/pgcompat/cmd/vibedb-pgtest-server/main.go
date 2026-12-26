// Command vibedb-pgtest-server exposes one disposable VibeDB catalog to
// external PostgreSQL compatibility suites over the real pgwire package.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"net"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"

	"github.com/thesyncim/vibedb/pgwire"
	vibedriver "github.com/thesyncim/vibedb/sql/driver"
)

func main() {
	log.SetFlags(0)
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

func run() error {
	listenAddress := flag.String("listen", "127.0.0.1:0", "loopback TCP address")
	catalogPath := flag.String("catalog", "", "path to the disposable VibeDB catalog")
	readyFile := flag.String("ready-file", "", "file that receives the bound host:port")
	flag.Parse()

	if *catalogPath == "" || *readyFile == "" {
		return errors.New("-catalog and -ready-file are required")
	}

	database, err := vibedriver.Open(*catalogPath)
	if err != nil {
		return fmt.Errorf("open catalog: %w", err)
	}
	defer func() {
		if err := database.Close(); err != nil {
			log.Printf("close catalog: %v", err)
		}
	}()

	server, err := pgwire.NewServer(database, pgwire.Options{
		// This executable only binds to loopback and exists solely for a local
		// disposable test target. Trust is deliberately explicit.
		Auth:                pgwire.Trust(),
		DefaultTypedResults: true,
	})
	if err != nil {
		return fmt.Errorf("create pgwire server: %w", err)
	}

	listener, err := net.Listen("tcp", *listenAddress)
	if err != nil {
		return fmt.Errorf("listen: %w", err)
	}
	bound, ok := listener.Addr().(*net.TCPAddr)
	if !ok || !bound.IP.IsLoopback() {
		_ = listener.Close()
		return fmt.Errorf("refusing non-loopback test listener %q", listener.Addr())
	}

	if err := writeReadyFile(*readyFile, listener.Addr().String()); err != nil {
		_ = listener.Close()
		return fmt.Errorf("publish ready address: %w", err)
	}
	fmt.Println(listener.Addr().String())

	serveResult := make(chan error, 1)
	go func() {
		serveResult <- server.Serve(listener)
	}()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	select {
	case <-ctx.Done():
		if err := server.Close(); err != nil {
			return fmt.Errorf("close pgwire server: %w", err)
		}
		if err := <-serveResult; !errors.Is(err, pgwire.ErrServerClosed) {
			return fmt.Errorf("serve after close: %w", err)
		}
	case err := <-serveResult:
		if !errors.Is(err, pgwire.ErrServerClosed) {
			return fmt.Errorf("serve: %w", err)
		}
	}
	return nil
}

func writeReadyFile(path, address string) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	temporary := path + ".tmp"
	if err := os.WriteFile(temporary, []byte(address+"\n"), 0o600); err != nil {
		_ = os.Remove(temporary)
		return err
	}
	if err := os.Rename(temporary, path); err != nil {
		_ = os.Remove(temporary)
		return err
	}
	return nil
}
