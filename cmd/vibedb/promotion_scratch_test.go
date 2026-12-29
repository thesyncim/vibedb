//go:build !norepl

package main

import (
	"errors"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/dbimage"
)

func TestPromotionScratchOnly(t *testing.T) {
	workspace := t.TempDir()
	active := filepath.Join(workspace, "rf3-example")
	keep := []string{filepath.Join(workspace, "position"), filepath.Join(active, dbimage.Directory, "job"), filepath.Join(active, "node-2", "data")}
	remove := []string{filepath.Join(workspace, "mirror", "CURRENT"), filepath.Join(active, dbimage.Directory, "image", "data.vdb")}
	for _, p := range append(keep, remove...) {
		if e := os.MkdirAll(filepath.Dir(p), 0700); e != nil {
			t.Fatal(e)
		}
		if e := os.WriteFile(p, []byte("retained"), 0600); e != nil {
			t.Fatal(e)
		}
	}
	for range 2 {
		if e := removePromotionScratch(workspace, active); e != nil {
			t.Fatal(e)
		}
	}
	for _, p := range keep {
		if b, e := os.ReadFile(p); e != nil || string(b) != "retained" {
			t.Fatal(p, e)
		}
	}
	for _, p := range remove {
		if _, e := os.Stat(p); !errors.Is(e, os.ErrNotExist) {
			t.Fatal(p, e)
		}
	}
}

func TestPromotionHTTPReadStall(t *testing.T) {
	a, b := net.Pipe()
	defer a.Close()
	defer b.Close()
	client := promotionHTTPConn{Conn: a, idle: 10 * time.Millisecond}
	var buf [1]byte
	if _, e := client.Read(buf[:]); !errors.Is(e, os.ErrDeadlineExceeded) {
		t.Fatal(e)
	}
	go b.Write([]byte{7})
	client.idle = time.Second
	if _, e := client.Read(buf[:]); e != nil || buf[0] != 7 {
		t.Fatal(e, buf)
	}
}
