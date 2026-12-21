//go:build darwin || linux

package driver

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/storeio"
	"golang.org/x/sys/unix"
)

func TestCatalogWaitsForRetiringTableDescriptor(t *testing.T) {
	path := filepath.Join(t.TempDir(), "db")
	db, err := sql.Open("vibedb", path)
	if err != nil {
		t.Fatal(err)
	}
	for _, q := range []string{"CREATE TABLE items (id BIGINT PRIMARY KEY)", "INSERT INTO items VALUES (7)"} {
		if _, err = db.Exec(q); err != nil {
			t.Fatal(err)
		}
	}
	if err = db.Close(); err != nil {
		t.Fatal(err)
	}
	files, err := filepath.Glob(path + ".tables/*.vjc")
	if err != nil || len(files) != 1 {
		t.Fatal(files, err)
	}
	owner, err := os.OpenFile(files[0], os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer owner.Close()
	if err = unix.Flock(int(owner.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Millisecond)
	defer cancel()
	if waiting, err := OpenContext(ctx, path); !errors.Is(err, context.DeadlineExceeded) {
		if waiting != nil {
			waiting.Close()
		}
		t.Fatalf("expected canceled wait, got %v", err)
	}
	done := make(chan error, 1)
	go func() {
		next, err := Open(path)
		if err == nil {
			err = next.Close()
		}
		done <- err
	}()
	select {
	case err := <-done:
		t.Fatalf("returned before lease release: %v", err)
	case <-time.After(50 * time.Millisecond):
	}
	if err = unix.Flock(int(owner.Fd()), unix.LOCK_UN); err != nil {
		t.Fatal(err)
	}
	if err = <-done; err != nil {
		t.Fatal(err)
	}
	db, err = sql.Open("vibedb", path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var id int64
	if err = db.QueryRow("SELECT id FROM items").Scan(&id); err != nil || id != 7 {
		t.Fatal(id, err)
	}
	if other, err := Open(path); !errors.Is(err, storeio.ErrWriterLocked) {
		if other != nil {
			other.Close()
		}
		t.Fatalf("duplicate writer: %v", err)
	}
}
