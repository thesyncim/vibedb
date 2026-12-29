//go:build darwin || dragonfly || freebsd || linux || netbsd || openbsd

package durable

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/pkg/storeio"
	"golang.org/x/sys/unix"
)

func TestFileOpenWriterLockWaitPreservesRecoveryAndClearsPolicy(t *testing.T) {
	path := filepath.Join(t.TempDir(), "collection")
	file, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	options := testFileStoreOptions()
	collection, err := Create(file, options)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := collection.Put([]byte("key"), []byte(`{"value":7}`)); err != nil {
		t.Fatal(err)
	}
	if err := collection.Close(); err != nil {
		t.Fatal(err)
	}
	before, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := unix.Flock(int(file.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		t.Fatal(err)
	}
	defer unix.Flock(int(file.Fd()), unix.LOCK_UN)
	contender, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer contender.Close()
	if _, err := Open(contender, options); !errors.Is(err, storeio.ErrWriterLocked) {
		t.Fatalf("default open: %v", err)
	}
	options.OpenWriterLockContext = context.Background()
	options.OpenWriterLockDeadline = time.Now().Add(10 * time.Millisecond)
	if _, err := Open(contender, options); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("bounded open: %v", err)
	}
	after, err := os.ReadFile(path)
	if err != nil || !bytes.Equal(before, after) {
		t.Fatalf("refused open changed file: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	options.OpenWriterLockContext, options.OpenWriterLockDeadline = ctx, time.Now().Add(time.Second)
	type result struct {
		collection *Table
		err        error
	}
	done := make(chan result, 1)
	go func() { c, err := Open(contender, options); done <- result{c, err} }()
	select {
	case got := <-done:
		if got.collection != nil {
			_ = got.collection.Close()
		}
		t.Fatalf("open passed live owner: %v", got.err)
	case <-time.After(15 * time.Millisecond):
	}
	if err := unix.Flock(int(file.Fd()), unix.LOCK_UN); err != nil {
		t.Fatal(err)
	}
	got := <-done
	if got.err != nil {
		t.Fatal(got.err)
	}
	defer got.collection.Close()
	if got.collection.options.OpenWriterLockContext != nil || !got.collection.options.OpenWriterLockDeadline.IsZero() {
		t.Fatal("runtime opening policy retained by table")
	}
	cancel()
	assertPrimaryRaw(t, got.collection, "key", []byte(`{"value":7}`), true)
	if _, err := got.collection.Put([]byte("after"), []byte(`{"value":8}`)); err != nil {
		t.Fatal(err)
	}
}
