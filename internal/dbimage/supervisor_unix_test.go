//go:build darwin || dragonfly || freebsd || linux || netbsd || openbsd

package dbimage

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/storeio"
	"golang.org/x/sys/unix"
)

func TestStandbyContention(t *testing.T) {
	root := t.TempDir()
	release, err := LockRoot(root)
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Millisecond)
	defer cancel()
	err = Supervise(ctx, root, true, func() error { t.Fatal("bypassed owner"); return nil })
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
}

func BenchmarkStandbyProbe(b *testing.B) {
	root := b.TempDir()
	release, err := LockRoot(root)
	if err != nil {
		b.Fatal(err)
	}
	defer release()
	f, err := os.OpenFile(filepath.Join(root, LockName), os.O_RDWR, 0)
	if err != nil {
		b.Fatal(err)
	}
	defer f.Close()
	b.ReportAllocs()
	for b.Loop() {
		if err := trySupervisor(f); err != unix.EAGAIN && err != unix.EWOULDBLOCK {
			b.Fatal(err)
		}
	}
}

func TestStandbyRelease(t *testing.T) {
	root := t.TempDir()
	release, err := LockRoot(root)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	result := make(chan error, 1)
	go func() {
		result <- Supervise(ctx, root, true, func() error {
			second, e := LockRoot(root)
			if e == nil {
				second()
				return errors.New("two active supervisors")
			}
			if !errors.Is(e, storeio.ErrWriterLocked) {
				return e
			}
			return nil
		})
	}()
	select {
	case err := <-result:
		release()
		t.Fatal("standby ended while locked", err)
	case <-time.After(60 * time.Millisecond):
	}
	release()
	if err = <-result; err != nil {
		t.Fatal(err)
	}
	unlock, err := LockRoot(root)
	if err != nil {
		t.Fatal(err)
	}
	unlock()
}
