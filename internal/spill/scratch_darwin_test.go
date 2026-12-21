package spill

import (
	"testing"

	"golang.org/x/sys/unix"
)

func TestScratchDiscardsOnlyOnFinalRelease(t *testing.T) {
	f, err := OpenScratch(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if _, err = f.WriteAt([]byte("retained"), 0); err != nil {
		t.Fatal(err)
	}
	// Observe the anonymous inode after Close without giving another
	// Scratch owner the right to dispose of it.
	fd, err := unix.Dup(f.handle.fd)
	if err != nil {
		t.Fatal(err)
	}
	defer unix.Close(fd)
	var buf [8]byte
	if n, err := unix.Pread(fd, buf[:], 0); err != nil || n != len(buf) || string(buf[:]) != "retained" {
		t.Fatal(n, err, buf)
	}
	if err = f.Close(); err != nil {
		t.Fatal(err)
	}
	var st unix.Stat_t
	if err = unix.Fstat(fd, &st); err != nil || st.Size != 0 {
		t.Fatal(err, st.Size)
	}
	if err = f.Close(); err != nil {
		t.Fatal(err)
	}
}
