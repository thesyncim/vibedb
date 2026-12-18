//go:build (linux || darwin) && !ios && !android

package query

import (
	"bytes"
	"io"
	"os"
	"testing"

	"golang.org/x/sys/unix"
)

func TestPortalDescriptorIsolation(t *testing.T) {
	// Other spool tests may already have returned handles to the cache.
	for len(idlePortalFiles) > 0 {
		if err := (<-idlePortalFiles).file.Close(); err != nil {
			t.Fatal(err)
		}
	}
	dir := t.TempDir()
	var files [len(portalDescriptors)]portalDisk
	for i := range files {
		f, err := anonymousPortalFile(dir)
		if err != nil || f == nil {
			t.Fatal(i, err)
		}
		defer f.Close()
		files[i] = f
		fd := f.(*portalDescriptor).fd
		var st unix.Stat_t
		if err := unix.Fstat(fd, &st); err != nil {
			t.Fatal(err)
		}
		if st.Nlink != 0 || st.Mode&0077 != 0 {
			t.Fatal("spill is visible", st.Nlink, st.Mode)
		}
		flags, err := unix.FcntlInt(uintptr(fd), unix.F_GETFD, 0)
		if err != nil || flags&unix.FD_CLOEXEC == 0 {
			t.Fatal("spill descriptor can survive exec", flags, err)
		}
		if _, err := f.Write([]byte{byte(i), 3, 5}); err != nil {
			t.Fatal(err)
		}
	}
	if f, err := anonymousPortalFile(dir); err != nil || f != nil {
		t.Fatal("expected portable fallback", err)
	}
	for i, f := range files {
		var dst [4]byte
		n, err := f.ReadAt(dst[:], 0)
		if err != io.EOF || n != 3 || !bytes.Equal(dst[:n], []byte{byte(i), 3, 5}) {
			t.Fatalf("file %d read %x %v", i, dst, err)
		}
		if err := f.Truncate(0); err != nil {
			t.Fatal(err)
		}
		if n, err := f.ReadAt(dst[:], 0); n != 0 || err != io.EOF {
			t.Fatal(n, err)
		}
	}
	if entries, err := os.ReadDir(dir); err != nil || len(entries) != 0 {
		t.Fatal(entries, err)
	}
}
