//go:build (linux || darwin) && (amd64 || arm64)

package storeio

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"golang.org/x/sys/unix"
)

func TestOpenAtCheckedName(t *testing.T) {
	dir := t.TempDir()
	parent, err := os.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer parent.Close()
	d := int(parent.Fd())
	for _, tc := range []struct {
		path, suffix string
		want         error
	}{
		{"victim\x00tail", "", unix.EINVAL}, {"victim", "\x00tail", unix.EINVAL}, {"a", strings.Repeat("x", 4095), unix.ENAMETOOLONG},
	} {
		if fd, err := OpenAt(d, tc.path, tc.suffix, unix.O_CREAT|unix.O_EXCL|unix.O_WRONLY, 0600); fd != -1 || err != tc.want {
			t.Fatalf("unexpected open: %d %v", fd, err)
		}
	}
	fd, err := OpenAt(d, "victim", ".ok", unix.O_CREAT|unix.O_EXCL|unix.O_WRONLY, 0600)
	if err != nil {
		t.Fatal(err)
	}
	defer unix.Close(fd)
	if flags, err := unix.FcntlInt(uintptr(fd), unix.F_GETFD, 0); err != nil || flags&unix.FD_CLOEXEC == 0 {
		t.Fatalf("missing close-on-exec %d %v", flags, err)
	}
	if n, err := FDWriter(fd).Write([]byte("data")); err != nil || n != 4 {
		t.Fatalf("write: %d %v", n, err)
	}
	var st unix.Stat_t
	if err := StatAt(d, "victim.ok", &st, unix.AT_SYMLINK_NOFOLLOW); err != nil || st.Size != 4 {
		t.Fatalf("stat: %d %v", st.Size, err)
	}
	if err := StatAt(d, "victim.ok\x00bad", &st, 0); err != unix.EINVAL {
		t.Fatal(err)
	}
	if _, err := os.Lstat(filepath.Join(dir, "victim")); !os.IsNotExist(err) {
		t.Fatal("truncated path created")
	}
}
