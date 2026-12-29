//go:build (linux || darwin) && (amd64 || arm64)

package storeio

import (
	"os"
	"path/filepath"
	"testing"
)

func TestTxnMarkerPinnedIdentity(t *testing.T) {
	m, path := createTestTxnMarker(t, 0)
	defer m.Close()
	table := filepath.Join(filepath.Dir(path), "table")
	f, err := os.Create(table)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if ok, err := m.EntryCurrent(); !ok || err != nil {
		t.Fatal("identity fast path unavailable:", ok, err)
	}
	if ok, err := m.MatchesFileDirectory(f); !ok || err != nil {
		t.Fatal("directory identity fast path unavailable:", ok, err)
	}
	if n := testing.AllocsPerRun(100, func() {
		if ok, err := m.EntryCurrent(); !ok || err != nil {
			t.Fatal(ok, err)
		}
		if ok, err := m.MatchesFileDirectory(f); !ok || err != nil {
			t.Fatal(ok, err)
		}
	}); n > 3 {
		// vibekit/txnmarker uses zero-unsafe unix.Fstatat (3 BytePtrFromString allocs).
		t.Fatal("allocations", n)
	}
	for _, name := range []string{table, path} {
		if err := os.Rename(name, name+".old"); err != nil {
			t.Fatal(err)
		}
		check := func() {
			var ok bool
			if name == path {
				ok, _ = m.EntryCurrent()
			} else {
				ok, _ = m.MatchesFileDirectory(f)
			}
			if ok {
				t.Fatal("accepted replacement", name)
			}
		}
		check()
		if err := os.Symlink(name+".old", name); err != nil {
			t.Fatal(err)
		}
		check()
		if err := os.Remove(name); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(name, nil, 0600); err != nil {
			t.Fatal(err)
		}
		check()
	}
}
