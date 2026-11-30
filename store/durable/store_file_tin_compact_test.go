package durable

import (
	"os"
	"path/filepath"
	"testing"
)

// Given a sidecar whose name holds glob metacharacters beside a sibling
// collection's scratch base, when leftovers are removed, then exactly the
// sidecar's own scratch bases go.
func TestRemoveTinCompactLeftoversMatchesLiterally(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "d[1]")
	if err := os.Mkdir(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	sidecar := filepath.Join(dir, "[ab].tin")
	own := sidecar + tinCompactInfix + "1"
	sibling := filepath.Join(dir, "a.tin"+tinCompactInfix+"2")
	for _, name := range []string{own, sibling} {
		if err := os.WriteFile(name, nil, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	removeTinCompactLeftovers(sidecar)
	if _, err := os.Stat(own); !os.IsNotExist(err) {
		t.Fatalf("own scratch base survived: %v", err)
	}
	if _, err := os.Stat(sibling); err != nil {
		t.Fatalf("sibling scratch base removed: %v", err)
	}
}
