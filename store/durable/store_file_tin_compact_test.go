package durable

import (
	"os"
	"path/filepath"
	"testing"
)

// Given a scratch base the platform refused to unlink while open, when a
// later compaction installs, then the name is removed then, not at Close.
func TestTinCompactLeftoverRetriedAtNextInstall(t *testing.T) {
	setTinCompactRows(t, 300)
	_, c := openReopenedLayeredFixture(t, t.TempDir(), 2000)
	leftover := c.tinSidecarPath + tinCompactInfix + "refused"
	if err := os.WriteFile(leftover, []byte("closed scratch base"), 0o600); err != nil {
		t.Fatal(err)
	}
	c.tinMu.Lock()
	c.tinCompactLeftovers = append(c.tinCompactLeftovers, leftover)
	c.tinMu.Unlock()
	rng, n := uint64(0xfeed), 2000
	for step := 0; step < 6 && c.tinCompactionsLocked() == 0; step++ {
		layeredMutation(t, c, &rng, &n, step)
		_ = tinSearchKeys(t, c, "apple")
		waitTinCompactorIdle(c)
	}
	if c.tinCompactionsLocked() == 0 {
		t.Fatal("setup: no compaction installed")
	}
	if _, err := os.Stat(leftover); !os.IsNotExist(err) {
		t.Fatalf("leftover survived the install: %v", err)
	}
	c.tinMu.Lock()
	defer c.tinMu.Unlock()
	if len(c.tinCompactLeftovers) != 0 {
		t.Fatalf("leftovers still tracked: %v", c.tinCompactLeftovers)
	}
}

func (c *Collection) tinCompactionsLocked() uint64 {
	c.tinMu.Lock()
	defer c.tinMu.Unlock()
	return c.tinCompactions
}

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
