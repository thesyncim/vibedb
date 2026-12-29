//go:build (linux || darwin) && (amd64 || arm64)

package dbimage

import (
	"bytes"
	"crypto/sha256"
	"os"
	"path/filepath"
	"testing"
)

func TestMetadataReusedBufferAllocations(t *testing.T) {
	path := filepath.Join(t.TempDir(), "manifest")
	raw := bytes.Repeat([]byte("abcd"), 4097)
	if err := os.WriteFile(path, raw, 0600); err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, len(raw))
	digest := sha256.Sum256(raw)
	for name, check := range map[string]func() bool{
		"read":    func() bool { got, err := ReadInto(path, len(raw), buf); return err == nil && bytes.Equal(got, raw) },
		"compare": func() bool { return sameFileBytes(path, raw) },
		"stat":    func() bool { return IsRegular(path) },
		"digest":  func() bool { sum, err := Digest(path, buf); return err == nil && sum == digest },
	} {
		if n := testing.AllocsPerRun(30, func() {
			if !check() {
				t.Fatal(name)
			}
		}); n != 0 {
			t.Errorf("%s: %v allocations", name, n)
		}
	}
}
