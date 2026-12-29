package storeio

import (
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// TestSIMDKernelsClearUpperBits looks for amd64 kernels with 256 or 512-bit
// vectors that leave the upper halves of the registers set. On Intel every SSE
// instruction after them then waits for the last writer of its register:
// SHA-256 ran 40 times slower behind a page checksum.
func TestSIMDKernelsClearUpperBits(t *testing.T) {
	wide := regexp.MustCompile(`archsimd\.(Load|Broadcast)?(Int|Uint|Float|Mask)(8x(32|64)|16x(16|32)|32x(8|16)|64x(4|8))\b`)
	seen := 0
	err := filepath.WalkDir(filepath.Join("..", ".."), func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() {
			if name := entry.Name(); len(name) > 2 && name[0] == '.' || name == "testdata" || name == "node_modules" {
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") || strings.HasSuffix(path, "_arm64.go") {
			return nil
		}
		source, err := os.ReadFile(path)
		if err != nil || !wide.Match(source) {
			return err
		}
		seen++
		if !strings.Contains(string(source), "archsimd.ClearAVXUpperBits()") {
			t.Errorf("%s: a function returns without archsimd.ClearAVXUpperBits", path)
		}
		return nil
	})
	if err != nil || seen == 0 {
		t.Fatalf("%d files with wide vectors: %v", seen, err)
	}
}
