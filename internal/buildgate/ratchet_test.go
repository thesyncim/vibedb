package buildgate

import (
	"bytes"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// Downward-only structural ceilings for the root module (non-test Go sources,
// excluding .git, vendor, testdata, and nested modules with their own go.mod).
// Lower these constants whenever work reduces LOC, unsafe imports, or large
// functions; never raise them to silence a regression.
const (
	// maxProdLibLOC caps total lines across non-test, non-cmd/ root-module Go
	// files. Ratcheted down to match origin/main cea8c53a4 (1,176,864) plus
	// 135 lines moved from cmd/internal/rf3spec into pkg/rf3spec (prodAllLOC
	// unchanged at 1,228,974).
	maxProdLibLOC = 1_172_004

	// maxUnsafeProdFiles caps non-test root-module Go files that import
	// "unsafe". Must stay aligned with UNSAFE.md (internal/unsafeaudit).
	maxUnsafeProdFiles = 76

	// maxLargeFuncs300 caps non-test root-module functions whose AST body span
	// (fset.Position(End).Line - fset.Position(Pos).Line + 1) is >= 300 lines.
	maxLargeFuncs300 = 46
)

type ratchetFunc struct {
	lines int
	loc   string
	name  string
}

type ratchetMetrics struct {
	prodLibLOC  int
	prodAllLOC  int
	unsafeFiles []string
	largeFuncs  []ratchetFunc
}

func collectRatchetMetrics(t *testing.T, root string) ratchetMetrics {
	t.Helper()
	nested := map[string]bool{}
	err := filepath.WalkDir(root, func(path string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if entry.IsDir() {
			if entry.Name() == ".git" || entry.Name() == "vendor" {
				return filepath.SkipDir
			}
			return nil
		}
		if entry.Name() == "go.mod" {
			if dir := filepath.Dir(path); dir != root {
				nested[dir] = true
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("discover nested modules: %v", err)
	}

	var m ratchetMetrics
	fset := token.NewFileSet()
	err = filepath.WalkDir(root, func(path string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if entry.IsDir() {
			switch entry.Name() {
			case ".git", "vendor", "testdata":
				return filepath.SkipDir
			}
			if path != root && nested[path] {
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return nil
		}
		raw, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		rel = filepath.ToSlash(rel)

		lines := bytes.Count(raw, []byte{'\n'})
		m.prodAllLOC += lines
		if !strings.HasPrefix(rel, "cmd/") {
			m.prodLibLOC += lines
		}

		parsed, err := parser.ParseFile(fset, path, raw, 0)
		if err != nil {
			return fmt.Errorf("parse %s: %w", rel, err)
		}
		for _, spec := range parsed.Imports {
			if spec.Path.Value == `"unsafe"` {
				m.unsafeFiles = append(m.unsafeFiles, rel)
				break
			}
		}
		for _, decl := range parsed.Decls {
			fd, ok := decl.(*ast.FuncDecl)
			if !ok || fd.Body == nil {
				continue
			}
			start := fset.Position(fd.Pos()).Line
			end := fset.Position(fd.End()).Line
			span := end - start + 1
			if span >= 300 {
				m.largeFuncs = append(m.largeFuncs, ratchetFunc{
					lines: span,
					loc:   fmt.Sprintf("%s:%d", rel, start),
					name:  fd.Name.Name,
				})
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("scan root module: %v", err)
	}
	slices.Sort(m.unsafeFiles)
	slices.SortFunc(m.largeFuncs, func(a, b ratchetFunc) int {
		if a.lines != b.lines {
			return b.lines - a.lines
		}
		return strings.Compare(a.loc, b.loc)
	})
	return m
}

func formatTopFuncs(funcs []ratchetFunc, n int) string {
	var b strings.Builder
	for i := range min(n, len(funcs)) {
		f := funcs[i]
		fmt.Fprintf(&b, "\n  #%d  %4d LOC  %s  %s", i+1, f.lines, f.loc, f.name)
	}
	return b.String()
}

// TestRepoRatchetCeilings enforces downward-only structural ceilings for root
// production library LOC, production "unsafe" file count, and functions >= 300
// LOC.
func TestRepoRatchetCeilings(t *testing.T) {
	m := collectRatchetMetrics(t, repositoryRoot(t))
	t.Logf("ratchet metrics: prodLibLOC=%d (max %d), prodAllLOC=%d, unsafeProdFiles=%d (max %d), largeFuncs300=%d (max %d)",
		m.prodLibLOC, maxProdLibLOC, m.prodAllLOC, len(m.unsafeFiles), maxUnsafeProdFiles, len(m.largeFuncs), maxLargeFuncs300)

	if m.prodLibLOC > maxProdLibLOC {
		t.Errorf("root prod lib LOC %d exceeds ceiling %d (+%d LOC); delete dead code or deduplicate before merging (top-5 largest funcs:%s)",
			m.prodLibLOC, maxProdLibLOC, m.prodLibLOC-maxProdLibLOC, formatTopFuncs(m.largeFuncs, 5))
	}
	if len(m.unsafeFiles) > maxUnsafeProdFiles {
		sample := m.unsafeFiles
		if len(sample) > 5 {
			sample = sample[:5]
		}
		t.Errorf("unsafe-importing prod file count %d exceeds ceiling %d (+%d files); remove unsafe import or update UNSAFE.md only after explicit review (first-5: %v)",
			len(m.unsafeFiles), maxUnsafeProdFiles, len(m.unsafeFiles)-maxUnsafeProdFiles, sample)
	}
	if len(m.largeFuncs) > maxLargeFuncs300 {
		t.Errorf("prod functions >= 300 LOC count %d exceeds ceiling %d (+%d funcs); split oversized functions (top-5:%s)",
			len(m.largeFuncs), maxLargeFuncs300, len(m.largeFuncs)-maxLargeFuncs300, formatTopFuncs(m.largeFuncs, 5))
	}
}
