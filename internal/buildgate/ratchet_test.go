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
	"strconv"
	"strings"
	"testing"
)

// Downward-only structural ceilings for the root module (non-test Go sources,
// excluding .git, vendor, testdata, and nested modules with their own go.mod).
// Lower these constants whenever work reduces LOC, unsafe imports, or large
// functions; never raise them to silence a regression.
const (
	// maxProdLibLOC tracks total lines across non-test, non-cmd/ root-module Go
	// files as an informational signal (logged, not a hard failure). Ratcheted
	// after Wave 7 Lane C (write_insert split and ALPView packing).
	maxProdLibLOC = 473_743

	// maxUnsafeProdFiles caps non-test root-module Go files that import
	// "unsafe". Must stay aligned with UNSAFE.md (internal/unsafeaudit).
	maxUnsafeProdFiles = 32

	// maxLargeFuncs300 caps non-test root-module functions whose AST body span
	// (fset.Position(End).Line - fset.Position(Pos).Line + 1) is >= 300 lines.
	maxLargeFuncs300 = 0

	// maxRawSyncPool caps raw sync.Pool references in non-test root-module Go
	// files (including aliased and dot-imported sync).
	maxRawSyncPool = 0
)

type ratchetFunc struct {
	lines int
	loc   string
	name  string
}

type ratchetMetrics struct {
	prodLibLOC      int
	prodAllLOC      int
	unsafeFiles     []string
	largeFuncs      []ratchetFunc
	rawSyncPoolRefs []string
}

func collectRawSyncPoolRefs(fset *token.FileSet, rel string, parsed *ast.File) []string {
	var aliases []string
	var dotImport bool
	for _, spec := range parsed.Imports {
		importPath, err := strconv.Unquote(spec.Path.Value)
		if err != nil || importPath != "sync" {
			continue
		}
		if spec.Name == nil {
			aliases = append(aliases, "sync")
			continue
		}
		switch spec.Name.Name {
		case "_":
		case ".":
			dotImport = true
		default:
			aliases = append(aliases, spec.Name.Name)
		}
	}
	if len(aliases) == 0 && !dotImport {
		return nil
	}

	var refs []string
	var visit func(ast.Node) bool
	visit = func(n ast.Node) bool {
		if n == nil {
			return false
		}
		switch node := n.(type) {
		case *ast.SelectorExpr:
			if x, ok := node.X.(*ast.Ident); ok && node.Sel.Name == "Pool" && slices.Contains(aliases, x.Name) {
				refs = append(refs, fmt.Sprintf("%s:%d", rel, fset.Position(node.Pos()).Line))
			}
			// Always recurse into X (e.g. (&sync.Pool{}).Get()), never into Sel
			// so unrelated foo.Pool selectors do not match a dot-imported Pool.
			ast.Inspect(node.X, visit)
			return false
		case *ast.Field:
			if dotImport {
				if node.Type != nil {
					ast.Inspect(node.Type, visit)
				}
				return false
			}
		case *ast.KeyValueExpr:
			if dotImport {
				ast.Inspect(node.Value, visit)
				return false
			}
		case *ast.Ident:
			if dotImport && node.Name == "Pool" {
				refs = append(refs, fmt.Sprintf("%s:%d", rel, fset.Position(node.Pos()).Line))
			}
		}
		return true
	}
	ast.Inspect(parsed, visit)
	return refs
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
		m.rawSyncPoolRefs = append(m.rawSyncPoolRefs, collectRawSyncPoolRefs(fset, rel, parsed)...)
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
	slices.Sort(m.rawSyncPoolRefs)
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
// production library LOC, production "unsafe" file count, functions >= 300
// LOC, and raw sync.Pool references.
func TestRepoRatchetCeilings(t *testing.T) {
	m := collectRatchetMetrics(t, repositoryRoot(t))
	t.Logf("ratchet metrics: prodLibLOC=%d (max %d), prodAllLOC=%d, unsafeProdFiles=%d (max %d), largeFuncs300=%d (max %d), rawSyncPool=%d/%d",
		m.prodLibLOC, maxProdLibLOC, m.prodAllLOC, len(m.unsafeFiles), maxUnsafeProdFiles, len(m.largeFuncs), maxLargeFuncs300, len(m.rawSyncPoolRefs), maxRawSyncPool)

	if m.prodLibLOC > maxProdLibLOC {
		t.Logf("signal: root prod lib LOC %d exceeds baseline %d (+%d LOC)",
			m.prodLibLOC, maxProdLibLOC, m.prodLibLOC-maxProdLibLOC)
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
	if len(m.rawSyncPoolRefs) > maxRawSyncPool {
		sample := m.rawSyncPoolRefs
		if len(sample) > 10 {
			sample = sample[:10]
		}
		t.Errorf("raw sync.Pool reference count %d exceeds ceiling %d (+%d refs); use caller-owned scratch or vibemem scratchlease/memlife (first-10: %v)",
			len(m.rawSyncPoolRefs), maxRawSyncPool, len(m.rawSyncPoolRefs)-maxRawSyncPool, sample)
	}
}

func TestRawSyncPoolDetection(t *testing.T) {
	dir := t.TempDir()
	files := map[string]string{
		"default.go": `package p

import "sync"

var defaultPool = &sync.Pool{}
`,
		"aliased.go": `package p

import s "sync"

func makeAliased() any { return (&s.Pool{}).Get() }
`,
		"dotimport.go": `package p

import . "sync"

var dotPool Pool
`,
		"clean.go": `package p

import (
	"sync"
	"example.com/foo"
)

// sync.Pool in a comment must not be flagged.
var (
	_ = sync.Mutex{}
	_ = foo.Pool{}
)
`,
		"dotclean.go": `package p

import (
	. "sync"
	"example.com/foo"
)

var (
	_ = Mutex{}
	_ = foo.Pool{}
	_ = struct{ Pool int }{Pool: 1}
)
`,
	}
	for name, src := range files {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(src), 0o600); err != nil {
			t.Fatalf("write %s: %v", name, err)
		}
	}

	m := collectRatchetMetrics(t, dir)
	want := []string{
		"aliased.go:5",
		"default.go:5",
		"dotimport.go:5",
	}
	if !slices.Equal(m.rawSyncPoolRefs, want) {
		t.Fatalf("rawSyncPoolRefs = %v, want %v", m.rawSyncPoolRefs, want)
	}
}
