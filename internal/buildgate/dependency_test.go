package buildgate

import (
	"go/parser"
	"go/token"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
)

// TestServingHotPathsDoNotImportStandardJSON makes the byte-native encoding
// contract a build failure instead of a convention. Transitive dependencies
// remain outside this gate: it protects VibeDB's request-ledger and gateway
// production sources from directly admitting encoding/json onto serving paths.
func TestServingHotPathsDoNotImportStandardJSON(t *testing.T) {
	repository := repositoryRoot(t)
	hotPaths := []string{
		"internal/requestledger",
		"gateway",
		"cmd/vibedb-gateway",
	}

	for _, hotPath := range hotPaths {
		hotPath := hotPath
		t.Run(strings.ReplaceAll(hotPath, "/", "_"), func(t *testing.T) {
			root := filepath.Join(repository, filepath.FromSlash(hotPath))
			err := filepath.WalkDir(root, func(path string, entry fs.DirEntry, walkErr error) error {
				if walkErr != nil {
					return walkErr
				}
				if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".go") ||
					strings.HasSuffix(entry.Name(), "_test.go") {
					return nil
				}

				file, err := parser.ParseFile(token.NewFileSet(), path, nil, parser.ImportsOnly)
				if err != nil {
					return err
				}
				for _, imported := range file.Imports {
					name, err := strconv.Unquote(imported.Path.Value)
					if err != nil {
						return err
					}
					if name == "encoding/json" {
						relative, relErr := filepath.Rel(repository, path)
						if relErr != nil {
							relative = path
						}
						t.Errorf("%s directly imports encoding/json; keep serving codecs byte-native", relative)
					}
				}
				return nil
			})
			if err != nil {
				t.Fatal(err)
			}
		})
	}
}

// TestBuildgateModuleDependenciesStayMinimal keeps the compatibility boundary
// out of serving codecs and heavy packages. Production buildgate sources may
// import exactly manifestgen (identity derivation) and requestledger (its
// semantics digest) from this module, and the in-module closure of those
// imports is exactly those two plus systemkey (crc32c comes from the
// standalone vibekit module).
func TestBuildgateModuleDependenciesStayMinimal(t *testing.T) {
	const module = "github.com/thesyncim/vibedb/"
	repository := repositoryRoot(t)
	direct := moduleImports(t, repository, module, "internal/buildgate")
	wantDirect := []string{"internal/buildgate/manifestgen", "internal/requestledger"}
	if !equalSets(direct, wantDirect) {
		t.Fatalf("buildgate module imports = %v, want exactly %v", sortedKeys(direct), wantDirect)
	}

	closure := map[string]bool{}
	pending := sortedKeys(direct)
	for len(pending) > 0 {
		next := pending[len(pending)-1]
		pending = pending[:len(pending)-1]
		if closure[next] {
			continue
		}
		closure[next] = true
		pending = append(pending, sortedKeys(moduleImports(t, repository, module, next))...)
	}
	wantClosure := []string{"internal/buildgate/manifestgen", "internal/requestledger", "internal/systemkey"}
	if !equalSets(closure, wantClosure) {
		t.Fatalf("buildgate in-module dependency closure = %v, want exactly %v", sortedKeys(closure), wantClosure)
	}
}

// moduleImports returns the module-relative packages imported by the
// production (non-test) sources directly inside the package directory.
func moduleImports(t *testing.T, repository, module, pkg string) map[string]bool {
	t.Helper()
	imports := map[string]bool{}
	for name := range productionImports(t, repository, pkg) {
		if strings.HasPrefix(name, module) {
			imports[strings.TrimPrefix(name, module)] = true
		}
	}
	return imports
}

// Read all platforms and build tags, including paths the host compiler skips.
func productionImports(t *testing.T, repository, pkg string) map[string]bool {
	t.Helper()
	directory := filepath.Join(repository, filepath.FromSlash(pkg))
	entries, err := os.ReadDir(directory)
	if err != nil {
		t.Fatal(err)
	}
	imports := map[string]bool{}
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".go") ||
			strings.HasSuffix(entry.Name(), "_test.go") {
			continue
		}
		file, err := parser.ParseFile(token.NewFileSet(), filepath.Join(directory, entry.Name()), nil, parser.ImportsOnly)
		if err != nil {
			t.Fatal(err)
		}
		for _, imported := range file.Imports {
			name, err := strconv.Unquote(imported.Path.Value)
			if err != nil {
				t.Fatal(err)
			}
			imports[name] = true
		}
	}
	return imports
}

func equalSets(got map[string]bool, want []string) bool {
	if len(got) != len(want) {
		return false
	}
	for _, name := range want {
		if !got[name] {
			return false
		}
	}
	return true
}

func sortedKeys(set map[string]bool) []string {
	return slices.Sorted(maps.Keys(set))
}

func repositoryRoot(t *testing.T) string {
	t.Helper()
	directory, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	for {
		if _, err := os.Stat(filepath.Join(directory, "go.mod")); err == nil {
			return directory
		} else if !os.IsNotExist(err) {
			t.Fatal(err)
		}
		parent := filepath.Dir(directory)
		if parent == directory {
			t.Fatal("repository root not found")
		}
		directory = parent
	}
}

// TestEngineDependencyBoundaries follows every in-module edge. External
// packages are leaves, so an adapter hidden behind a local helper still fails.
// Report a shortest import chain to make the offending dependency actionable.
func TestEngineDependencyBoundaries(t *testing.T) {
	const mod = "github.com/thesyncim/vibedb/"
	repo := repositoryRoot(t)
	cache := map[string][]string{}
	adapters := []string{"database/sql", "go.etcd.io/raft", mod + "sql/driver", mod + "pgwire", mod + "gateway", mod + "internal/raftservice", mod + "internal/rafttransport"}
	storage := append(adapters, mod+"query", mod+"sql", mod+"distribution", "net/http")
	physical := append(storage, mod+"store", mod+"planner", "encoding/json")
	// vibecodec/columnbatch lives in an external standalone module with zero
	// VibeDB imports and is therefore enforced structurally outside this module.
	for _, rule := range []struct {
		root      string
		forbidden []string
	}{
		{"internal/storeio", physical},
		{"store/durable", storage},
		{"query", adapters},
	} {
		t.Run(rule.root, func(t *testing.T) {
			parent := map[string]string{rule.root: ""}
			queue := []string{rule.root}
			for len(queue) > 0 {
				pkg := queue[0]
				queue = queue[1:]
				imports, ok := cache[pkg]
				if !ok {
					imports = sortedKeys(productionImports(t, repo, pkg))
					cache[pkg] = imports
				}
				for _, name := range imports {
					for _, prefix := range rule.forbidden {
						if name == prefix || strings.HasPrefix(name, prefix+"/") {
							chain := name
							for via := pkg; via != ""; via = parent[via] {
								chain = via + " -> " + chain
							}
							t.Errorf("forbidden dependency %s", chain)
							break
						}
					}
					if child, local := strings.CutPrefix(name, mod); local {
						if _, seen := parent[child]; !seen {
							parent[child] = pkg
							queue = append(queue, child)
						}
					}
				}
			}
		})
	}
}
