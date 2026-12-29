package buildgate

import (
	"go/parser"
	"go/token"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
)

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
	adapters := []string{"database/sql", "go.etcd.io/raft", "github.com/thesyncim/vibedb-cluster", mod + "sql/driver", mod + "pgwire"}
	storage := append(adapters, mod+"query", "github.com/thesyncim/vibedb-ext/sql", mod+"sql", "net/http")
	physical := append(storage, mod+"store", "encoding/json")
	// vibecodec/columnbatch lives in an external standalone module with zero
	// VibeDB imports and is therefore enforced structurally outside this module.
	for _, rule := range []struct {
		root      string
		forbidden []string
	}{
		{"pkg/storeio", physical},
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
