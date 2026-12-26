package featurestate

import (
	"go/ast"
	"go/build/constraint"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
)

// workflowName matches a workflow file named in ledger or readiness text.
var workflowName = regexp.MustCompile(`[A-Za-z0-9_-]+\.yml`)

// workflowTriggers returns the event names under a workflow's top-level `on:`
// block. Every workflow in this repository uses the block form.
func workflowTriggers(source string) []string {
	var triggers []string
	inOn := false
	for _, line := range strings.Split(source, "\n") {
		switch {
		case line == "on:":
			inOn = true
		case inOn && line != "" && !strings.HasPrefix(line, " "):
			return triggers
		case inOn && strings.HasPrefix(line, "  ") && !strings.HasPrefix(line, "   "):
			name, _, _ := strings.Cut(strings.TrimSpace(line), ":")
			triggers = append(triggers, name)
		}
	}
	return triggers
}

// ciText is every workflow and CI script: the only places an environment
// variable or build tag can be set for a CI run.
func ciText(t *testing.T, root string) string {
	t.Helper()
	var text strings.Builder
	for _, pattern := range []string{".github/workflows/*.yml", "scripts/ci/*"} {
		paths, err := filepath.Glob(filepath.Join(root, pattern))
		if err != nil {
			t.Fatal(err)
		}
		for _, path := range paths {
			if info, err := os.Stat(path); err == nil && info.IsDir() {
				continue
			}
			contents, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			text.Write(contents)
			text.WriteByte('\n')
		}
	}
	return text.String()
}

// TestCitedWorkflowsRunOnPullRequestOrPush fails when a ledger row or the
// deployment-readiness table names a workflow file that does not exist or
// that only runs manually or on a schedule: such a workflow gates nothing.
func TestCitedWorkflowsRunOnPullRequestOrPush(t *testing.T) {
	root := repositoryRoot(t)
	cited := make(map[string]string)
	for _, feature := range Distributed {
		for _, stage := range []Stage{feature.Primitive, feature.Integrated, feature.Shipped, feature.Qualification} {
			for _, name := range workflowName.FindAllString(stage.Contract, -1) {
				cited[name] = feature.Name
			}
		}
	}
	readiness, err := os.ReadFile(filepath.Join(root, "docs", "operations", "production-readiness.md"))
	if err != nil {
		t.Fatal(err)
	}
	for _, line := range strings.Split(string(readiness), "\n") {
		if strings.HasPrefix(line, "| ") {
			for _, name := range workflowName.FindAllString(line, -1) {
				cited[name] = "docs/operations/production-readiness.md"
			}
		}
	}
	if len(cited) == 0 {
		t.Fatal("no workflow citations found; the readiness table format changed")
	}
	for name, citer := range cited {
		contents, err := os.ReadFile(filepath.Join(root, ".github", "workflows", name))
		if err != nil {
			t.Errorf("%s cites workflow %s: %v", citer, name, err)
			continue
		}
		triggers := workflowTriggers(string(contents))
		if !slices.Contains(triggers, "pull_request") && !slices.Contains(triggers, "push") {
			t.Errorf("%s cites workflow %s, which runs only on %v", citer, name, triggers)
		}
	}
}

// ciTargets are the GOOS/GOARCH pairs CI runs tests on (Linux amd64 and
// arm64, macOS arm64).
var ciTargets = [][2]string{{"linux", "amd64"}, {"linux", "arm64"}, {"darwin", "arm64"}}

// ciSetsTag reports whether a workflow or CI script passes tag: `-tags`
// naming it, `-race` for race, or GOEXPERIMENT naming it for goexperiment.*.
func ciSetsTag(ci, tag string) bool {
	switch {
	case tag == "race":
		return strings.Contains(ci, "-race")
	case strings.HasPrefix(tag, "goexperiment."):
		return regexp.MustCompile(`GOEXPERIMENT[=:] *['"]?` + regexp.QuoteMeta(strings.TrimPrefix(tag, "goexperiment."))).MatchString(ci)
	default:
		return regexp.MustCompile(`-tags[= ]['"]?[^\s'"]*\b` + regexp.QuoteMeta(tag) + `\b`).MatchString(ci)
	}
}

// buildableInCI reports whether expression is satisfied on some CI target
// with only the tags CI sets. A negated or alternative tag is handled by
// evaluation, not by name.
func buildableInCI(expression constraint.Expr, ci string) bool {
	for _, target := range ciTargets {
		if expression.Eval(func(tag string) bool {
			switch tag {
			case target[0], target[1], "unix", "gc", "cgo":
				return true
			}
			return ciSetsTag(ci, tag)
		}) {
			return true
		}
	}
	return false
}

// getenvName returns NAME when expression is exactly os.Getenv("NAME").
func getenvName(expression ast.Expr) (string, bool) {
	call, ok := expression.(*ast.CallExpr)
	if !ok || len(call.Args) != 1 {
		return "", false
	}
	selector, ok := call.Fun.(*ast.SelectorExpr)
	if !ok || selector.Sel.Name != "Getenv" {
		return "", false
	}
	if receiver, ok := selector.X.(*ast.Ident); !ok || receiver.Name != "os" {
		return "", false
	}
	literal, ok := call.Args[0].(*ast.BasicLit)
	if !ok || literal.Kind != token.STRING {
		return "", false
	}
	name, err := strconv.Unquote(literal.Value)
	return name, err == nil
}

// skipEnvironmentGates returns every NAME such that the function contains
// `if os.Getenv("NAME") == "" { ...Skip... }` or
// `if os.Getenv("NAME") != "<value>" { ...Skip... }`: the test skips unless
// NAME is set. A skip when NAME is set (a helper-process guard), any other
// condition shape, and a skip inside a called helper are not seen.
func skipEnvironmentGates(function *ast.FuncDecl) []string {
	var gates []string
	ast.Inspect(function.Body, func(node ast.Node) bool {
		statement, ok := node.(*ast.IfStmt)
		if !ok {
			return true
		}
		skips := false
		ast.Inspect(statement.Body, func(node ast.Node) bool {
			if call, ok := node.(*ast.CallExpr); ok {
				if selector, ok := call.Fun.(*ast.SelectorExpr); ok &&
					strings.HasPrefix(selector.Sel.Name, "Skip") {
					skips = true
				}
			}
			return !skips
		})
		if !skips {
			return true
		}
		comparison, ok := statement.Cond.(*ast.BinaryExpr)
		if !ok {
			return true
		}
		name, ok := getenvName(comparison.X)
		if !ok {
			return true
		}
		literal, ok := comparison.Y.(*ast.BasicLit)
		if !ok || literal.Kind != token.STRING {
			return true
		}
		value, err := strconv.Unquote(literal.Value)
		if err != nil {
			return true
		}
		if comparison.Op == token.EQL && value == "" || comparison.Op == token.NEQ && value != "" {
			gates = append(gates, name)
		}
		return true
	})
	return gates
}

func TestSkipEnvironmentGatesAndTriggersAreExact(t *testing.T) {
	source := `package gate
func TestGate(t *testing.T) {
	if os.Getenv("UNSET_SKIPS") == "" { t.Skip("x") }
	if os.Getenv("VALUE_SKIPS") != "1" { t.Skipf("x") }
	if os.Getenv("HELPER_GUARD") != "" { t.Skip("x") }
	if os.Getenv("NO_SKIP") == "" { t.Log("x") }
}`
	file, err := parser.ParseFile(token.NewFileSet(), "gate_test.go", source, 0)
	if err != nil {
		t.Fatal(err)
	}
	got := skipEnvironmentGates(file.Decls[0].(*ast.FuncDecl))
	if !slices.Equal(got, []string{"UNSET_SKIPS", "VALUE_SKIPS"}) {
		t.Fatalf("gates=%v", got)
	}
	triggers := workflowTriggers("name: x\n\non:\n  pull_request:\n  push:\n    branches: [main]\n  workflow_dispatch:\n\njobs:\n  a:\n")
	if !slices.Equal(triggers, []string{"pull_request", "push", "workflow_dispatch"}) {
		t.Fatalf("triggers=%v", triggers)
	}
	manual := workflowTriggers("on:\n  workflow_dispatch:\n  schedule:\n    - cron: '0 3 * * *'\njobs:\n")
	if !slices.Equal(manual, []string{"workflow_dispatch", "schedule"}) {
		t.Fatalf("manual workflow triggers=%v", manual)
	}
	ci := "run: go test -tags 'e2e chaos' ./...\nrun: go test -race ./x\nGOEXPERIMENT: simd\n"
	for line, want := range map[string]bool{
		"//go:build linux":                  true,
		"//go:build darwin || linux":        true,
		"//go:build windows":                false,
		"//go:build darwin && amd64":        false,
		"//go:build linux && e2e":           true,
		"//go:build linux && soak":          false,
		"//go:build !soak":                  true,
		"//go:build race":                   true,
		"//go:build goexperiment.simd":      true,
		"//go:build goexperiment.arenas":    false,
		"//go:build linux && (soak || e2e)": true,
	} {
		expression, err := constraint.Parse(line)
		if err != nil {
			t.Fatal(err)
		}
		if got := buildableInCI(expression, ci); got != want {
			t.Fatalf("%s buildable=%v want %v", line, got, want)
		}
	}
}

// TestCitedTestsAreReachableInCI fails when a cited test function sits behind
// a build tag or a skipping environment gate that no workflow or CI script
// names, so CI can never run it.
func TestCitedTestsAreReachableInCI(t *testing.T) {
	root := repositoryRoot(t)
	ci := ciText(t, root)
	for _, feature := range Distributed {
		for _, stage := range []Stage{feature.Primitive, feature.Integrated, feature.Shipped, feature.Qualification} {
			for _, evidence := range stage.Evidence {
				if !strings.HasSuffix(evidence.Path, "_test.go") || !strings.HasPrefix(evidence.Symbol, "Test") {
					continue
				}
				file, err := parser.ParseFile(token.NewFileSet(), filepath.Join(root, evidence.Path), nil, parser.ParseComments)
				if err != nil {
					t.Fatal(err)
				}
				for _, group := range file.Comments {
					if group.Pos() > file.Package {
						break
					}
					for _, comment := range group.List {
						expression, err := constraint.Parse(comment.Text)
						if err != nil {
							continue
						}
						if !buildableInCI(expression, ci) {
							t.Errorf("%s cites %s.%s behind build constraint %q, which no CI target and tag set satisfies",
								feature.Name, evidence.Path, evidence.Symbol, comment.Text)
						}
					}
				}
				for _, declaration := range file.Decls {
					function, ok := declaration.(*ast.FuncDecl)
					if !ok || function.Recv != nil || function.Name.Name != evidence.Symbol || function.Body == nil {
						continue
					}
					for _, name := range skipEnvironmentGates(function) {
						if !strings.Contains(ci, name) {
							t.Errorf("%s cites %s.%s, which skips unless %s is set; no workflow or CI script sets it",
								feature.Name, evidence.Path, evidence.Symbol, name)
						}
					}
				}
			}
		}
	}
}
