package main

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/raftserve"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/shardservice"
)

func TestBindRF3ReadClockBindsTheNativeServer(t *testing.T) {
	registry, err := raftserve.NewRegistry(rf3RegistryLimitsForGroups(1))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = registry.Close() })
	lanes, err := registry.NewExecutionLanes(4, rf3HostLimitsForGroups(maxRF3ManifestGroups))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = lanes.Close() })
	owners, err := raftservice.NewExecutionOwners(raftservice.ExecutionOptions{
		Registry: registry, Lanes: lanes, Limits: rf3OwnerLimits(),
	})
	if err != nil {
		t.Fatal(err)
	}
	server, err := shardservice.NewReplicatedServer(owners, shardservice.DefaultReplicatedInFlightFrameBytes, rf3RequestTimeout)
	if err != nil {
		t.Fatal(err)
	}
	bindRF3ReadClock(server)
	if server.HLCClock() == nil || server.HLCClock().MaxOffset() != hlc.DefaultMaxOffset {
		t.Fatalf("server clock = %p", server.HLCClock())
	}
	// No native listener: nothing to bind.
	bindRF3ReadClock(nil)
}

// TestServeRF3ConstructionBindsReadClockOnce pins the shipped wiring:
// the shared serve-rf3/serve-node construction calls the binding exactly once,
// after the native server exists and before the embedded gateway is prepared,
// and the embedded gateway mints cuts from that server's clock.
func TestServeRF3ConstructionBindsReadClockOnce(t *testing.T) {
	fileSet := token.NewFileSet()
	paths, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	bindCalls := 0
	// Check call order within each lifecycle step. Declaration order across
	// files says nothing about when the server clock becomes available.
	required := map[string][]string{
		"servePreparedRF3WithExecutionLanesAndGateway": {"serve"},
		"rf3Startup.serve":           {"prepareGroups"},
		"rf3Startup.prepareGroups":   {"adopt"},
		"rf3PreparedNode.adopt":      {"assemble", "run"},
		"rf3Services.assemble":       {"openNative", "prepareGateway"},
		"rf3Services.openNative":     {"NewReplicatedServer", "bindRF3ReadClock"},
		"rf3Services.prepareGateway": {"prepareRF3EmbeddedGateway"},
	}
	var gatewayClock bool
	for _, path := range paths {
		if strings.HasSuffix(path, "_test.go") {
			continue
		}
		source, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		file, err := parser.ParseFile(fileSet, path, source, 0)
		if err != nil {
			t.Fatal(err)
		}
		for node := range ast.Preorder(file) {
			switch node := node.(type) {
			case *ast.CallExpr:
				if ident, ok := node.Fun.(*ast.Ident); ok && ident.Name == "bindRF3ReadClock" {
					bindCalls++
				}
			case *ast.FuncDecl:
				name := node.Name.Name
				if node.Recv != nil {
					ptr, ok := node.Recv.List[0].Type.(*ast.StarExpr)
					if !ok {
						continue
					}
					recv, ok := ptr.X.(*ast.Ident)
					if !ok {
						continue
					}
					name = recv.Name + "." + name
				}
				if want, ok := required[name]; ok {
					if got := rf3ConstructionCalls(node, want); !slices.Equal(got, want) {
						t.Errorf("%s calls %v, want %v in this order", name, got, want)
					}
					delete(required, name)
				}
				if name == "prepareRF3EmbeddedGateway" {
					for child := range ast.Preorder(node.Body) {
						kv, ok := child.(*ast.KeyValueExpr)
						if !ok {
							continue
						}
						if key, ok := kv.Key.(*ast.Ident); ok && key.Name == "Clock" {
							call, ok := kv.Value.(*ast.CallExpr)
							selector, selected := callSelector(call, ok)
							gatewayClock = selected && selector == "server.HLCClock"
						}
					}
				}
			}
		}
	}
	if bindCalls != 1 || len(required) != 0 {
		t.Fatalf("bindRF3ReadClock calls=%d, missing construction steps %v", bindCalls, required)
	}
	if !gatewayClock {
		t.Fatal("embedded gateway does not mint ReadStale cuts from the server's read clock")
	}
}

func rf3ConstructionCalls(fn *ast.FuncDecl, want []string) []string {
	var got []string
	for node := range ast.Preorder(fn.Body) {
		call, ok := node.(*ast.CallExpr)
		if !ok {
			continue
		}
		var name string
		switch fun := call.Fun.(type) {
		case *ast.Ident:
			name = fun.Name
		case *ast.SelectorExpr:
			name = fun.Sel.Name
		}
		if slices.Contains(want, name) {
			got = append(got, name)
		}
	}
	return got
}

func callSelector(call *ast.CallExpr, ok bool) (string, bool) {
	if !ok {
		return "", false
	}
	selector, ok := call.Fun.(*ast.SelectorExpr)
	if !ok {
		return "", false
	}
	receiver, ok := selector.X.(*ast.Ident)
	if !ok {
		return "", false
	}
	return receiver.Name + "." + selector.Sel.Name, true
}
