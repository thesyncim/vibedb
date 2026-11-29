package main

import (
	"errors"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftserve"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/shardservice"
)

// TestBindRF3ClosedTimestampsCoversEveryLaneAndTheNativeServer builds the
// same lane owners and native server the shipped serve path builds, binds them
// as it does, and proves one clock and one tracker reach every lane and the
// server. A group installed later (manifest reload, split child) is routed by
// the lane hash to one of these fixed lane owners, so it is covered too.
func TestBindRF3ClosedTimestampsCoversEveryLaneAndTheNativeServer(t *testing.T) {
	registry, err := raftserve.NewRegistry(rf3RegistryLimitsForGroups(1))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = registry.Close() })
	const laneCount = 4
	lanes, err := registry.NewExecutionLanes(laneCount, rf3HostLimitsForGroups(maxRF3ManifestGroups))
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
	if owners.ClosedTimestampEmissionBound() || owners.ClosedTimestampTracker() != nil {
		t.Fatal("unbound lanes already emit")
	}
	if err := bindRF3ClosedTimestamps(owners, server); err != nil {
		t.Fatal(err)
	}
	tracker := owners.ClosedTimestampTracker()
	if !owners.ClosedTimestampEmissionBound() || tracker == nil {
		t.Fatalf("lanes after binding: emitting=%t tracker=%p", owners.ClosedTimestampEmissionBound(), tracker)
	}
	if server.ClosedTimestampTracker() != tracker || server.HLCClock() == nil {
		t.Fatalf("server binding: tracker=%p (lanes %p) clock=%p", server.ClosedTimestampTracker(), tracker, server.HLCClock())
	}
	for seed := byte(1); seed <= 32; seed++ {
		group := raftmember.GroupKey{ClusterID: [16]byte{seed}, ClusterIncarnation: [16]byte{seed, 1},
			TopologyRecoveryEpoch: uint64(seed), ShardIncarnation: [16]byte{seed, 2}, GroupID: [16]byte{seed, 3}}
		if lane, err := lanes.Lane(group); err != nil || lane < 0 || lane >= laneCount {
			t.Fatalf("group %d routes to lane %d (%v) outside the bound fixed lanes", seed, lane, err)
		}
	}
	// No native listener: the lanes are still bound.
	if err := bindRF3ClosedTimestamps(owners, nil); err != nil {
		t.Fatal(err)
	}
	if err := bindRF3ClosedTimestamps(nil, server); !errors.Is(err, errRF3Serving) {
		t.Fatalf("nil owners err=%v", err)
	}
}

// TestServeRF3ConstructionBindsClosedTimestampsOnce pins the shipped wiring:
// the shared serve-rf3/serve-node construction calls the binding exactly once,
// after the native server exists and before the embedded gateway is prepared,
// and the embedded gateway mints cuts from that server's clock.
func TestServeRF3ConstructionBindsClosedTimestampsOnce(t *testing.T) {
	fileSet := token.NewFileSet()
	paths, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	bindCalls := 0
	var construction *ast.FuncDecl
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
		ast.Inspect(file, func(node ast.Node) bool {
			switch node := node.(type) {
			case *ast.CallExpr:
				if ident, ok := node.Fun.(*ast.Ident); ok && ident.Name == "bindRF3ClosedTimestamps" {
					bindCalls++
				}
			case *ast.FuncDecl:
				if node.Name.Name == "servePreparedRF3WithExecutionLanesAndGateway" {
					construction = node
				}
				if node.Name.Name == "prepareRF3EmbeddedGateway" {
					ast.Inspect(node, func(inner ast.Node) bool {
						if kv, ok := inner.(*ast.KeyValueExpr); ok {
							if key, ok := kv.Key.(*ast.Ident); ok && key.Name == "Clock" {
								call, ok := kv.Value.(*ast.CallExpr)
								selector, selected := callSelector(call, ok)
								gatewayClock = selected && selector == "server.HLCClock"
							}
						}
						return true
					})
				}
			}
			return true
		})
	}
	if bindCalls != 1 || construction == nil {
		t.Fatalf("bindRF3ClosedTimestamps calls=%d construction found=%t, want exactly one in the shared path", bindCalls, construction != nil)
	}
	position := map[string]token.Pos{}
	ast.Inspect(construction, func(node ast.Node) bool {
		call, ok := node.(*ast.CallExpr)
		if !ok {
			return true
		}
		name := ""
		switch fun := call.Fun.(type) {
		case *ast.Ident:
			name = fun.Name
		case *ast.SelectorExpr:
			name = fun.Sel.Name
		}
		if _, seen := position[name]; !seen {
			position[name] = call.Pos()
		}
		return true
	})
	server, bind, embedded := position["NewReplicatedServer"], position["bindRF3ClosedTimestamps"], position["prepareRF3EmbeddedGateway"]
	if !server.IsValid() || !bind.IsValid() || !embedded.IsValid() || !(server < bind && bind < embedded) {
		t.Fatalf("construction order server=%v bind=%v embedded=%v, want server < bind < embedded gateway", server, bind, embedded)
	}
	if !gatewayClock {
		t.Fatal("embedded gateway does not mint ReadStale cuts from the server's closed-timestamp clock")
	}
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
