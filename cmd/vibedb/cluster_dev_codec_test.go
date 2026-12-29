//go:build !norepl

package main

import (
	"bytes"
	"testing"

	"github.com/thesyncim/vibejson"
)

func TestDevNestedManifestWireCompatibility(t *testing.T) {
	group := devPrepareManifest{Root: "/tmp/č<&>", MemberID: ^uint64(0), Table: "a\nb", Members: []devPrepareMember{}}
	for _, groups := range [][]devPrepareManifest{nil, {}, {{}, group}} {
		plan := devPrepareNodeManifest{Root: "tmp", Groups: groups}
		want, err := vibejson.Marshal(&plan)
		if err != nil {
			t.Fatal(err)
		}
		got, err := plan.encode()
		if err != nil || !bytes.Equal(got, want) {
			t.Fatalf("nested node plan changed canonical bytes: %v", err)
		}
	}
}

func checkDevWire[T any](t *testing.T, value T) {
	t.Helper()
	want, err := vibejson.Marshal(&value)
	if err != nil {
		t.Fatal(err)
	}
	got, err := marshalDevManifest(&value)
	if err != nil || !bytes.Equal(got, want) {
		t.Fatalf("noncanonical %T: %v\nwant %s\ngot %s", value, err, want, got)
	}
}

func TestDevGeneratedManifestWireCompatibility(t *testing.T) {
	const text = "é\t\n\x00<>&\u2028\u2029\"\\\xff"
	auth := newDevReadAuthority(true)
	plan := devPrepareNodeManifest{
		Root: text, Gateway: &devGatewayConfig{TableCatalogs: []string{text}},
		CatalogGenesis: &devCatalogGenesisConfig{PlanPath: text},
		Groups: []devPrepareManifest{{Root: text, ReadAuthority: auth, DevelopmentOnly: true, SchemaStatements: []string{text},
			Apply:   devPrepareApply{MaxBytes: -1 << 63, MaxSessions: ^uint64(0)},
			Members: []devPrepareMember{{MemberID: 1, StoreID: text}}}},
	}
	checkDevWire(t, plan)
	checkDevWire(t, *plan.Gateway)
	checkDevWire(t, *plan.CatalogGenesis)
	checkDevWire(t, plan.Groups[0])
	checkDevWire(t, devClusterManifest{Nodes: 3, PhysicalNodes: 6, NodeLog: true, ReadAuthority: auth,
		Members:       []devClusterMember{{Node: text, PhysicalNode: text, GroupRoot: text}},
		NodeManifests: []devPhysicalNode{{Groups: []string{"", text}}}})
	checkDevWire(t, devPolicy{Generation: 1, Principals: []devPrincipal{{Capabilities: []string{text}}}})
	checkDevWire(t, devTableInventory{NextPlacement: 3, Tables: []devTableProvision{{}, {Table: text, CreateTable: text, Stores: [3]string{"a", "b", text}, PrimaryKeys: []string{"id"}}}})
	checkDevWire(t, devCatalogGenesisPlan{CatalogPath: text, Format: 1})
	if _, err := marshalDevManifest(&devReplicaSplitSource{}); err == nil {
		t.Fatal("invalid SQL identity accepted")
	}
}
