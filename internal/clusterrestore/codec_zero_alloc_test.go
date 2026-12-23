package clusterrestore

import (
	"crypto/sha256"
	"testing"

	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/rafttransport"
)

func TestRestoreCodecsZeroAllocsWarm(t *testing.T) {
	var op [32]byte
	var cat [32]byte
	var grpD, polD, catD [32]byte
	var store [16]byte
	var node rafttransport.NodeID
	var grpKey raftmember.GroupKey
	var grpBytes [72]byte
	op[0], cat[0], grpD[0], polD[0], catD[0], store[0], node[0] = 1, 2, 3, 4, 5, 6, 7
	grpKey.ClusterID[0] = 8
	grpKey.ClusterIncarnation[0] = 9
	grpKey.TopologyRecoveryEpoch = 1
	grpKey.ShardIncarnation[0] = 10
	grpKey.GroupID[0] = 11
	appendGroupKey(grpBytes[:], grpKey)

	witness := CatalogWitness{
		Operation:           op,
		CatalogGroup:        grpBytes,
		GroupsDigest:        grpD,
		TargetPolicyDigest:  polD,
		TargetCatalogDigest: catD,
		CatalogDigest:       cat,
	}
	catBuf := make([]byte, 0, catalogActivationBytes)
	catBuf, err := AppendCatalogActivation(catBuf[:0], witness)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := OpenCatalogActivation(catBuf); err != nil {
		t.Fatal(err)
	}
	if allocs := testing.AllocsPerRun(200, func() {
		var e error
		catBuf, e = AppendCatalogActivation(catBuf[:0], witness)
		if e != nil {
			t.Fatal(e)
		}
		if _, e = OpenCatalogActivation(catBuf); e != nil {
			t.Fatal(e)
		}
	}); allocs != 0 {
		t.Fatalf("CatalogActivation round-trip allocs=%v, want 0", allocs)
	}

	grant := ServingGrant{
		operation:       op,
		catalog:         cat,
		group:           grpKey,
		member:          1,
		node:            node,
		store:           store,
		nodeIncarnation: 1,
	}
	gBuf := make([]byte, 0, ServingGrantBytes)
	gBuf, err = AppendServingGrant(gBuf[:0], grant)
	if err != nil {
		t.Fatal(err)
	}
	grant.digest = [sha256.Size]byte(gBuf[len(gBuf)-sha256.Size:])
	if _, err := OpenServingGrant(gBuf); err != nil {
		t.Fatal(err)
	}
	if allocs := testing.AllocsPerRun(200, func() {
		var e error
		gBuf, e = AppendServingGrant(gBuf[:0], grant)
		if e != nil {
			t.Fatal(e)
		}
		if _, e = OpenServingGrant(gBuf); e != nil {
			t.Fatal(e)
		}
		if _, e = grant.ForObservedIncarnation(2); e != nil {
			t.Fatal(e)
		}
	}); allocs != 0 {
		t.Fatalf("ServingGrant round-trip allocs=%v, want 0", allocs)
	}

	permit := ServingPermit{Operation: op, CatalogWitness: cat, Groups: 1}
	pBuf := make([]byte, 0, 128)
	pBuf = appendServingPermit(pBuf[:0], permit)
	if _, err := OpenServingPermit(pBuf); err != nil {
		t.Fatal(err)
	}
	if allocs := testing.AllocsPerRun(200, func() {
		pBuf = appendServingPermit(pBuf[:0], permit)
		if _, e := OpenServingPermit(pBuf); e != nil {
			t.Fatal(e)
		}
	}); allocs != 0 {
		t.Fatalf("ServingPermit round-trip allocs=%v, want 0", allocs)
	}

	prog := activationProgress{
		Operation: op,
		Roots:     []RootWitness{{TargetGroup: grpBytes, SnapshotIndex: 7, SnapshotTerm: 2}},
		Catalog:   cat,
	}
	prBuf := make([]byte, 0, 512)
	if allocs := testing.AllocsPerRun(200, func() {
		prBuf = appendProgress(prBuf[:0], prog)
	}); allocs != 0 {
		t.Fatalf("appendProgress allocs=%v, want 0", allocs)
	}

	// Verify sorted binary-search lookupReplicas path (>16 groups).
	entries := make([]servingAuthorityEntry, 0, 24)
	groups := make([]raftmember.GroupKey, 0, 24)
	for i := 23; i >= 0; i-- {
		gk := grpKey
		gk.GroupID[1] = byte(i + 1)
		groups = append(groups, gk)
		var reps [3]ReplicaIdentity
		reps[0] = ReplicaIdentity{Member: 1, Node: node, Store: store, NodeIncarnation: uint64(i + 1)}
		entries = append(entries, servingAuthorityEntry{group: gk, replicas: reps})
	}
	for i := 1; i < len(entries); i++ {
		cur := entries[i]
		j := i - 1
		for j >= 0 && compareGroupKey(entries[j].group, cur.group) > 0 {
			entries[j+1] = entries[j]
			j--
		}
		entries[j+1] = cur
	}
	auth := &ServingAuthority{operation: op, catalog: cat, groups: groups, entries: entries}
	for i := range 24 {
		gk := grpKey
		gk.GroupID[1] = byte(i + 1)
		if !auth.AllowsReplica(gk, 1, store, uint64(i+1)) {
			t.Fatalf("expected AllowsReplica true for group %d", i+1)
		}
	}
	gkMissing := grpKey
	gkMissing.GroupID[1] = 250
	if auth.AllowsReplica(gkMissing, 1, store, 1) {
		t.Fatal("expected missing group rejected")
	}
	if allocs := testing.AllocsPerRun(200, func() {
		if !auth.AllowsReplica(groups[0], 1, store, 24) {
			t.Fatal("expected allowed")
		}
		if _, e := auth.Grant(groups[0], 1); e != nil {
			t.Fatal(e)
		}
	}); allocs != 0 {
		t.Fatalf("ServingAuthority AllowsReplica+Grant allocs=%v, want 0", allocs)
	}
}
