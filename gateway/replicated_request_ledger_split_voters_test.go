package gateway

import (
	"errors"
	"testing"

	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftstore"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/storeio"
)

func testLedgerMember(t testing.TB) (*RequestLedgerSplitVoters, RequestLedgerSplit, ledgerTransfer, string, raftstore.Key, [32]byte) {
	t.Helper()
	base, p := splitLedgerFixture(t)
	tr, err := p.prepare(base)
	if err != nil {
		t.Fatal(err)
	}
	v := &RequestLedgerSplitVoters{CapacityBytes: 64 << 20, CleanupReserveBytes: 8 << 20}
	key := raftstore.Key{ID: "test-split", Wrapped: []byte("wrapped-test-key")}
	for i := range key.Material {
		key.Material[i] = byte(i + 1)
	}
	secret := [32]byte{0x42}
	dir := t.TempDir()
	var fresh ledgerPrivateVoter
	err = v.openMember(t.Context(), dir, p.Left.Route, 0, tr.bindings[1], ledgerStateRange(p.Left), key, secret, true, &fresh)
	err = errors.Join(err, fresh.close())
	if errors.Is(err, storeio.ErrStrictAllocationUnsupported) {
		t.Skip(err)
	}
	if err != nil {
		t.Fatal(err)
	}
	return v, p, tr, dir, key, secret
}

func TestRequestLedgerSplitVoterReopen(t *testing.T) {
	v, p, tr, dir, key, secret := testLedgerMember(t)
	var reopened ledgerPrivateVoter
	defer reopened.close()
	if err := v.openMember(t.Context(), dir, p.Left.Route, 0, tr.bindings[1], ledgerStateRange(p.Left), key, secret, false, &reopened); err != nil {
		t.Fatal(err)
	}
	usage, err := reopened.machine.RequestLedgerUsage()
	if err != nil || usage.Range != ledgerStateRange(p.Left) || reopened.machine.Applied() != 1 {
		t.Fatal("incorrect voter", err)
	}
	reopened.runtime, err = raftmember.AdoptPipelinedStagedRuntime(reopened.wal, reopened.db, reopened.apply, 1)
	if err != nil {
		t.Fatal(err)
	}
	secret[0]++
	if _, err = readLedgerVoter(dir, secret); err == nil {
		t.Fatal("accepted rebound identity")
	}
}

func BenchmarkRequestLedgerSplitVoterReopen(b *testing.B) {
	v, p, tr, dir, key, secret := testLedgerMember(b)
	b.ReportAllocs()
	for b.Loop() {
		var reopened ledgerPrivateVoter
		err := v.openMember(b.Context(), dir, p.Left.Route, 0, tr.bindings[1], ledgerStateRange(p.Left), key, secret, false, &reopened)
		if err = errors.Join(err, reopened.close()); err != nil {
			b.Fatal(err)
		}
	}
}

func TestRequestLedgerSplitVoterMissingAfterFreeze(t *testing.T) {
	base, p := splitLedgerFixture(t)
	tr, err := p.prepare(base)
	if err != nil {
		t.Fatal(err)
	}
	c := &RequestLedgerSplitController{Workspace: &RequestLedgerSplitWorkspace{Directory: t.TempDir()}, Journal: &replicatedstate.RequestLedgerSplitJournal{Left: tr.bindings[1]}}
	var v RequestLedgerSplitVoters
	var member ledgerPrivateVoter
	if err = v.provision(t.Context(), c, 0, 0, p.Left, true, &member); !errors.Is(err, ErrReplicatedCatalogConflict) {
		t.Fatal(err)
	}
}

func TestRequestLedgerSplitVoterProvisionResume(t *testing.T) {
	v, p, tr, dir, key, secret := testLedgerMember(t)
	var seed ledgerPrivateVoter
	if err := v.openMember(t.Context(), dir, p.Left.Route, 0, tr.bindings[1], ledgerStateRange(p.Left), key, secret, false, &seed); err != nil {
		t.Fatal(err)
	}
	digest, err := seed.machine.RelationManifestDigest()
	if err = errors.Join(err, seed.close()); err != nil {
		t.Fatal(err)
	}
	// The catalog fixture carries a synthetic manifest, replace it with
	// the portable digest of the actual request ledger schema.
	p.Left.Route.Command.RelationManifestDigest = digest
	v.Keys[0][0] = key
	c := &RequestLedgerSplitController{Workspace: &RequestLedgerSplitWorkspace{Directory: t.TempDir(), Key: secret}, Journal: &replicatedstate.RequestLedgerSplitJournal{Left: tr.bindings[1]}}
	for _, frozen := range []bool{false, true} {
		var m ledgerPrivateVoter
		err = v.provision(t.Context(), c, 0, 0, p.Left, frozen, &m)
		if err == nil {
			m.runtime, err = raftmember.AdoptPipelinedStagedRuntime(m.wal, m.db, m.apply, 1)
		}
		if err = errors.Join(err, m.close()); err != nil {
			t.Fatalf("frozen %v: %v", frozen, err)
		}
	}
}
