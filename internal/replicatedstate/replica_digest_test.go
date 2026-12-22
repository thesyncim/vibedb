package replicatedstate

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"slices"
	"testing"

	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/store/durable"
)

// Replicas compare data-chain digests at one applied index, so a replica that
// did not apply the group's whole history must still hold a comparable chain.
// Promotion is the third such case: its replicas are seeded by rows that
// arrive in batches, and TestBootstrapIncrementalDigest pins that the seed
// depends only on the final rows.

func applyToBoth(t *testing.T, a, b *Machine, index uint64, command []byte) {
	t.Helper()
	before := a.Published().DataChainDigest
	x, err := a.ApplyNormal(normalMeta(index), command)
	if err != nil {
		t.Fatal(err)
	}
	y, err := b.ApplyNormal(normalMeta(index), command)
	if err != nil {
		t.Fatal(err)
	}
	if x.DataChainDigest == before {
		t.Fatalf("index %d changed nothing", index)
	}
	if x.Applied != index || y.Applied != index || x.DataChainDigest != y.DataChainDigest {
		t.Fatalf("index %d: digests %x at %d and %x at %d", index, x.DataChainDigest, x.Applied, y.DataChainDigest, y.Applied)
	}
}

func TestRebuiltReplicaChainStaysComparable(t *testing.T) {
	source, snapshot := snapshotArtifactFixture(t)
	artifact, manifest := writeSnapshotArtifactFixture(t, snapshot)
	dir := t.TempDir()
	system := systemTargetOf(createTargetAt(t, dir, "system", durable.Options{}).Table)
	user := createTargetAt(t, dir, "user", durable.Options{})
	stage, err := NewSnapshotArtifactStage(manifest, system, user, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := stage.Receive(bytes.NewReader(artifact), func([]byte) error { return nil }); err != nil {
		t.Fatal(err)
	}
	log, err := durable.NewTxnLog(dir, durable.TxnLogOptions{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = log.Close() })
	rebuilt, err := stage.OpenCandidate(source.bootstrap, log, machineOptionsFor(user))
	if err != nil {
		t.Fatal(err)
	}
	base, err := BuildSnapshotBase(manifest, source.bootstrap)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := rebuilt.InstallSnapshot(base); err != nil {
		t.Fatal(err)
	}
	at := source.machine.Published()
	if got := rebuilt.Published(); got.Applied != at.Applied || got.DataChainDigest != at.DataChainDigest {
		t.Fatalf("rebuilt replica at %d has %x, source at %d has %x", got.Applied, got.DataChainDigest, at.Applied, at.DataChainDigest)
	}
	for i := uint64(1); i <= 3; i++ {
		applyToBoth(t, source.machine, rebuilt, at.Applied+i, testCommand(source.binding, 7+i, replication.Mutation{
			Kind: replication.MutationPut, Key: []byte("key-02"), Value: fmt.Appendf(nil, `{"after":%d}`, i),
		}))
	}
}

// Every replica of a split child builds its image from its own copy of the
// parent, laid out in whatever order that copy has.
func TestSplitChildReplicasShareOneChain(t *testing.T) {
	source := newMachineFixture(t)
	binding := source.binding
	binding.GroupID[0] ^= 0x80
	rows := []string{"a", "b", "c", "d", "e"}
	child := func(rows []string) *Machine {
		dir := t.TempDir()
		system := createTargetAt(t, dir, "system", durable.Options{OpaqueValues: true})
		user := createTargetAt(t, dir, "user", durable.Options{})
		for _, key := range rows {
			if _, err := user.Table.Put([]byte(key), fmt.Appendf(nil, `{"id":%q}`, key)); err != nil {
				t.Fatal(err)
			}
		}
		log, err := durable.NewTxnLog(dir, durable.TxnLogOptions{})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = log.Close() })
		machine, _, _, err := InitializeStagedSnapshot(
			binding, testBootstrap(), system, UserTable{Name: "docs", Target: user}, log,
			stagedSnapshotMachineOptions(t, dir, user), StagedSnapshotCut{
				Applied: 9, Term: 2, EntryDigest: sha256.Sum256([]byte("split-cut")), CommitClock: hlc.Timestamp{WallTime: 1},
			}, SnapshotArtifactOptions{},
		)
		if err != nil {
			t.Fatal(err)
		}
		return machine
	}
	first := child(rows)
	slices.Reverse(rows)
	second := child(rows)
	if first.Published().DataChainDigest != second.Published().DataChainDigest {
		t.Fatal("children of one cut start from different digests")
	}
	if third := child(rows[1:]); third.Published().DataChainDigest == first.Published().DataChainDigest {
		t.Fatal("a child missing a row has the same digest")
	}
	open := commandValue(binding, 1)
	applySessionOpen(t, first, 10, open)
	applySessionOpen(t, second, 10, open)
	write := commandValue(binding, 1)
	write.ClientEpoch = 10
	applyToBoth(t, first, second, 11, encodeCommand(t, write))
}
