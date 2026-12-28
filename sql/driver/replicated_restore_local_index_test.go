//go:build !norepl

package driver

import (
	"bytes"
	"context"
	"crypto/sha256"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/store/durable"
)

// TestReplicatedRestoreRebuildsLocalExactIndexes proves restore never copies
// a local exact index: the destination's local index is rebuilt by the
// ordinary durable writes that materialize restored rows, so every index
// posting is implied by a restored row and every restored row is indexed.
func TestReplicatedRestoreRebuildsLocalExactIndexes(t *testing.T) {
	source, sourceIdentity := openRestoreIndexedRoot(t, "restore-local-source", 9, 1)
	defer source.Close()
	bootstrap := snapshotStageBootstrap()
	apply, _, err := source.OpenReplicatedApply(sourceIdentity, bootstrap, testReplicatedApplyOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer apply.Close()
	if _, err = apply.InstallSnapshot(bootstrap); err != nil {
		t.Fatal(err)
	}
	epoch := applyReplicatedApplySessionOpen(t, apply, sourceIdentity, 2)
	var mutations []replication.Mutation
	documents := map[string][]byte{}
	for i := range 6 {
		// Two rows share each email so the non-unique posting lists matter.
		document := fmt.Appendf(nil, `{"email":"user-%d@example","id":"doc-%d"}`, i/2, i)
		key := testReplicatedApplyKey(t, source, document)
		documents[string(key)] = document
		mutations = append(mutations, replication.Mutation{Kind: replication.MutationPut, Key: key, Value: document})
	}
	value := testReplicatedApplyCommandValue(sourceIdentity, epoch, 2, nil)
	value.Fingerprint = sha256.Sum256([]byte("restore-local-index-source"))
	value.Batches = []replication.RelationMutationBatch{{Relation: 1, Mutations: mutations}}
	command, err := replication.AppendCommand(nil, value)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = apply.ApplyNormal(testReplicatedApplyMeta(3), command); err != nil {
		t.Fatal(err)
	}
	if got := completionResultCode(t, apply, command); got != replicatedstate.ResultApplied {
		t.Fatalf("source result = %d", got)
	}
	cut, err := apply.SnapshotArtifactCut()
	if err != nil {
		t.Fatal(err)
	}
	var artifact bytes.Buffer
	manifest, writeErr := replicatedstate.WriteSnapshotArtifact(&artifact, cut, replicatedstate.SnapshotArtifactOptions{})
	if err = cut.Close(); writeErr != nil || err != nil {
		t.Fatalf("artifact write=%v close=%v", writeErr, err)
	}

	targetPath, target, targetIdentity := openRestoreIndexedRootAt(t, "restore-local-target", 77, 2)
	stage, _, err := target.OpenReplicatedRestoreStage(targetIdentity, manifest, nil, testReplicatedApplyOptions())
	if err != nil {
		t.Fatal(err)
	}
	if _, err = stage.Receive(bytes.NewReader(artifact.Bytes()), func([]byte) error { return nil }); err != nil {
		t.Fatal(err)
	}
	activation, err := stage.Activate(restoreBootstrap(77),
		replicatedstate.StagedSnapshotCut{Applied: 2, Term: 1, EntryDigest: sha256.Sum256([]byte("restore-local-cut"))},
		replicatedstate.SnapshotArtifactOptions{})
	if err != nil {
		t.Fatal(err)
	}
	core := target.connector.db
	core.mu.RLock()
	collection := core.tables.get("docs").collection
	core.mu.RUnlock()
	// Row scan: the restored primary image is exactly the source documents.
	scanned := 0
	if err = collection.RangeRawCurrent(func(key, value []byte) error {
		if want, ok := documents[string(key)]; !ok || !bytes.Equal(value, want) {
			return fmt.Errorf("restored row %q = %s", key, value)
		}
		scanned++
		return nil
	}); err != nil || scanned != len(documents) {
		t.Fatalf("row scan rows=%d err=%v", scanned, err)
	}
	if err = activation.Apply.Close(); err != nil {
		t.Fatal(err)
	}
	if err = stage.Close(); err != nil {
		t.Fatal(err)
	}
	if err = target.Close(); err != nil {
		t.Fatal(err)
	}
	// Index probe: the offline verifier admits every exact-index posting against
	// the rows it implies and refuses any missing or stale posting.
	checked := 0
	if err = filepath.WalkDir(filepath.Dir(targetPath), func(path string, entry os.DirEntry, walkErr error) error {
		if walkErr != nil || !entry.Type().IsRegular() {
			return walkErr
		}
		file, err := os.Open(path)
		if err != nil {
			return err
		}
		report, verifyErr := durable.Verify(file)
		closeErr := file.Close()
		if verifyErr != nil || closeErr != nil || report.RootSlot < 0 || report.IndexCheck == "" {
			return nil // not an indexed store file
		}
		if !report.OK() || report.IndexCheck != "checked" || report.IndexRowTerms != int64(len(documents)) ||
			report.IndexPostings != report.IndexRowTerms {
			t.Fatalf("%s: restored local index disagrees with rows: %+v", path, report)
		}
		checked++
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if checked != 1 {
		t.Fatal("no restored store carried the local exact index")
	}
}

func openRestoreIndexedRoot(t *testing.T, name string, member uint64, groupByte byte) (*Database, ReplicatedShardStoreIdentity) {
	t.Helper()
	_, database, identity := openRestoreIndexedRootAt(t, name, member, groupByte)
	return database, identity
}

func openRestoreIndexedRootAt(t *testing.T, name string, member uint64, groupByte byte) (string, *Database, ReplicatedShardStoreIdentity) {
	t.Helper()
	path, database, binding, _ := prepareReplicatedTestRoot(t, name, false)
	binding.MemberID = member
	binding.StoreID[0] = byte(member)
	binding.GroupID[0] = groupByte
	session, err := database.NewSession(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if err = testRuntimeExec(session, `CREATE INDEX by_email ON docs (email)`, nil); err != nil {
		t.Fatal(err)
	}
	if err = session.Close(); err != nil {
		t.Fatal(err)
	}
	return path, database, requireReplicatedShardStoreBind(t, database, binding, "docs")
}
