package query

import (
	"fmt"
	"testing"

	"github.com/thesyncim/vibedb/store"
)

func TestRelationJoinBuildDimCacheSkipsGeneralHashesR2(t *testing.T) {
	st, err := PrepareStatement("SELECT a.n, b.n FROM entities a JOIN accounts b ON a.account_id = b.id")
	if err != nil {
		t.Fatal(err)
	}
	j := st.relationJoin()
	if j == nil {
		t.Fatal("expected relationJoin plan")
	}

	var leftBatch, rightBatch store.ScanBatch
	for i := range 8 {
		if _, err := leftBatch.Append([]byte(fmt.Sprintf(`{"n":%d,"account_id":%d}`, i, i))); err != nil {
			t.Fatal(err)
		}
		if _, err := rightBatch.Append([]byte(fmt.Sprintf(`{"id":%d,"n":%d}`, i, i*10))); err != nil {
			t.Fatal(err)
		}
	}
	leftSnap := leftBatch.Snapshot()
	rightSnap := rightBatch.Snapshot()
	var chunk *store.Chunk
	rightSnap.EachChunk(func(_ uint32, c *store.Chunk) bool {
		chunk = c
		return false
	})
	if chunk == nil {
		t.Fatal("expected non-nil chunk")
	}

	leftStmt, err := PrepareStatement("SELECT * FROM entities")
	if err != nil {
		t.Fatal(err)
	}
	rightStmt, err := PrepareStatement("SELECT * FROM accounts")
	if err != nil {
		t.Fatal(err)
	}
	var leftExec, rightExec Exec
	defer leftExec.Release()
	defer rightExec.Release()
	leftCur, err := leftStmt.RunInto(&leftExec, FromSnapshot(leftSnap), nil)
	if err != nil {
		t.Fatal(err)
	}
	rightCur, err := rightStmt.RunInto(&rightExec, FromSnapshot(rightSnap), nil)
	if err != nil {
		t.Fatal(err)
	}

	var frame statementFrame
	frame.intermediate.limit = 1 << 20
	if _, err := j.operands[0].spool.materialize(leftCur, 1, &frame, nil, "entities"); err != nil {
		t.Fatal(err)
	}
	if _, err := j.operands[1].spool.materialize(rightCur, 1, &frame, nil, "accounts"); err != nil {
		t.Fatal(err)
	}
	j.operands[1].dimValid = true
	j.operands[1].dimChunk = chunk
	j.operands[1].dimGen = 777
	j.operands[1].dimLen = 8
	defer func() {
		j.operands[0].spool.release()
		j.operands[1].spool.release()
	}()

	// Ensure buckets starts empty so a fallthrough into buildGeneralHashes is observable.
	j.buckets = nil
	stage := &j.stages[0]
	if _, err := j.prepareStageWorkspace(stage, &j.operands[0].spool, &j.operands[1].spool, 8, true, -1, nil, nil); err != nil {
		t.Fatal(err)
	}
	if !j.buildIntOnly {
		t.Fatal("expected buildIntOnly=true")
	}
	if j.pinnedBuild == nil {
		t.Fatal("expected pinnedBuild to be populated on dim cache build")
	}
	if len(j.buckets) != 0 {
		t.Fatalf("dim cache build fell through into buildGeneralHashes: len(j.buckets)=%d", len(j.buckets))
	}
}
