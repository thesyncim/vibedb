package gateway

import (
	"bytes"
	"testing"
)

func TestReplicatedSQLWorkspaceReleasesBorrowedBuffers(t *testing.T) {
	doc, key := []byte("doc"), []byte("key")
	docs := [][]byte{doc, doc}
	args := []any{doc}
	ws := replicatedSQLPlanWorkspace{
		argsBuf: args, insertDocArena: doc, insertDocBorrowed: true, insertDocs: docs[:1],
		insertReuse: insertBindBuffers{arena: key, docs: [][]byte{doc}},
		identities:  make([]replicatedSQLMutationIdentity, 0, 1025),
	}
	ws.planner.ws = &ws
	ws.planner.keyArena = key
	ws.boundWrites = []BoundWritePlan{{reuse: &ws.insertReuse}}
	if !ws.resetForPool() || ws.insertDocArena != nil || ws.insertReuse.arena != nil || ws.identities != nil {
		t.Fatal("workspace kept result buffers or an oversized identity slice")
	}
	if ws.planner.ws != nil || ws.planner.keyArena != nil {
		t.Fatal("workspace kept a live planner")
	}
	if args[0] != nil || docs[0] != nil || docs[1] != nil || ws.insertReuse.docs[0] != nil {
		t.Fatal("workspace kept an argument or document reference")
	}
	if string(doc) != "doc" || string(key) != "key" {
		t.Fatal("workspace reset modified a returned mutation")
	}
}

func TestParentLookupsClearShortenedBatches(t *testing.T) {
	keys := [][]byte{[]byte("first"), []byte("second")}
	s := requiredParentsScratch{
		groups: make([]uint64, 0, maxPooledParentRows+1),
		arena:  make([]byte, 0, maxPooledInsertBytes+1),
		list:   []requiredParentGroup{{keys: keys[:1]}},
	}
	s.reset()
	if s.groups != nil || s.arena != nil || keys[0] != nil || keys[1] != nil {
		t.Fatal("parent lookup retained peak capacity or borrowed keys")
	}
}

func TestMetricsPoolBoundsCounterRegistration(t *testing.T) {
	var m Metrics
	var slots [maxMetricsShards + 8]*metricsSlot
	for i := range slots {
		slots[i] = m.acquireShard()
		slots[i].routeSingle.Add(1)
	}
	for _, slot := range slots {
		m.pool.Put(slot)
	}
	if len(m.all) != maxMetricsShards || m.Snapshot().RouteSingle != uint64(len(slots)) {
		t.Fatalf("registered %d counter shards for %d routes", len(m.all), m.Snapshot().RouteSingle)
	}
}

func TestIdentifierFoldingAndReturningOffsets(t *testing.T) {
	const prefix = "INSERT INTO t VALUES ('ı', 'RETURNING') /* RETURNING */ "
	if got := findTopLevelKeyword(prefix+"rEtUrNiNg id", "RETURNING"); got != len(prefix) {
		t.Fatalf("RETURNING offset %d, want %d", got, len(prefix))
	}
	var buf [32]byte
	if !bytes.Equal(appendLowerIdent(buf[:0], "CAFÉ_ID"), []byte("café_id")) {
		t.Fatal("identifier folding lost non-ASCII characters")
	}
	if !validPromotionName("café_id") || validPromotionName("cafÉ_id") || validPromotionName("a\x00b") {
		t.Fatal("invalid promotion name classification")
	}
}
