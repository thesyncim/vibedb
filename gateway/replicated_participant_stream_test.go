package gateway

import (
	"context"
	"fmt"
	"reflect"
	"testing"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
)

func TestSpilledPageCodecRoundTrip(t *testing.T) {
	page := []replication.RelationMutationBatch{
		{Relation: 3, Mutations: []replication.Mutation{
			{Kind: replication.MutationPut, Key: []byte("a"), Value: []byte(`{"n":1}`)},
			{Kind: replication.MutationPutAbsent, Key: []byte("b"), Value: []byte(`{}`)},
		}},
		{Relation: 9, Mutations: []replication.Mutation{
			{Kind: replication.MutationPutDigestEqual, Key: []byte("c"), Value: []byte("v"),
				ExpectedValueLength: 7, ExpectedValueDigest: replication.Digest{1, 2, 3}},
		}},
	}
	got, err := openPage(appendPage(nil, page))
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, page) {
		t.Fatalf("round trip = %+v, want %+v", got, page)
	}
	encoded := appendPage(nil, page)
	if _, err := openPage(encoded[:len(encoded)-1]); err == nil {
		t.Fatal("truncated page decoded")
	}
}

func TestBucketSetScopesAreExactRuns(t *testing.T) {
	var b bucketSet
	if err := b.addScopes(8, []distributedtxn.IntentScope{{Start: 3, End: 4}, {Start: 4, End: 6}, {Start: 200, End: 201}}); err != nil {
		t.Fatal(err)
	}
	if err := b.addScopes(8, []distributedtxn.IntentScope{{Start: 63, End: 65}}); err != nil {
		t.Fatal(err)
	}
	want := []distributedtxn.IntentScope{{Start: 3, End: 6}, {Start: 63, End: 65}, {Start: 200, End: 201}}
	if got := b.scopes(); !reflect.DeepEqual(got, want) {
		t.Fatalf("scopes = %v, want %v", got, want)
	}
	if err := b.addScopes(9, []distributedtxn.IntentScope{{Start: 1, End: 2}}); err == nil {
		t.Fatal("mixed bucket bits accepted")
	}
}

// TestTxnReadLogSpillsPastItsBound fills a read log past the spill bound and
// checks every observation, the locked set and a borrowed clone survive.
func TestTxnReadLogSpillsPastItsBound(t *testing.T) {
	log := acquireTxnReadLog()
	log.scratchDir = t.TempDir()
	n := txnReadLogSpillEntries + 1000
	for i := 0; i < n; i++ {
		key := []byte(fmt.Sprintf("key-%07d", i))
		if i%3 == 0 {
			log.record(key, false, nil, replicatedKeyKindString, 1)
		} else {
			log.record(key, true, key, replicatedKeyKindNumber, 1)
		}
	}
	if log.spill == nil {
		t.Fatal("log did not spill")
	}
	if log.len() != n {
		t.Fatalf("len = %d, want %d", log.len(), n)
	}
	log.recordLockedPreimage([]byte("key-0000004"), true, []byte("locked"), replicatedKeyKindUnknown, 2)
	log.recordLockedPreimage([]byte("extra"), false, nil, replicatedKeyKindString, 2)
	for i := 0; i < n; i += 997 {
		key := []byte(fmt.Sprintf("key-%07d", i))
		obs, ok := log.lookup(key)
		if !ok {
			t.Fatalf("lost %s", key)
		}
		switch {
		case i == 4:
			if !obs.matches(true, []byte("locked")) || !obs.locked || obs.scalarKind != replicatedKeyKindNumber {
				t.Fatalf("locked preimage = %+v", obs)
			}
		case i%3 == 0:
			if !obs.matches(false, nil) || obs.scalarKind != replicatedKeyKindString {
				t.Fatalf("%s = %+v", key, obs)
			}
		default:
			if !obs.matches(true, key) || obs.scalarKind != replicatedKeyKindNumber {
				t.Fatalf("%s = %+v", key, obs)
			}
		}
	}
	var locked []string
	log.forEachLocked(func(k []byte) { locked = append(locked, string(k)) })
	if !reflect.DeepEqual(locked, []string{"key-0000004", "extra"}) {
		t.Fatalf("locked = %v", locked)
	}
	clone := log.clonePooled()
	releaseTxnReadLog(clone)
	if _, ok := log.lookup([]byte("key-0000001")); !ok {
		t.Fatal("releasing a borrowed clone closed the log")
	}
	log.clearLockedFlag([][]byte{[]byte("extra")})
	locked = locked[:0]
	log.forEachLocked(func(k []byte) { locked = append(locked, string(k)) })
	if !reflect.DeepEqual(locked, []string{"key-0000004"}) {
		t.Fatalf("locked after clear = %v", locked)
	}
	if err := log.err(); err != nil {
		t.Fatal(err)
	}
	releaseTxnReadLog(log)
}

// TestParticipantKeyStatesStayBounded tracks more keys than the bound and
// checks the group forgets keys without intents, folding their commits
// into the commit floor.
func TestParticipantKeyStatesStayBounded(t *testing.T) {
	g := &replicatedParticipantGroup{keyIdx: make(map[string]uint32)}
	g.mu.Lock()
	defer g.mu.Unlock()
	held := g.getOrCreateKey([]byte("held"))
	held.activeIntentTxn = 7
	committed := g.getOrCreateKey([]byte("committed"))
	committed.latestCommitted = hlc.Timestamp{WallTime: 99}
	for i := 0; i < 3*maxParticipantKeyStates; i++ {
		g.getOrCreateKey([]byte(fmt.Sprintf("read-%d", i)))
		if len(g.keyIdx) > maxParticipantKeyStates {
			t.Fatalf("tracked %d keys, bound %d", len(g.keyIdx), maxParticipantKeyStates)
		}
	}
	if ks := g.lookupKey([]byte("held")); ks == nil || ks.activeIntentTxn != 7 {
		t.Fatal("evicted a key under an active intent")
	}
	if g.lookupKey([]byte("committed")) == nil && g.commitFloor.Less(hlc.Timestamp{WallTime: 99}) {
		t.Fatalf("evicted a committed key without raising the floor (floor %v)", g.commitFloor)
	}
}

// TestLiveRF3StreamedCommitRestartsOlderSnapshot commits a streamed paged
// target and checks a transaction whose snapshot predates it can neither
// read its rows nor commit a write over them.
func TestLiveRF3StreamedCommitRestartsOlderSnapshot(t *testing.T) {
	h := newLiveRF3MultiShardHarness(t)
	ctx, err := serviceauthz.WithAuthority(context.Background(), h.userAuth)
	if err != nil {
		t.Fatal(err)
	}
	keys := discoverShardKeys(t, h, "left", 601)
	old, err := h.coord.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = old.Rollback(ctx) }()
	// Fix the old snapshot with a read on the group.
	if _, _, err := old.ReadBatch(ctx, h.leftGroup, [][]byte{EncodeDistributedKey("messages", keys[600])}); err != nil {
		t.Fatal(err)
	}

	big, err := h.coord.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for i, pk := range keys[:600] {
		if err := big.Put(ctx, h.leftGroup, EncodeDistributedKey("messages", pk), []byte(fmt.Sprintf(`{"id":%q,"n":%d}`, pk, i))); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := big.Commit(ctx); err != nil {
		t.Fatalf("streamed commit: %v", err)
	}
	g := h.participants.getGroup(h.leftGroup)
	g.mu.RLock()
	floor := g.commitFloor
	g.mu.RUnlock()
	if floor.IsEmpty() {
		t.Fatal("a streamed commit left no commit floor")
	}

	values, found, err := old.ReadBatch(ctx, h.leftGroup, [][]byte{EncodeDistributedKey("messages", keys[0])})
	if err == nil && found[0] {
		t.Fatalf("a snapshot older than the streamed commit read its row %q", values[0])
	}
	if err == nil {
		if err := old.Put(ctx, h.leftGroup, EncodeDistributedKey("messages", keys[0]), []byte(`{"id":"x","n":-1}`)); err == nil {
			if _, err := old.Commit(ctx); err == nil {
				t.Fatal("a transaction older than the streamed commit committed over it")
			}
		}
	}
}
