package gateway

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/requestledger"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/shardservice"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

func referenceRequestDigest(queries []Query) replication.Digest {
	h := sha256.New()
	typed := false
	for i := range queries {
		if len(queries[i].ParamTypes) != 0 {
			typed = true
			break
		}
	}
	if typed {
		_, _ = h.Write(rf3SQLTypedCallerRequestDomain)
	} else {
		_, _ = h.Write(rf3SQLCallerRequestDomain)
	}
	var fixed [16]byte
	binary.LittleEndian.PutUint64(fixed[:8], uint64(len(queries)))
	_, _ = h.Write(fixed[:8])
	for i := range queries {
		q := &queries[i]
		fixed[0] = byte(q.Class)
		clear(fixed[1:])
		binary.LittleEndian.PutUint64(fixed[8:], uint64(len(q.SQL)))
		_, _ = h.Write(fixed[:])
		_, _ = h.Write([]byte(q.SQL))
		binary.LittleEndian.PutUint64(fixed[:8], uint64(len(q.Params)))
		_, _ = h.Write(fixed[:8])
		for j := range q.Params {
			p := &q.Params[j]
			fixed[0] = byte(p.Kind)
			fixed[1] = 0
			if p.Bool {
				fixed[1] = 1
			}
			clear(fixed[2:8])
			binary.LittleEndian.PutUint64(fixed[8:], uint64(len(p.Bytes)))
			_, _ = h.Write(fixed[:])
			_, _ = h.Write(p.Bytes)
		}
		if typed {
			binary.LittleEndian.PutUint64(fixed[:8], uint64(len(q.ParamTypes)))
			_, _ = h.Write(fixed[:8])
			for _, pt := range q.ParamTypes {
				fixed[0] = byte(pt)
				_, _ = h.Write(fixed[:1])
			}
		}
	}
	var out replication.Digest
	h.Sum(out[:0])
	return out
}

func TestReplicatedSQLTransactionRequestDigestEquivalenceAndZeroAlloc(t *testing.T) {
	cases := []struct {
		name    string
		queries []Query
	}{
		{"empty", nil},
		{
			"single-untyped",
			[]Query{{
				SQL:    "UPDATE messages SET n = n + ? WHERE id = ?",
				Params: []shardservice.Param{shardservice.NumberParam("1"), shardservice.StringParam("message-1")},
				Class:  ClassInteractive,
			}},
		},
		{
			"single-typed",
			[]Query{{
				SQL:        "UPDATE messages SET n = n + ? WHERE id = ?",
				Params:     []shardservice.Param{shardservice.BoolParam(true), shardservice.StringParam("message-1")},
				ParamTypes: []sqldriver.ParamType{sqldriver.ParamTypeBool, sqldriver.ParamTypeText},
				Class:      ClassBatch,
			}},
		},
		{"stack-boundary-510", []Query{{SQL: strings.Repeat("a", 448), Class: ClassInteractive}}},
		{"stack-boundary-511", []Query{{SQL: strings.Repeat("a", 449), Class: ClassInteractive}}},
		{"stack-boundary-512", []Query{{SQL: strings.Repeat("a", 450), Class: ClassInteractive}}},
		{"stack-boundary-513", []Query{{SQL: strings.Repeat("a", 451), Class: ClassInteractive}}},
		{"large-payload-stream", []Query{{
			SQL:    "INSERT INTO messages VALUES (?)",
			Params: []shardservice.Param{shardservice.DocumentParam(`{"id":"big","body":"` + strings.Repeat("x", 2048) + `"}`)},
			Class:  ClassInteractive,
		}}},
		{"batch-16", durableSQLPerfQueries(16)},
		{"batch-64", durableSQLPerfQueries(64)},
		{"typed-batch-stream", func() []Query {
			qs := durableSQLPerfQueries(20)
			for i := range qs {
				qs[i].ParamTypes = []sqldriver.ParamType{sqldriver.ParamTypeText}
			}
			return qs
		}()},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			want := referenceRequestDigest(tc.queries)
			got := replicatedSQLTransactionRequestDigest(tc.queries)
			if got != want {
				t.Fatalf("digest mismatch: got %x want %x", got, want)
			}
			// Warm pool if streaming path.
			_ = replicatedSQLTransactionRequestDigest(tc.queries)
			if !raceDetectorEnabled {
				allocs := testing.AllocsPerRun(200, func() {
					benchSinkDigest = replicatedSQLTransactionRequestDigest(tc.queries)
				})
				if allocs != 0 {
					t.Fatalf("replicatedSQLTransactionRequestDigest(%s) allocs = %.1f, want 0", tc.name, allocs)
				}
			}
		})
	}
}

func TestDirectMutationFingerprintEquivalenceAndZeroAlloc(t *testing.T) {
	req := directMutationAllocationFixture(t)
	var ws directMutationEncodeWorkspace
	dst := make([]byte, 0, 1024)
	encoded, control, err := appendReplicatedDirectMutationCommandPrepared(dst[:0], &ws, req)
	if err != nil {
		t.Fatal(err)
	}
	controlBytes, err := distributedtxn.AppendReplicatedCommand(ws.control[:0], control)
	if err != nil {
		t.Fatal(err)
	}
	keyDigest, err := requestledger.KeyDigest(req.Key)
	if err != nil {
		t.Fatal(err)
	}

	refFingerprint := func(ctrl []byte) replication.Digest {
		h := sha256.New()
		_, _ = h.Write([]byte(directMutationFingerprintDomain))
		_, _ = h.Write(keyDigest[:])
		_, _ = h.Write(req.RequestDigest[:])
		_, _ = h.Write(ctrl)
		var d replication.Digest
		h.Sum(d[:0])
		return d
	}

	// Standard control size (stack path).
	wantSmall := refFingerprint(controlBytes)
	if got := directMutationFingerprint(keyDigest, req.RequestDigest, controlBytes); got != wantSmall {
		t.Fatalf("directMutationFingerprint small mismatch: got %x want %x", got, wantSmall)
	}
	if got := ws.fingerprint(keyDigest, req.RequestDigest, controlBytes); got != wantSmall {
		t.Fatalf("ws.fingerprint small mismatch: got %x want %x", got, wantSmall)
	}

	// Oversized control (reusable workspace hasher + pooled stream fallback).
	oversized := bytes.Repeat([]byte("Z"), distributedtxn.MaxSingleTargetControlBytes+128)
	wantBig := refFingerprint(oversized)
	if got := directMutationFingerprint(keyDigest, req.RequestDigest, oversized); got != wantBig {
		t.Fatalf("directMutationFingerprint oversized mismatch: got %x want %x", got, wantBig)
	}
	if got := ws.fingerprint(keyDigest, req.RequestDigest, oversized); got != wantBig {
		t.Fatalf("ws.fingerprint oversized mismatch: got %x want %x", got, wantBig)
	}

	// Unprepared encode must match prepared encode byte-for-byte.
	unprepared, _, err := appendReplicatedDirectMutationCommand(make([]byte, 0, len(encoded)), req)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(encoded, unprepared) {
		t.Fatal("appendReplicatedDirectMutationCommand bytes differ from prepared encode")
	}

	if !raceDetectorEnabled {
		if allocs := testing.AllocsPerRun(500, func() {
			benchSinkDigest = directMutationFingerprint(keyDigest, req.RequestDigest, controlBytes)
		}); allocs != 0 {
			t.Fatalf("directMutationFingerprint(small) allocs = %.1f, want 0", allocs)
		}
		if allocs := testing.AllocsPerRun(500, func() {
			benchSinkDigest = ws.fingerprint(keyDigest, req.RequestDigest, oversized)
		}); allocs != 0 {
			t.Fatalf("ws.fingerprint(oversized) allocs = %.1f, want 0", allocs)
		}
		if allocs := testing.AllocsPerRun(500, func() {
			benchSinkDigest = directMutationFingerprint(keyDigest, req.RequestDigest, oversized)
		}); allocs != 0 {
			t.Fatalf("directMutationFingerprint(oversized) allocs = %.1f, want 0", allocs)
		}
		if allocs := testing.AllocsPerRun(500, func() {
			var encErr error
			dst, _, encErr = appendReplicatedDirectMutationCommand(dst[:0], req)
			if encErr != nil {
				panic(encErr)
			}
		}); allocs != 0 {
			t.Fatalf("appendReplicatedDirectMutationCommand allocs = %.1f, want 0", allocs)
		}
	}
}

func TestValidateTypedQueryCacheZeroAllocAndCorrectness(t *testing.T) {
	ctx := t.Context()
	validSelect := Query{
		SQL:        `SELECT "$doc" FROM messages WHERE id = ?`,
		Params:     []shardservice.Param{shardservice.StringParam("m1")},
		ParamTypes: []sqldriver.ParamType{sqldriver.ParamTypeText},
		Class:      ClassInteractive,
	}
	validUpdate := Query{
		SQL:        `UPDATE messages SET n = n + 1 WHERE id = ?`,
		Params:     []shardservice.Param{shardservice.StringParam("m1")},
		ParamTypes: []sqldriver.ParamType{sqldriver.ParamTypeText},
		Class:      ClassInteractive,
	}
	if err := validateTypedQuery(ctx, &validSelect); err != nil {
		t.Fatalf("warm select: %v", err)
	}
	if err := validateTypedQuery(ctx, &validUpdate); err != nil {
		t.Fatalf("warm update: %v", err)
	}

	// Mutating the caller's ParamTypes slice after warming must NOT poison the cache.
	mutated := Query{
		SQL:        `DELETE FROM messages WHERE id = ?`,
		Params:     []shardservice.Param{shardservice.StringParam("m1")},
		ParamTypes: []sqldriver.ParamType{sqldriver.ParamTypeText},
		Class:      ClassInteractive,
	}
	if err := validateTypedQuery(ctx, &mutated); err != nil {
		t.Fatalf("warm delete: %v", err)
	}
	mutated.ParamTypes[0] = sqldriver.ParamTypeBool
	if err := validateTypedQuery(ctx, &Query{
		SQL:        `DELETE FROM messages WHERE id = ?`,
		Params:     []shardservice.Param{shardservice.StringParam("m1")},
		ParamTypes: []sqldriver.ParamType{sqldriver.ParamTypeText},
		Class:      ClassInteractive,
	}); err != nil {
		t.Fatalf("cached delete failed after caller slice mutation: %v", err)
	}

	// Transport errors MUST still be caught even when (SQL, ParamTypes) is cached.
	docWithScalarType := validUpdate
	docWithScalarType.Params = []shardservice.Param{shardservice.DocumentParam(`{"id":"m1"}`)}
	if err := validateTypedQuery(ctx, &docWithScalarType); !errors.Is(err, ErrPlanParameters) {
		t.Fatalf("document param with scalar type err = %v, want ErrPlanParameters", err)
	}

	wrongParamCount := validUpdate
	wrongParamCount.Params = nil
	if err := validateTypedQuery(ctx, &wrongParamCount); !errors.Is(err, ErrPlanParameters) {
		t.Fatalf("wrong param count err = %v, want ErrPlanParameters", err)
	}

	// Canceled context must still return context.Canceled on cached query.
	canceledCtx, cancel := context.WithCancel(ctx)
	cancel()
	if err := validateTypedQuery(canceledCtx, &validUpdate); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled ctx err = %v, want context.Canceled", err)
	}

	// Invalid semantic queries must never be cached.
	invalidSemantic := Query{
		SQL:        "SELECT ? UNION ALL SELECT ?",
		Params:     []shardservice.Param{shardservice.NullParam(), shardservice.NullParam()},
		ParamTypes: []sqldriver.ParamType{sqldriver.ParamTypeBool, sqldriver.ParamTypeText},
		Class:      ClassInteractive,
	}
	for range 3 {
		if err := validateTypedQuery(ctx, &invalidSemantic); err == nil {
			t.Fatal("invalid semantic typed query succeeded unexpectedly")
		}
	}

	if !raceDetectorEnabled {
		if allocs := testing.AllocsPerRun(500, func() {
			if err := validateTypedQuery(ctx, &validSelect); err != nil {
				panic(err)
			}
		}); allocs != 0 {
			t.Fatalf("validateTypedQuery(select hit) allocs = %.1f, want 0", allocs)
		}
		if allocs := testing.AllocsPerRun(500, func() {
			if err := validateTypedQuery(ctx, &validUpdate); err != nil {
				panic(err)
			}
		}); allocs != 0 {
			t.Fatalf("validateTypedQuery(update hit) allocs = %.1f, want 0", allocs)
		}
	}

	// Concurrent stress under -race across mixed valid/invalid queries.
	var wg sync.WaitGroup
	for g := range 8 {
		wg.Add(1)
		go func(worker int) {
			defer wg.Done()
			for i := range 100 {
				q := Query{
					SQL:        fmt.Sprintf(`UPDATE messages SET n = n + %d WHERE id = ?`, (worker+i)%16),
					Params:     []shardservice.Param{shardservice.StringParam("m1")},
					ParamTypes: []sqldriver.ParamType{sqldriver.ParamTypeText},
					Class:      ClassInteractive,
				}
				if err := validateTypedQuery(ctx, &q); err != nil {
					t.Errorf("concurrent validateTypedQuery failed: %v", err)
					return
				}
			}
		}(g)
	}
	wg.Wait()
}

func TestPreparedDirectEligibleUsesPreparedPlanZeroAlloc(t *testing.T) {
	snapshot, _ := replicatedSQLTransactionFixture(t, true)
	guardTargets := []ReplicatedTransactionTarget{{
		Batches: []replication.RelationMutationBatch{{
			Relation: 2,
			Mutations: []replication.Mutation{{
				Kind:                replication.MutationPutDigestEqual,
				Key:                 []byte("k1"),
				Value:               []byte(`{"id":"k1","n":2}`),
				ExpectedValueLength: 18,
				ExpectedValueDigest: replication.Digest{1},
			}},
		}},
	}}

	exactPKUpdate := []Query{{
		SQL:    `UPDATE messages SET n = n + 1 WHERE id = ?`,
		Params: []shardservice.Param{shardservice.StringParam("k1")},
		Class:  ClassInteractive,
	}}
	nonPKUpdate := []Query{{
		SQL:    `UPDATE messages SET n = n + 1 WHERE n = ?`,
		Params: []shardservice.Param{shardservice.NumberParam("1")},
		Class:  ClassInteractive,
	}}
	returningUpdate := []Query{{
		SQL:    `UPDATE messages SET n = n + 1 WHERE id = ? RETURNING id`,
		Params: []shardservice.Param{shardservice.StringParam("k1")},
		Class:  ClassInteractive,
	}}

	if !preparedDirectEligibleWithSnapshot(snapshot, exactPKUpdate, guardTargets) {
		t.Fatal("exact PK UPDATE should be preparedDirectEligible")
	}
	if preparedDirectEligibleWithSnapshot(snapshot, nonPKUpdate, guardTargets) {
		t.Fatal("non-PK UPDATE must not be preparedDirectEligible")
	}
	if preparedDirectEligibleWithSnapshot(snapshot, returningUpdate, guardTargets) {
		t.Fatal("RETURNING UPDATE must not be preparedDirectEligible")
	}

	if !raceDetectorEnabled {
		if allocs := testing.AllocsPerRun(500, func() {
			if !preparedDirectEligibleWithSnapshot(snapshot, exactPKUpdate, guardTargets) {
				panic("expected eligible")
			}
		}); allocs != 0 {
			t.Fatalf("preparedDirectEligibleWithSnapshot(exactPK) allocs = %.1f, want 0", allocs)
		}
		if allocs := testing.AllocsPerRun(500, func() {
			if preparedDirectEligibleWithSnapshot(snapshot, nonPKUpdate, guardTargets) {
				panic("expected ineligible")
			}
		}); allocs != 0 {
			t.Fatalf("preparedDirectEligibleWithSnapshot(nonPK) allocs = %.1f, want 0", allocs)
		}
	}
}

func TestParticipantStoreTxnReadLogZeroAllocAndLargePromotion(t *testing.T) {
	g := &replicatedParticipantGroup{
		keyIdx:       make(map[string]uint32),
		stagedTxns:   make(map[uint64]*replicatedStagedTxn),
		resolvedTxns: make(map[uint64]bool),
	}
	keys := [][]byte{
		EncodeDistributedKey("messages", "k1"),
		EncodeDistributedKey("messages", "k2"),
		EncodeDistributedKey("messages", "k3"),
		EncodeDistributedKey("messages", "k4"),
	}
	val1 := []byte(`{"id":"k1","n":1}`)
	val2 := []byte(`{"id":"k1","n":999}`)
	now := time.Now().UnixNano()

	// Verify first-read-wins semantics and exact handoff.
	g.recordTxnReadLocked(7, keys[0], true, val1, replicatedKeyKindString, now)
	g.recordTxnReadLocked(7, keys[0], true, val2, replicatedKeyKindNumber, now+100)
	obs, ok := g.txnReadLocked(7, keys[0])
	if !ok || !obs.matches(true, val1) || obs.scalarKind != replicatedKeyKindString {
		t.Fatalf("first-read-wins violated: obs=%+v ok=%v", obs, ok)
	}
	taken := g.takeTxnReadsLocked(7)
	if taken == nil || taken.len() != 1 {
		t.Fatalf("takeTxnReadsLocked returned %v", taken)
	}
	if _, stillThere := g.txnReadLocked(7, keys[0]); stillThere {
		t.Fatal("takeTxnReadsLocked left txnID in g.txnReads")
	}
	releaseTxnReadLog(taken)

	// Verify large transaction (> txnReadLogLinearThreshold) promotes to O(1) index,
	// supports pooled clone independence, and drops oversized buffers on release.
	const largeCount = 200
	for i := range largeCount {
		k := EncodeDistributedKey("messages", "large-"+strconv.Itoa(i))
		v := []byte(`{"n":` + strconv.Itoa(i) + `}`)
		g.recordTxnReadLocked(99, k, true, v, replicatedKeyKindString, now)
	}
	log99 := g.txnReads[99]
	if log99 == nil || log99.index == nil || log99.len() != largeCount {
		t.Fatalf("large txnReadLog did not promote index: len=%d index=%v", log99.len(), log99.index != nil)
	}
	cloned := g.cloneTxnReadsLocked(99)
	if cloned == nil || cloned.len() != largeCount || cloned.index == nil {
		t.Fatalf("cloneTxnReadsLocked failed on large log: %+v", cloned)
	}
	for i := range largeCount {
		k := EncodeDistributedKey("messages", "large-"+strconv.Itoa(i))
		v := []byte(`{"n":` + strconv.Itoa(i) + `}`)
		gotObs, found := cloned.lookup(k)
		if !found || !gotObs.matches(true, v) {
			t.Fatalf("cloned lookup(%d) mismatch: found=%v", i, found)
		}
	}
	g.clearTxnReadsLocked(99)
	// Cloned log remains valid after original cleared.
	if _, found := cloned.lookup(EncodeDistributedKey("messages", "large-0")); !found {
		t.Fatal("cloned txnReadLog invalidated after clearTxnReadsLocked")
	}
	releaseTxnReadLog(cloned)

	if !raceDetectorEnabled {
		// Warm pool.
		g.recordTxnReadLocked(1, keys[0], true, val1, replicatedKeyKindString, now)
		releaseTxnReadLog(g.takeTxnReadsLocked(1))

		var txnID uint64 = 1000
		allocs := testing.AllocsPerRun(500, func() {
			txnID++
			for _, k := range keys {
				g.recordTxnReadLocked(txnID, k, true, val1, replicatedKeyKindString, now)
			}
			for _, k := range keys {
				if _, ok := g.txnReadLocked(txnID, k); !ok {
					panic("missing read")
				}
			}
			reads := g.takeTxnReadsLocked(txnID)
			for _, k := range keys {
				if _, ok := reads.lookup(k); !ok {
					panic("missing handed-off read")
				}
			}
			releaseTxnReadLog(reads)
		})
		if allocs != 0 {
			t.Fatalf("txnReadLog small OLTP cycle allocs = %.1f, want 0", allocs)
		}
	}
}

func TestParticipantStoreKeyStatesCompactsAfterBurstAndGC(t *testing.T) {
	store := &ReplicatedShardParticipantStore{
		groups: make(map[uint64]*replicatedParticipantGroup),
	}
	const groupID uint64 = 1
	g := store.getOrCreateGroup(groupID)

	const burstKeys = 6000
	const survivingKeys = 500
	oldTS := hlc.Timestamp{WallTime: 1_000_000}
	freshTS := hlc.Timestamp{WallTime: 5_000_000}

	g.mu.Lock()
	for i := range burstKeys {
		k := EncodeDistributedKey("messages", "burst-"+strconv.Itoa(i))
		ks := g.getOrCreateKey(k)
		ts := oldTS
		if i < survivingKeys {
			ts = freshTS
		}
		ks.chain.Put(ts, []byte(`{"v":1}`))
		ks.latestCommitted = ts
		ks.scalarKind = replicatedKeyKindString
	}
	burstCap := cap(g.keyStates)
	g.mu.Unlock()

	if burstCap < burstKeys {
		t.Fatalf("burst cap(keyStates) = %d, want >= %d", burstCap, burstKeys)
	}

	// GC everything up to oldTS+1: 5,500 keys evicted, 500 remain (< 25% of 6,000).
	store.GC(hlc.Timestamp{WallTime: oldTS.WallTime + 1})

	g.mu.RLock()
	liveAfter := len(g.keyIdx)
	statesLenAfter := len(g.keyStates)
	statesCapAfter := cap(g.keyStates)
	freeCapAfter := cap(g.freeKeySlots)
	for i := range survivingKeys {
		k := EncodeDistributedKey("messages", "burst-"+strconv.Itoa(i))
		ks := g.lookupKey(k)
		if ks == nil || ks.latestCommitted != freshTS || ks.scalarKind != replicatedKeyKindString {
			g.mu.RUnlock()
			t.Fatalf("surviving key %d corrupted after compaction: %+v", i, ks)
		}
	}
	g.mu.RUnlock()

	if liveAfter != survivingKeys || statesLenAfter != survivingKeys {
		t.Fatalf("post-GC live=%d len(keyStates)=%d, want %d", liveAfter, statesLenAfter, survivingKeys)
	}
	if statesCapAfter >= burstCap/2 {
		t.Fatalf("keyStates did not shrink after burst+GC: cap=%d (was %d)", statesCapAfter, burstCap)
	}
	if freeCapAfter != 0 {
		t.Fatalf("freeKeySlots cap=%d after compaction, want 0", freeCapAfter)
	}

	// GC all remaining keys: second burst+GC to empty must reclaim to 0.
	g.mu.Lock()
	for i := survivingKeys; i < burstKeys; i++ {
		k := EncodeDistributedKey("messages", "burst2-"+strconv.Itoa(i))
		ks := g.getOrCreateKey(k)
		ks.latestCommitted = oldTS
	}
	g.mu.Unlock()
	store.GC(hlc.Timestamp{WallTime: freshTS.WallTime + 1})

	g.mu.RLock()
	emptyLive := len(g.keyIdx)
	emptyCap := cap(g.keyStates)
	emptyFreeCap := cap(g.freeKeySlots)
	g.mu.RUnlock()
	if emptyLive != 0 || emptyCap != 0 || emptyFreeCap != 0 {
		t.Fatalf("post-empty GC retained live=%d cap(keyStates)=%d cap(free)=%d, want all 0",
			emptyLive, emptyCap, emptyFreeCap)
	}
}

func TestParticipantStoreAmortizedGCAndStaleTxnReadsSweep(t *testing.T) {
	baseTime := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	var curNano atomic.Int64
	curNano.Store(baseTime.UnixNano())

	store := &ReplicatedShardParticipantStore{
		groups:        make(map[uint64]*replicatedParticipantGroup),
		txnReadMaxAge: 5 * time.Minute,
		nowFn:         func() time.Time { return time.Unix(0, curNano.Load()) },
	}
	const groupID uint64 = 7
	g := store.getOrCreateGroup(groupID)

	oldTS := hlc.Timestamp{WallTime: baseTime.UnixNano()}
	val := []byte(`{"id":"k","n":1}`)

	// Seed 5,000 old keys (> 4,096) and 200 orphaned txnReads at T0, plus 1 staged 2PC txn at T0.
	g.mu.Lock()
	for i := range 5000 {
		k := EncodeDistributedKey("messages", "old-"+strconv.Itoa(i))
		ks := g.getOrCreateKey(k)
		ks.latestCommitted = oldTS
		ks.lastReadTS = oldTS
	}
	for i := uint64(1); i <= 200; i++ {
		k := EncodeDistributedKey("messages", "orphan-"+strconv.FormatUint(i, 10))
		g.recordTxnReadLocked(i, k, true, val, replicatedKeyKindString, baseTime.UnixNano())
	}
	const stagedTxnID uint64 = 9001
	g.stagedTxns[stagedTxnID] = &replicatedStagedTxn{txnID: stagedTxnID, stagedRPC: true}
	g.recordTxnReadLocked(stagedTxnID, EncodeDistributedKey("messages", "staged-k"), true, val, replicatedKeyKindString, baseTime.UnixNano())
	g.mu.Unlock()

	// Advance clock past the 5-minute TTL and record 1 fresh active txn.
	curNano.Store(baseTime.Add(6 * time.Minute).UnixNano())
	const freshTxnID uint64 = 9002
	g.mu.Lock()
	g.recordTxnReadLocked(freshTxnID, EncodeDistributedKey("messages", "fresh-k"), true, val, replicatedKeyKindString, curNano.Load())
	g.mu.Unlock()

	// Drive 1,024 CleanupTxn calls (simulating ongoing traffic without ResolveIntent)
	// to verify amortized GC runs outside recordResolvedLocked.
	for i := uint64(10000); i < 10000+1024; i++ {
		store.CleanupTxn(i)
	}

	g.mu.RLock()
	remainingKeys := len(g.keyIdx)
	remainingKeyCap := cap(g.keyStates)
	remainingReads := len(g.txnReads)
	_, hasStaged := g.txnReads[stagedTxnID]
	_, hasFresh := g.txnReads[freshTxnID]
	g.mu.RUnlock()

	if remainingKeys != 0 || remainingKeyCap != 0 {
		t.Fatalf("amortized GC did not evict+compact old keys: len=%d cap=%d", remainingKeys, remainingKeyCap)
	}
	if remainingReads != 2 || !hasStaged || !hasFresh {
		t.Fatalf("stale txnReads sweep mismatch: remaining=%d hasStaged=%v hasFresh=%v, want 2 (staged+fresh)",
			remainingReads, hasStaged, hasFresh)
	}
}

func TestParticipantStoreAmortizedGCTriggersOn1PCCommitRace(t *testing.T) {
	baseTime := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	var curNano atomic.Int64
	curNano.Store(baseTime.UnixNano())

	snapshot, _ := replicatedSQLTransactionFixture(t, true)
	var replicas [ServingReplicaCount]ReplicatedEndpoint
	route, ok := snapshot.ResolveReplicatedRoute("data", "all", replicas[:0])
	if !ok {
		t.Fatal("missing route")
	}
	endpoint := route.Replicas[0]
	state := shardservice.ReplicatedMemberState{
		Fence: shardservice.ReplicatedFence{
			Group:                route.Group,
			AllocationGeneration: route.AllocationGeneration,
			Command:              route.Command,
			MemberID:             endpoint.Member,
			StoreID:              endpoint.StoreID,
			NodeIncarnation:      endpoint.NodeIncarnation,
			Term:                 1,
		},
		LeaderID:          endpoint.Member,
		Commit:            1,
		Applied:           1,
		CheckpointApplied: 1,
	}
	client := &benchParticipantMockClient{
		route: route,
		state: state,
		value: []byte(`{"id":"m1","n":1}`),
	}
	client.applied.Store(1)
	exec, err := NewReplicatedExecutor(client, 3, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	exec.leaderHints.publish(route, endpoint, state)
	auth := serviceauthz.Authority{Node: [16]byte{7}, Generation: 1}
	store, err := NewReplicatedShardParticipantStore(ReplicatedShardParticipantStoreOptions{
		Catalog:   NewCatalogHolder(snapshot),
		Executor:  exec,
		Authority: auth,
		Tenant:    []byte("surv-1pc"),
	})
	if err != nil {
		t.Fatal(err)
	}
	store.txnReadMaxAge = 5 * time.Minute
	store.nowFn = func() time.Time { return time.Unix(0, curNano.Load()) }

	ctx, err := serviceauthz.WithAuthority(t.Context(), auth)
	if err != nil {
		t.Fatal(err)
	}
	groupID := DistributedShardGroupID(route.Distribution, route.Shard)
	g := store.getOrCreateGroup(groupID)

	// Seed orphaned txnReads at T0 and set gcCounter to 1023 so the very next
	// 1PC CommitSingleGroup triggers amortized GC!
	g.mu.Lock()
	for i := uint64(1); i <= 50; i++ {
		g.recordTxnReadLocked(i, EncodeDistributedKey("messages", "leaked-"+strconv.FormatUint(i, 10)), true, client.value, replicatedKeyKindString, baseTime.UnixNano())
	}
	g.gcCounter = 1023
	g.mu.Unlock()

	curNano.Store(baseTime.Add(6 * time.Minute).UnixNano())
	readTS := hlc.Timestamp{WallTime: curNano.Load()}
	commitTS := hlc.Timestamp{WallTime: curNano.Load() + 10}
	key := EncodeDistributedKey("messages", "m1")
	err = store.CommitSingleGroup(ctx, groupID, 500, readTS, commitTS, nil, []distributedtxn.WriteIntent{{
		Op:    distributedtxn.WriteOpPut,
		Key:   key,
		Value: []byte(`{"id":"m1","n":2}`),
	}})
	if err != nil {
		t.Fatalf("CommitSingleGroup: %v", err)
	}

	g.mu.RLock()
	remainingOrphans := len(g.txnReads)
	g.mu.RUnlock()
	if remainingOrphans != 0 {
		t.Fatalf("1PC CommitSingleGroup did not sweep orphaned txnReads: remaining=%d", remainingOrphans)
	}
}

func TestParticipantStoreScanSQLCacheStrictlyBoundedRace(t *testing.T) {
	store := &ReplicatedShardParticipantStore{}
	const totalTables = maxParticipantScanSQLCacheEntries*3 + 123

	for i := range totalTables {
		table := "tbl_" + strconv.Itoa(i)
		got := store.cachedScanSQL(table, []string{"id"})
		want := "SELECT id FROM " + table
		if got != want {
			t.Fatalf("cachedScanSQL(%s) = %q, want %q", table, got, want)
		}
		store.mu.RLock()
		size := len(store.scanSQLCache)
		store.mu.RUnlock()
		if size > maxParticipantScanSQLCacheEntries {
			t.Fatalf("scanSQLCache grew to %d > max %d", size, maxParticipantScanSQLCacheEntries)
		}
	}

	// Concurrent -race stress test.
	var wg sync.WaitGroup
	for worker := range 8 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := range 500 {
				table := fmt.Sprintf("conc_%d_%d", id, i)
				want := "SELECT pk FROM " + table
				if got := store.cachedScanSQL(table, []string{"pk"}); got != want {
					t.Errorf("cachedScanSQL(%s) = %q, want %q", table, got, want)
					return
				}
			}
		}(worker)
	}
	wg.Wait()

	store.mu.RLock()
	finalSize := len(store.scanSQLCache)
	store.mu.RUnlock()
	if finalSize > maxParticipantScanSQLCacheEntries {
		t.Fatalf("concurrent scanSQLCache size = %d > max %d", finalSize, maxParticipantScanSQLCacheEntries)
	}
}

// TestParticipantStoreAmortizedGCHonorsCoordinatorHorizon: with no GC
// ticker, the write path's amortized pass is the store's version GC, and
// it never prunes below the coordinator's horizon: history an active
// transaction may read stays, and an empty horizon (a transaction with no
// read timestamp yet) prunes nothing.
func TestParticipantStoreAmortizedGCHonorsCoordinatorHorizon(t *testing.T) {
	baseTime := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	oldTS := hlc.Timestamp{WallTime: baseTime.UnixNano()}
	for _, tc := range []struct {
		name    string
		horizon hlc.Timestamp
		evicted bool
	}{
		{"active reader older than the history", hlc.Timestamp{WallTime: oldTS.WallTime - 1}, false},
		{"no horizon yet", hlc.Timestamp{}, false},
		{"horizon past the history", hlc.Timestamp{WallTime: oldTS.WallTime + int64(time.Minute)}, true},
	} {
		store := &ReplicatedShardParticipantStore{
			groups:        make(map[uint64]*replicatedParticipantGroup),
			txnReadMaxAge: 5 * time.Minute,
			nowFn:         func() time.Time { return baseTime.Add(6 * time.Minute) },
		}
		horizon := tc.horizon
		store.SetGCHorizon(func(time.Duration) hlc.Timestamp { return horizon })
		g := store.getOrCreateGroup(7)
		g.mu.Lock()
		for i := range 5000 {
			ks := g.getOrCreateKey(EncodeDistributedKey("messages", "old-"+strconv.Itoa(i)))
			ks.latestCommitted = oldTS
			ks.lastReadTS = oldTS
		}
		g.mu.Unlock()
		for i := uint64(10000); i < 10000+1024; i++ {
			store.CleanupTxn(i)
		}
		g.mu.RLock()
		remaining := len(g.keyIdx)
		g.mu.RUnlock()
		if evicted := remaining == 0; evicted != tc.evicted {
			t.Fatalf("%s: remaining keys = %d, want evicted=%v", tc.name, remaining, tc.evicted)
		}
	}
}

// TestParticipantStoreHotKeyHistoryStaysShort: a small group whose one key
// commits thousands of times never reaches the full-group sweep, which
// only runs past 4,096 keys. Each commit prunes the written key's chain
// below the coordinator's horizon instead, so its history stays within
// what one 1,024-operation horizon refresh lets through. Without a
// horizon nothing is pruned.
func TestParticipantStoreHotKeyHistoryStaysShort(t *testing.T) {
	baseTime := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	key := EncodeDistributedKey("messages", "hot")
	run := func(withHorizon bool) int {
		var latest atomic.Int64
		store := &ReplicatedShardParticipantStore{
			groups:        make(map[uint64]*replicatedParticipantGroup),
			txnReadMaxAge: 5 * time.Minute,
			nowFn:         func() time.Time { return baseTime },
		}
		if withHorizon {
			// An active reader trails the newest commit by ten versions.
			store.SetGCHorizon(func(time.Duration) hlc.Timestamp {
				return hlc.Timestamp{WallTime: latest.Load() - 10}
			})
		}
		g := store.getOrCreateGroup(7)
		for i := uint64(1); i <= 5000; i++ {
			ts := hlc.Timestamp{WallTime: baseTime.UnixNano() + int64(i)}
			latest.Store(ts.WallTime)
			g.mu.Lock()
			g.stagedTxns[i] = &replicatedStagedTxn{txnID: i, intents: []distributedtxn.WriteIntent{
				{Key: key, Op: distributedtxn.WriteOpPut, Value: []byte(`{"n":1}`)},
			}}
			g.mu.Unlock()
			store.finishResolvedLocal(g, i, ts, true)
		}
		g.mu.RLock()
		defer g.mu.RUnlock()
		return g.lookupKey(key).chain.Len()
	}
	if got := run(true); got > 1024+16 {
		t.Fatalf("hot key chain = %d versions with a horizon, want at most one refresh's worth", got)
	}
	if got := run(false); got < 5000 {
		t.Fatalf("hot key chain = %d versions without a horizon, want every version kept", got)
	}
}
