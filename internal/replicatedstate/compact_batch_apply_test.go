package replicatedstate

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
	"github.com/thesyncim/vibedb/internal/replication"
)

func makeCompactApplyMutations(n int, prefix string) []replication.Mutation {
	statuses := [4]string{"pending", "paid", "shipped", "done"}
	regions := [3]string{"us-east", "eu-west", "ap-south"}
	muts := make([]replication.Mutation, n)
	for i := range n {
		key := fmt.Sprintf("%s/%06d", prefix, i)
		val := fmt.Sprintf(
			`{"amount":%d,"currency":"USD","customer":"cust-%05d","id":%d,"region":"%s","status":"%s","tenant":"acme-corp"}`,
			100+i*7, i%250, 10000+i, regions[i%len(regions)], statuses[i%len(statuses)],
		)
		muts[i] = replication.Mutation{
			Kind:  replication.MutationPut,
			Key:   []byte(key),
			Value: []byte(val),
		}
	}
	return muts
}

func makeCompactApplyCommand(proto replication.Command, sequence uint64, muts []replication.Mutation) replication.Command {
	proto.Kind = replication.CommandMutationBatch
	proto.ClientSequence = sequence + 1
	proto.Fingerprint = sha256.Sum256([]byte{byte(sequence), byte(sequence >> 8), 0x91})
	proto.Batches = []replication.RelationMutationBatch{{Relation: 1, Mutations: muts}}
	return proto
}

func TestCompactBatchApplyMatchesRawDigestAndSemantics(t *testing.T) {
	rawFix := newNormalBatchFixture(t, 0, 8)
	cmpFix := newNormalBatchFixture(t, 0, 8)
	if _, err := rawFix.machine.InstallSnapshot(rawFix.bootstrap); err != nil {
		t.Fatal(err)
	}
	if _, err := cmpFix.machine.InstallSnapshot(cmpFix.bootstrap); err != nil {
		t.Fatal(err)
	}

	rawProto := openDistinctBatchSessions(t, rawFix.machine, rawFix.binding, 2, 1)[0]
	_ = openDistinctBatchSessions(t, cmpFix.machine, cmpFix.binding, 2, 1)[0]

	var enc replication.CompactBatchEncoder
	// Apply 64-row insert (default MaxDistinctMutations) with ReturnDoc,
	// verify identical DataChainDigest, LogicalCommandDigest, and ResultApplied.
	muts := makeCompactApplyMutations(64, "ord")
	muts[0].ReturnDoc = true
	muts[63].ReturnDoc = true
	cmd := makeCompactApplyCommand(rawProto, 1, muts)

	rawBytes, err := replication.AppendCommand(nil, cmd)
	if err != nil {
		t.Fatal(err)
	}
	cmpBytes, usedCompact, err := replication.AppendCommandCompact(nil, cmd, &enc)
	if err != nil || !usedCompact {
		t.Fatalf("AppendCommandCompact: compact=%v err=%v", usedCompact, err)
	}
	if len(cmpBytes) >= len(rawBytes) {
		t.Fatalf("compact=%d >= raw=%d", len(cmpBytes), len(rawBytes))
	}

	rawView, err := replication.OpenCommand(rawBytes)
	if err != nil {
		t.Fatal(err)
	}
	cmpView, err := replication.OpenCommand(cmpBytes)
	if err != nil {
		t.Fatal(err)
	}
	if LogicalCommandDigest(rawView) != LogicalCommandDigest(cmpView) {
		t.Fatal("LogicalCommandDigest mismatch between raw and RMB1 command")
	}

	rawPub, err := rawFix.machine.ApplyNormal(normalMeta(3), rawBytes)
	if err != nil {
		t.Fatalf("raw apply: %v", err)
	}
	cmpPub, err := cmpFix.machine.ApplyNormal(normalMeta(3), cmpBytes)
	if err != nil {
		t.Fatalf("compact apply: %v", err)
	}
	rawLook, err := rawFix.machine.LookupCompletion(rawBytes)
	if err != nil || len(rawLook.Bytes) == 0 {
		t.Fatalf("raw lookup: len=%d err=%v", len(rawLook.Bytes), err)
	}
	cmpLook, err := cmpFix.machine.LookupCompletion(cmpBytes)
	if err != nil || len(cmpLook.Bytes) == 0 {
		t.Fatalf("compact lookup: len=%d err=%v", len(cmpLook.Bytes), err)
	}
	rawDone, err := replication.OpenCompletion(rawLook.Bytes)
	if err != nil {
		t.Fatal(err)
	}
	cmpDone, err := replication.OpenCompletion(cmpLook.Bytes)
	if err != nil {
		t.Fatal(err)
	}
	if rawDone.ResultCode != ResultApplied || cmpDone.ResultCode != ResultApplied {
		rr, rok := rawFix.machine.LastMutationRefusal()
		cr, cok := cmpFix.machine.LastMutationRefusal()
		t.Fatalf("result codes: raw=%d (ref=%+v,%v) cmp=%d (ref=%+v,%v) maxDoc=%d maxBatch=%d",
			rawDone.ResultCode, rr, rok, cmpDone.ResultCode, cr, cok, rawFix.user.Limits.MaxDocumentBytes, rawFix.user.Limits.MaxBatchBytes)
	}
	if rawPub.DataChainDigest != cmpPub.DataChainDigest {
		t.Fatalf("DataChainDigest mismatch: raw=%x cmp=%x", rawPub.DataChainDigest, cmpPub.DataChainDigest)
	}

	// Verify stored rows match byte-for-byte.
	for _, idx := range []int{0, 5, 32, 63} {
		k := []byte(fmt.Sprintf("ord/%06d", idx))
		rv, rok, rerr := rawFix.user.Table.AppendRaw(nil, k)
		cv, cok, cerr := cmpFix.user.Table.AppendRaw(nil, k)
		if rerr != nil || cerr != nil || !rok || !cok || !bytes.Equal(rv, cv) {
			t.Fatalf("row %d mismatch: raw=(%v,%v) cmp=(%v,%v)", idx, rok, rerr, cok, cerr)
		}
	}

	// Apply a compact batch with a refusal (existing key on row 9) and verify identical refusal!
	badMuts := makeCompactApplyMutations(16, "bad")
	badMuts[9].Kind = replication.MutationPutAbsent
	badMuts[9].Key = []byte("ord/000009") // already exists -> ResultKeyExists!
	badCmd := makeCompactApplyCommand(rawProto, 2, badMuts)
	badRaw, err := replication.AppendCommand(nil, badCmd)
	if err != nil {
		t.Fatal(err)
	}
	badCmp, usedCompact, err := replication.AppendCommandCompact(nil, badCmd, &enc)
	if err != nil || !usedCompact {
		t.Fatalf("bad compact encode: compact=%v err=%v", usedCompact, err)
	}
	if _, err := rawFix.machine.ApplyNormal(normalMeta(4), badRaw); err != nil {
		t.Fatal(err)
	}
	if _, err := cmpFix.machine.ApplyNormal(normalMeta(4), badCmp); err != nil {
		t.Fatal(err)
	}
	rawRefLook, err := rawFix.machine.LookupCompletion(badRaw)
	if err != nil || len(rawRefLook.Bytes) == 0 {
		t.Fatalf("raw refusal lookup: len=%d err=%v", len(rawRefLook.Bytes), err)
	}
	cmpRefLook, err := cmpFix.machine.LookupCompletion(badCmp)
	if err != nil || len(cmpRefLook.Bytes) == 0 {
		t.Fatalf("cmp refusal lookup: len=%d err=%v", len(cmpRefLook.Bytes), err)
	}
	rawRefDone, err := replication.OpenCompletion(rawRefLook.Bytes)
	if err != nil {
		t.Fatal(err)
	}
	cmpRefDone, err := replication.OpenCompletion(cmpRefLook.Bytes)
	if err != nil {
		t.Fatal(err)
	}
	if rawRefDone.ResultCode != cmpRefDone.ResultCode || cmpRefDone.ResultCode != ResultKeyExists {
		t.Fatalf("refusal code mismatch: raw=%d cmp=%d", rawRefDone.ResultCode, cmpRefDone.ResultCode)
	}
	rr, rok := rawFix.machine.LastMutationRefusal()
	cr, cok := cmpFix.machine.LastMutationRefusal()
	if !rok || !cok || rr.RowIndex != cr.RowIndex || cr.RowIndex != 9 || rr.SQLState != cr.SQLState {
		t.Fatalf("refusal detail mismatch: raw=(%+v,%v) cmp=(%+v,%v)", rr, rok, cr, cok)
	}

	// Apply a second compact batch of 16 conditional deletes (MutationDeleteDigestEqual) -> digest match!
	delMuts := make([]replication.Mutation, 16)
	for i := range delMuts {
		k := []byte(fmt.Sprintf("ord/%06d", i))
		val, ok, err := rawFix.user.Table.AppendRaw(nil, k)
		if err != nil || !ok {
			t.Fatalf("get %s: ok=%v err=%v", k, ok, err)
		}
		delMuts[i] = replication.Mutation{
			Kind:                replication.MutationDeleteDigestEqual,
			Key:                 k,
			ExpectedValueLength: uint64(len(val)),
			ExpectedValueDigest: replication.Digest(sha256.Sum256(val)),
		}
	}
	delCmd := makeCompactApplyCommand(rawProto, 3, delMuts)
	delRaw, err := replication.AppendCommand(nil, delCmd)
	if err != nil {
		t.Fatal(err)
	}
	delCmp, usedCompact, err := replication.AppendCommandCompact(nil, delCmd, &enc)
	if err != nil || !usedCompact {
		t.Fatalf("del compact: compact=%v err=%v", usedCompact, err)
	}
	delRawPub, _, err := rawFix.machine.ApplyNormalWithCompletion(normalMeta(5), delRaw)
	if err != nil {
		t.Fatal(err)
	}
	delCmpPub, _, err := cmpFix.machine.ApplyNormalWithCompletion(normalMeta(5), delCmp)
	if err != nil {
		t.Fatal(err)
	}
	if delRawPub.DataChainDigest != delCmpPub.DataChainDigest {
		t.Fatalf("post-delete DataChainDigest mismatch")
	}
}

func TestCompactBatchApplyZeroAllocsWarm(t *testing.T) {
	fix := newNormalBatchFixture(t, 0, 8)
	if _, err := fix.machine.InstallSnapshot(fix.bootstrap); err != nil {
		t.Fatal(err)
	}
	proto := openDistinctBatchSessions(t, fix.machine, fix.binding, 2, 1)[0]
	var enc replication.CompactBatchEncoder
	muts := makeCompactApplyMutations(64, "za")
	cmd := makeCompactApplyCommand(proto, 1, muts)
	cmpBytes, usedCompact, err := replication.AppendCommandCompact(nil, cmd, &enc)
	if err != nil || !usedCompact {
		t.Fatalf("encode: compact=%v err=%v", usedCompact, err)
	}
	view, err := replication.OpenCommand(cmpBytes)
	if err != nil {
		t.Fatal(err)
	}
	cut, system, user, err := fix.machine.captureApplyCut()
	if err != nil {
		t.Fatal(err)
	}
	defer cut.Close()
	sysSnap := pointSnapshot{value: system}
	userSnap := pointSnapshot{value: user}
	// Warm once so lazy rmbCursor + arenas are sized.
	plan, err := fix.machine.planCommand(view, 3, fix.machine.state, sysSnap, userSnap, nil)
	if err != nil {
		t.Fatal(err)
	}
	if plan.resultCode != ResultApplied {
		t.Fatalf("plan resultCode=%d (MaxDistinctMutations=%d, rows=%d)", plan.resultCode, fix.user.Limits.MaxDistinctMutations, view.MutationCount())
	}

	rawBytes, err := replication.AppendCommand(nil, cmd)
	if err != nil {
		t.Fatal(err)
	}
	rawView, err := replication.OpenCommand(rawBytes)
	if err != nil {
		t.Fatal(err)
	}
	var scratch commandPlanScratch
	rawPlan, err := fix.machine.planCommand(rawView, 3, fix.machine.state, sysSnap, userSnap, &scratch)
	if err != nil || rawPlan.resultCode != ResultApplied {
		t.Fatalf("raw plan: code=%d err=%v", rawPlan.resultCode, err)
	}
	rawAllocs := alloctest.PerRun(100, func() {
		if _, e := fix.machine.planCommand(rawView, 3, fix.machine.state, sysSnap, userSnap, &scratch); e != nil {
			t.Fatal(e)
		}
	})
	allocs := alloctest.PerRun(100, func() {
		if _, e := fix.machine.planCommand(view, 3, fix.machine.state, sysSnap, userSnap, &scratch); e != nil {
			t.Fatal(e)
		}
	})
	t.Logf("planCommand allocs/run: raw=%v rmb1=%v (cap rmbRowVal=%d cap rmbKeyArena=%d cap rmbValArena=%d)",
		rawAllocs, allocs, cap(fix.machine.rmbRowVal), cap(fix.machine.rmbKeyArena), cap(fix.machine.rmbValArena))
	if allocs != rawAllocs {
		t.Fatalf("RMB1 added allocations over raw: raw=%v rmb1=%v", rawAllocs, allocs)
	}
	// Pin strict 0 allocs/run warm on the streaming RMB1 planMutations path itself.
	var batch replication.RelationBatchView
	it := view.RelationBatches()
	if !it.Next() {
		t.Fatal("missing batch")
	}
	batch = it.Batch()
	mutAllocs := alloctest.PerRun(100, func() {
		fix.machine.rmbKeyArena = fix.machine.rmbKeyArena[:0]
		fix.machine.rmbValArena = fix.machine.rmbValArena[:0]
		fix.machine.rmbTimesArena = fix.machine.rmbTimesArena[:0]
		if _, _, code, e := fix.machine.planMutations(&fix.machine.relations[0], batch, userSnap, &scratch, false); e != nil || code != ResultApplied {
			t.Fatalf("planMutations: code=%d err=%v", code, e)
		}
	})
	t.Logf("planMutations(RMB1) allocs/run: %v", mutAllocs)
	if mutAllocs != 0 {
		t.Fatalf("planMutations(RMB1) allocs/run = %v, want 0", mutAllocs)
	}
}

func BenchmarkCompactBatchApply(b *testing.B) {
	for _, n := range []int{1, 16, 32, 64} {
		fix := newNormalBatchFixture(b, 0, 8)
		if n > fix.user.Limits.MaxDistinctMutations {
			b.Fatalf("n=%d > MaxDistinctMutations=%d", n, fix.user.Limits.MaxDistinctMutations)
		}
		if _, err := fix.machine.InstallSnapshot(fix.bootstrap); err != nil {
			b.Fatal(err)
		}
		proto := openDistinctBatchSessions(b, fix.machine, fix.binding, 2, 1)[0]
		var enc replication.CompactBatchEncoder
		muts := makeCompactApplyMutations(n, "bm")
		cmd := makeCompactApplyCommand(proto, 1, muts)
		rawBytes, err := replication.AppendCommand(nil, cmd)
		if err != nil {
			b.Fatal(err)
		}
		cmpBytes, usedCompact, err := replication.AppendCommandCompact(nil, cmd, &enc)
		if err != nil {
			b.Fatal(err)
		}
		rawView, err := replication.OpenCommand(rawBytes)
		if err != nil {
			b.Fatal(err)
		}
		cmpView, err := replication.OpenCommand(cmpBytes)
		if err != nil {
			b.Fatal(err)
		}
		cut, system, user, err := fix.machine.captureApplyCut()
		if err != nil {
			b.Fatal(err)
		}
		sysSnap := pointSnapshot{value: system}
		userSnap := pointSnapshot{value: user}
		// Warm both paths.
		_, _ = fix.machine.planCommand(rawView, 3, fix.machine.state, sysSnap, userSnap, nil)
		_, _ = fix.machine.planCommand(cmpView, 3, fix.machine.state, sysSnap, userSnap, nil)

		b.Run(fmt.Sprintf("raw/rows=%d", n), func(b *testing.B) {
			b.ReportMetric(float64(len(rawBytes))/float64(n), "wire_B/row")
			b.ReportAllocs()
			for b.Loop() {
				v, e := replication.OpenCommand(rawBytes)
				if e != nil {
					b.Fatal(e)
				}
				if _, e = fix.machine.planCommand(v, 3, fix.machine.state, sysSnap, userSnap, nil); e != nil {
					b.Fatal(e)
				}
			}
		})
		b.Run(fmt.Sprintf("compact=%v/rows=%d", usedCompact, n), func(b *testing.B) {
			b.ReportMetric(float64(len(cmpBytes))/float64(n), "wire_B/row")
			b.ReportAllocs()
			for b.Loop() {
				v, e := replication.OpenCommand(cmpBytes)
				if e != nil {
					b.Fatal(e)
				}
				if _, e = fix.machine.planCommand(v, 3, fix.machine.state, sysSnap, userSnap, nil); e != nil {
					b.Fatal(e)
				}
			}
		})
		cut.Close()
	}
}
