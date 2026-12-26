package query

import (
	"math/rand/v2"
	"slices"
	"strconv"
	"testing"

	"github.com/thesyncim/vibedb/internal/alloctest"
	"github.com/thesyncim/vibedb/store"
)

func TestLane31IJoinBloomInsertBatchDuplicateBlocks(t *testing.T) {
	// Multiple hashes in the same 2-key / 4-key group targeting block 0 must
	// preserve every single inserted bit.
	var scalar, batch joinBloom
	scalar.reset(64)
	batch.reset(64)
	hashes := []uint64{
		0x00000000_11111111,
		0x00000000_22222222,
		0x00000000_33333333,
		0x00000000_44444444,
		0x00000000_55555555,
		0x00000001_aaaaaaaa,
		0x00000001_bbbbbbbb,
		0x00000002_cccccccc,
		0x00000002_dddddddd,
	}
	for _, h := range hashes {
		scalar.insert(h)
	}
	batch.insertBatch(hashes)
	for i := range scalar.blocks {
		if scalar.blocks[i] != batch.blocks[i] {
			t.Fatalf("block %d mismatch: got %x want %x", i, batch.blocks[i], scalar.blocks[i])
		}
	}
	// Verify admitsBatch and selectAdmitted match scalar across lengths 0..len(hashes).
	for n := 0; n <= len(hashes); n++ {
		got := make([]bool, n)
		want := make([]bool, n)
		var pr joinProbe
		gh := batch.admitsBatch(hashes[:n], got, &pr)
		wh := joinBloomTestBatchScalar(scalar.blocks, scalar.mask, hashes[:n], want)
		if gh != wh || !slices.Equal(got, want) {
			t.Fatalf("n=%d admitsBatch mismatch: got=(%d,%v) want=(%d,%v)", n, gh, got, wh, want)
		}
		gotIdx := make([]uint32, n)
		wantIdx := make([]uint32, n)
		sel := batch.selectAdmitted(hashes[:n], gotIdx, &pr)
		wSel := joinBloomTestSelectBatchScalar(scalar.blocks, scalar.mask, hashes[:n], wantIdx)
		if len(sel) != wSel || !slices.Equal(sel, wantIdx[:wSel]) {
			t.Fatalf("n=%d selectAdmitted mismatch: got=%v want=%v", n, sel, wantIdx[:wSel])
		}
	}
}

func TestLane31IJoinBuildPackedAndFallbackParity(t *testing.T) {
	// Case 1: packedLocs == true (all Chunk < 1<<24).
	// Case 2: packedLocs == false (one Chunk >= 1<<24).
	for _, highChunk := range []bool{false, true} {
		var jb joinBuild
		const buildN = 1024
		const probeN = 512
		for i := range buildN {
			chunk := uint32(i / 8)
			if highChunk && i == 17 {
				chunk = (1 << 24) + 99
			}
			loc := store.Location{Chunk: chunk, Slot: uint8(i % 256)}
			k := int64((i % 600) * 2) // includes duplicate keys
			if err := jb.add(scalar{kind: kindNumber, isInt: true, ival: k}, loc); err != nil {
				t.Fatal(err)
			}
		}
		if err := jb.index(); err != nil {
			t.Fatal(err)
		}
		if jb.packedLocs == highChunk {
			t.Fatalf("highChunk=%v: packedLocs=%v, want %v", highChunk, jb.packedLocs, !highChunk)
		}
		probe := make([]int64, probeN)
		for i := range probeN {
			if i%3 == 0 {
				probe[i] = int64(i*2 + 1) // miss
			} else {
				probe[i] = int64((i * 7 % 600) * 2) // hit
			}
		}
		for _, kind := range []joinProbeKind{joinProbeInner, joinProbeLeft} {
			var arena joinProbeArena
			want, wantStats := jb.probeInt64PairsBatch(nil, probe, kind, joinProbeOptions{Workers: 1, DisableBloom: true}, &arena)
			got, gotStats := jb.probeInt64PairsBatch(nil, probe, kind, joinProbeOptions{Workers: 1}, &arena)
			if !slices.Equal(got, want) || gotStats.Matched != wantStats.Matched {
				t.Fatalf("highChunk=%v kind=%d inner/left mismatch: got=%d want=%d", highChunk, kind, len(got), len(want))
			}
		}
		var arena joinProbeArena
		wantSemi, _ := jb.probeInt64RowsBatch(nil, probe, joinProbeSemi, joinProbeOptions{Workers: 1, DisableBloom: true}, &arena)
		gotSemi, _ := jb.probeInt64RowsBatch(nil, probe, joinProbeSemi, joinProbeOptions{Workers: 1}, &arena)
		if !slices.Equal(gotSemi, wantSemi) {
			t.Fatalf("highChunk=%v semi mismatch: got=%d want=%d", highChunk, len(gotSemi), len(wantSemi))
		}
		// Warm zero-alloc check for packed path.
		dst := make([]joinProbePair, 0, buildN)
		dst, _ = jb.probeInt64PairsBatch(dst, probe, joinProbeInner, joinProbeOptions{Workers: 1}, &arena)
		if n := alloctest.PerRun(50, func() {
			dst, _ = jb.probeInt64PairsBatch(dst, probe, joinProbeInner, joinProbeOptions{Workers: 1}, &arena)
		}); n != 0 {
			t.Fatalf("highChunk=%v warm allocs=%.2f, want 0", highChunk, n)
		}
	}
}

func TestLane31ILooksLikeFloatStart(t *testing.T) {
	cases := []string{
		"", "0", "-0", "123", "-12.34", "+5", ".5", "1e9", "inf", "-Infinity", "NaN", "0x1p0",
		"abc", "user-123", " 1", "foo", "true", "false", "null", "uuid-abc-123",
	}
	for _, s := range cases {
		_, err := strconv.ParseFloat(s, 64)
		if err == nil && !looksLikeFloatStart([]byte(s)) {
			t.Fatalf("looksLikeFloatStart(%q)=false but strconv.ParseFloat succeeded", s)
		}
	}
	// Verify every single-byte string that parses as float is accepted.
	var buf [4]byte
	for b := range 256 {
		buf[0] = byte(b)
		buf[1] = '1'
		if _, err := strconv.ParseFloat(string(buf[:2]), 64); err == nil && !looksLikeFloatStart(buf[:2]) {
			t.Fatalf("looksLikeFloatStart(%q)=false but ParseFloat succeeded", string(buf[:2]))
		}
	}
}

func TestLane31ILateralPK4WayNullAndDeleteParity(t *testing.T) {
	rng := rand.New(rand.NewPCG(31, 9))
	const numEntities = 200
	entities := make([]LateralPKEntityRow, numEntities)
	for i := range numEntities {
		entities[i] = LateralPKEntityRow{
			TenantID:  1,
			ID:        int64(i + 1),
			HasDelete: i%7 == 0,
			Score:     int64(i * 10),
		}
	}
	tbl := NewLateralPKTable(entities)
	outer := make([]LateralPKOuterRow, 43) // non-multiple of 4
	for i := range outer {
		outer[i] = LateralPKOuterRow{
			EntityID: int64(rng.IntN(numEntities + 40)),
			IsNull:   i%5 == 0 || i == 1 || i == 42,
			OuterTag: int64(i * 100),
		}
	}
	var sc LateralPKScratch
	got := ExecuteDecorrelatedLateralPK(tbl, 1, outer, true, 0, &sc)
	var want []LateralPKOutputRow
	var wHits, wMiss, wNull, wDel uint64
	for i, o := range outer {
		if o.IsNull {
			wNull++
			continue
		}
		idx, ok := tbl.Lookup(1, o.EntityID)
		if !ok {
			wMiss++
			continue
		}
		if tbl.hasDelete[idx] != 0 {
			wDel++
			continue
		}
		wHits++
		want = append(want, LateralPKOutputRow{
			OuterIdx:  uint32(i),
			EntityIdx: idx,
			OuterTag:  o.OuterTag,
			EntityID:  o.EntityID,
			Score:     tbl.scores[idx],
		})
	}
	if !slices.Equal(got, want) || sc.Hits != wHits || sc.Misses != wMiss || sc.NullSkipped != wNull || sc.DeletedSkipped != wDel {
		t.Fatalf("4-way SWAR mismatch: got=(len=%d h=%d m=%d n=%d d=%d) want=(len=%d h=%d m=%d n=%d d=%d)",
			len(got), sc.Hits, sc.Misses, sc.NullSkipped, sc.DeletedSkipped,
			len(want), wHits, wMiss, wNull, wDel)
	}
}

func TestLane31IYannakakisEmitMatchesCount(t *testing.T) {
	plan := buildSkewedSnowflake5(1024, 128, false)
	var s YannakakisScratch
	if _, err := s.Reduce(plan); err != nil {
		t.Fatal(err)
	}
	wantCount, err := s.Enumerate(plan, nil)
	if err != nil {
		t.Fatal(err)
	}
	gotCount := 0
	enumCount, err := s.Enumerate(plan, func(_ []int) bool {
		gotCount++
		return true
	})
	if err != nil || enumCount != wantCount || gotCount != wantCount {
		t.Fatalf("enumerate mismatch: nil=%d emitReturn=%d emitCalls=%d err=%v", wantCount, enumCount, gotCount, err)
	}
}

func BenchmarkLane31IYannakakisEmit4Way(b *testing.B) {
	plan := buildSkewedStar4(8192, 1024)
	var s YannakakisScratch
	_, _ = s.Reduce(plan)
	_, _ = s.Enumerate(plan, nil)
	sink := 0
	emit := func(rows []int) bool {
		sink += rows[0]
		return true
	}
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		if _, err := s.Reduce(plan); err != nil {
			b.Fatal(err)
		}
		if _, err := s.Enumerate(plan, emit); err != nil {
			b.Fatal(err)
		}
	}
	_ = sink
}
