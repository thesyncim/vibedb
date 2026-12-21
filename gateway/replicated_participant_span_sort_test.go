package gateway

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"math/rand/v2"
	"runtime"
	"slices"
	"testing"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
)

type testReadSpans []distributedtxn.ReadSpan

func (s testReadSpans) Len() int { return len(s) }

func (s testReadSpans) Range(fn func(distributedtxn.ReadSpan) error) error {
	for _, span := range s {
		if err := fn(span); err != nil {
			return err
		}
	}
	return nil
}

// rangeCheckOracle builds the expected checks with every row in memory, the
// way validation worked before it streamed.
func rangeCheckOracle(relation uint16, owner distributedtxn.ID, spans []distributedtxn.ReadSpan, rows map[string][]byte) []distributedtxn.RangeCheck {
	var checks []distributedtxn.RangeCheck
	for _, span := range spans {
		var keys []string
		for k := range rows {
			o := []byte(k)
			if (span.After == nil || bytes.Compare(o, span.After) > 0) && (span.Through == nil || bytes.Compare(o, span.Through) <= 0) {
				keys = append(keys, k)
			}
		}
		slices.Sort(keys)
		after := span.After
		for start := 0; ; start += maxRangeCheckRows {
			end := min(start+maxRangeCheckRows, len(keys))
			c := distributedtxn.RangeCheck{Relation: relation, Owner: owner, After: after, Through: span.Through}
			if end < len(keys) {
				c.Through = []byte(keys[end-1])
			}
			for _, k := range keys[start:end] {
				v := rows[k]
				c.Rows.AddRow([]byte(k), uint64(len(v)), sha256.Sum256(v))
			}
			checks = append(checks, c)
			if end == len(keys) {
				break
			}
			after = c.Through
		}
	}
	return checks
}

func cloneRangeCheck(c distributedtxn.RangeCheck) distributedtxn.RangeCheck {
	c.After, c.Through = bytes.Clone(c.After), bytes.Clone(c.Through)
	if len(c.After) == 0 {
		c.After = nil
	}
	if len(c.Through) == 0 {
		c.Through = nil
	}
	return c
}

// TestRangeChecksStreamInBoundedMemory validates spans holding 120,000 read
// rows with a 64 KiB sort run, so the rows go through many spilled runs. The
// checks must equal an in-memory oracle in order and content (written keys
// exempt, rows outside spans ignored, an empty span still checked), and the
// build must allocate a small fraction of the rows' size: it may keep no
// per-row state.
func TestRangeChecksStreamInBoundedMemory(t *testing.T) {
	prev := spanRowSortRunBytes
	spanRowSortRunBytes = 64 << 10
	t.Cleanup(func() { spanRowSortRunBytes = prev })

	const table = "accounts"
	const relation = 7
	s := &ReplicatedShardParticipantStore{scratchDir: t.TempDir()}
	snap := &Snapshot{}
	s.catalogIndex.Store(&replicatedParticipantCatalogIndex{
		generation: snap.Generation(),
		profiles: map[string]replicatedParticipantTableInfo{
			table: {profile: ReplicatedTableProfile{Table: table, Relation: relation}},
		},
	})
	g := &replicatedParticipantGroup{keyIdx: map[string]uint32{}}

	const n = 120_000
	reads := acquireTxnReadLog()
	reads.scratchDir = s.scratchDir
	defer releaseTxnReadLog(reads)
	rows := make(map[string][]byte, n)
	written := make(map[string]bool)
	rng := rand.New(rand.NewPCG(1, 2))
	for _, i := range rng.Perm(n) {
		order := []byte(fmt.Sprintf("k%07d", i))
		value := []byte(fmt.Sprintf("v%d", i*7))
		key := EncodeDistributedOrderedKey(table, order)
		reads.record(key, true, value, replicatedKeyKindUnknown, 1)
		if i%1000 == 3 {
			written[string(key)] = true
			continue
		}
		rows[string(order)] = value
	}
	if reads.spill == nil {
		t.Fatal("read log did not spill")
	}
	spans := testReadSpans{
		{Prefix: EncodeDistributedTablePrefix(table), Through: []byte("k0000999")},
		{Prefix: EncodeDistributedTablePrefix(table), After: []byte("k0001500"), Through: []byte("k0001500\x00")},
		{Prefix: EncodeDistributedTablePrefix(table), After: []byte("k0002000"), Through: []byte("k0090000")},
		{Prefix: EncodeDistributedTablePrefix(table), After: []byte("k0100000")},
	}
	owner := distributedtxn.ID{9}
	isWritten := func(key []byte, _ observedKeySnapshot) bool { return written[string(key)] }

	var got []distributedtxn.RangeCheck
	if err := s.streamRangeChecks(snap, ReplicatedRoute{}, g, reads, spans, owner, isWritten, func(c distributedtxn.RangeCheck) error {
		got = append(got, cloneRangeCheck(c))
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	want := rangeCheckOracle(relation, owner, spans, rows)
	if len(got) != len(want) {
		t.Fatalf("%d checks, want %d", len(got), len(want))
	}
	for i := range want {
		if !bytes.Equal(got[i].After, want[i].After) || !bytes.Equal(got[i].Through, want[i].Through) || got[i].Rows != want[i].Rows || got[i].Relation != want[i].Relation || got[i].Owner != want[i].Owner {
			t.Fatalf("check %d = %+v, want %+v", i, got[i], want[i])
		}
	}

	// Memory: the in-span rows are about 100,000 * (order + digest) bytes;
	// a build that keeps them allocates tens of megabytes.
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	checks := 0
	if err := s.streamRangeChecks(snap, ReplicatedRoute{}, g, reads, spans, owner, isWritten, func(distributedtxn.RangeCheck) error {
		checks++
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	runtime.ReadMemStats(&after)
	allocated := after.TotalAlloc - before.TotalAlloc
	t.Logf("%d checks, %d bytes allocated", checks, allocated)
	if limit := uint64(16 * spanRowSortRunBytes); allocated > limit {
		t.Fatalf("range-check build allocated %d bytes, want at most %d (sixteen sort runs)", allocated, limit)
	}
}
