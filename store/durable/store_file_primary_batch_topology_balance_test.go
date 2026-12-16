package durable

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/thesyncim/vibedb/internal/storeio"
)

// randomIngestLeafIndex tracks the routed leaf of every reference key so a
// test can name the output leaves of a split without rescanning between
// batches: a batch that does not split leaves every old key in its leaf.
type randomIngestLeafIndex struct {
	bucket map[string]storeio.BucketID
}

func newRandomIngestLeafIndex() *randomIngestLeafIndex {
	return &randomIngestLeafIndex{bucket: map[string]storeio.BucketID{}}
}

// refresh routes every reference key and returns the buckets whose key set is
// not a superset of their previous one, plus every bucket that now holds a key
// from such a source: the outputs of the splits since the last refresh.
func (x *randomIngestLeafIndex) refresh(
	tb testing.TB, c *Table, reference map[string][]byte,
) (outputs map[storeio.BucketID][][]byte) {
	tb.Helper()
	sources := map[storeio.BucketID]bool{}
	next := make(map[string]storeio.BucketID, len(reference))
	for key := range reference {
		bucket := randomIngestRoute(tb, c, []byte(key))
		if old, ok := x.bucket[key]; ok && old != bucket {
			sources[old] = true
		}
		next[key] = bucket
	}
	outputs = map[storeio.BucketID][][]byte{}
	if len(sources) != 0 {
		for key, old := range x.bucket {
			if sources[old] {
				outputs[next[key]] = nil
			}
		}
		for key, bucket := range next {
			if _, ok := outputs[bucket]; ok {
				outputs[bucket] = append(outputs[bucket], []byte(key))
			}
		}
		for bucket := range outputs {
			slices.SortFunc(outputs[bucket], bytes.Compare)
		}
	}
	x.bucket = next
	return outputs
}

// probeRows returns count new keys that sort strictly inside rows (each one
// immediately after a non-final row), so they route to the same leaf.
func randomIngestProbeRows(
	h *randomIngestHarness, rows [][]byte, count int,
) (keys, values [][]byte) {
	if len(rows) < 2 {
		return nil, nil
	}
	count = min(count, len(rows)-1)
	for at := range count {
		base := rows[at*(len(rows)-1)/count]
		key := append(slices.Clone(base), 0, byte(h.rng.Uint32()|1))
		keys = append(keys, key)
		switch h.variant.shape {
		case randomIngestJSON200, randomIngestJSON2700:
			id := h.rng.Uint64()
			values = append(values, fmt.Appendf(nil, `{"id":%d,"v":"probe"}`, id))
		default:
			values = append(values, h.small)
		}
	}
	return keys, values
}

// TestPrimaryBatchTopologyBalancedSplitLeavesRoom drives random-key batches
// past leaf capacity in the compact geometry and proves, at every split, that
// no output leaf was left at its cap: a follow-up random batch routed into any
// output leaf publishes without another split. The final content equals a
// reference map, and the store is Verify-clean after reopen.
//
// row-capped: 8-byte keys and 1-byte values reach the 4096-row compact cap.
// byte-capped: the ledger shape reaches the 64 KiB compact extent first; the
// run continues until already-balanced leaves split again.
// byte-capped-k-way: 900-row random batches land in a capped leaf, so the
// canonical planner needs three or more ranges.
//
// The 256-slot geometry keeps its canonical cuts (see
// balancePrimaryBatchTopologyCuts) and is pinned by
// TestPrimaryBatchTopologyAppendShapedKeepsCanonicalCuts.
func TestPrimaryBatchTopologyBalancedSplitLeavesRoom(t *testing.T) {
	cases := []struct {
		name      string
		variant   randomIngestVariant
		ops       int
		batchRows int
		minLeaves int
	}{
		{"row-capped", randomIngestVariant{
			shape: randomIngestTiny, lane: randomIngestUpdate,
			durability: DurabilityBufferedVisible,
		}, 3000, randomIngestRowsPerOp, 4},
		{"byte-capped", randomIngestVariant{
			shape: randomIngestLedger, lane: randomIngestUpdate,
			durability: DurabilityBufferedVisible,
		}, 2400, randomIngestRowsPerOp, 8},
		{"byte-capped-k-way", randomIngestVariant{
			shape: randomIngestLedger, lane: randomIngestUpdate,
			durability: DurabilityBufferedVisible, maxBatch: 1024,
		}, 12, 900, 6},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			h := newRandomIngestHarness(t, dir, tc.variant, 7)
			h.reference = map[string][]byte{}
			index := newRandomIngestLeafIndex()
			splitBatches, probes, maxOutputs := 0, 0, 0
			var wideKeys, wideValues [][]byte
			for op := range tc.ops {
				before := h.coll.Stats().PrimaryLeafSplits
				keys, values := h.keys[:], h.values[:]
				if tc.batchRows == randomIngestRowsPerOp {
					h.nextRows()
				} else {
					// The first wide batch seeds one leaf below its cap, so later
					// wide batches split a populated leaf rather than an empty one.
					rows := tc.batchRows
					if op == 0 {
						rows = tc.batchRows * 2 / 3
					}
					wideKeys, wideValues = wideKeys[:0], wideValues[:0]
					for range rows {
						key := make([]byte, 24)
						for at := range key {
							key[at] = byte(h.rng.Uint32())
						}
						wideKeys = append(wideKeys, key)
						wideValues = append(wideValues, h.small)
					}
					keys, values = wideKeys, wideValues
				}
				if err := h.apply(keys, values); err != nil {
					t.Fatalf("op %d: %v", op, err)
				}
				if h.coll.Stats().PrimaryLeafSplits == before {
					for _, key := range keys {
						index.bucket[string(key)] = randomIngestRoute(t, h.coll, key)
					}
					continue
				}
				splitBatches++
				outputs := index.refresh(t, h.coll, h.reference)
				maxOutputs = max(maxOutputs, len(outputs))
				if len(outputs) < 2 {
					t.Fatalf("op %d split into %d tracked output leaves", op, len(outputs))
				}
				for bucket, rows := range outputs {
					keys, values := randomIngestProbeRows(h, rows, randomIngestRowsPerOp)
					if len(keys) == 0 {
						continue
					}
					probeBefore := h.coll.Stats().PrimaryLeafSplits
					if err := h.apply(keys, values); err != nil {
						t.Fatalf("op %d probe of leaf %d: %v", op, bucket, err)
					}
					if got := h.coll.Stats().PrimaryLeafSplits - probeBefore; got != 0 {
						t.Fatalf("op %d: output leaf %d (%d rows) split %d time(s) "+
							"on a %d-row follow-up batch; it was left at its cap",
							op, bucket, len(rows), got, len(keys))
					}
					for _, key := range keys {
						if got := randomIngestRoute(t, h.coll, key); got != bucket {
							t.Fatalf("probe key routed to leaf %d, want %d", got, bucket)
						}
						index.bucket[string(key)] = bucket
					}
					probes++
				}
			}
			if leaves := h.coll.primaryRouter.Load().Len(); leaves < tc.minLeaves {
				t.Fatalf("%d ops produced %d leaves, want at least %d",
					tc.ops, leaves, tc.minLeaves)
			}
			if h.coll.primaryBalancedTopologyCuts.Load() == 0 {
				t.Fatal("no split used balanced cuts")
			}
			if tc.batchRows > randomIngestRowsPerOp && maxOutputs < 3 {
				t.Fatalf("wide batches split into at most %d leaves, want a K-way split",
					maxOutputs)
			}
			t.Logf("%d split batches (widest %d-way), %d output-leaf probes, %d leaves, %d rows",
				splitBatches, maxOutputs, probes, h.coll.primaryRouter.Load().Len(), h.coll.Len())
			randomIngestCheckReference(t, h.coll, h.reference)
			randomIngestReopenAndVerify(t, h, randomIngestOptions(tc.variant))
		})
	}
}

func randomIngestCheckReference(
	tb testing.TB, c *Table, reference map[string][]byte,
) {
	tb.Helper()
	if got := c.Len(); got != uint64(len(reference)) {
		tb.Fatalf("live rows = %d, want %d", got, len(reference))
	}
	for key, want := range reference {
		got, found, err := c.AppendRaw(nil, []byte(key))
		if err != nil || !found || !bytes.Equal(got, want) {
			tb.Fatalf("row %x = %d bytes, found %v, err %v; want %d bytes",
				key, len(got), found, err, len(want))
		}
	}
}

// randomIngestReopenAndVerify closes the harness, runs the offline Verify
// walker on the data file, and, for standalone tables, reopens it and
// compares the content to the reference again.
func randomIngestReopenAndVerify(
	t *testing.T, h *randomIngestHarness, options Options,
) {
	t.Helper()
	if h.group != nil {
		if err := h.group.Close(); err != nil {
			t.Fatalf("close group: %v", err)
		}
	} else if err := h.coll.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	path := filepath.Join(h.dir, "system.vjc")
	file, err := os.OpenFile(path, os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	report, err := Verify(file)
	if err != nil || !report.OK() {
		t.Fatalf("Verify: err %v findings %v", err, report.Findings)
	}
	if h.group != nil {
		return
	}
	reopened, err := Open(file, options)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer reopened.Close()
	randomIngestCheckReference(t, reopened, h.reference)
}

// TestPrimaryBatchTopologyAppendShapedKeepsCanonicalCuts pins that a batch
// whose new keys all sort after the leaf's last row keeps the canonical
// maximal-prefix cuts byte for byte, so time-ordered ingest keeps its density,
// while a batch with a new key inside the leaf is rebalanced.
func TestPrimaryBatchTopologyAppendShapedKeepsCanonicalCuts(t *testing.T) {
	for _, maintainSlots := range []bool{false, true} {
		t.Run(fmt.Sprintf("slots=%v", maintainSlots), func(t *testing.T) {
			options := randomIngestOptions(randomIngestVariant{
				shape: randomIngestTiny, durability: DurabilitySync,
			})
			c := openTxnNamedTable(t, t.TempDir(), "system", options).Table
			value := storeio.CommonPrimaryLeafValue{Inline: bytes.Repeat([]byte{5}, 120)}
			row := func(i int) storeio.CommonPrimaryLeafRecord {
				return storeio.CommonPrimaryLeafRecord{
					Key: fmt.Appendf(nil, "k%08d", i), Value: value,
				}
			}
			// A current leaf that exactly fills one canonical span.
			var current []storeio.CommonPrimaryLeafRecord
			for i := 0; ; i++ {
				next := append(slices.Clone(current), row(10*i))
				starts, err := c.primaryBatchTopologyStarts(nil, next, maintainSlots)
				if err != nil {
					t.Fatal(err)
				}
				if len(starts) != 1 {
					break
				}
				current = next
			}
			lastIndex := 10 * (len(current) - 1)

			appended := slices.Clone(current)
			for i := 1; i <= 8; i++ {
				appended = append(appended, row(lastIndex+i))
			}
			canonical, _, err := c.planPrimaryBatchTopologyCanonicalCuts(
				current, appended, maintainSlots,
			)
			if err != nil || len(canonical) == 0 {
				t.Fatalf("canonical append cuts = %d, %v", len(canonical), err)
			}
			want := slices.Clone(canonical)
			balancedBefore := c.primaryBalancedTopologyCuts.Load()
			got, _, err := c.planPrimaryBatchTopologyCuts(current, appended, maintainSlots)
			if err != nil {
				t.Fatal(err)
			}
			if !slices.EqualFunc(got, want, bytes.Equal) {
				t.Fatalf("append-shaped cuts %q, want canonical %q", got, want)
			}
			if c.primaryBalancedTopologyCuts.Load() != balancedBefore {
				t.Fatal("append-shaped batch was rebalanced")
			}
			// The canonical cut leaves the left range at its cap.
			if left := primaryBatchTopologyLowerBound(appended, 0, want[0]); left < len(current) {
				t.Fatalf("canonical append left range = %d rows, want >= %d", left, len(current))
			}

			// One new key in the middle of the leaf: balanced in the compact
			// geometry; the 256-slot geometry keeps its canonical cuts.
			inside := slices.Clone(current)
			middle := row(10*(len(current)/2) + 1)
			at := primaryBatchTopologyLowerBound(inside, 0, middle.Key)
			inside = slices.Insert(inside, at, middle)
			for i := 1; i <= 7; i++ {
				inside = append(inside, row(lastIndex+i))
			}
			canonical, _, err = c.planPrimaryBatchTopologyCanonicalCuts(
				current, inside, maintainSlots,
			)
			if err != nil || len(canonical) == 0 {
				t.Fatalf("canonical inside cuts = %d, %v", len(canonical), err)
			}
			want = slices.Clone(canonical)
			got, _, err = c.planPrimaryBatchTopologyCuts(current, inside, maintainSlots)
			if err != nil {
				t.Fatal(err)
			}
			if len(got) != len(want) {
				t.Fatalf("balanced cut count %d, canonical %d", len(got), len(want))
			}
			if slices.EqualFunc(got, want, bytes.Equal) {
				t.Fatalf("inside batch kept canonical cuts %q", want)
			}
			left := primaryBatchTopologyLowerBound(inside, 0, got[0])
			if left < len(inside)/2-2 || left > len(inside)/2+2 {
				t.Fatalf("balanced left range = %d of %d rows", left, len(inside))
			}

			// A wide batch interleaved through the leaf needs K >= 3 canonical
			// ranges; the balanced ranges keep K and are equal within a row.
			wide := slices.Clone(current)
			if maintainSlots {
				// Leave slack in the final range. Ten completely full
				// 256-slot ranges have only one possible set of cuts.
				for i := range len(current) {
					for j := 1; j <= 9-i%2; j++ {
						wide = append(wide, row(10*i+j))
					}
				}
				for extra := 10; len(wide) < 3*storeio.CommonPrimaryLeafWideSlots; extra++ {
					wide = append(wide, row(lastIndex+extra))
				}
			} else {
				for i := range len(current) {
					wide = append(wide, row(10*i+3))
					if i%10 < 3 {
						wide = append(wide, row(10*i+6))
					}
				}
			}
			slices.SortFunc(wide, func(a, b storeio.CommonPrimaryLeafRecord) int {
				return bytes.Compare(a.Key, b.Key)
			})
			canonical, _, err = c.planPrimaryBatchTopologyCanonicalCuts(
				current, wide, maintainSlots,
			)
			if err != nil || len(canonical) < 2 {
				t.Fatalf("canonical wide cuts = %d, %v; want K >= 3", len(canonical), err)
			}
			want = slices.Clone(canonical)
			got, _, err = c.planPrimaryBatchTopologyCuts(current, wide, maintainSlots)
			if err != nil {
				t.Fatal(err)
			}
			if len(got) != len(want) || slices.EqualFunc(got, want, bytes.Equal) {
				t.Fatalf("wide cuts %d (canonical %d), equal=%v",
					len(got), len(want), slices.EqualFunc(got, want, bytes.Equal))
			}
			ranges := len(got) + 1
			first := 0
			for rank := 0; rank < ranges; rank++ {
				end := len(wide)
				if rank < len(got) {
					end = primaryBatchTopologyLowerBound(wide, first, got[rank])
				}
				if size := end - first; size < len(wide)/ranges-1 || size > len(wide)/ranges+1 {
					t.Fatalf("wide range %d = %d rows of %d over %d ranges",
						rank, size, len(wide), ranges)
				}
				first = end
			}
		})
	}
}

// BenchmarkPrimaryBatchTopologyCuts measures one split's cut computation for
// a capped compact leaf receiving three keys inside its range: the canonical
// fixed point alone, and the canonical fixed point plus balancing and its
// verification. Planner scratch is writer-owned, so neither allocates once
// warm.
func BenchmarkPrimaryBatchTopologyCuts(b *testing.B) {
	options := randomIngestOptions(randomIngestVariant{
		shape: randomIngestTiny, durability: DurabilitySync,
	})
	c := openTxnNamedTable(b, b.TempDir(), "system", options).Table
	value := storeio.CommonPrimaryLeafValue{Inline: bytes.Repeat([]byte{5}, 120)}
	row := func(i int) storeio.CommonPrimaryLeafRecord {
		return storeio.CommonPrimaryLeafRecord{Key: fmt.Appendf(nil, "k%08d", i), Value: value}
	}
	var current []storeio.CommonPrimaryLeafRecord
	for i := 0; ; i++ {
		next := append(slices.Clone(current), row(10*i))
		starts, err := c.primaryBatchTopologyStarts(nil, next, false)
		if err != nil {
			b.Fatal(err)
		}
		if len(starts) != 1 {
			break
		}
		current = next
	}
	prospective := slices.Clone(current)
	for _, at := range []int{len(current) / 4, len(current) / 2, 3 * len(current) / 4} {
		inserted := row(10*at + 5)
		position := primaryBatchTopologyLowerBound(prospective, 0, inserted.Key)
		prospective = slices.Insert(prospective, position, inserted)
	}
	for _, mode := range []string{"canonical", "balanced"} {
		b.Run(mode, func(b *testing.B) {
			plan := c.planPrimaryBatchTopologyCuts
			if mode == "canonical" {
				plan = c.planPrimaryBatchTopologyCanonicalCuts
			}
			if _, _, err := plan(current, prospective, false); err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				if _, _, err := plan(current, prospective, false); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
