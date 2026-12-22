package storeio

import (
	"bytes"
	"encoding/binary"
	"errors"
	"math/bits"
	"testing"

	"github.com/thesyncim/vibedb/internal/benchcorpus"
	"github.com/thesyncim/vibejson"
)

func stampedCompactTestRecords(count int, stamp func(row int) RowStamp) []CommonPrimaryLeafRecord {
	corpus := benchcorpus.Corpus(count, false)
	records := make([]CommonPrimaryLeafRecord, count)
	for i := range corpus {
		records[i] = CommonPrimaryLeafRecord{
			Key: []byte(corpus[i].Key), Value: CommonPrimaryLeafValue{Inline: corpus[i].JSON},
			StampWall: stamp(i).Wall, StampLogical: stamp(i).Logical,
		}
	}
	return records
}

func openStampedCompactTestPage(t testing.TB, records []CommonPrimaryLeafRecord) ([]byte, CompactPrimaryStripeView) {
	t.Helper()
	storeID := unifiedTestStoreID()
	page, err := EncodeBestCompactPrimaryStripe(
		make([]byte, CommonPrimaryLeafMaxExtentBytes),
		CommonPrimaryLeafHeader{StoreID: storeID, Generation: 1, Bucket: 0},
		storeID, records, NewUnifiedPrimaryLeafBuilder(),
	)
	if err != nil {
		t.Fatal(err)
	}
	logicalID, _ := CommonPrimaryLeafLogicalID(0)
	view, err := OpenCompactPrimaryStripe(
		page, storeID, 0,
		PageRef{
			Offset: 4096, Length: uint32(len(page)), LogicalID: logicalID,
			Generation: 1, Kind: PagePrimaryLeaf,
		},
		1, unifiedTestBounds(),
	)
	if err != nil {
		t.Fatal(err)
	}
	return page, view
}

func TestCompactPrimaryStripeStampsRoundTrip(t *testing.T) {
	const wall = int64(1_766_300_000_000_000_000)
	for _, tc := range []struct {
		name  string
		stamp func(row int) RowStamp
	}{
		{"one entry", func(int) RowStamp { return RowStamp{Wall: wall} }},
		{"consecutive logical", func(row int) RowStamp { return RowStamp{Wall: wall, Logical: int32(row)} }},
		{"spread over an hour", func(row int) RowStamp {
			return RowStamp{Wall: wall + int64(row)*3_600_000_000_000/400, Logical: int32(row % 3)}
		}},
		{"extremes", func(row int) RowStamp {
			if row%2 == 0 {
				return RowStamp{Wall: 1<<63 - 1, Logical: 1<<31 - 1}
			}
			return RowStamp{Logical: 1}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			records := stampedCompactTestRecords(400, tc.stamp)
			_, view := openStampedCompactTestPage(t, records)
			if !view.HasStamps() {
				t.Fatal("stamped stripe reports no stamps")
			}
			for row := range records {
				got, ok := view.StampAt(row)
				if !ok || got != records[row].Stamp() {
					t.Fatalf("row %d stamp=%+v ok=%v want=%+v", row, got, ok, records[row].Stamp())
				}
			}
			if _, ok := view.StampAt(len(records)); ok {
				t.Fatal("stamp past the last row")
			}
			rendered, err := view.RenderRecordsWithScratch(NewPrimaryLeafMutationScratch(CommonPrimaryLeafMaxExtentBytes))
			if err != nil {
				t.Fatal(err)
			}
			for row := range rendered {
				if rendered[row].Stamp() != records[row].Stamp() {
					t.Fatalf("rendered row %d stamp=%+v want=%+v", row, rendered[row].Stamp(), records[row].Stamp())
				}
			}
			// A rebuild from rendered records reproduces the stripe exactly.
			again, _ := openStampedCompactTestPage(t, rendered)
			first, _ := openStampedCompactTestPage(t, records)
			if !bytes.Equal(again, first) {
				t.Fatal("rebuild from rendered records changed the stripe")
			}
		})
	}
}

// TestCompactPrimaryStripeStampSpaceCost pins the per-row cost of stamps: a
// leaf written by one entry pays only the 16-byte section header, and an
// unstamped leaf pays nothing.
func TestCompactPrimaryStripeStampSpaceCost(t *testing.T) {
	const rows = 400
	const wall = int64(1_766_300_000_000_000_000)
	plain := stampedCompactTestRecords(rows, func(int) RowStamp { return RowStamp{} })
	builder := NewUnifiedPrimaryLeafBuilder()
	unstamped, err := BuildCompactPrimaryStripePayload(plain, builder)
	if err != nil {
		t.Fatal(err)
	}
	unstampedBytes := len(unstamped)
	if unstamped[11]&compactPrimaryHasStamps != 0 {
		t.Fatal("unstamped stripe sets the stamp flag")
	}
	for _, tc := range []struct {
		name  string
		stamp func(row int) RowStamp
		want  int
	}{
		{"one entry", func(int) RowStamp { return RowStamp{Wall: wall} }, compactPrimaryStampHeader},
		// 400 distinct logical counters: 9 bits a row.
		{"one clock, many logical", func(row int) RowStamp { return RowStamp{Wall: wall, Logical: int32(row)} },
			compactPrimaryStampHeader + (rows*9+7)/8},
		// Rows a millisecond apart over 400 ms: 29 bits a row.
		{"milliseconds apart", func(row int) RowStamp { return RowStamp{Wall: wall + int64(row)*1_000_000} },
			compactPrimaryStampHeader + (rows*29+7)/8},
	} {
		stamped, err := BuildCompactPrimaryStripePayload(stampedCompactTestRecords(rows, tc.stamp), builder)
		if err != nil {
			t.Fatal(err)
		}
		if got := len(stamped) - unstampedBytes; got != tc.want {
			t.Fatalf("%s: stamp section costs %d bytes, want %d", tc.name, got, tc.want)
		}
		t.Logf("%s: %d stamp bytes for %d rows (%.2f bytes a row)", tc.name, tc.want, rows, float64(tc.want)/rows)
	}
}

func TestCompactPrimaryStripeRefusesMixedStamps(t *testing.T) {
	records := stampedCompactTestRecords(50, func(row int) RowStamp {
		if row == 17 {
			return RowStamp{}
		}
		return RowStamp{Wall: 10, Logical: int32(row)}
	})
	if _, err := BuildCompactPrimaryStripePayload(records, NewUnifiedPrimaryLeafBuilder()); !errors.Is(err, ErrInvalidWrite) {
		t.Fatalf("mixed stamps: err=%v, want ErrInvalidWrite", err)
	}
	records[17].SetStamp(RowStamp{Wall: -1})
	if _, err := BuildCompactPrimaryStripePayload(records, NewUnifiedPrimaryLeafBuilder()); !errors.Is(err, ErrInvalidWrite) {
		t.Fatalf("negative stamp: err=%v, want ErrInvalidWrite", err)
	}
}

func TestCompactPrimaryStripeStampSectionCorruption(t *testing.T) {
	records := stampedCompactTestRecords(64, func(row int) RowStamp {
		return RowStamp{Wall: 1000 + int64(row), Logical: 1}
	})
	builder := NewUnifiedPrimaryLeafBuilder()
	payload, err := BuildCompactPrimaryStripePayload(records, builder)
	if err != nil {
		t.Fatal(err)
	}
	payload = bytes.Clone(payload)
	// 64 wall deltas of 6 bits and no logical deltas follow the header.
	section := len(payload) - compactPrimaryStampHeader - (64*6+7)/8
	open := func(payload []byte) error {
		_, err := decodeCompactStripe(payload, PageHeader{Generation: 1, PageSize: 64 << 10},
			unifiedTestStoreID(), 0, unifiedTestBounds(), true, false, false)
		return err
	}
	if err := open(payload); err != nil {
		t.Fatalf("intact stamped payload: %v", err)
	}
	for _, tc := range []struct {
		name   string
		damage func([]byte) []byte
	}{
		{"flag without section", func(p []byte) []byte {
			return bytes.Clone(p[:section])
		}},
		{"truncated deltas", func(p []byte) []byte { return bytes.Clone(p[:len(p)-1]) }},
		{"wall width too wide", func(p []byte) []byte {
			p = bytes.Clone(p)
			p[section+12] = 64
			return p
		}},
		{"unknown mode", func(p []byte) []byte {
			p = bytes.Clone(p)
			p[section+14] = 2
			return p
		}},
		{"direct mode with an index width", func(p []byte) []byte {
			p = bytes.Clone(p)
			p[section+15] = 1
			return p
		}},
		{"section without flag", func(p []byte) []byte {
			p = bytes.Clone(p)
			p[11] &^= compactPrimaryHasStamps
			return p
		}},
		{"unknown flag", func(p []byte) []byte {
			p = bytes.Clone(p)
			p[11] |= 1 << 3
			return p
		}},
	} {
		if err := open(tc.damage(payload)); !errors.Is(err, ErrCommonPrimaryLeafCorrupt) {
			t.Fatalf("%s: err=%v, want ErrCommonPrimaryLeafCorrupt", tc.name, err)
		}
	}
}

// TestStampedRecordsRefusedOutsideTheCompactStripe proves no other leaf class
// can silently drop a row's version, and that the compact patch lanes, which
// carry no stamps, decline a stamped stripe to the complete planner.
func TestStampedRecordsRefusedOutsideTheCompactStripe(t *testing.T) {
	records := stampedCompactTestRecords(8, func(row int) RowStamp { return RowStamp{Wall: 5, Logical: int32(row)} })
	for row := range records {
		records[row].Slot = uint8(row)
	}
	storeID := unifiedTestStoreID()
	header := CommonPrimaryLeafHeader{StoreID: storeID, Generation: 1, Bucket: 0, PageSize: CommonPrimaryLeafWideBytes}
	if _, err := EncodeCommonPrimaryLeaf(
		make([]byte, CommonPrimaryLeafWideBytes), CommonPrimaryLeafWide, header, storeID, records, unifiedTestBounds(),
	); !errors.Is(err, ErrPrimaryLeafStampUnsupported) {
		t.Fatalf("common leaf: err=%v, want ErrPrimaryLeafStampUnsupported", err)
	}
	if _, err := EncodeCommonPrimaryUnifiedLeaf(
		make([]byte, CommonPrimaryLeafWideBytes), header, storeID, records, unifiedTestBounds(),
		NewUnifiedPrimaryLeafBuilder(),
	); !errors.Is(err, ErrPrimaryLeafStampUnsupported) {
		t.Fatalf("unified leaf: err=%v, want ErrPrimaryLeafStampUnsupported", err)
	}

	_, view := openStampedCompactTestPage(t, records)
	unstampedReplacement := []CommonPrimaryUnifiedReplacement{{Key: records[3].Key, Value: records[3].Value.Inline, Slot: 3}}
	if _, ok, err := view.PatchCompactPrimaryStripeReplacements(
		make([]byte, CommonPrimaryLeafMaxExtentBytes), 2, unstampedReplacement, NewUnifiedPrimaryLeafBuilder(),
	); ok || err != nil {
		t.Fatalf("unstamped replacement on a stamped stripe: ok=%v err=%v, want a decline", ok, err)
	}
	if _, ok, err := view.ConservativeScalarReplacementBatchPayload(unstampedReplacement); ok || err != nil {
		t.Fatalf("unstamped replacement batch bound: ok=%v err=%v, want a decline", ok, err)
	}
	plain := stampedCompactTestRecords(8, func(int) RowStamp { return RowStamp{} })
	_, plainView := openStampedCompactTestPage(t, plain)
	if _, ok, err := plainView.PatchCompactPrimaryStripeReplacements(
		make([]byte, CommonPrimaryLeafMaxExtentBytes), 2,
		[]CommonPrimaryUnifiedReplacement{{Key: plain[3].Key, Value: plain[3].Value.Inline, Stamp: RowStamp{Wall: 9}, Slot: 3}},
		NewUnifiedPrimaryLeafBuilder(),
	); ok || err != nil {
		t.Fatalf("stamped replacement on an unstamped stripe: ok=%v err=%v, want a decline", ok, err)
	}
}

// bumpScore returns value canonicalized with its "score" digit changed.
func bumpScore(t *testing.T, value []byte) []byte {
	t.Helper()
	updated, err := vibejson.AppendCanonicalize(nil, value)
	if err != nil {
		t.Fatal(err)
	}
	score := bytes.Index(updated, []byte(`"score":`))
	if score < 0 {
		t.Fatal("score field is missing")
	}
	score += len(`"score":`)
	if updated[score] == '9' {
		updated[score] = '8'
	} else {
		updated[score]++
	}
	return updated
}

// TestCompactPrimaryStripeStampPatchMatchesFullPlanner patches a stamped
// stripe in place and checks the page equals a complete rebuild at the same
// generation: value and stamp changes, a same-value restamp (which must not
// take the clone shortcut), restamping the only oldest row (the base moves),
// a switch between direct and dictionary mode, and a replay with the same
// value and stamp (which clones).
func TestCompactPrimaryStripeStampPatchMatchesFullPlanner(t *testing.T) {
	const rows = 200
	const hour = int64(3_600_000_000_000)
	newer := RowStamp{Wall: 1_766_400_000_000_000_000, Logical: 2}
	type change struct {
		rank   int
		value  bool // bump the row's score
		stamp  RowStamp
		scalar bool // carry a scalar certificate
	}
	for _, tc := range []struct {
		name    string
		stamps  func(row int) RowStamp
		changes []change
	}{
		{"value and stamp", entryMixStamps(4, 6*hour), []change{{rank: 73, value: true, stamp: newer, scalar: true}}},
		{"value and stamp, no certificate", entryMixStamps(4, 6*hour), []change{{rank: 73, value: true, stamp: newer}}},
		{"same value restamp", entryMixStamps(4, 6*hour), []change{{rank: 73, stamp: newer}}},
		{"same value restamp with certificate", entryMixStamps(4, 6*hour), []change{{rank: 73, stamp: newer, scalar: true}}},
		{"restamp the only oldest row", func(row int) RowStamp {
			if row == 11 {
				return RowStamp{Wall: 5}
			}
			return RowStamp{Wall: newer.Wall - hour}
		}, []change{{rank: 11, stamp: newer}}},
		{"direct to dictionary", func(row int) RowStamp {
			return RowStamp{Wall: newer.Wall - hour + int64(row)*1_000_003}
		}, func() []change {
			var out []change
			for rank := 0; rank < rows; rank += 2 {
				out = append(out, change{rank: rank, stamp: newer})
			}
			return out
		}()},
		{"one entry to two", func(int) RowStamp { return RowStamp{Wall: newer.Wall - hour} },
			[]change{{rank: 0, stamp: newer}, {rank: 199, value: true, stamp: newer, scalar: true}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			records := stampedCompactTestRecords(rows, tc.stamps)
			for row := range records {
				records[row].Slot = uint8(row)
			}
			_, view := openStampedCompactTestPage(t, records)
			replacements := make([]CommonPrimaryUnifiedReplacement, 0, len(tc.changes))
			full := append([]CommonPrimaryLeafRecord(nil), records...)
			for _, c := range tc.changes {
				value := records[c.rank].Value.Inline
				if c.value {
					value = bumpScore(t, value)
				} else {
					var err error
					if value, err = vibejson.AppendCanonicalize(nil, value); err != nil {
						t.Fatal(err)
					}
				}
				replacement := CommonPrimaryUnifiedReplacement{
					Key: records[c.rank].Key, Value: value, Stamp: c.stamp, Slot: uint8(c.rank),
				}
				if c.scalar {
					certificate, _, resolved, err := view.PatchStableCanonicalReplacementScalarPatch(
						records[c.rank].Key, uint8(c.rank), unifiedScalarCanonicalIndex(t, value), nil,
					)
					if err != nil || !resolved || !certificate.valid() || certificate.exact() == c.value {
						t.Fatalf("certificate: valid=%v exact=%v resolved=%v err=%v",
							certificate.valid(), certificate.exact(), resolved, err)
					}
					replacement.ScalarPatch = certificate
				}
				replacements = append(replacements, replacement)
				full[c.rank].Value.Inline = value
				full[c.rank].SetStamp(c.stamp)
			}
			builder := NewUnifiedPrimaryLeafBuilder()
			fast, ok, err := view.PatchCompactPrimaryStripeReplacements(
				make([]byte, CommonPrimaryLeafMaxExtentBytes), 2, replacements, builder,
			)
			if err != nil || !ok {
				t.Fatalf("stamped patch: ok=%v err=%v", ok, err)
			}
			want, err := EncodeBestCompactPrimaryStripe(
				make([]byte, CommonPrimaryLeafMaxExtentBytes),
				CommonPrimaryLeafHeader{StoreID: unifiedTestStoreID(), Generation: 2, Bucket: 0},
				unifiedTestStoreID(), full, NewUnifiedPrimaryLeafBuilder(),
			)
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(fast, want) {
				t.Fatalf("stamped patch differs from the full planner (fast=%d full=%d)", len(fast), len(want))
			}
			if clone, cloneErr := CloneCompactPrimaryStripeGeneration(
				make([]byte, len(view.page)), view.page, 2,
			); cloneErr == nil && bytes.Equal(fast, clone) {
				t.Fatal("a restamp took the clone shortcut")
			}
		})
	}

	t.Run("replay clones", func(t *testing.T) {
		records := stampedCompactTestRecords(rows, entryMixStamps(4, 6*hour))
		for row := range records {
			records[row].Slot = uint8(row)
		}
		_, view := openStampedCompactTestPage(t, records)
		value, err := vibejson.AppendCanonicalize(nil, records[40].Value.Inline)
		if err != nil {
			t.Fatal(err)
		}
		fast, ok, err := view.PatchCompactPrimaryStripeReplacements(
			make([]byte, CommonPrimaryLeafMaxExtentBytes), 2,
			[]CommonPrimaryUnifiedReplacement{{Key: records[40].Key, Value: value, Stamp: records[40].Stamp(), Slot: 40}},
			NewUnifiedPrimaryLeafBuilder(),
		)
		if err != nil || !ok {
			t.Fatalf("replay: ok=%v err=%v", ok, err)
		}
		clone, err := CloneCompactPrimaryStripeGeneration(make([]byte, len(view.page)), view.page, 2)
		if err != nil || !bytes.Equal(fast, clone) {
			t.Fatalf("replay did not clone: err=%v", err)
		}
	})
}

// TestCompactPrimaryStripeStampPatchAllocs pins the in-place restamp at zero
// allocations once the builder's scratch is warm.
func TestCompactPrimaryStripeStampPatchAllocs(t *testing.T) {
	records := stampedCompactTestRecords(200, entryMixStamps(16, 6*3_600_000_000_000))
	for row := range records {
		records[row].Slot = uint8(row)
	}
	_, view := openStampedCompactTestPage(t, records)
	value := bumpScore(t, records[73].Value.Inline)
	certificate, _, resolved, err := view.PatchStableCanonicalReplacementScalarPatch(
		records[73].Key, 73, unifiedScalarCanonicalIndex(t, value), nil,
	)
	if err != nil || !resolved {
		t.Fatalf("certificate: resolved=%v err=%v", resolved, err)
	}
	replacements := []CommonPrimaryUnifiedReplacement{{
		Key: records[73].Key, Value: value, ScalarPatch: certificate,
		Stamp: RowStamp{Wall: 1_766_400_000_000_000_000}, Slot: 73,
	}}
	builder := NewUnifiedPrimaryLeafBuilder()
	dst := make([]byte, CommonPrimaryLeafMaxExtentBytes)
	patch := func() {
		if _, ok, err := view.PatchCompactPrimaryStripeReplacements(dst, 2, replacements, builder); err != nil || !ok {
			t.Fatalf("patch: ok=%v err=%v", ok, err)
		}
	}
	patch()
	if allocs := testing.AllocsPerRun(50, patch); allocs != 0 {
		t.Fatalf("stamped patch allocates %.1f times a call", allocs)
	}
	// The batch bound charges the stamp section ceiling.
	bound, ok, err := view.ConservativeScalarReplacementBatchPayload(replacements)
	if err != nil || !ok {
		t.Fatalf("batch bound: ok=%v err=%v", ok, err)
	}
	if bound < len(view.payload)-view.stampBytes+compactPrimaryStampSectionCeiling(200) {
		t.Fatalf("batch bound %d does not cover the stamp ceiling", bound)
	}
}

// entryMixStamps models a leaf whose rows were written by entries spread
// over span: rows scatter across entries, as updates to a hot table do.
func entryMixStamps(entries int, span int64) func(row int) RowStamp {
	const wall = int64(1_766_300_000_000_000_000)
	return func(row int) RowStamp {
		entry := (row*7919 + 13) % entries
		return RowStamp{
			Wall:    wall + int64(entry)*span/int64(entries) + int64(entry*7_331),
			Logical: int32(entry % 3),
		}
	}
}

// TestCompactPrimaryStripeStampModeIsTheSmaller measures both encodings for
// rows written hours apart and checks the writer keeps the smaller one.
func TestCompactPrimaryStripeStampModeIsTheSmaller(t *testing.T) {
	const rows = 400
	const hours = int64(6 * 3_600_000_000_000)
	plain := stampedCompactTestRecords(rows, func(int) RowStamp { return RowStamp{} })
	builder := NewUnifiedPrimaryLeafBuilder()
	unstamped, err := BuildCompactPrimaryStripePayload(plain, builder)
	if err != nil {
		t.Fatal(err)
	}
	unstampedBytes := len(unstamped)
	for _, entries := range []int{1, 4, 16, 64, 400} {
		records := stampedCompactTestRecords(rows, entryMixStamps(entries, hours))
		payload, err := BuildCompactPrimaryStripePayload(records, builder)
		if err != nil {
			t.Fatal(err)
		}
		got := len(payload) - unstampedBytes
		// Recompute both candidate sizes independently.
		var base, top RowStamp
		base = RowStamp{Wall: 1<<63 - 1, Logical: 1<<31 - 1}
		distinct := map[RowStamp]bool{}
		for i := range records {
			stamp := records[i].Stamp()
			distinct[stamp] = true
			base.Wall, top.Wall = min(base.Wall, stamp.Wall), max(top.Wall, stamp.Wall)
			base.Logical, top.Logical = min(base.Logical, stamp.Logical), max(top.Logical, stamp.Logical)
		}
		ww := bits.Len64(uint64(top.Wall - base.Wall))
		lw := bits.Len32(uint32(top.Logical - base.Logical))
		direct := 16 + (rows*ww+7)/8 + (rows*lw+7)/8
		want := direct
		dictionary := -1
		if n := len(distinct); n >= 2 {
			dictionary = 18 + (n*ww+7)/8 + (n*lw+7)/8 + (rows*bits.Len(uint(n-1))+7)/8
			want = min(direct, dictionary)
		}
		if got != want {
			t.Fatalf("%d entries: section %d bytes, want min(direct %d, dictionary %d)", entries, got, direct, dictionary)
		}
		_, view := openStampedCompactTestPage(t, records)
		for row := range records {
			if stamp, ok := view.StampAt(row); !ok || stamp != records[row].Stamp() {
				t.Fatalf("%d entries: row %d stamp %+v, want %+v", entries, row, stamp, records[row].Stamp())
			}
		}
		t.Logf("%3d entries over 6 h: direct %4d B (%.2f B/row), dictionary %4d B (%.2f B/row), kept %4d B (%.2f B/row)",
			entries, direct, float64(direct)/rows, dictionary, float64(dictionary)/rows, got, float64(got)/rows)
	}
}

func TestCompactPrimaryStripeStampDictionaryCorruption(t *testing.T) {
	const rows = 64
	records := stampedCompactTestRecords(rows, entryMixStamps(5, 3_600_000_000_000))
	payload, err := BuildCompactPrimaryStripePayload(records, NewUnifiedPrimaryLeafBuilder())
	if err != nil {
		t.Fatal(err)
	}
	payload = bytes.Clone(payload)
	open := func(payload []byte) error {
		_, err := decodeCompactStripe(payload, PageHeader{Generation: 1, PageSize: 64 << 10},
			unifiedTestStoreID(), 0, unifiedTestBounds(), true, false, false)
		return err
	}
	if err := open(payload); err != nil {
		t.Fatalf("intact payload: %v", err)
	}
	// Locate the section: walk back from the end using the known geometry.
	var section int
	for at := len(payload) - 16; at >= 0; at-- {
		if _, size, ok := compactPrimaryStampLayout(payload[at:], rows); ok && at+size == len(payload) &&
			payload[at+14] == compactPrimaryStampDictionary {
			section = at
			break
		}
	}
	if section == 0 {
		t.Fatal("dictionary section not found")
	}
	view, _, _ := compactPrimaryStampLayout(payload[section:], rows)
	indexStart := len(payload) - len(view.indexes)
	for _, tc := range []struct {
		name   string
		damage func([]byte) []byte
	}{
		{"count below two", func(p []byte) []byte {
			p = bytes.Clone(p)
			binary.LittleEndian.PutUint16(p[section+16:], 1)
			return p
		}},
		{"index width disagrees", func(p []byte) []byte {
			p = bytes.Clone(p)
			p[section+15]++
			return p
		}},
		{"index past the entries", func(p []byte) []byte {
			p = bytes.Clone(p)
			p[indexStart] |= 0x7 // 3-bit index 7 >= 5 entries
			return p
		}},
		{"entries out of order", func(p []byte) []byte {
			p = bytes.Clone(p)
			// Entry 0 takes the largest wall delta, above entry 1.
			walls := p[section+18:]
			compactPutBits(walls, 0, view.wallWidth, 1<<view.wallWidth-1)
			return p
		}},
	} {
		if err := open(tc.damage(payload)); !errors.Is(err, ErrCommonPrimaryLeafCorrupt) {
			t.Fatalf("%s: err=%v, want ErrCommonPrimaryLeafCorrupt", tc.name, err)
		}
	}
}

// TestStampedStripeMutationWorkspace opens a stamped stripe through the
// common mutation workspace. The stamp-less entry refuses it; the stamped
// entry admits it and returns every row's stamp beside the slot the
// workspace assigned, with and without reusable scratch.
func TestStampedStripeMutationWorkspace(t *testing.T) {
	for _, rows := range []int{40, 200} { // narrow and wide placements
		records := stampedCompactTestRecords(rows, entryMixStamps(7, 3_600_000_000_000))
		page, _ := openStampedCompactTestPage(t, records)
		storeID := unifiedTestStoreID()
		if _, err := AdmittedPrimaryLeafForMutation(page, storeID, 0, unifiedTestBounds()); !errors.Is(err, ErrPrimaryLeafStampUnsupported) {
			t.Fatalf("%d rows: stamp-less workspace err=%v, want ErrPrimaryLeafStampUnsupported", rows, err)
		}
		for _, scratch := range []*PrimaryLeafMutationScratch{nil, NewPrimaryLeafMutationScratch(CommonPrimaryLeafMaxExtentBytes)} {
			var stamps PrimaryLeafSlotStamps
			stamps.BySlot[3] = RowStamp{Wall: 99} // cleared on entry
			leaf, err := AdmittedPrimaryLeafForMutationStamped(page, storeID, 0, unifiedTestBounds(), scratch, &stamps)
			if err != nil {
				t.Fatalf("%d rows: stamped workspace: %v", rows, err)
			}
			if !stamps.Stamped {
				t.Fatalf("%d rows: workspace lost the stamped flag", rows)
			}
			used := 0
			for row := range records {
				slot, _, ok := leaf.Lookup(records[row].Key)
				if !ok {
					t.Fatalf("%d rows: row %d missing from the workspace", rows, row)
				}
				if got := stamps.BySlot[slot]; got != records[row].Stamp() {
					t.Fatalf("%d rows: row %d slot %d stamp %+v, want %+v", rows, row, slot, got, records[row].Stamp())
				}
				used++
			}
			for slot := range stamps.BySlot {
				if !stamps.BySlot[slot].IsZero() {
					used--
				}
			}
			if used != 0 {
				t.Fatalf("%d rows: %d stamps on slots no row holds", rows, -used)
			}
		}
		// An unstamped stripe reports Stamped=false.
		plain := stampedCompactTestRecords(rows, func(int) RowStamp { return RowStamp{} })
		plainPage, _ := openStampedCompactTestPage(t, plain)
		var stamps PrimaryLeafSlotStamps
		if _, err := AdmittedPrimaryLeafForMutationStamped(plainPage, storeID, 0, unifiedTestBounds(), nil, &stamps); err != nil || stamps.Stamped {
			t.Fatalf("%d rows: unstamped stripe: stamped=%v err=%v", rows, stamps.Stamped, err)
		}
	}
}
