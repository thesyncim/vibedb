package durable

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"slices"
	"testing"

	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibejson"
)

type compoundTestDoc struct {
	Region string `json:"region"`
	Status string `json:"status"`
	Score  int    `json:"score"`
	Tier   int    `json:"tier"`
}

func compoundNeedle(t testing.TB, raw string) vibejson.Index {
	t.Helper()
	src := []byte(raw)
	needed, err := vibejson.RequiredIndexEntries(src)
	if err != nil {
		t.Fatal(err)
	}
	index, err := vibejson.BuildIndex(src, make([]vibejson.IndexEntry, needed))
	if err != nil {
		t.Fatal(err)
	}
	return index
}

func compoundMaskKeys(t testing.TB, snapshot *Snapshot, masks []store.Mask) []string {
	t.Helper()
	keys := make([]string, 0, primaryExactMaskRows(masks))
	if err := snapshot.RangeMasksRaw(masks, func(key, _ []byte) error {
		keys = append(keys, string(key))
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	slices.Sort(keys)
	return keys
}

func compoundFullScanKeys(t testing.TB, snapshot *Snapshot, match func(compoundTestDoc) bool) []string {
	t.Helper()
	var keys []string
	if err := snapshot.RangeRaw(func(key, value []byte) error {
		var doc compoundTestDoc
		if err := json.Unmarshal(value, &doc); err != nil {
			return err
		}
		if match(doc) {
			keys = append(keys, string(key))
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	slices.Sort(keys)
	return keys
}

func assertCompoundKeysMatch(t testing.TB, label string, got, want []string) {
	t.Helper()
	if !slices.Equal(got, want) {
		t.Fatalf("%s: got %d keys %v, want %d keys %v", label, len(got), got, len(want), want)
	}
}

func TestCompoundIndexPrefixAndRangeScansMatchFullScanAcrossLifecycle(t *testing.T) {
	file, err := os.CreateTemp(t.TempDir(), "file-compound-range-*")
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()

	options := testFileStoreOptions()
	options.BufferCount = 1024
	options.Indexes = []store.IndexDefinition{
		{Name: "region_score", Paths: []string{"/region", "/score"}},
		{Name: "region_status_score", Paths: []string{"/region", "/status", "/score"}},
		{Name: "quad_idx", Paths: []string{"/region", "/status", "/score", "/tier"}},
	}
	collection, err := Create(file, options)
	if err != nil {
		t.Fatal(err)
	}

	// Include "us" and "us-east" to test string prefix disambiguation.
	regions := []string{"ap", "eu", "us", "us-east"}
	statuses := []string{"active", "paused", "pending"}
	id := 0
	for _, region := range regions {
		for _, status := range statuses {
			for score := 0; score <= 20; score += 5 {
				tier := (score / 5) % 3
				doc := fmt.Appendf(
					nil,
					`{"region":%q,"status":%q,"score":%d,"tier":%d}`,
					region, status, score, tier,
				)
				if _, err := collection.Put(fmt.Appendf(nil, "k%04d", id), doc); err != nil {
					t.Fatal(err)
				}
				id++
			}
		}
	}

	verifySnapshot := func(t *testing.T, phase string, snapshot *Snapshot) {
		t.Helper()
		var ws IndexWorkspace
		var masks []store.Mask

		ap := compoundNeedle(t, `"ap"`)
		eu := compoundNeedle(t, `"eu"`)
		us := compoundNeedle(t, `"us"`)
		usEast := compoundNeedle(t, `"us-east"`)
		missingRegion := compoundNeedle(t, `"zz"`)
		active := compoundNeedle(t, `"active"`)
		paused := compoundNeedle(t, `"paused"`)
		pending := compoundNeedle(t, `"pending"`)
		five := compoundNeedle(t, "5")
		ten := compoundNeedle(t, "10")
		fifteen := compoundNeedle(t, "15")
		hundred := compoundNeedle(t, "100")

		// 1. 2-col prefix equality: region = "us" (must exclude "us-east")
		masks, bounded, err := snapshot.AppendIndexPrefixCandidateMasksInto(masks[:0], &ws, "region_score", us)
		if err != nil || !bounded {
			t.Fatalf("%s: 2-col prefix us failed: (%v,%v)", phase, bounded, err)
		}
		assertCompoundKeysMatch(t, phase+"/2col/prefix=us",
			compoundMaskKeys(t, snapshot, masks),
			compoundFullScanKeys(t, snapshot, func(d compoundTestDoc) bool { return d.Region == "us" }),
		)

		// 2. 2-col prefix equality on missing prefix
		masks, bounded, err = snapshot.AppendIndexPrefixCandidateMasksInto(masks[:0], &ws, "region_score", missingRegion)
		if err != nil || !bounded {
			t.Fatalf("%s: 2-col prefix missing failed: (%v,%v)", phase, bounded, err)
		}
		assertCompoundKeysMatch(t, phase+"/2col/prefix=zz", compoundMaskKeys(t, snapshot, masks), nil)

		// 3. 2-col full-arity prefix fast path: region = "us" AND score = 10
		masks, bounded, err = snapshot.AppendIndexPrefixCandidateMasksInto(masks[:0], &ws, "region_score", us, ten)
		if err != nil || !bounded {
			t.Fatalf("%s: 2-col full prefix failed: (%v,%v)", phase, bounded, err)
		}
		assertCompoundKeysMatch(t, phase+"/2col/prefix=us,10",
			compoundMaskKeys(t, snapshot, masks),
			compoundFullScanKeys(t, snapshot, func(d compoundTestDoc) bool { return d.Region == "us" && d.Score == 10 }),
		)

		// 4. 2-col prefix + trailing range across all 4 inclusivity modes + open bounds + empty/singleton
		rangeCases := []struct {
			name  string
			span  store.IndexRange
			match func(int) bool
		}{
			{
				name: "closed_[5,15]",
				span: store.IndexRange{Lower: five, HasLower: true, LowerInclusive: true, Upper: fifteen, HasUpper: true, UpperInclusive: true},
				match: func(s int) bool { return s >= 5 && s <= 15 },
			},
			{
				name: "half_open_[5,15)",
				span: store.IndexRange{Lower: five, HasLower: true, LowerInclusive: true, Upper: fifteen, HasUpper: true, UpperInclusive: false},
				match: func(s int) bool { return s >= 5 && s < 15 },
			},
			{
				name: "half_open_(5,15]",
				span: store.IndexRange{Lower: five, HasLower: true, LowerInclusive: false, Upper: fifteen, HasUpper: true, UpperInclusive: true},
				match: func(s int) bool { return s > 5 && s <= 15 },
			},
			{
				name: "open_(5,15)",
				span: store.IndexRange{Lower: five, HasLower: true, LowerInclusive: false, Upper: fifteen, HasUpper: true, UpperInclusive: false},
				match: func(s int) bool { return s > 5 && s < 15 },
			},
			{
				name: "open_upper_>=15",
				span: store.IndexRange{Lower: fifteen, HasLower: true, LowerInclusive: true},
				match: func(s int) bool { return s >= 15 },
			},
			{
				name: "open_upper_>15",
				span: store.IndexRange{Lower: fifteen, HasLower: true, LowerInclusive: false},
				match: func(s int) bool { return s > 15 },
			},
			{
				name: "open_lower_<=10",
				span: store.IndexRange{Upper: ten, HasUpper: true, UpperInclusive: true},
				match: func(s int) bool { return s <= 10 },
			},
			{
				name: "open_lower_<10",
				span: store.IndexRange{Upper: ten, HasUpper: true, UpperInclusive: false},
				match: func(s int) bool { return s < 10 },
			},
			{
				name: "singleton_[10,10]",
				span: store.IndexRange{Lower: ten, HasLower: true, LowerInclusive: true, Upper: ten, HasUpper: true, UpperInclusive: true},
				match: func(s int) bool { return s == 10 },
			},
			{
				name: "empty_(10,10]",
				span: store.IndexRange{Lower: ten, HasLower: true, LowerInclusive: false, Upper: ten, HasUpper: true, UpperInclusive: true},
				match: func(s int) bool { return false },
			},
			{
				name: "empty_[10,10)",
				span: store.IndexRange{Lower: ten, HasLower: true, LowerInclusive: true, Upper: ten, HasUpper: true, UpperInclusive: false},
				match: func(s int) bool { return false },
			},
			{
				name: "inverted_[15,5]",
				span: store.IndexRange{Lower: fifteen, HasLower: true, LowerInclusive: true, Upper: five, HasUpper: true, UpperInclusive: true},
				match: func(s int) bool { return false },
			},
			{
				name: "high_overlay_>=100",
				span: store.IndexRange{Lower: hundred, HasLower: true, LowerInclusive: true},
				match: func(s int) bool { return s >= 100 },
			},
		}
		for _, tc := range rangeCases {
			masks, bounded, err = snapshot.AppendIndexPrefixRangeCandidateMasksInto(
				masks[:0], &ws, "region_score", []vibejson.Index{us}, tc.span,
			)
			if err != nil || !bounded {
				t.Fatalf("%s/%s: failed (%v,%v)", phase, tc.name, bounded, err)
			}
			assertCompoundKeysMatch(t, phase+"/2col/us/"+tc.name,
				compoundMaskKeys(t, snapshot, masks),
				compoundFullScanKeys(t, snapshot, func(d compoundTestDoc) bool {
					return d.Region == "us" && tc.match(d.Score)
				}),
			)
		}

		// 5. 2-col leading-column range via AppendIndexRangeCandidateMasksInto: region > "ap" AND region <= "us"
		leadSpan := store.IndexRange{
			Lower: ap, HasLower: true, LowerInclusive: false,
			Upper: us, HasUpper: true, UpperInclusive: true,
		}
		masks, bounded, err = snapshot.AppendIndexRangeCandidateMasksInto(masks[:0], &ws, "region_score", leadSpan)
		if err != nil || !bounded {
			t.Fatalf("%s: 2-col leading range failed (%v,%v)", phase, bounded, err)
		}
		assertCompoundKeysMatch(t, phase+"/2col/lead_(ap,us]",
			compoundMaskKeys(t, snapshot, masks),
			compoundFullScanKeys(t, snapshot, func(d compoundTestDoc) bool {
				return d.Region > "ap" && d.Region <= "us"
			}),
		)

		// 6. 3-col prefix equality (k=1): region = "eu"
		masks, bounded, err = snapshot.AppendIndexPrefixCandidateMasksInto(masks[:0], &ws, "region_status_score", eu)
		if err != nil || !bounded {
			t.Fatalf("%s: 3-col k=1 prefix failed (%v,%v)", phase, bounded, err)
		}
		assertCompoundKeysMatch(t, phase+"/3col/prefix=eu",
			compoundMaskKeys(t, snapshot, masks),
			compoundFullScanKeys(t, snapshot, func(d compoundTestDoc) bool { return d.Region == "eu" }),
		)

		// 7. 3-col prefix equality (k=2): region = "us" AND status = "active"
		masks, bounded, err = snapshot.AppendIndexPrefixCandidateMasksInto(masks[:0], &ws, "region_status_score", us, active)
		if err != nil || !bounded {
			t.Fatalf("%s: 3-col k=2 prefix failed (%v,%v)", phase, bounded, err)
		}
		assertCompoundKeysMatch(t, phase+"/3col/prefix=us,active",
			compoundMaskKeys(t, snapshot, masks),
			compoundFullScanKeys(t, snapshot, func(d compoundTestDoc) bool {
				return d.Region == "us" && d.Status == "active"
			}),
		)

		// 8. 3-col k=1 prefix + trailing range on col 2: region = "us" AND status >= "paused" AND status <= "pending"
		statusSpan := store.IndexRange{
			Lower: paused, HasLower: true, LowerInclusive: true,
			Upper: pending, HasUpper: true, UpperInclusive: true,
		}
		masks, bounded, err = snapshot.AppendIndexPrefixRangeCandidateMasksInto(
			masks[:0], &ws, "region_status_score", []vibejson.Index{us}, statusSpan,
		)
		if err != nil || !bounded {
			t.Fatalf("%s: 3-col k=1+range failed (%v,%v)", phase, bounded, err)
		}
		assertCompoundKeysMatch(t, phase+"/3col/us_status_[paused,pending]",
			compoundMaskKeys(t, snapshot, masks),
			compoundFullScanKeys(t, snapshot, func(d compoundTestDoc) bool {
				return d.Region == "us" && d.Status >= "paused" && d.Status <= "pending"
			}),
		)

		// 9. 3-col k=2 prefix + trailing range on col 3: region = "us" AND status = "active" AND score >= 5 AND score < 20
		scoreSpan := store.IndexRange{
			Lower: five, HasLower: true, LowerInclusive: true,
			Upper: compoundNeedle(t, "20"), HasUpper: true, UpperInclusive: false,
		}
		masks, bounded, err = snapshot.AppendIndexPrefixRangeCandidateMasksInto(
			masks[:0], &ws, "region_status_score", []vibejson.Index{us, active}, scoreSpan,
		)
		if err != nil || !bounded {
			t.Fatalf("%s: 3-col k=2+range failed (%v,%v)", phase, bounded, err)
		}
		assertCompoundKeysMatch(t, phase+"/3col/us,active_[5,20)",
			compoundMaskKeys(t, snapshot, masks),
			compoundFullScanKeys(t, snapshot, func(d compoundTestDoc) bool {
				return d.Region == "us" && d.Status == "active" && d.Score >= 5 && d.Score < 20
			}),
		)

		// 10. 3-col leading range: region >= "eu" AND region < "us-east"
		lead3Span := store.IndexRange{
			Lower: eu, HasLower: true, LowerInclusive: true,
			Upper: usEast, HasUpper: true, UpperInclusive: false,
		}
		masks, bounded, err = snapshot.AppendIndexRangeCandidateMasksInto(masks[:0], &ws, "region_status_score", lead3Span)
		if err != nil || !bounded {
			t.Fatalf("%s: 3-col leading range failed (%v,%v)", phase, bounded, err)
		}
		assertCompoundKeysMatch(t, phase+"/3col/lead_[eu,us-east)",
			compoundMaskKeys(t, snapshot, masks),
			compoundFullScanKeys(t, snapshot, func(d compoundTestDoc) bool {
				return d.Region >= "eu" && d.Region < "us-east"
			}),
		)

		// 11. 4-col prefix (k=3) + trailing range on col 4: region="us", status="active", score=10, tier >= 1
		one := compoundNeedle(t, "1")
		tierSpan := store.IndexRange{Lower: one, HasLower: true, LowerInclusive: true}
		masks, bounded, err = snapshot.AppendIndexPrefixRangeCandidateMasksInto(
			masks[:0], &ws, "quad_idx", []vibejson.Index{us, active, ten}, tierSpan,
		)
		if err != nil || !bounded {
			t.Fatalf("%s: 4-col k=3+range failed (%v,%v)", phase, bounded, err)
		}
		assertCompoundKeysMatch(t, phase+"/4col/us,active,10,tier>=1",
			compoundMaskKeys(t, snapshot, masks),
			compoundFullScanKeys(t, snapshot, func(d compoundTestDoc) bool {
				return d.Region == "us" && d.Status == "active" && d.Score == 10 && d.Tier >= 1
			}),
		)
	}

	// Phase 1: Initial dataset. Pin old snapshot to verify MVCC isolation.
	oldSnap, err := collection.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	verifySnapshot(t, "initial", oldSnap)

	// Phase 2: Inserts (new overlay-only terms), updates (moving across prefix/range), and deletes.
	if _, err := collection.Put([]byte("k_new_1"), []byte(`{"region":"us","status":"active","score":120,"tier":2}`)); err != nil {
		t.Fatal(err)
	}
	if _, err := collection.Put([]byte("k_new_2"), []byte(`{"region":"us","status":"paused","score":7,"tier":1}`)); err != nil {
		t.Fatal(err)
	}
	// Update existing row from ap/active/0 -> us/active/10 (moving into us/active/10 with tier=2).
	if _, err := collection.Put([]byte("k0000"), []byte(`{"region":"us","status":"active","score":10,"tier":2}`)); err != nil {
		t.Fatal(err)
	}
	// Delete several rows including all rows for a term in us/active.
	for _, delKey := range []string{"k0030", "k0031", "k0032", "k0035"} {
		if _, err := collection.Delete([]byte(delKey)); err != nil {
			t.Fatal(err)
		}
	}

	currentSnap, err := collection.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	// Old snapshot must still see pre-mutation state.
	verifySnapshot(t, "old-after-mutation", oldSnap)
	if err := oldSnap.Close(); err != nil {
		t.Fatal(err)
	}
	// Current snapshot must see all overlay inserts, updates, and deletes.
	verifySnapshot(t, "current-after-mutation", currentSnap)
	if err := currentSnap.Close(); err != nil {
		t.Fatal(err)
	}

	// Phase 3: Close and reopen — verify persisted/replayed compound index matches full scan.
	if err := collection.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(file, options)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	reopenedSnap, err := reopened.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer reopenedSnap.Close()
	verifySnapshot(t, "reopened", reopenedSnap)
}

func TestCompoundIndexPrefixRangeErrorsAndSession(t *testing.T) {
	file, err := os.CreateTemp(t.TempDir(), "file-compound-errors-*")
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()

	options := testFileStoreOptions()
	options.BufferCount = 1024
	options.Indexes = []store.IndexDefinition{
		{Name: "ab", Paths: []string{"/a", "/b"}},
	}
	collection, err := Create(file, options)
	if err != nil {
		t.Fatal(err)
	}
	defer collection.Close()

	for i := range 10 {
		if _, err := collection.Put(
			fmt.Appendf(nil, "k%02d", i),
			fmt.Appendf(nil, `{"a":"x","b":%d}`, i),
		); err != nil {
			t.Fatal(err)
		}
	}

	snap, err := collection.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snap.Close()

	x := compoundNeedle(t, `"x"`)
	two := compoundNeedle(t, "2")
	five := compoundNeedle(t, "5")
	arr := compoundNeedle(t, `[1,2]`)
	span := store.IndexRange{Lower: two, HasLower: true, LowerInclusive: true, Upper: five, HasUpper: true, UpperInclusive: true}

	// Empty prefix + empty range declines cleanly without error.
	if out, bounded, err := snap.AppendIndexPrefixRangeCandidateMasks(nil, "ab", nil, store.IndexRange{}); err != nil || bounded || len(out) != 0 {
		t.Fatalf("empty prefix+range = (%v,%v,%v), want (nil,false,nil)", out, bounded, err)
	}

	// Unknown index.
	if _, _, err := snap.AppendIndexPrefixCandidateMasks(nil, "missing", x); !errors.Is(err, store.ErrIndexNotFound) {
		t.Fatalf("missing index err = %v, want ErrIndexNotFound", err)
	}

	// Arity exceeded: 3 prefix cols on 2-col index.
	if _, _, err := snap.AppendIndexPrefixCandidateMasks(nil, "ab", x, two, five); !errors.Is(err, store.ErrIndexArity) {
		t.Fatalf("over-wide prefix err = %v, want ErrIndexArity", err)
	}

	// Arity exceeded: 2 prefix cols + range on 2-col index (no trailing column left for range).
	if _, _, err := snap.AppendIndexPrefixRangeCandidateMasks(nil, "ab", []vibejson.Index{x, two}, span); !errors.Is(err, store.ErrIndexArity) {
		t.Fatalf("full prefix + range err = %v, want ErrIndexArity", err)
	}

	// Non-scalar prefix / range endpoint.
	if _, _, err := snap.AppendIndexPrefixCandidateMasks(nil, "ab", arr); !errors.Is(err, store.ErrIndexScalar) {
		t.Fatalf("non-scalar prefix err = %v, want ErrIndexScalar", err)
	}
	badSpan := store.IndexRange{Lower: arr, HasLower: true, LowerInclusive: true}
	if _, _, err := snap.AppendIndexPrefixRangeCandidateMasks(nil, "ab", []vibejson.Index{x}, badSpan); !errors.Is(err, store.ErrIndexScalar) {
		t.Fatalf("non-scalar range lower err = %v, want ErrIndexScalar", err)
	}

	// Nil snapshot / unbound session -> ErrClosed.
	var nilSnap *Snapshot
	if _, _, err := nilSnap.AppendIndexPrefixCandidateMasks(nil, "ab", x); !errors.Is(err, ErrClosed) {
		t.Fatalf("nil snapshot prefix err = %v, want ErrClosed", err)
	}
	var session IndexSession
	if _, _, err := session.AppendIndexPrefixCandidateMasks(nil, "ab", x); !errors.Is(err, ErrClosed) {
		t.Fatalf("unbound session prefix err = %v, want ErrClosed", err)
	}
	if _, _, err := session.AppendIndexPrefixRangeCandidateMasks(nil, "ab", []vibejson.Index{x}, span); !errors.Is(err, ErrClosed) {
		t.Fatalf("unbound session prefix-range err = %v, want ErrClosed", err)
	}

	// Bound IndexSession accumulates metrics and returns exact results.
	session.Reset(snap)
	defer session.Release()
	masks, bounded, err := session.AppendIndexPrefixCandidateMasks(nil, "ab", x)
	if err != nil || !bounded || primaryExactMaskRows(masks) != 10 {
		t.Fatalf("session prefix = (%d,%v,%v), want (10,true,nil)", primaryExactMaskRows(masks), bounded, err)
	}
	masks, bounded, err = session.AppendIndexPrefixRangeCandidateMasks(nil, "ab", []vibejson.Index{x}, span)
	if err != nil || !bounded || primaryExactMaskRows(masks) != 4 {
		t.Fatalf("session prefix-range = (%d,%v,%v), want (4,true,nil)", primaryExactMaskRows(masks), bounded, err)
	}
	if m := session.Metrics(); m.Probes != 2 || m.CandidateRows != 14 {
		t.Fatalf("session metrics = %+v, want Probes=2 CandidateRows=14", m)
	}
}

func TestCompoundIndexPrefixRangeConcurrentOverlayRace(t *testing.T) {
	file, err := os.CreateTemp(t.TempDir(), "file-compound-race-*")
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()

	options := testFileStoreOptions()
	options.Durability = DurabilityAsyncVisible
	options.BufferCount = 1024
	options.Indexes = []store.IndexDefinition{
		{Name: "region_score", Paths: []string{"/region", "/score"}},
	}
	collection, err := Create(file, options)
	if err != nil {
		t.Fatal(err)
	}
	defer collection.Close()

	for i := range 64 {
		if _, err := collection.Put(
			fmt.Appendf(nil, "k%02d", i),
			fmt.Appendf(nil, `{"region":"us","score":%d}`, i),
		); err != nil {
			t.Fatal(err)
		}
	}

	us := compoundNeedle(t, `"us"`)
	hundred := compoundNeedle(t, "100")
	span := store.IndexRange{Lower: hundred, HasLower: true, LowerInclusive: true}

	writerErr := make(chan error, 1)
	go func() {
		for score := 100; score < 164; score++ {
			if _, err := collection.Put(
				[]byte("k00"), fmt.Appendf(nil, `{"region":"us","score":%d}`, score),
			); err != nil {
				writerErr <- err
				return
			}
		}
		writerErr <- nil
	}()

	var ws IndexWorkspace
	var masks []store.Mask
	for range 128 {
		snap, err := collection.Snapshot()
		if err != nil {
			t.Fatal(err)
		}
		var bounded bool
		var probeErr error
		masks, bounded, probeErr = snap.AppendIndexPrefixRangeCandidateMasksInto(
			masks[:0], &ws, "region_score", []vibejson.Index{us}, span,
		)
		closeErr := snap.Close()
		if probeErr != nil || closeErr != nil || !bounded || primaryExactMaskRows(masks) > 1 {
			t.Fatalf(
				"concurrent compound prefix-range = (rows=%d,%v,%v), close=%v",
				primaryExactMaskRows(masks), bounded, probeErr, closeErr,
			)
		}
	}
	if err := <-writerErr; err != nil {
		t.Fatal(err)
	}
}

func TestCompoundIndexPrefixRangeZeroAllocsWarm(t *testing.T) {
	file, err := os.CreateTemp(t.TempDir(), "file-compound-allocs-*")
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()

	options := testFileStoreOptions()
	options.BufferCount = 1024
	options.Indexes = []store.IndexDefinition{
		{Name: "region_status_score", Paths: []string{"/region", "/status", "/score"}},
	}
	collection, err := Create(file, options)
	if err != nil {
		t.Fatal(err)
	}
	defer collection.Close()

	for i := range 100 {
		region := "us"
		if i%2 == 0 {
			region = "eu"
		}
		status := "active"
		if i%3 == 0 {
			status = "paused"
		}
		if _, err := collection.Put(
			fmt.Appendf(nil, "k%03d", i),
			fmt.Appendf(nil, `{"region":%q,"status":%q,"score":%d}`, region, status, i),
		); err != nil {
			t.Fatal(err)
		}
	}

	snap, err := collection.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snap.Close()

	us := compoundNeedle(t, `"us"`)
	active := compoundNeedle(t, `"active"`)
	twenty := compoundNeedle(t, "20")
	sixty := compoundNeedle(t, "60")
	prefix1 := []vibejson.Index{us}
	prefix2 := []vibejson.Index{us, active}
	scoreSpan := store.IndexRange{
		Lower: twenty, HasLower: true, LowerInclusive: true,
		Upper: sixty, HasUpper: true, UpperInclusive: true,
	}
	leadSpan := store.IndexRange{
		Lower: compoundNeedle(t, `"eu"`), HasLower: true, LowerInclusive: true,
		Upper: us, HasUpper: true, UpperInclusive: false,
	}

	var ws IndexWorkspace
	masks := make([]store.Mask, 0, 16)

	// Warm up workspace capacity.
	var bounded bool
	masks, bounded, err = snap.AppendIndexPrefixCandidateMasksInto(masks[:0], &ws, "region_status_score", prefix1...)
	if err != nil || !bounded || primaryExactMaskRows(masks) == 0 {
		t.Fatalf("warm prefix failed: (%d,%v,%v)", primaryExactMaskRows(masks), bounded, err)
	}
	masks, bounded, err = snap.AppendIndexPrefixRangeCandidateMasksInto(masks[:0], &ws, "region_status_score", prefix2, scoreSpan)
	if err != nil || !bounded || primaryExactMaskRows(masks) == 0 {
		t.Fatalf("warm prefix-range failed: (%d,%v,%v)", primaryExactMaskRows(masks), bounded, err)
	}
	masks, bounded, err = snap.AppendIndexRangeCandidateMasksInto(masks[:0], &ws, "region_status_score", leadSpan)
	if err != nil || !bounded || primaryExactMaskRows(masks) == 0 {
		t.Fatalf("warm lead-range failed: (%d,%v,%v)", primaryExactMaskRows(masks), bounded, err)
	}

	if allocs := testing.AllocsPerRun(100, func() {
		var runErr error
		masks, bounded, runErr = snap.AppendIndexPrefixCandidateMasksInto(masks[:0], &ws, "region_status_score", prefix1...)
		if runErr != nil || !bounded {
			panic("prefix probe failed")
		}
	}); allocs != 0 {
		t.Fatalf("warm compound prefix scan allocated %.2f times, want 0", allocs)
	}

	if allocs := testing.AllocsPerRun(100, func() {
		var runErr error
		masks, bounded, runErr = snap.AppendIndexPrefixRangeCandidateMasksInto(masks[:0], &ws, "region_status_score", prefix2, scoreSpan)
		if runErr != nil || !bounded {
			panic("prefix-range probe failed")
		}
	}); allocs != 0 {
		t.Fatalf("warm compound prefix-range scan allocated %.2f times, want 0", allocs)
	}

	if allocs := testing.AllocsPerRun(100, func() {
		var runErr error
		masks, bounded, runErr = snap.AppendIndexRangeCandidateMasksInto(masks[:0], &ws, "region_status_score", leadSpan)
		if runErr != nil || !bounded {
			panic("lead-range probe failed")
		}
	}); allocs != 0 {
		t.Fatalf("warm compound leading-range scan allocated %.2f times, want 0", allocs)
	}
}

func BenchmarkCompoundIndexPrefixAndRangeScans(b *testing.B) {
	file, err := os.CreateTemp(b.TempDir(), "bench-compound-range-*")
	if err != nil {
		b.Fatal(err)
	}
	defer file.Close()

	options := testFileStoreOptions()
	options.BufferCount = 1024
	options.Indexes = []store.IndexDefinition{
		{Name: "region_score", Paths: []string{"/region", "/score"}},
		{Name: "region_status_score", Paths: []string{"/region", "/status", "/score"}},
	}
	collection, err := Create(file, options)
	if err != nil {
		b.Fatal(err)
	}
	defer collection.Close()

	regions := []string{"ap", "eu", "latam", "us"}
	statuses := []string{"active", "paused", "pending"}
	for i := range 2000 {
		region := regions[i%len(regions)]
		status := statuses[(i/len(regions))%len(statuses)]
		score := i % 100
		if _, err := collection.Put(
			fmt.Appendf(nil, "k%05d", i),
			fmt.Appendf(nil, `{"region":%q,"status":%q,"score":%d}`, region, status, score),
		); err != nil {
			b.Fatal(err)
		}
	}

	snap, err := collection.Snapshot()
	if err != nil {
		b.Fatal(err)
	}
	defer snap.Close()

	us := compoundNeedle(b, `"us"`)
	eu := compoundNeedle(b, `"eu"`)
	active := compoundNeedle(b, `"active"`)
	ten := compoundNeedle(b, "10")
	twenty := compoundNeedle(b, "20")
	scoreSpan := store.IndexRange{
		Lower: ten, HasLower: true, LowerInclusive: true,
		Upper: twenty, HasUpper: true, UpperInclusive: false,
	}
	leadSpan := store.IndexRange{
		Lower: eu, HasLower: true, LowerInclusive: true,
		Upper: eu, HasUpper: true, UpperInclusive: true,
	}

	b.Run("2col_prefix_eq", func(b *testing.B) {
		var ws IndexWorkspace
		masks := make([]store.Mask, 0, 64)
		prefix := []vibejson.Index{us}
		masks, bounded, err := snap.AppendIndexPrefixCandidateMasksInto(masks[:0], &ws, "region_score", prefix...)
		if err != nil || !bounded || primaryExactMaskRows(masks) == 0 {
			b.Fatalf("warmup failed: (%d,%v,%v)", primaryExactMaskRows(masks), bounded, err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			masks, bounded, err = snap.AppendIndexPrefixCandidateMasksInto(masks[:0], &ws, "region_score", prefix...)
			if err != nil || !bounded {
				b.Fatal(err)
			}
		}
		primaryExactBenchmarkRows = primaryExactMaskRows(masks)
	})

	b.Run("2col_prefix_range", func(b *testing.B) {
		var ws IndexWorkspace
		masks := make([]store.Mask, 0, 64)
		prefix := []vibejson.Index{us}
		masks, bounded, err := snap.AppendIndexPrefixRangeCandidateMasksInto(masks[:0], &ws, "region_score", prefix, scoreSpan)
		if err != nil || !bounded || primaryExactMaskRows(masks) == 0 {
			b.Fatalf("warmup failed: (%d,%v,%v)", primaryExactMaskRows(masks), bounded, err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			masks, bounded, err = snap.AppendIndexPrefixRangeCandidateMasksInto(masks[:0], &ws, "region_score", prefix, scoreSpan)
			if err != nil || !bounded {
				b.Fatal(err)
			}
		}
		primaryExactBenchmarkRows = primaryExactMaskRows(masks)
	})

	b.Run("3col_prefix2_range", func(b *testing.B) {
		var ws IndexWorkspace
		masks := make([]store.Mask, 0, 64)
		prefix := []vibejson.Index{us, active}
		masks, bounded, err := snap.AppendIndexPrefixRangeCandidateMasksInto(masks[:0], &ws, "region_status_score", prefix, scoreSpan)
		if err != nil || !bounded || primaryExactMaskRows(masks) == 0 {
			b.Fatalf("warmup failed: (%d,%v,%v)", primaryExactMaskRows(masks), bounded, err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			masks, bounded, err = snap.AppendIndexPrefixRangeCandidateMasksInto(masks[:0], &ws, "region_status_score", prefix, scoreSpan)
			if err != nil || !bounded {
				b.Fatal(err)
			}
		}
		primaryExactBenchmarkRows = primaryExactMaskRows(masks)
	})

	b.Run("2col_leading_range", func(b *testing.B) {
		var ws IndexWorkspace
		masks := make([]store.Mask, 0, 64)
		masks, bounded, err := snap.AppendIndexRangeCandidateMasksInto(masks[:0], &ws, "region_score", leadSpan)
		if err != nil || !bounded || primaryExactMaskRows(masks) == 0 {
			b.Fatalf("warmup failed: (%d,%v,%v)", primaryExactMaskRows(masks), bounded, err)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			masks, bounded, err = snap.AppendIndexRangeCandidateMasksInto(masks[:0], &ws, "region_score", leadSpan)
			if err != nil || !bounded {
				b.Fatal(err)
			}
		}
		primaryExactBenchmarkRows = primaryExactMaskRows(masks)
	})
}

func TestCompoundIndexPrefixRangeMultiLeafAndStripedGiantTerm(t *testing.T) {
	options := Options{
		Backend:       BackendPortable,
		ResidentBytes: 64 << 20,
		Durability:    DurabilityBufferedVisible,
		Indexes: []store.IndexDefinition{
			{Name: "region_score", Paths: []string{"/region", "/score"}},
		},
	}

	const documents = 30_000
	docs := make(map[string][]byte, documents)
	for i := range documents {
		key := fmt.Sprintf("k-%06d", i)
		var region string
		var score int
		switch {
		case i%2 == 0:
			// Giant term ("us", 10): 15,000 rows interleaved across buckets.
			region, score = "us", 10
		case i%10 == 1:
			region, score = "ap", i%80
		case i%10 == 3:
			region, score = "us", i%10
		case i%10 == 5 || i%10 == 7:
			region, score = "us", 11+(i%110)
		default:
			region, score = "us-east", i%80
		}
		docs[key] = fmt.Appendf(nil, `{"region":%q,"score":%d,"pad":"xxxxxxxxxxxxxxxx"}`, region, score)
	}

	collection := buildIndexedPrimaryFile(t, t.TempDir(), "compound-spanned-*", docs, options)
	// Mutate indexed fields across regions so the narrowed 4 KiB budget re-cuts
	// both the giant ("us", 10) term into stripe pieces and surrounding terms.
	if _, err := collection.Put([]byte("k-000000"), []byte(`{"region":"us","score":11,"pad":"yyyyyyyyyyyyyyyy"}`)); err != nil {
		t.Fatal(err)
	}
	if _, err := collection.Put([]byte("k-000001"), []byte(`{"region":"ap","score":2,"pad":"yyyyyyyyyyyyyyyy"}`)); err != nil {
		t.Fatal(err)
	}
	if _, err := collection.Put([]byte("k-000009"), []byte(`{"region":"us-east","score":10,"pad":"yyyyyyyyyyyyyyyy"}`)); err != nil {
		t.Fatal(err)
	}
	forceSpannedTestBudget(collection)
	if err := flushPhysicalForTest(collection); err != nil {
		t.Fatal(err)
	}

	leaves, pieces := spannedLeafShape(&collection.primaryEpoch.exact[0])
	if leaves < 4 || pieces < 2 {
		t.Fatalf("expected multi-leaf + striped giant term on compound index, got leaves=%d pieces=%d", leaves, pieces)
	}

	verifySpanned := func(t *testing.T, phase string, snap *Snapshot) {
		t.Helper()
		var ws IndexWorkspace
		var masks []store.Mask

		ap := compoundNeedle(t, `"ap"`)
		us := compoundNeedle(t, `"us"`)
		five := compoundNeedle(t, "5")
		ten := compoundNeedle(t, "10")
		fifteen := compoundNeedle(t, "15")

		// 1. Prefix equality spanning multiple leaves + striped giant term.
		masks, bounded, err := snap.AppendIndexPrefixCandidateMasksInto(masks[:0], &ws, "region_score", us)
		if err != nil || !bounded {
			t.Fatalf("%s: prefix us failed: (%v,%v)", phase, bounded, err)
		}
		assertCompoundKeysMatch(t, phase+"/prefix=us",
			compoundMaskKeys(t, snap, masks),
			compoundFullScanKeys(t, snap, func(d compoundTestDoc) bool { return d.Region == "us" }),
		)

		// 2. Full-arity lookup on the giant striped term.
		masks, bounded, err = snap.AppendIndexPrefixCandidateMasksInto(masks[:0], &ws, "region_score", us, ten)
		if err != nil || !bounded {
			t.Fatalf("%s: full prefix us,10 failed: (%v,%v)", phase, bounded, err)
		}
		assertCompoundKeysMatch(t, phase+"/prefix=us,10",
			compoundMaskKeys(t, snap, masks),
			compoundFullScanKeys(t, snap, func(d compoundTestDoc) bool { return d.Region == "us" && d.Score == 10 }),
		)

		// 3. Prefix + range crossing the giant striped term: [5, 15].
		masks, bounded, err = snap.AppendIndexPrefixRangeCandidateMasksInto(
			masks[:0], &ws, "region_score", []vibejson.Index{us},
			store.IndexRange{Lower: five, HasLower: true, LowerInclusive: true, Upper: fifteen, HasUpper: true, UpperInclusive: true},
		)
		if err != nil || !bounded {
			t.Fatalf("%s: range [5,15] failed: (%v,%v)", phase, bounded, err)
		}
		assertCompoundKeysMatch(t, phase+"/us_[5,15]",
			compoundMaskKeys(t, snap, masks),
			compoundFullScanKeys(t, snap, func(d compoundTestDoc) bool { return d.Region == "us" && d.Score >= 5 && d.Score <= 15 }),
		)

		// 4. Strictly before the giant term: score < 10.
		masks, bounded, err = snap.AppendIndexPrefixRangeCandidateMasksInto(
			masks[:0], &ws, "region_score", []vibejson.Index{us},
			store.IndexRange{Upper: ten, HasUpper: true, UpperInclusive: false},
		)
		if err != nil || !bounded {
			t.Fatalf("%s: range <10 failed: (%v,%v)", phase, bounded, err)
		}
		assertCompoundKeysMatch(t, phase+"/us_<10",
			compoundMaskKeys(t, snap, masks),
			compoundFullScanKeys(t, snap, func(d compoundTestDoc) bool { return d.Region == "us" && d.Score < 10 }),
		)

		// 5. Strictly after the giant term: score > 10.
		masks, bounded, err = snap.AppendIndexPrefixRangeCandidateMasksInto(
			masks[:0], &ws, "region_score", []vibejson.Index{us},
			store.IndexRange{Lower: ten, HasLower: true, LowerInclusive: false},
		)
		if err != nil || !bounded {
			t.Fatalf("%s: range >10 failed: (%v,%v)", phase, bounded, err)
		}
		assertCompoundKeysMatch(t, phase+"/us_>10",
			compoundMaskKeys(t, snap, masks),
			compoundFullScanKeys(t, snap, func(d compoundTestDoc) bool { return d.Region == "us" && d.Score > 10 }),
		)

		// 6. Leading-column range crossing leaves: region > "ap" AND region <= "us".
		masks, bounded, err = snap.AppendIndexRangeCandidateMasksInto(
			masks[:0], &ws, "region_score",
			store.IndexRange{Lower: ap, HasLower: true, LowerInclusive: false, Upper: us, HasUpper: true, UpperInclusive: true},
		)
		if err != nil || !bounded {
			t.Fatalf("%s: leading range (ap,us] failed: (%v,%v)", phase, bounded, err)
		}
		assertCompoundKeysMatch(t, phase+"/lead_(ap,us]",
			compoundMaskKeys(t, snap, masks),
			compoundFullScanKeys(t, snap, func(d compoundTestDoc) bool { return d.Region > "ap" && d.Region <= "us" }),
		)
	}

	oldSnap, err := collection.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	verifySpanned(t, "folded", oldSnap)

	// Overlay mutations touching the giant term AND adding a new overlay-only term.
	if _, err := collection.Put([]byte("us-giant-overlay-new"), []byte(`{"region":"us","score":10}`)); err != nil {
		t.Fatal(err)
	}
	if _, err := collection.Delete([]byte("k-000000")); err != nil {
		t.Fatal(err)
	}
	if _, err := collection.Delete([]byte("k-005998")); err != nil {
		t.Fatal(err)
	}
	if _, err := collection.Put([]byte("us-overlay-999"), []byte(`{"region":"us","score":999}`)); err != nil {
		t.Fatal(err)
	}

	curSnap, err := collection.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	verifySpanned(t, "old-after-overlay", oldSnap)
	if err := oldSnap.Close(); err != nil {
		t.Fatal(err)
	}
	verifySpanned(t, "cur-after-overlay", curSnap)
	if err := curSnap.Close(); err != nil {
		t.Fatal(err)
	}

	file := collection.file
	if err := collection.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(file, options)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	reopenSnap, err := reopened.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer reopenSnap.Close()
	verifySpanned(t, "reopened", reopenSnap)
}

func TestCompoundIndexPrefixRangeMaxTermsDeclinesPreservingDst(t *testing.T) {
	file, err := os.CreateTemp(t.TempDir(), "file-compound-maxterms-*")
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()

	options := Options{
		Backend:       BackendPortable,
		ResidentBytes: 64 << 20,
		Durability:    DurabilityBufferedVisible,
		Indexes: []store.IndexDefinition{
			{Name: "region_score", Paths: []string{"/region", "/score"}},
		},
	}
	collection, err := Create(file, options)
	if err != nil {
		t.Fatal(err)
	}
	defer collection.Close()

	total := primaryExactRangeMaxTerms + 20
	for i := range total {
		if _, err := collection.Put(
			fmt.Appendf(nil, "k%05d", i),
			fmt.Appendf(nil, `{"region":"us","score":%d}`, i),
		); err != nil {
			t.Fatal(err)
		}
	}
	if err := collection.Flush(); err != nil {
		t.Fatal(err)
	}

	snap, err := collection.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snap.Close()

	us := compoundNeedle(t, `"us"`)
	sentinel := store.Mask{Chunk: 777, Bits: 0x55}
	dst := []store.Mask{sentinel}
	var ws IndexWorkspace

	out, bounded, err := snap.AppendIndexPrefixCandidateMasksInto(dst, &ws, "region_score", us)
	if err != nil || bounded {
		t.Fatalf("exceeding max terms = (%v,%v), want (false,nil)", bounded, err)
	}
	if len(out) != 1 || out[0] != sentinel {
		t.Fatalf("declined probe mutated dst: got %v, want [%v]", out, sentinel)
	}
	if stats := ws.LastProbeStats(); stats != (IndexProbeStats{}) {
		t.Fatalf("declined probe left non-zero stats: %+v", stats)
	}

	// A narrower range on the same prefix succeeds and appends after sentinel.
	lo := compoundNeedle(t, "100")
	hi := compoundNeedle(t, "200")
	out, bounded, err = snap.AppendIndexPrefixRangeCandidateMasksInto(
		dst, &ws, "region_score", []vibejson.Index{us},
		store.IndexRange{Lower: lo, HasLower: true, LowerInclusive: true, Upper: hi, HasUpper: true, UpperInclusive: false},
	)
	if err != nil || !bounded {
		t.Fatalf("narrow range failed: (%v,%v)", bounded, err)
	}
	if len(out) < 2 || out[0] != sentinel {
		t.Fatalf("narrow range did not preserve prefix sentinel: %v", out)
	}
	if got := primaryExactMaskRows(out[1:]); got != 100 {
		t.Fatalf("narrow range rows = %d, want 100", got)
	}
}

func TestCompoundIndexPrefixRangeEdgeCasesMixedTypesAndSingleColCompat(t *testing.T) {
	file, err := os.CreateTemp(t.TempDir(), "file-compound-edge-*")
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()

	options := testFileStoreOptions()
	options.BufferCount = 1024
	options.Indexes = []store.IndexDefinition{
		{Name: "single_a", Paths: []string{"/a"}},
		{Name: "pair_ab", Paths: []string{"/a", "/b"}},
	}
	collection, err := Create(file, options)
	if err != nil {
		t.Fatal(err)
	}
	defer collection.Close()

	// Empty collection must return bounded=true, 0 masks for prefix, full-arity prefix, and range.
	emptySnap, err := collection.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	aStr := compoundNeedle(t, `"a"`)
	zero := compoundNeedle(t, "0")
	if out, bounded, err := emptySnap.AppendIndexPrefixCandidateMasksInto(nil, nil, "pair_ab", aStr); err != nil || !bounded || len(out) != 0 {
		t.Fatalf("empty collection prefix = (%v,%v,%v), want (nil,true,nil)", out, bounded, err)
	}
	if out, bounded, err := emptySnap.AppendIndexPrefixCandidateMasksInto(nil, nil, "pair_ab", aStr, zero); err != nil || !bounded || len(out) != 0 {
		t.Fatalf("empty collection full prefix = (%v,%v,%v), want (nil,true,nil)", out, bounded, err)
	}
	if out, bounded, err := emptySnap.AppendIndexPrefixRangeCandidateMasksInto(
		nil, nil, "pair_ab", []vibejson.Index{aStr},
		store.IndexRange{Lower: zero, HasLower: true, LowerInclusive: true},
	); err != nil || !bounded || len(out) != 0 {
		t.Fatalf("empty collection prefix-range = (%v,%v,%v), want (nil,true,nil)", out, bounded, err)
	}
	// Closed snapshot must return ErrClosed.
	if err := emptySnap.Close(); err != nil {
		t.Fatal(err)
	}
	if _, _, err := emptySnap.AppendIndexPrefixCandidateMasks(nil, "pair_ab", aStr); !errors.Is(err, ErrClosed) {
		t.Fatalf("closed snapshot prefix err = %v, want ErrClosed", err)
	}
	if _, _, err := emptySnap.AppendIndexPrefixRangeCandidateMasks(nil, "pair_ab", []vibejson.Index{aStr}, store.IndexRange{Lower: zero, HasLower: true}); !errors.Is(err, ErrClosed) {
		t.Fatalf("closed snapshot prefix-range err = %v, want ErrClosed", err)
	}

	// Insert mixed scalar types, tricky string prefixes, and sparse/non-scalar docs.
	docs := []struct {
		key string
		val string
	}{
		{"d01", `{"a":"a","b":null}`},
		{"d02", `{"a":"a","b":false}`},
		{"d03", `{"a":"a","b":true}`},
		{"d04", `{"a":"a","b":-10.5}`},
		{"d05", `{"a":"a","b":0}`},
		{"d06", `{"a":"a","b":10}`},
		{"d07", `{"a":"a","b":""}`},
		{"d08", `{"a":"a","b":"a\u0000"}`},
		{"d09", `{"a":"a\u0000","b":0}`},
		{"d10", `{"a":"ab","b":0}`},
		{"d11", `{"a":"a"}`},           // missing /b (not indexed in pair_ab)
		{"d12", `{"a":"a","b":[1,2]}`}, // non-scalar /b (not indexed in pair_ab)
	}
	for _, d := range docs {
		if _, err := collection.Put([]byte(d.key), []byte(d.val)); err != nil {
			t.Fatal(err)
		}
	}

	snap, err := collection.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	defer snap.Close()

	// Prefix a = "a" must match d01..d08 only (excluding "a\u0000", "ab", sparse d11, non-scalar d12).
	masks, bounded, err := snap.AppendIndexPrefixCandidateMasks(nil, "pair_ab", aStr)
	if err != nil || !bounded {
		t.Fatalf("mixed prefix a = (%v,%v)", bounded, err)
	}
	assertCompoundKeysMatch(t, "mixed/prefix=a",
		compoundMaskKeys(t, snap, masks),
		[]string{"d01", "d02", "d03", "d04", "d05", "d06", "d07", "d08"},
	)

	// Prefix a = "a\u0000" matches only d09.
	aNullStr := compoundNeedle(t, `"a\u0000"`)
	masks, bounded, err = snap.AppendIndexPrefixCandidateMasks(nil, "pair_ab", aNullStr)
	if err != nil || !bounded {
		t.Fatalf("mixed prefix a\\0 = (%v,%v)", bounded, err)
	}
	assertCompoundKeysMatch(t, "mixed/prefix=a\\0", compoundMaskKeys(t, snap, masks), []string{"d09"})

	// N == 1 compatibility: full-arity prefix on single_a matches all docs with a == "a" (including d11, d12).
	masks, bounded, err = snap.AppendIndexPrefixCandidateMasks(nil, "single_a", aStr)
	if err != nil || !bounded {
		t.Fatalf("N=1 prefix = (%v,%v)", bounded, err)
	}
	assertCompoundKeysMatch(t, "N=1/prefix=a",
		compoundMaskKeys(t, snap, masks),
		[]string{"d01", "d02", "d03", "d04", "d05", "d06", "d07", "d08", "d11", "d12"},
	)

	// N == 1 with len(prefix) == 1 + range must reject with ErrIndexArity and preserve dst.
	sentinel := store.Mask{Chunk: 42, Bits: 1}
	out, bounded, err := snap.AppendIndexPrefixRangeCandidateMasks(
		[]store.Mask{sentinel}, "single_a", []vibejson.Index{aStr},
		store.IndexRange{Lower: zero, HasLower: true, LowerInclusive: true},
	)
	if !errors.Is(err, store.ErrIndexArity) || bounded || len(out) != 1 || out[0] != sentinel {
		t.Fatalf("N=1 prefix+range = (%v,%v,%v), want ([sentinel],false,ErrIndexArity)", out, bounded, err)
	}
}
