package store

import (
	"fmt"
	"math"
	"reflect"
	"slices"
	"testing"
)

func TestHeapTinIncrementalMaintenanceMatchesFullBuild(t *testing.T) {
	c := &Table{}
	if _, err := c.CreateIndex(IndexDefinition{
		Name: "body_tin", Paths: []string{"/body"}, Kind: IndexTin,
	}); err != nil {
		t.Fatal(err)
	}
	// Populate across multiple 64-slot chunks so single-row writes touch only 1 chunk.
	const initialDocs = 320
	for i := 0; i < initialDocs; i++ {
		body := fmt.Sprintf("ordinary catalog item %d", i)
		if i%40 == 0 {
			body = fmt.Sprintf("luxury vintage watch item %d", i)
		}
		if _, err := c.Put(fmt.Appendf(nil, "k%04d", i), []byte(fmt.Sprintf(`{"body":%q}`, body))); err != nil {
			t.Fatal(err)
		}
	}

	snap0, err := c.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	hits0, err := c.TinSearch(snap0, "/body", "luxury", 20)
	if err != nil {
		t.Fatal(err)
	}
	if len(hits0) != initialDocs/40 {
		t.Fatalf("initial hits = %d, want %d", len(hits0), initialDocs/40)
	}
	if c.tinFullBuilds != 1 || c.tinIncrementalBuilds != 0 {
		t.Fatalf("after initial build: full=%d inc=%d, want 1/0", c.tinFullBuilds, c.tinIncrementalBuilds)
	}

	// 1. Insert a new document.
	if _, err := c.Put([]byte("k9001"), []byte(`{"body":"luxury sapphire watch"}`)); err != nil {
		t.Fatal(err)
	}
	snap1, err := c.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	// 2. Update an existing document's text.
	if _, err := c.Put([]byte("k0000"), []byte(`{"body":"ordinary replaced item"}`)); err != nil {
		t.Fatal(err)
	}
	snap2, err := c.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	// 3. Replace a string field with non-string (must remove from tin index).
	if _, err := c.Put([]byte("k0040"), []byte(`{"body":12345}`)); err != nil {
		t.Fatal(err)
	}
	snap3, err := c.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	// 4. Delete an existing matching document.
	if _, err := c.Delete([]byte("k0080")); err != nil {
		t.Fatal(err)
	}
	snap4, err := c.Snapshot()
	if err != nil {
		t.Fatal(err)
	}

	for idx, snap := range []Snapshot{snap1, snap2, snap3, snap4} {
		// 3+ kid and nested booleans sum several kids per document: their
		// scores must be canonical (query-kid-order folds), independent of
		// the incremental build's ordinal layout. Every query stays under
		// the top-K cut, where tie order may legitimately differ between
		// layouts; the heap keeps slot DocIDs stable, so ranks compare
		// strictly here.
		for _, q := range []string{
			"luxury", "sapphire", "replaced", "vintage AND watch",
			"luxury OR sapphire OR replaced",
			"vintage AND watch AND luxury",
			"luxury OR (ordinary AND replaced)",
			"(vintage AND watch) OR sapphire OR replaced",
			"watch AND (luxury OR sapphire) AND NOT vintage",
			"(luxury^2 OR (sapphire AND watch)^3) OR replaced",
		} {
			got, err := c.TinSearch(snap, "/body", q, 50)
			if err != nil {
				t.Fatalf("snap%d TinSearch(%q): %v", idx+1, q, err)
			}
			// Compare against a fresh full build on the exact same snapshot state.
			bodyDef, _ := c.tinDefLookupLocked("body_tin")
			freshIx, err := snap.state.buildTinIndex(bodyDef)
			if err != nil {
				t.Fatalf("snap%d buildTinIndex: %v", idx+1, err)
			}
			parsed, err := freshIx.ParseTINQL(q)
			if err != nil {
				t.Fatalf("snap%d ParseTINQL(%q): %v", idx+1, q, err)
			}
			wantScored := freshIx.Score(parsed, 50, nil)
			if len(wantScored) >= 50 {
				t.Fatalf("snap%d query %q: %d hits reach the top-K cut; keep parity queries below it", idx+1, q, len(wantScored))
			}
			if len(got) != len(wantScored) {
				t.Fatalf("snap%d query %q: got %d hits, want %d", idx+1, q, len(got), len(wantScored))
			}
			for i := range got {
				chunk := snap.state.Chunks.Get(uint32(wantScored[i].Doc >> 32))
				slot := int(wantScored[i].Doc & 0xffffffff)
				wantKey := string(chunk.KeyBytes(slot))
				if got[i].Key != wantKey || got[i].Score != wantScored[i].Score {
					t.Fatalf("snap%d query %q hit %d: got=%+v want={Key:%q Score:%v}",
						idx+1, q, i, got[i], wantKey, wantScored[i].Score)
				}
			}
		}
	}

	if c.tinFullBuilds != 1 {
		t.Fatalf("tinFullBuilds = %d, want 1 (all later generations should be incremental)", c.tinFullBuilds)
	}
	if c.tinIncrementalBuilds != 4 {
		t.Fatalf("tinIncrementalBuilds = %d, want 4", c.tinIncrementalBuilds)
	}

	// Old pinned snapshot must remain isolated and return its original hits.
	hits0Again, err := c.TinSearch(snap0, "/body", "luxury", 20)
	if err != nil {
		t.Fatal(err)
	}
	if len(hits0Again) != len(hits0) {
		t.Fatalf("snap0 hits changed: got %d, want %d", len(hits0Again), len(hits0))
	}
}

// Given two tin indexes on one heap table, when random inserts,
// updates, deletes, and non-string values interleave, then every snapshot's
// incremental index matches a fresh full build of the same state across
// every operator family: ASTs (expansions included), match sets, and every
// top-K cut bit for bit (slot DocIDs are stable, so ties compare strictly),
// and older snapshots stay exact after newer ones exist.
func TestHeapTinIncrementalRandomizedMultiIndexParity(t *testing.T) {
	c := &Table{}
	for _, def := range []IndexDefinition{
		{Name: "body_tin", Paths: []string{"/body"}, Kind: IndexTin},
		{Name: "title_tin", Paths: []string{"/title"}, Kind: IndexTin},
	} {
		if _, err := c.CreateIndex(def); err != nil {
			t.Fatal(err)
		}
	}
	words := []string{"apple", "banana", "cherry", "date", "elder", "fig"}
	text := func(i, v int) string {
		s := fmt.Sprintf("%s %s filler %s", words[i%6], words[(i*7+v)%6], words[(i+v)%6])
		if (i+v)%11 == 0 {
			s += " gem"
		}
		return s
	}
	rng := uint64(0x9e37)
	next := func(n int) int {
		rng ^= rng << 13
		rng ^= rng >> 7
		rng ^= rng << 17
		return int(rng % uint64(n))
	}
	n := 400
	for i := 0; i < n; i++ {
		if _, err := c.Put(fmt.Appendf(nil, "k%04d", i), []byte(fmt.Sprintf(`{"body":%q,"title":%q}`, text(i, 0), text(i*3, 1)))); err != nil {
			t.Fatal(err)
		}
	}
	queries := []string{
		`apple`, `gem`, `apple AND banana`, `apple OR gem OR cherry`, `apple AND NOT banana`,
		`(apple OR banana) AND NOT (cherry AND date)`, `*`, `AT LEAST 2 OF [apple banana gem]`,
		`"apple banana"`, `"apple _ cherry"~1`, `apple NEAR/2 banana`, `apple IN FIRST 2 WORDS`,
		`app*`, `aple~1`, `gen~1`, `MATCHES [ab].*`, `apple TO cherry`, `luxury`, `lux*`,
	}
	check := func(label string, snap Snapshot) {
		t.Helper()
		for _, name := range []string{"body_tin", "title_tin"} {
			ix, err := c.TinIndex(snap, name)
			if err != nil {
				t.Fatal(err)
			}
			tdef, _ := c.tinDefLookupLocked(name)
			fresh, err := snap.state.buildTinIndex(tdef)
			if err != nil {
				t.Fatal(err)
			}
			for _, input := range queries {
				q, errI := ix.ParseTINQL(input)
				qf, errF := fresh.ParseTINQL(input)
				if (errI == nil) != (errF == nil) || (errF == nil && !reflect.DeepEqual(q, qf)) {
					t.Fatalf("%s %s %q: AST %+v (%v), fresh %+v (%v)", label, name, input, q, errI, qf, errF)
				}
				if errF != nil {
					continue
				}
				if got, want := ix.Match(q, nil), fresh.Match(qf, nil); !slices.Equal(got, want) {
					t.Fatalf("%s %s %q: Match %v, want %v", label, name, input, got, want)
				}
				full := fresh.Score(qf, 0, nil)
				for _, k := range []int{0, 1, 3, 10, len(full) + 1} {
					got, want := ix.Score(q, k, nil), fresh.Score(qf, k, nil)
					if len(got) != len(want) {
						t.Fatalf("%s %s %q top-%d: %d hits, want %d", label, name, input, k, len(got), len(want))
					}
					for i := range want {
						if got[i].Doc != want[i].Doc || math.Float64bits(got[i].Score) != math.Float64bits(want[i].Score) {
							t.Fatalf("%s %s %q top-%d rank %d: %+v, want %+v", label, name, input, k, i, got[i], want[i])
						}
					}
				}
			}
		}
	}
	var snaps []Snapshot
	for step := 0; step < 12; step++ {
		for m := 0; m < 1+step%3; m++ {
			i := next(n)
			key := fmt.Appendf(nil, "k%04d", i)
			var err error
			switch next(5) {
			case 0:
				_, err = c.Put(fmt.Appendf(nil, "k%04d", n), []byte(fmt.Sprintf(`{"body":%q,"title":%q}`, text(i, step+1), text(i, step+2))))
				n++
			case 1:
				_, err = c.Put(key, []byte(fmt.Sprintf(`{"body":%q,"title":%q}`, text(i, step+1), text(i, step+2))))
			case 2:
				_, err = c.Delete(key)
			case 3:
				_, err = c.Put(key, []byte(fmt.Sprintf(`{"body":42,"title":%q}`, text(i, step+3))))
			case 4:
				_, err = c.Put(key, []byte(fmt.Sprintf(`{"body":"luxury %s"}`, text(i, step+4))))
			}
			if err != nil {
				t.Fatal(err)
			}
		}
		snap, err := c.Snapshot()
		if err != nil {
			t.Fatal(err)
		}
		snaps = append(snaps, snap)
		check(fmt.Sprintf("step %d", step), snap)
	}
	for i, snap := range snaps {
		check(fmt.Sprintf("revisit %d", i), snap)
	}
}
