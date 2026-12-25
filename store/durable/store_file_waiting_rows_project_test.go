package durable

import (
	"bytes"
	"cmp"
	"fmt"
	"maps"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"testing"

	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibejson"
)

// waitingRow is one row of the model.
type waitingRow struct {
	group, at int
	note      string
}

func (r waitingRow) document(key string) string {
	return fmt.Sprintf(`{"group":%d,"at":%d,"id":%q,"note":%q,"pad":%q,"more":{"a":[1,"}\""]}}`,
		r.group, r.at, key, r.note, "padding that keeps the leaves apart "+key)
}

// TestProjectedReadsSeeWaitingRows compares the projected mask reader and the
// ordered index reader with a model while rows wait for a checkpoint. Snapshots
// stay open across later writes and checkpoints.
func TestProjectedReadsSeeWaitingRows(t *testing.T) {
	for _, mode := range []DurabilityMode{DurabilitySync, DurabilityBufferedVisible} {
		for _, held := range []int{1, 4} {
			t.Run(fmt.Sprintf("mode=%d/held=%d", mode, held), func(t *testing.T) {
				testProjectedReadsSeeWaitingRows(t, mode, held)
			})
		}
	}
}

func testProjectedReadsSeeWaitingRows(t *testing.T, mode DurabilityMode, held int) {
	table, err := Create(waitingRowsFile(t), Options{
		Durability: mode,
		Indexes:    []store.IndexDefinition{{Name: "by_group", Paths: []string{"/group", "/at", "/id"}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer table.Close()
	random := rand.New(rand.NewPCG(7, uint64(held)))
	model := map[string]waitingRow{}
	change := func(changes int) {
		if err := table.Update(func(b *WriteBatch) error {
			for range changes {
				key := fmt.Sprintf("k-%05d", random.IntN(4000))
				if _, exists := model[key]; exists && random.IntN(3) == 0 {
					if err := b.Delete([]byte(key)); err != nil {
						return err
					}
					delete(model, key)
					continue
				}
				row := waitingRow{group: random.IntN(6), at: random.IntN(300), note: strconv.Itoa(random.IntN(1000))}
				model[key] = row
				if err := b.Put([]byte(key), []byte(row.document(key))); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	for range 60 {
		change(40)
	}
	type cut struct {
		snapshot Snapshot
		model    map[string]waitingRow
	}
	var masks IndexWorkspace
	var project storeio.MaskProjectScratch
	var ordered OrderedTopKScratch
	var probe BatchProbeScratch
	var waiting, supported, probed int
	check := func(c *cut) {
		group := random.IntN(6)
		var want []string
		for key, row := range c.model {
			if row.group == group {
				want = append(want, key)
			}
		}
		slices.Sort(want)
		var lower, upper []byte
		if len(want) > 4 && random.IntN(2) == 0 {
			lower, upper = []byte(want[2]), []byte(want[len(want)-2])
			want = want[2 : len(want)-2]
		}
		prefix := []vibejson.Index{mustIndexVal(t, strconv.Itoa(group))}
		selected, bounded, err := c.snapshot.AppendIndexPrefixCandidateMasksInto(nil, &masks, "by_group", prefix...)
		if err != nil || !bounded {
			t.Fatalf("masks: bounded %v, %v", bounded, err)
		}
		for i := range selected {
			if bucket := storeio.BucketID(selected[i].Chunk >> 2); c.snapshot.waitingLeaf(bucket) {
				waiting++
			}
		}
		fields := []string{"note", "at", "id", "absent", "more"}
		cell := func(kind string, key string, row waitingRow, vals func(int) storeio.CompactPointValue) {
			if string(vals(0).Text) != row.note || vals(1).IntVal != int64(row.at) ||
				string(vals(2).Text) != key || vals(3).Kind != storeio.CompactPointMissing ||
				string(vals(4).Raw) != `{"a":[1,"}\""]}` {
				t.Fatalf("%s: %s holds %+v, got note %s at %d id %s more %s", kind, key, row,
					vals(0).Text, vals(1).IntVal, vals(2).Text, vals(4).Raw)
			}
		}
		var got []string
		if _, err := c.snapshot.VisitMasksProjectedBounds(
			selected, fields, lower, upper, false, true, &project, nil,
			func(sc *storeio.MaskProjectScratch) error {
				for r := range sc.RowCount() {
					key := string(sc.Key(r))
					cell("masks", key, c.model[key], func(col int) storeio.CompactPointValue { return sc.Col(col, r) })
					got = append(got, key)
				}
				return nil
			},
			func(key, _ []byte) error { return fmt.Errorf("%s was read as a document", key) },
		); err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(got, want) {
			t.Fatalf("masks of group %d in [%s, %s): %d rows, want %d\n got %v\nwant %v",
				group, lower, upper, len(got), len(want), got, want)
		}

		var asked []string
		for range 1 + random.IntN(120) {
			key := fmt.Sprintf("k-%05d", random.IntN(4100))
			asked = append(asked, key)
			if random.IntN(8) == 0 {
				asked = append(asked, key)
			}
		}
		if random.IntN(4) != 0 {
			slices.Sort(asked)
		}
		var keys []byte
		var ends []int
		for _, key := range asked {
			keys = append(keys, key...)
			ends = append(ends, len(keys))
		}
		values, found := make([]PointFieldValue, len(asked)*len(fields)), make([]bool, len(asked))
		session := c.snapshot.BeginBatchProbe(&probe)
		projected, err := session.ProbeProjectedMany(keys, ends, fields, values, found)
		session.End()
		if err != nil || !projected && c.snapshot.live != nil {
			t.Fatalf("batch probe: projected %v, %v", projected, err)
		}
		if !projected {
			asked = nil // Leaves have moved since this snapshot folded them.
		} else {
			probed++
		}
		for i, key := range asked {
			row, exists := c.model[key]
			if found[i] != exists {
				t.Fatalf("batch probe: found %s %v, want %v", key, found[i], exists)
			}
			if exists {
				cell("probe", key, row, func(col int) storeio.CompactPointValue { return values[i*len(fields)+col] })
			}
		}

		desc := random.IntN(2) == 0
		slices.SortFunc(want, func(a, b string) int {
			order := cmp.Or(cmp.Compare(c.model[a].at, c.model[b].at), cmp.Compare(a, b))
			if desc {
				return -order
			}
			return order
		})
		need := 1 + random.IntN(80)
		got = got[:0]
		result, err := c.snapshot.VisitIndexPrefixOrderedTopK(
			"by_group", prefix, store.IndexRange{}, 2, desc, desc && random.IntN(2) == 0,
			fields, need, lower, upper, false, &ordered,
			func(key []byte, vals []storeio.CompactPointValue) (bool, error) {
				id := string(vals[2].Text)
				if len(lower) != 0 && !bytes.Equal(key, []byte(id)) {
					return false, fmt.Errorf("row %s came with key %s", id, key)
				}
				cell("ordered", id, c.model[id], func(col int) storeio.CompactPointValue { return vals[col] })
				got = append(got, id)
				return true, nil
			},
		)
		if err != nil {
			t.Fatal(err)
		}
		if !result.Supported {
			t.Fatalf("ordered read of group %d declined", group)
		}
		supported++
		if want = want[:min(need, len(want))]; !slices.Equal(got[:min(need, len(got))], want) {
			t.Fatalf("ordered read of group %d, %d rows, desc %v:\n got %v\nwant %v", group, need, desc, got, want)
		}
	}
	cuts := make([]cut, held)
	for round := range 300 {
		c := &cuts[round%held]
		if round%3 == 0 {
			err = table.SnapshotInto(&c.snapshot)
		} else {
			err = table.SnapshotLiveInto(&c.snapshot)
		}
		if err != nil {
			t.Fatal(err)
		}
		c.model = maps.Clone(model)
		check(c)
		change(1 + random.IntN(12))
		for i := range cuts {
			if cuts[i].model != nil {
				check(&cuts[i])
			}
		}
	}
	for i := range cuts {
		if err := cuts[i].snapshot.Close(); err != nil {
			t.Fatal(err)
		}
	}
	if probed < 100 {
		t.Fatalf("only %d batch probes ran", probed)
	}
	if waiting == 0 {
		t.Fatal("no leaf had waiting rows")
	}
	t.Logf("%d leaves with waiting rows, %d ordered reads", waiting, supported)
}

// TestProjectedReadsWithWaitingRowsDoNotAllocate covers the warmed readers.
func TestProjectedReadsWithWaitingRowsDoNotAllocate(t *testing.T) {
	table, err := Create(waitingRowsFile(t), Options{
		Durability: DurabilityBufferedVisible,
		Indexes:    []store.IndexDefinition{{Name: "by_group", Paths: []string{"/group", "/at", "/id"}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer table.Close()
	put := func(i, at int) {
		key := fmt.Sprintf("k-%05d", i)
		if _, err := table.Put([]byte(key), []byte(waitingRow{group: i % 4, at: at}.document(key))); err != nil {
			t.Fatal(err)
		}
	}
	for i := range 900 {
		put(i, i)
	}
	var folded, s Snapshot
	if err := table.SnapshotInto(&folded); err != nil { // folds
		t.Fatal(err)
	}
	folded.Close()
	for i := range 20 {
		put(i*40, 1000+i)
	}
	if err := table.SnapshotLiveInto(&s); err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if !s.Live() {
		t.Fatal("no rows wait")
	}
	prefix := []vibejson.Index{mustIndexVal(t, "0")}
	fields := []string{"at", "id"}
	var ordered OrderedTopKScratch
	var project storeio.MaskProjectScratch
	var masks IndexWorkspace
	selected, _, err := s.AppendIndexPrefixCandidateMasksInto(nil, &masks, "by_group", prefix...)
	if err != nil {
		t.Fatal(err)
	}
	var scratch []byte
	rows := 0
	onRow := func([]byte, []storeio.CompactPointValue) (bool, error) { rows++; return true, nil }
	onBatch := func(sc *storeio.MaskProjectScratch) error { rows += sc.RowCount(); return nil }
	onRaw := func(_, _ []byte) error { return fmt.Errorf("read as a document") }
	if allocs := testing.AllocsPerRun(50, func() {
		if _, err := s.VisitIndexPrefixOrderedTopK("by_group", prefix, store.IndexRange{}, 2, true, true,
			fields, 30, nil, nil, false, &ordered, onRow); err != nil {
			t.Fatal(err)
		}
	}); allocs != 0 {
		t.Errorf("an ordered read allocates %v times", allocs)
	}
	if allocs := testing.AllocsPerRun(50, func() {
		if scratch, err = s.VisitMasksProjectedBounds(selected, fields, nil, nil, false, false,
			&project, scratch, onBatch, onRaw); err != nil {
			t.Fatal(err)
		}
	}); allocs != 0 {
		t.Errorf("a masked read allocates %v times", allocs)
	}
	if rows == 0 {
		t.Fatal("no rows read")
	}
}

func waitingRowsFile(t *testing.T) *os.File {
	file, err := os.Create(filepath.Join(t.TempDir(), "table"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { file.Close() })
	return file
}

// TestOrderedIndexReadsDuringWrites reads in index order while a writer adds
// index terms that no leaf holds yet.
func TestOrderedIndexReadsDuringWrites(t *testing.T) {
	table, err := Create(waitingRowsFile(t), Options{
		Indexes: []store.IndexDefinition{{Name: "by_group", Paths: []string{"/group", "/at", "/id"}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer table.Close()
	const writes = 3000
	written := make(chan error, 1)
	go func() {
		for i := range writes {
			key := fmt.Sprintf("k-%05d", i*7919%writes)
			if _, err := table.Put([]byte(key), []byte(waitingRow{at: i}.document(key))); err != nil {
				written <- err
				return
			}
		}
		written <- nil
	}()
	prefix := []vibejson.Index{mustIndexVal(t, "0")}
	var s Snapshot
	defer s.Close()
	var scratch OrderedTopKScratch
	for done := false; !done; {
		select {
		case err := <-written:
			if err != nil {
				t.Fatal(err)
			}
			done = true
		default:
		}
		if err := table.SnapshotLiveInto(&s); err != nil {
			t.Fatal(err)
		}
		rows := int64(s.Len())
		next := rows - 1
		result, err := s.VisitIndexPrefixOrderedTopK("by_group", prefix, store.IndexRange{}, 2, true, true,
			[]string{"at"}, 40, nil, nil, false, &scratch,
			func(_ []byte, vals []storeio.CompactPointValue) (bool, error) {
				if vals[0].IntVal != next {
					return false, fmt.Errorf("row %d came where %d of %d was due", vals[0].IntVal, next, rows)
				}
				next--
				return true, nil
			})
		if err != nil || rows != 0 && (!result.Supported || next != max(-1, rows-41)) {
			t.Fatalf("%d rows: %+v, stopped at %d, %v", rows, result, next, err)
		}
	}
}
