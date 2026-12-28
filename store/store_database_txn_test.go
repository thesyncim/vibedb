package store

import (
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thesyncim/vibejson"
)

func TestUpdateTablesPublishesAllOrNothing(t *testing.T) {
	var db Database
	orders := mustTable(t, &db, "orders")
	customers := mustTable(t, &db, "customers")

	err := UpdateTables([]*Table{orders, customers}, func(b *DatabaseBatch) error {
		ob, err := b.Table("orders")
		if err != nil {
			return err
		}
		cb, err := b.Table("customers")
		if err != nil {
			return err
		}
		if err := ob.Put([]byte("o1"), []byte(`{"customer":"c1"}`)); err != nil {
			return err
		}
		return cb.Put([]byte("c1"), []byte(`{"tier":"pro"}`))
	})
	if err != nil {
		t.Fatalf("UpdateTables: %v", err)
	}

	snapshot := db.Snapshot()
	ordersView, _ := snapshot.Table("orders")
	customersView, _ := snapshot.Table("customers")
	if raw, ok := ordersView.GetRaw([]byte("o1")); !ok || string(raw.Bytes()) != `{"customer":"c1"}` {
		t.Fatalf("orders o1=%q,%v", raw.Bytes(), ok)
	}
	if raw, ok := customersView.GetRaw([]byte("c1")); !ok || string(raw.Bytes()) != `{"tier":"pro"}` {
		t.Fatalf("customers c1=%q,%v", raw.Bytes(), ok)
	}
}

func TestUpdateTablesRejectsFnErrorWithoutPublish(t *testing.T) {
	var db Database
	orders := mustTable(t, &db, "orders")
	customers := mustTable(t, &db, "customers")
	sentinel := errors.New("boom")

	err := UpdateTables([]*Table{orders, customers}, func(b *DatabaseBatch) error {
		ob, _ := b.Table("orders")
		cb, _ := b.Table("customers")
		_ = ob.Put([]byte("o1"), []byte(`{"n":1}`))
		_ = cb.Put([]byte("c1"), []byte(`{"n":1}`))
		return sentinel
	})
	if !errors.Is(err, sentinel) {
		t.Fatalf("err=%v want %v", err, sentinel)
	}
	if orders.Len() != 0 || customers.Len() != 0 {
		t.Fatalf("partial publish: orders=%d customers=%d", orders.Len(), customers.Len())
	}
}

func TestUpdateTablesRejectsMalformedJSONWithoutPublish(t *testing.T) {
	var db Database
	orders := mustTable(t, &db, "orders")
	customers := mustTable(t, &db, "customers")
	if _, err := orders.Put([]byte("keep"), []byte(`{"ok":true}`)); err != nil {
		t.Fatalf("seed: %v", err)
	}
	before := orders.Generation()

	err := UpdateTables([]*Table{orders, customers}, func(b *DatabaseBatch) error {
		ob, _ := b.Table("orders")
		cb, _ := b.Table("customers")
		if err := ob.Put([]byte("o1"), []byte(`{"n":1}`)); err != nil {
			return err
		}
		return cb.Put([]byte("bad"), []byte(`{`))
	})
	if err == nil {
		t.Fatal("expected malformed JSON error")
	}
	if orders.Generation() != before || orders.Len() != 1 {
		t.Fatalf("orders changed: gen=%d len=%d", orders.Generation(), orders.Len())
	}
	if customers.Len() != 0 {
		t.Fatalf("customers published: len=%d", customers.Len())
	}
}

func TestUpdateTablesAdmissionBounds(t *testing.T) {
	var db Database
	a := mustTable(t, &db, "a")
	b := mustTable(t, &db, "b")

	err := UpdateTables([]*Table{a, b}, func(batch *DatabaseBatch) error {
		wb, err := batch.Table("a")
		if err != nil {
			return err
		}
		for i := 0; i < defaultHeapMaxBatchDocuments+1; i++ {
			if err := wb.Put(fmt.Appendf(nil, "k%d", i), []byte(`{"n":1}`)); err != nil {
				if !errors.Is(err, ErrBatchTooLarge) {
					t.Fatalf("Put=%v want ErrBatchTooLarge", err)
				}
				return err
			}
		}
		return nil
	})
	if !errors.Is(err, ErrBatchTooLarge) {
		t.Fatalf("err=%v want ErrBatchTooLarge", err)
	}
	if a.Len() != 0 || b.Len() != 0 {
		t.Fatal("admission refusal published rows")
	}
}

func TestUpdateTablesTargetCountBound(t *testing.T) {
	var db Database
	parts := make([]*Table, defaultHeapMaxTxnTables+1)
	for i := range parts {
		parts[i] = mustTable(t, &db, fmt.Sprintf("c%02d", i))
	}
	err := UpdateTables(parts, func(*DatabaseBatch) error { return nil })
	if !errors.Is(err, ErrTxnTooLarge) {
		t.Fatalf("err=%v want ErrTxnTooLarge", err)
	}
}

func TestUpdateTablesUnknownTarget(t *testing.T) {
	var db Database
	a := mustTable(t, &db, "a")
	err := UpdateTables([]*Table{a}, func(b *DatabaseBatch) error {
		_, err := b.Table("missing")
		return err
	})
	if !errors.Is(err, ErrTxnTable) {
		t.Fatalf("err=%v want ErrTxnTable", err)
	}
}

func TestUpdateTablesLoneTargetCallerMutation(t *testing.T) {
	var db Database
	original := mustTable(t, &db, "original")
	targets := []*Table{original}

	err := UpdateTables(targets, func(batch *DatabaseBatch) error {
		targets[0] = nil
		wb, err := batch.Table("original")
		if err != nil {
			return err
		}
		return wb.Put([]byte("k"), []byte(`{"n":1}`))
	})
	if err != nil {
		t.Fatalf("UpdateTables: %v", err)
	}
	if raw, ok := mustSnapshotRaw(t, original, "k"); !ok || string(raw) != `{"n":1}` {
		t.Fatalf("original.k=%q,%v", raw, ok)
	}
}

func TestUpdateTablesBatchClosedAfterReturn(t *testing.T) {
	var db Database
	a := mustTable(t, &db, "a")
	var escaped *WriteBatch
	if err := UpdateTables([]*Table{a}, func(b *DatabaseBatch) error {
		wb, err := b.Table("a")
		if err != nil {
			return err
		}
		escaped = wb
		return wb.Put([]byte("k"), []byte(`{"n":1}`))
	}); err != nil {
		t.Fatalf("UpdateTables: %v", err)
	}
	if err := escaped.Put([]byte("k2"), []byte(`{"n":2}`)); !errors.Is(err, ErrBatchClosed) {
		t.Fatalf("escaped Put=%v want ErrBatchClosed", err)
	}
}

func TestDatabaseUpdateConvenience(t *testing.T) {
	var db Database
	mustTable(t, &db, "orders")
	mustTable(t, &db, "customers")
	if err := db.Update(func(b *DatabaseBatch) error {
		ob, err := b.Table("orders")
		if err != nil {
			return err
		}
		cb, err := b.Table("customers")
		if err != nil {
			return err
		}
		if err := ob.Put([]byte("o1"), []byte(`{"n":1}`)); err != nil {
			return err
		}
		return cb.Put([]byte("c1"), []byte(`{"n":1}`))
	}); err != nil {
		t.Fatalf("Database.Update: %v", err)
	}
	if got := db.Snapshot().Len(); got != 2 {
		t.Fatalf("Len=%d", got)
	}
}

func TestDatabaseUpdateCallbackMayChangeCatalog(t *testing.T) {
	var db Database
	mustTable(t, &db, "existing")

	done := make(chan error, 1)
	go func() {
		done <- db.Update(func(*DatabaseBatch) error {
			_, err := db.CreateTable("created", Options{})
			return err
		})
	}()

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Database.Update callback catalog change: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Database.Update held the catalog lock while invoking its callback")
	}
	if _, ok := db.Table("created"); !ok {
		t.Fatal("callback-created table was not published")
	}
}

// Given concurrent multi-table commits and Database.Snapshot cuts, every
// cut observes each transaction all-or-nothing: the paired keys either both
// appear or neither does.
func TestUpdateTablesSnapshotCutAllOrNothing(t *testing.T) {
	const (
		writers = 4
		commits = 200
	)
	var db Database
	left := mustTable(t, &db, "left")
	right := mustTable(t, &db, "right")
	// A third table is mutated by ordinary Put so single-table
	// writers remain live beside multi-table commits.
	other := mustTable(t, &db, "other")

	var (
		writersWG   sync.WaitGroup
		helpersWG   sync.WaitGroup
		stop        = make(chan struct{})
		commitsDone atomic.Int64
		pointWrites atomic.Int64
	)

	for w := 0; w < writers; w++ {
		writersWG.Add(1)
		go func(w int) {
			defer writersWG.Done()
			for i := 0; i < commits; i++ {
				key := fmt.Appendf(nil, "w%d-%d", w, i)
				doc := fmt.Appendf(nil, `{"w":%d,"i":%d}`, w, i)
				err := UpdateTables([]*Table{left, right}, func(b *DatabaseBatch) error {
					lb, err := b.Table("left")
					if err != nil {
						return err
					}
					rb, err := b.Table("right")
					if err != nil {
						return err
					}
					if err := lb.Put(key, doc); err != nil {
						return err
					}
					return rb.Put(key, doc)
				})
				if err != nil {
					t.Errorf("UpdateTables: %v", err)
					return
				}
				commitsDone.Add(1)
			}
		}(w)
	}

	helpersWG.Go(func() {
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			default:
			}
			if _, err := other.Put(fmt.Appendf(nil, "p%d", i), []byte(`{"v":1}`)); err != nil {
				t.Errorf("Put: %v", err)
				return
			}
			pointWrites.Add(1)
		}
	})

	helpersWG.Go(func() {
		for {
			select {
			case <-stop:
				return
			default:
			}
			snapshot := db.Snapshot()
			leftView, _ := snapshot.Table("left")
			rightView, _ := snapshot.Table("right")
			leftKeys := map[string]struct{}{}
			leftView.Range(func(key []byte, _ vibejson.RawValue) bool {
				leftKeys[string(key)] = struct{}{}
				return true
			})
			torn := false
			rightView.Range(func(key []byte, _ vibejson.RawValue) bool {
				if _, ok := leftKeys[string(key)]; !ok {
					t.Errorf("snapshot tear: right has %q, left does not", key)
					torn = true
					return false
				}
				delete(leftKeys, string(key))
				return true
			})
			if torn || t.Failed() {
				return
			}
			for key := range leftKeys {
				t.Errorf("snapshot tear: left has %q, right does not", key)
				return
			}
		}
	})

	writersWG.Wait()
	close(stop)
	helpersWG.Wait()

	if commitsDone.Load() != int64(writers*commits) {
		t.Fatalf("commits=%d want %d", commitsDone.Load(), writers*commits)
	}
	if pointWrites.Load() == 0 {
		t.Fatal("single-table writer made no progress")
	}
	final := db.Snapshot()
	leftView, _ := final.Table("left")
	rightView, _ := final.Table("right")
	if leftView.Len() != writers*commits || rightView.Len() != writers*commits {
		t.Fatalf("final lens left=%d right=%d", leftView.Len(), rightView.Len())
	}
}

func TestUpdateTablesSingleTableReadersUnaffected(t *testing.T) {
	var db Database
	a := mustTable(t, &db, "a")
	b := mustTable(t, &db, "b")
	if _, err := a.Put([]byte("seed"), []byte(`{"n":0}`)); err != nil {
		t.Fatalf("seed: %v", err)
	}
	snap, err := a.Snapshot()
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}

	var wg sync.WaitGroup
	stop := make(chan struct{})
	wg.Go(func() {
		for {
			select {
			case <-stop:
				return
			default:
			}
			if _, ok := a.GetRaw([]byte("seed")); !ok {
				t.Errorf("seed missing under concurrent multi-table writes")
				return
			}
			if raw, ok := snap.GetRaw([]byte("seed")); !ok || string(raw.Bytes()) != `{"n":0}` {
				t.Errorf("stable snapshot moved: %q,%v", raw.Bytes(), ok)
				return
			}
			if _, err := a.Put([]byte("seed"), []byte(`{"n":1}`)); err != nil {
				t.Errorf("Put: %v", err)
				return
			}
		}
	})

	for i := 0; i < 100; i++ {
		key := fmt.Appendf(nil, "k%d", i)
		if err := UpdateTables([]*Table{a, b}, func(batch *DatabaseBatch) error {
			ab, _ := batch.Table("a")
			bb, _ := batch.Table("b")
			if err := ab.Put(key, []byte(`{"x":1}`)); err != nil {
				return err
			}
			return bb.Put(key, []byte(`{"x":1}`))
		}); err != nil {
			t.Fatalf("UpdateTables: %v", err)
		}
	}
	close(stop)
	wg.Wait()
}

func TestMultiTableDeleteAndReplace(t *testing.T) {
	var db Database
	a := mustTable(t, &db, "a")
	b := mustTable(t, &db, "b")
	if err := UpdateTables([]*Table{a, b}, func(batch *DatabaseBatch) error {
		ab, _ := batch.Table("a")
		bb, _ := batch.Table("b")
		if err := ab.Put([]byte("k"), []byte(`{"n":1}`)); err != nil {
			return err
		}
		return bb.Put([]byte("k"), []byte(`{"n":1}`))
	}); err != nil {
		t.Fatalf("seed txn: %v", err)
	}
	if err := UpdateTables([]*Table{a, b}, func(batch *DatabaseBatch) error {
		ab, _ := batch.Table("a")
		bb, _ := batch.Table("b")
		if err := ab.Put([]byte("k"), []byte(`{"n":2}`)); err != nil {
			return err
		}
		return bb.Delete([]byte("k"))
	}); err != nil {
		t.Fatalf("mutate txn: %v", err)
	}
	if raw, ok := mustSnapshotRaw(t, a, "k"); !ok || string(raw) != `{"n":2}` {
		t.Fatalf("a.k=%q,%v", raw, ok)
	}
	if _, ok := mustSnapshotRaw(t, b, "k"); ok {
		t.Fatal("b.k still present")
	}
}

func mustSnapshotRaw(t *testing.T, c *Table, key string) ([]byte, bool) {
	t.Helper()
	snap, err := c.Snapshot()
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	raw, ok := snap.GetRaw([]byte(key))
	if !ok {
		return nil, false
	}
	return append([]byte(nil), raw.Bytes()...), true
}

func TestUpdateTablesCoalescedMixedOpsAndRollback(t *testing.T) {
	schema, err := CompileSchema(SchemaDefinition{
		Root: SchemaObject,
		Fields: []SchemaField{
			{Path: "/tag", Types: SchemaString, Required: true},
			{Path: "/v", Types: SchemaInteger, Required: true},
		},
	})
	if err != nil {
		t.Fatalf("CompileSchema: %v", err)
	}

	for _, shapeTapes := range []bool{false, true} {
		name := "classic"
		if shapeTapes {
			name = "shape"
		}
		t.Run(name, func(t *testing.T) {
			var db Database
			c1, err := db.CreateTable("items", Options{
				ChunkDocuments: 4,
				ShapeTapes:     shapeTapes,
				Postings:       true,
				ValueDict:      true,
				Schema:         schema,
			})
			if err != nil {
				t.Fatal(err)
			}
			c2, err := db.CreateTable("audit", Options{ChunkDocuments: 4})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := c1.CreateIndex(IndexDefinition{Name: "by_tag", Paths: []string{"/tag"}}); err != nil {
				t.Fatal(err)
			}
			// Seed 6 rows across 2 chunks (chunk 0 full [k0..k3], chunk 1 partial [k4..k5]).
			for i := range 6 {
				if _, err := c1.Put(fmt.Appendf(nil, "k%d", i), fmt.Appendf(nil, `{"tag":"t%d","v":%d}`, i%2, i)); err != nil {
					t.Fatal(err)
				}
			}

			// Coalesced batch: delete k0 & k1 in chunk 0, overwrite k2 in chunk 0,
			// insert n0 & n1 (reusing k0 & k1 slots in chunk 0!), empty chunk 1
			// by deleting k4 & k5, and insert n2 & n3 & n4 (allocating new slots).
			if err := UpdateTables([]*Table{c1, c2}, func(b *DatabaseBatch) error {
				ib, err := b.Table("items")
				if err != nil {
					return err
				}
				ab, err := b.Table("audit")
				if err != nil {
					return err
				}
				for _, k := range []string{"k0", "k1", "k4", "k5", "absent"} {
					if err := ib.Delete([]byte(k)); err != nil {
						return err
					}
				}
				if err := ib.Put([]byte("k2"), []byte(`{"tag":"updated","v":20}`)); err != nil {
					return err
				}
				for i := range 5 {
					if err := ib.Put(fmt.Appendf(nil, "n%d", i), fmt.Appendf(nil, `{"tag":"new","v":%d}`, 100+i)); err != nil {
						return err
					}
				}
				return ab.Put([]byte("step"), []byte(`{"ok":true}`))
			}); err != nil {
				t.Fatalf("coalesced txn: %v", err)
			}

			// Verify exact document contents and exact index lookup.
			if c1.Len() != 7 {
				t.Fatalf("c1.Len() = %d, want 7", c1.Len())
			}
			for _, gone := range []string{"k0", "k1", "k4", "k5"} {
				if _, ok := c1.GetRaw([]byte(gone)); ok {
					t.Fatalf("deleted key %q still present", gone)
				}
			}
			if raw, ok := mustSnapshotRaw(t, c1, "k2"); !ok || string(raw) != `{"tag":"updated","v":20}` {
				t.Fatalf("k2 = %q,%v", raw, ok)
			}
			if raw, ok := mustSnapshotRaw(t, c1, "k3"); !ok || string(raw) != `{"tag":"t1","v":3}` {
				t.Fatalf("k3 = %q,%v", raw, ok)
			}
			keys, err := c1.IndexRawKeys("by_tag", []byte(`"new"`))
			if err != nil {
				t.Fatalf("IndexRawKeys: %v", err)
			}
			if len(keys) != 5 {
				t.Fatalf("by_tag=new returned %v (len %d), want 5", keys, len(keys))
			}

			// Schema failure on the last entry must roll back everything cleanly:
			// generation, counts, free set, postings, and secondary indexes untouched.
			genBefore1, genBefore2 := c1.Generation(), c2.Generation()
			stateBefore := c1.state.Load()
			freeLenBefore := len(c1.free.ids)
			err = UpdateTables([]*Table{c1, c2}, func(b *DatabaseBatch) error {
				ib, _ := b.Table("items")
				ab, _ := b.Table("audit")
				_ = ib.Delete([]byte("k2"))
				_ = ib.Put([]byte("k3"), []byte(`{"tag":"rollback","v":99}`))
				_ = ib.Put([]byte("bad"), []byte(`{"tag":"oops","v":"not-an-int"}`))
				return ab.Put([]byte("step"), []byte(`{"ok":false}`))
			})
			if err == nil {
				t.Fatal("expected schema violation error")
			}
			if c1.Generation() != genBefore1 || c2.Generation() != genBefore2 {
				t.Fatalf("generation moved on rollback: c1=%d->%d c2=%d->%d",
					genBefore1, c1.Generation(), genBefore2, c2.Generation())
			}
			if c1.state.Load() != stateBefore || len(c1.free.ids) != freeLenBefore {
				t.Fatalf("internal state mutated on rollback: freeLen %d->%d", freeLenBefore, len(c1.free.ids))
			}
			if raw, ok := mustSnapshotRaw(t, c1, "k2"); !ok || string(raw) != `{"tag":"updated","v":20}` {
				t.Fatalf("k2 mutated on rollback: %q,%v", raw, ok)
			}
			if keys, err := c1.IndexRawKeys("by_tag", []byte(`"rollback"`)); err != nil || len(keys) != 0 {
				t.Fatalf("index mutated on rollback: keys=%v err=%v", keys, err)
			}

			// Also verify >4 tables (binary search lookup path in DatabaseBatch).
			extra := make([]*Table, 6)
			for i := range extra {
				c, err := db.CreateTable(fmt.Sprintf("extra%02d", i), Options{})
				if err != nil {
					t.Fatal(err)
				}
				extra[i] = c
			}
			if err := UpdateTables(extra, func(b *DatabaseBatch) error {
				for i := range extra {
					wb, err := b.Table(fmt.Sprintf("extra%02d", i))
					if err != nil {
						return err
					}
					if err := wb.Put([]byte("k"), []byte(`{"v":1}`)); err != nil {
						return err
					}
				}
				return nil
			}); err != nil {
				t.Fatalf("6-table txn: %v", err)
			}
			for i := range extra {
				if extra[i].Len() != 1 {
					t.Fatalf("extra%02d.Len() = %d", i, extra[i].Len())
				}
			}
		})
	}
}
