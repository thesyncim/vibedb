package driver

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
)

func validateStagedUniqueIndexesAgainstSnapshot(
	ctx context.Context,
	state *txTable,
	indexes []indexMeta,
	snap *durable.Snapshot,
	postimages []seedDocument,
	affectedKeys []string,
) error {
	return validateUnbackedUniqueIndexesAgainstSnapshot(
		ctx, state.incarnation, state.limits.MaxKeyBytes, indexes, snap, postimages, affectedKeys,
	)
}

func openSota9UniqueColl(t testing.TB, defs []store.IndexDefinition, rows int) *durable.Snapshot {
	t.Helper()
	f, err := os.Create(filepath.Join(t.TempDir(), "sota9.vdb"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = f.Close() })
	coll, err := durable.Create(f, durable.Options{Indexes: defs})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = coll.Close() })
	for i := range rows {
		k, err := primaryScalarKey(int64(i))
		if err != nil {
			t.Fatal(err)
		}
		doc := []byte(fmt.Sprintf(`{"id":%d,"email":"u%d@example.com"}`, i, i))
		if _, err := coll.Put([]byte(k), doc); err != nil {
			t.Fatal(err)
		}
	}
	snap, err := coll.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = snap.Close() })
	return snap
}

func makeSota9Postimages(startID, count int, emailFn func(i int) string) []seedDocument {
	out := make([]seedDocument, count)
	for i := range count {
		k, err := primaryScalarKey(int64(startID + i))
		if err != nil {
			panic(err)
		}
		out[i] = seedDocument{
			key:      k,
			document: []byte(fmt.Sprintf(`{"id":%d,"email":"%s"}`, startID+i, emailFn(i))),
		}
	}
	return out
}

func TestSota9ValidateUniquePostimagesParity(t *testing.T) {
	ctx := context.Background()
	defs := []store.IndexDefinition{{Name: "idx_email", Paths: []string{"/email"}, Unique: true}}
	metas := []indexMeta{{Name: "idx_email", Paths: []string{"/email"}, Unique: true}}
	snap := openSota9UniqueColl(t, defs, 32)

	t.Run("small_disjoint_with_snap", func(t *testing.T) {
		post := makeSota9Postimages(100, 4, func(i int) string { return fmt.Sprintf("new%d@example.com", i) })
		if err := validateUniquePostimages(ctx, metas, snap, post, nil); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
	})

	t.Run("small_duplicate_in_batch", func(t *testing.T) {
		post := makeSota9Postimages(100, 4, func(i int) string {
			if i == 3 {
				return "new1@example.com"
			}
			return fmt.Sprintf("new%d@example.com", i)
		})
		if err := validateUniquePostimages(ctx, metas, snap, post, nil); err == nil {
			t.Fatal("expected unique violation for duplicate tuple in batch")
		}
	})

	t.Run("small_swap_existing_keys", func(t *testing.T) {
		k0, _ := primaryScalarKey(int64(0))
		k1, _ := primaryScalarKey(int64(1))
		post := []seedDocument{
			{key: k0, document: []byte(`{"id":0,"email":"u1@example.com"}`)},
			{key: k1, document: []byte(`{"id":1,"email":"u0@example.com"}`)},
		}
		if err := validateUniquePostimages(ctx, metas, snap, post, nil); err != nil {
			t.Fatalf("swap should succeed: %v", err)
		}
	})

	t.Run("small_duplicate_key_last_wins", func(t *testing.T) {
		k100, _ := primaryScalarKey(int64(100))
		k101, _ := primaryScalarKey(int64(101))
		post := []seedDocument{
			{key: k100, document: []byte(`{"id":100,"email":"dup@example.com"}`)},
			{key: k101, document: []byte(`{"id":101,"email":"dup@example.com"}`)},
			{key: k100, document: []byte(`{"id":100,"email":"unique@example.com"}`)},
		}
		if err := validateUniquePostimages(ctx, metas, snap, post, nil); err != nil {
			t.Fatalf("last write for key should win: %v", err)
		}
	})

	t.Run("small_conflict_with_snapshot", func(t *testing.T) {
		post := makeSota9Postimages(100, 3, func(i int) string {
			if i == 2 {
				return "u5@example.com"
			}
			return fmt.Sprintf("fresh%d@example.com", i)
		})
		if err := validateUniquePostimages(ctx, metas, snap, post, nil); err == nil {
			t.Fatal("expected unique violation against snapshot")
		}
	})

	t.Run("small_explicit_affected_shadows_snapshot", func(t *testing.T) {
		k5, _ := primaryScalarKey(int64(5))
		k100, _ := primaryScalarKey(int64(100))
		post := []seedDocument{
			{key: k100, document: []byte(`{"id":100,"email":"u5@example.com"}`)},
			{key: k5, document: []byte(`{"id":5,"email":"moved5@example.com"}`)},
		}
		if err := validateUniquePostimages(ctx, metas, snap, post, []string{k100, k5, k5}); err != nil {
			t.Fatalf("shadowed affected key should allow reuse: %v", err)
		}
	})

	t.Run("small_no_snapshot", func(t *testing.T) {
		okPost := makeSota9Postimages(1, 6, func(i int) string { return fmt.Sprintf("x%d@example.com", i) })
		if err := validateUniquePostimages(ctx, metas, nil, okPost, nil); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		dupPost := makeSota9Postimages(1, 6, func(i int) string {
			if i == 5 {
				return "x0@example.com"
			}
			return fmt.Sprintf("x%d@example.com", i)
		})
		if err := validateUniquePostimages(ctx, metas, nil, dupPost, nil); err == nil {
			t.Fatal("expected unique violation without snapshot")
		}
	})

	t.Run("small_overflow_arena", func(t *testing.T) {
		pad := strings.Repeat("a", 120)
		okPost := makeSota9Postimages(200, 8, func(i int) string { return fmt.Sprintf("%s-%d@example.com", pad, i) })
		if err := validateUniquePostimages(ctx, metas, snap, okPost, nil); err != nil {
			t.Fatalf("overflow arena disjoint failed: %v", err)
		}
		dupPost := makeSota9Postimages(200, 8, func(i int) string {
			if i == 7 {
				return fmt.Sprintf("%s-%d@example.com", pad, 0)
			}
			return fmt.Sprintf("%s-%d@example.com", pad, i)
		})
		if err := validateUniquePostimages(ctx, metas, snap, dupPost, nil); err == nil {
			t.Fatal("expected unique violation in overflow arena path")
		}
	})

	t.Run("large_map_path_20_rows", func(t *testing.T) {
		okPost := makeSota9Postimages(300, 20, func(i int) string { return fmt.Sprintf("m%d@example.com", i) })
		if err := validateUniquePostimages(ctx, metas, snap, okPost, nil); err != nil {
			t.Fatalf("large batch failed: %v", err)
		}
		dupPost := makeSota9Postimages(300, 20, func(i int) string {
			if i == 19 {
				return "m2@example.com"
			}
			return fmt.Sprintf("m%d@example.com", i)
		})
		if err := validateUniquePostimages(ctx, metas, snap, dupPost, nil); err == nil {
			t.Fatal("expected unique violation in large batch")
		}
	})
}

func TestSota9TransactionAndStagedUnique(t *testing.T) {
	ctx := context.Background()
	defs := []store.IndexDefinition{{Name: "idx_email", Paths: []string{"/email"}, Unique: true}}
	metas := []indexMeta{{Name: "idx_email", Paths: []string{"/email"}, Unique: true}}
	snap := openSota9UniqueColl(t, defs, 16)

	t.Run("tx_unique_image_single_staged", func(t *testing.T) {
		state := &txTable{}
		doc := []byte(`{"id":50,"email":"s@example.com"}`)
		var postBuf [4]seedDocument
		var keyBuf [4]string
		post, affected := transactionUniqueImageInto(postBuf[:0], keyBuf[:0], state, []stagedTxMutation{{key: "k50", document: doc}})
		if len(post) != 1 || post[0].key != "k50" || len(affected) != 1 || affected[0] != "k50" {
			t.Fatalf("unexpected single insert image: post=%v affected=%v", post, affected)
		}
		post, affected = transactionUniqueImageInto(postBuf[:0], keyBuf[:0], state, []stagedTxMutation{{key: "k50", remove: true}})
		if len(post) != 0 || len(affected) != 1 || affected[0] != "k50" {
			t.Fatalf("unexpected single remove image: post=%v affected=%v", post, affected)
		}
	})

	t.Run("validate_tx_unique_stmt_all_backed", func(t *testing.T) {
		k50, _ := primaryScalarKey(int64(50))
		state := &txTable{snapshot: snap, uniqueIndexes: metas}
		if err := validateTransactionUniqueStatement(ctx, state, []stagedTxMutation{
			{key: k50, document: []byte(`{"id":50,"email":"fresh50@example.com"}`)},
		}); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if err := validateTransactionUniqueStatement(ctx, state, []stagedTxMutation{
			{key: k50, document: []byte(`{"id":50,"email":"u3@example.com"}`)},
		}); err == nil {
			t.Fatal("expected unique violation against snapshot")
		}
	})

	t.Run("validate_tx_unique_stmt_mixed_staged_index", func(t *testing.T) {
		k3, _ := primaryScalarKey(int64(3))
		k50, _ := primaryScalarKey(int64(50))
		mixed := []indexMeta{
			{Name: "idx_email", Paths: []string{"/email"}, Unique: true},
			{Name: "idx_staged_email", Paths: []string{"/email"}, Unique: true},
		}
		state := &txTable{snapshot: snap, uniqueIndexes: mixed}
		// Shadowing k3 allows reusing u3@example.com in staged-only scan.
		if err := validateTransactionUniqueStatement(ctx, state, []stagedTxMutation{
			{key: k3, document: []byte(`{"id":3,"email":"moved3@example.com"}`)},
			{key: k50, document: []byte(`{"id":50,"email":"u3@example.com"}`)},
		}); err != nil {
			t.Fatalf("shadowed staged-only unique check failed: %v", err)
		}
		// Colliding with unshadowed k4 fails staged-only scan.
		if err := validateTransactionUniqueStatement(ctx, state, []stagedTxMutation{
			{key: k50, document: []byte(`{"id":50,"email":"u4@example.com"}`)},
		}); err == nil {
			t.Fatal("expected staged-only unique violation")
		}
	})

	t.Run("validate_staged_unique_many_affected", func(t *testing.T) {
		k200, _ := primaryScalarKey(int64(200))
		affected := make([]string, 20)
		for i := range 20 {
			affected[i], _ = primaryScalarKey(int64(i))
		}
		stagedOnly := []indexMeta{{Name: "idx_staged_email", Paths: []string{"/email"}, Unique: true}}
		state := &txTable{snapshot: snap, uniqueIndexes: stagedOnly}
		post := []seedDocument{{key: k200, document: []byte(`{"id":200,"email":"u1@example.com"}`)}}
		if err := validateStagedUniqueIndexesAgainstSnapshot(ctx, state, stagedOnly, snap, post, affected); err != nil {
			t.Fatalf("all shadowed >16 should succeed: %v", err)
		}
	})

	t.Run("validate_unique_run_staged_shadows_write_set", func(t *testing.T) {
		k100, _ := primaryScalarKey(int64(100))
		k101, _ := primaryScalarKey(int64(101))
		var w txWriteSet
		w.insertValue(k100, txMutation{Bytes: []byte(`{"id":100,"email":"dup_run@example.com"}`)})
		state := &txTable{snapshot: snap, uniqueIndexes: metas, writes: w}
		scope := &uniqueRunScope{
			state:   state,
			indexes: metas,
			snap:    snap,
			staged: []stagedTxMutation{
				{key: k100, document: []byte(`{"id":100,"email":"ok_run@example.com"}`)},
				{key: k101, document: []byte(`{"id":101,"email":"dup_run@example.com"}`)},
			},
		}
		if err := validateUniqueRun(ctx, scope); err != nil {
			t.Fatalf("staged k100 should shadow write-set k100: %v", err)
		}
	})
}

func TestSota9ZeroAllocsWarm(t *testing.T) {
	ctx := context.Background()
	metas := []indexMeta{{Name: "idx_email", Paths: []string{"/email"}, Unique: true}}
	post4 := makeSota9Postimages(100, 4, func(i int) string { return fmt.Sprintf("z%d@example.com", i) })

	// Warm pointer cache first.
	if err := validateUniquePostimages(ctx, metas, nil, post4, nil); err != nil {
		t.Fatal(err)
	}
	if allocs := testing.AllocsPerRun(50, func() {
		if err := validateUniquePostimages(ctx, metas, nil, post4, nil); err != nil {
			t.Fatal(err)
		}
	}); allocs != 0 {
		t.Fatalf("validateUniquePostimages(4, nil snap) allocs = %v, want 0", allocs)
	}
}

func TestSota9PointerCacheConcurrent(t *testing.T) {
	paths := make([]string, 256)
	for i := range paths {
		paths[i] = fmt.Sprintf("/field_%d", i)
	}
	var wg sync.WaitGroup
	for g := range 16 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for step := range 200 {
				p := paths[(id*17+step)%len(paths)]
				cp, err := (&indexMeta{Name: p, Paths: []string{p}, Unique: true}).compileUniqueIndex()
				if err != nil {
					t.Errorf("compileOneUniqueIndex(%q): %v", p, err)
					return
				}
				doc := []byte(fmt.Sprintf(`{%q:"ok"}`, p[1:]))
				val, found, err := cp.paths[0].GetRaw(doc)
				if err != nil || !found || string(val.Bytes()) != `"ok"` {
					t.Errorf("unexpected value for %q: found=%v err=%v val=%q", p, found, err, val.Bytes())
					return
				}
			}
		}(g)
	}
	wg.Wait()
}
