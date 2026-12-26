package driver

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
)

func BenchmarkLane31LASCIIFold(b *testing.B) {
	b.Run("eqFoldASCII_hit", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			if !eqFoldASCII("DOUBLE PRECISION", "double precision") {
				b.Fatal("expected match")
			}
		}
	})
	b.Run("eqFoldASCII_same", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			if !eqFoldASCII("TIMESTAMPTZ", "TIMESTAMPTZ") {
				b.Fatal("expected match")
			}
		}
	})
	b.Run("hasPrefixFoldASCII_hit", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			if !hasPrefixFoldASCII("VARCHAR(255)", "varchar") {
				b.Fatal("expected match")
			}
		}
	})
}

func BenchmarkLane31LVRS1BuildTextDict(b *testing.B) {
	const nRows = 4096
	const card = 64
	vocab := make([][]byte, card)
	for i := range card {
		vocab[i] = []byte(fmt.Sprintf("category-%03d-value", i))
	}
	spans := make([][]byte, nRows)
	for i := range nRows {
		spans[i] = vocab[i%card]
	}
	var dict [][]byte
	var codes []uint32
	var slots []uint32
	b.Run("cold_slots", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			var ok bool
			dict, codes, ok = vrs1BuildTextDict(dict, codes, spans, nil)
			if !ok || len(dict) != card {
				b.Fatalf("ok=%v len(dict)=%d", ok, len(dict))
			}
		}
	})
	b.Run("warm_slots", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			var ok bool
			dict, codes, slots, ok = vrs1BuildTextDictInto(dict, codes, slots, spans, nil)
			if !ok || len(dict) != card {
				b.Fatalf("ok=%v len(dict)=%d", ok, len(dict))
			}
		}
	})
}

func BenchmarkLane31LStmtInsertVRT1Encode(b *testing.B) {
	schema, err := durable.CompileTypedTupleSchema([]durable.TypedColumnSpec{
		{Name: "id", Kind: durable.TypedColInt64, NotNull: true},
		{Name: "tenant_id", Kind: durable.TypedColInt64, NotNull: true},
		{Name: "name", Kind: durable.TypedColText, NotNull: true},
		{Name: "email", Kind: durable.TypedColText, NotNull: true},
	})
	if err != nil {
		b.Fatal(err)
	}
	spec := simpleInsertSpec{
		table: "users",
		nCols: 4,
		cols:  [simpleInsertMaxCols]string{"id", "tenant_id", "name", "email"},
		values: [simpleInsertMaxCols]simpleInsertLiteral{
			{kind: simpleInsertLitInt, i64: 42},
			{kind: simpleInsertLitInt, i64: 7},
			{kind: simpleInsertLitText, text: "alice"},
			{kind: simpleInsertLitText, text: "alice@example.com"},
		},
	}
	meta := &tableMeta{
		PrimaryKey: "/id",
		Schema: &schemaMeta{
			Fields: []schemaFieldMeta{
				{Path: "/id", SQLType: "BIGINT", Required: true},
				{Path: "/tenant_id", SQLType: "BIGINT", Required: true},
				{Path: "/name", SQLType: "TEXT", Required: true},
				{Path: "/email", SQLType: "TEXT", Required: true},
			},
		},
	}
	plan, ok := compileSimpleInsertDirectPlan(&spec, meta, nil)
	if !ok {
		b.Fatal("compileSimpleInsertDirectPlan failed")
	}
	var docBuf [256]byte
	var keyBuf [64]byte
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		doc, key, ok := encodeSimpleInsertVRT1(docBuf[:0], keyBuf[:0], schema, &spec, &plan, nil, "/id")
		if !ok || len(doc) == 0 || len(key) == 0 {
			b.Fatalf("encodeSimpleInsertVRT1 failed: ok=%v", ok)
		}
	}
}

func BenchmarkLane31LUniquePostimages(b *testing.B) {
	dir := b.TempDir()
	f, err := os.Create(filepath.Join(dir, "u.vdb"))
	if err != nil {
		b.Fatal(err)
	}
	defer f.Close()
	coll, err := durable.Create(f, durable.Options{
		Indexes: []store.IndexDefinition{
			{Name: "idx_email", Paths: []string{"/email"}, Unique: true},
		},
	})
	if err != nil {
		b.Fatal(err)
	}
	defer coll.Close()
	for i := range 32 {
		k, _ := primaryScalarKey(int64(i))
		doc := []byte(fmt.Sprintf(`{"id":%d,"email":"u%d@example.com"}`, i, i))
		if _, err := coll.Put([]byte(k), doc); err != nil {
			b.Fatal(err)
		}
	}
	snap, err := coll.Snapshot()
	if err != nil {
		b.Fatal(err)
	}
	defer snap.Close()
	indexes := []indexMeta{{Name: "idx_email", Paths: []string{"/email"}, Unique: true}}
	kSingle, _ := primaryScalarKey(int64(999))
	singlePost := []seedDocument{{key: kSingle, document: []byte(`{"id":999,"email":"new999@example.com"}`)}}
	multiPost := make([]seedDocument, 8)
	for i := range multiPost {
		k, _ := primaryScalarKey(int64(1000 + i))
		multiPost[i] = seedDocument{key: k, document: []byte(fmt.Sprintf(`{"id":%d,"email":"batch%d@example.com"}`, 1000+i, i))}
	}
	ctx := context.Background()

	b.Run("single_row", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			if err := validateUniquePostimages(ctx, indexes, snap, singlePost, nil); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("batch_8_rows", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			if err := validateUniquePostimages(ctx, indexes, snap, multiPost, nil); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("tx_unique_image_4_rows", func(b *testing.B) {
		var w txWriteSet
		w.reserve(2)
		w.insertValue("k1", txMutation{bytes: []byte(`{"id":1,"email":"a@example.com"}`)})
		w.insertValue("k2", txMutation{bytes: []byte(`{"id":2,"email":"b@example.com"}`)})
		state := &txTable{writes: w}
		staged := []stagedTxMutation{
			{key: "k3", document: []byte(`{"id":3,"email":"c@example.com"}`)},
			{key: "k4", document: []byte(`{"id":4,"email":"d@example.com"}`)},
		}
		var postBuf [8]seedDocument
		var keyBuf [8]string
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			post, aff := transactionUniqueImageInto(postBuf[:0], keyBuf[:0], state, staged)
			if len(post) != 4 || len(aff) != 4 {
				b.Fatalf("post=%d aff=%d", len(post), len(aff))
			}
		}
	})
}

func BenchmarkLane31LTxStageOrderSingleRun(b *testing.B) {
	dir := b.TempDir()
	path := filepath.Join(dir, "stage.spill")
	sp, err := openTxSpill(path)
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = sp.close() }()
	set, err := newTxSpillSet(sp)
	if err != nil {
		b.Fatal(err)
	}
	const nRows = 300
	doc := []byte(`{"id":1,"payload":"hello"}`)
	for i := range nRows {
		k, _ := primaryScalarKey(int64(nRows - i)) // descending so orderStageTable sorts
		if _, _, err := set.put(k, doc, false, false, 0); err != nil {
			b.Fatal(err)
		}
	}
	if err := set.flush(); err != nil {
		b.Fatal(err)
	}
	st := txStageTable{set: set}
	stage := txStage{sp: sp}
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		st.ordered = false
		st.order = txSpillRegion{}
		if err := stage.orderStageTable(&st); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkLane31LTxConflictRecord24Keys(b *testing.B) {
	var writes txWriteSet
	writes.reserve(24)
	for i := range 24 {
		writes.insertValue(fmt.Sprintf("k%04d", i), txMutation{existed: true})
	}
	state := &txTable{writes: writes}
	var clock txConflictClock
	rev := clock.begin()
	defer clock.finish(rev)
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		clock.recordTransaction(state)
	}
}

func BenchmarkLane31LSessionMutationPrefix(b *testing.B) {
	queries := []string{
		"INSERT INTO t (id) VALUES (1)",
		"  UPDATE t SET a = 1 WHERE id = 2",
		"DELETE FROM t WHERE id = 3",
		"SELECT id FROM t WHERE id = 4",
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := range b.N {
		_ = mutationPrefix(queries[i&3])
	}
}
