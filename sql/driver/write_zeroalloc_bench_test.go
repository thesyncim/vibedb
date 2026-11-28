package driver

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	vibejson "github.com/thesyncim/vibejson"
)

func BenchmarkDriverDocumentKey(b *testing.B) {
	cp1, err := vibejson.CompilePointer("/tenant")
	if err != nil {
		b.Fatal(err)
	}
	cp2, err := vibejson.CompilePointer("/id")
	if err != nil {
		b.Fatal(err)
	}
	doc := []byte(`{"tenant":"acme","id":42,"name":"alice"}`)
	tbl := &table{
		meta:      &tableMeta{PrimaryKey: "/id", PrimaryKeys: []string{"/tenant", "/id"}},
		primary:   cp2,
		primaries: []vibejson.CompiledPointer{cp1, cp2},
	}

	b.Run("single_number", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			if _, err := documentKey(doc, "/id", cp2, 256); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("composite_string_number", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			if _, err := tableDocumentKey(tbl, doc, 256); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("primary_scalar_key_int", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			if _, err := primaryScalarKey(int64(42)); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func BenchmarkDriverValidateUniquePostimages(b *testing.B) {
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
		k, err := primaryScalarKey(int64(i))
		if err != nil {
			b.Fatal(err)
		}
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
		multiPost[i] = seedDocument{
			key:      k,
			document: []byte(fmt.Sprintf(`{"id":%d,"email":"batch%d@example.com"}`, 1000+i, i)),
		}
	}

	ctx := context.Background()
	b.Run("single_row", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			if err := validateUniquePostimages(ctx, indexes, snap, singlePost, nil); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("batch_8_rows", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			if err := validateUniquePostimages(ctx, indexes, snap, multiPost, nil); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func BenchmarkDriverTxConflictRecord(b *testing.B) {
	seeds := make([]seedDocument, 8)
	for i := range seeds {
		seeds[i] = seedDocument{key: fmt.Sprintf("k%04d", i)}
	}
	state := &txTable{
		pending: make(map[string]*txMutation, 8),
		order:   make([]string, 8),
	}
	for i := range 8 {
		k := fmt.Sprintf("k%04d", i)
		state.order[i] = k
		state.pending[k] = &txMutation{existed: true}
	}

	b.Run("recordSeeds_uncontended", func(b *testing.B) {
		var clock txConflictClock
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			clock.recordSeeds(seeds)
		}
	})
	b.Run("recordSeeds_active_tx", func(b *testing.B) {
		var clock txConflictClock
		rev := clock.begin()
		defer clock.finish(rev)
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			clock.recordSeeds(seeds)
		}
	})
	b.Run("recordTransaction_active_tx", func(b *testing.B) {
		var clock txConflictClock
		rev := clock.begin()
		defer clock.finish(rev)
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			clock.recordTransaction(state)
		}
	})
}

func BenchmarkDriverDocumentShardKeyNumeric(b *testing.B) {
	ptr, err := vibejson.CompilePointer("/tenant_id")
	if err != nil {
		b.Fatal(err)
	}
	binding := &placementBinding{
		placement: distribution.TablePlacement{Columns: []string{"/tenant_id"}},
		pointers:  []vibejson.CompiledPointer{ptr},
	}
	doc := []byte(`{"tenant_id":123456,"id":7,"name":"alice"}`)
	var scratch [distribution.KeyspaceWidth]distribution.Scalar
	var text []byte
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		var err error
		_, text, err = documentShardKey(doc, binding, scratch[:0], text)
		if err != nil {
			b.Fatal(err)
		}
	}
}
