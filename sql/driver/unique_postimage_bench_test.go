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

func sota9BenchSetup(b *testing.B, rows int) (*durable.Snapshot, []indexMeta) {
	b.Helper()
	f, err := os.Create(filepath.Join(b.TempDir(), "sota9_bench.vdb"))
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = f.Close() })
	coll, err := durable.Create(f, durable.Options{
		Indexes: []store.IndexDefinition{{Name: "idx_email", Paths: []string{"/email"}, Unique: true}},
	})
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = coll.Close() })
	for i := range rows {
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
	b.Cleanup(func() { _ = snap.Close() })
	return snap, []indexMeta{{Name: "idx_email", Paths: []string{"/email"}, Unique: true}}
}

func sota9BenchPost(startID, count int) []seedDocument {
	out := make([]seedDocument, count)
	for i := range count {
		k, err := primaryScalarKey(int64(startID + i))
		if err != nil {
			panic(err)
		}
		out[i] = seedDocument{
			key:      k,
			document: []byte(fmt.Sprintf(`{"id":%d,"email":"b%d@example.com"}`, startID+i, i)),
		}
	}
	return out
}

func BenchmarkSota9ValidateUniquePostimages4RowsNoSnap(b *testing.B) {
	ctx := context.Background()
	metas := []indexMeta{{Name: "idx_email", Paths: []string{"/email"}, Unique: true}}
	post := sota9BenchPost(100, 4)
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		if err := validateUniquePostimages(ctx, metas, nil, post, nil); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkSota9ValidateUniquePostimages4RowsSnap(b *testing.B) {
	ctx := context.Background()
	snap, metas := sota9BenchSetup(b, 32)
	post := sota9BenchPost(100, 4)
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		if err := validateUniquePostimages(ctx, metas, snap, post, nil); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkSota9ValidateUniquePostimages8RowsSnap(b *testing.B) {
	ctx := context.Background()
	snap, metas := sota9BenchSetup(b, 32)
	post := sota9BenchPost(100, 8)
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		if err := validateUniquePostimages(ctx, metas, snap, post, nil); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkSota9ValidateUniquePostimages2RowsSwap(b *testing.B) {
	ctx := context.Background()
	snap, metas := sota9BenchSetup(b, 32)
	k0, _ := primaryScalarKey(int64(0))
	k1, _ := primaryScalarKey(int64(1))
	post := []seedDocument{
		{key: k0, document: []byte(`{"id":0,"email":"u1@example.com"}`)},
		{key: k1, document: []byte(`{"id":1,"email":"u0@example.com"}`)},
	}
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		if err := validateUniquePostimages(ctx, metas, snap, post, nil); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkSota9ValidateUniquePostimages24RowsSnap(b *testing.B) {
	ctx := context.Background()
	snap, metas := sota9BenchSetup(b, 32)
	post := sota9BenchPost(100, 24)
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		if err := validateUniquePostimages(ctx, metas, snap, post, nil); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkSota9TransactionUniqueImage1Row(b *testing.B) {
	state := &txTable{}
	staged := []stagedTxMutation{{key: "k50", document: []byte(`{"id":50,"email":"s@example.com"}`)}}
	var postBuf [4]seedDocument
	var keyBuf [4]string
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		post, affected := transactionUniqueImageInto(postBuf[:0], keyBuf[:0], state, staged)
		if len(post) != 1 || len(affected) != 1 {
			b.Fatal("bad image")
		}
	}
}

func BenchmarkSota9ValidateTxUniqueStmtBackedOnly(b *testing.B) {
	ctx := context.Background()
	snap, metas := sota9BenchSetup(b, 32)
	k50, _ := primaryScalarKey(int64(50))
	state := &txTable{snapshot: snap, uniqueIndexes: metas}
	staged := []stagedTxMutation{{key: k50, document: []byte(`{"id":50,"email":"fresh50@example.com"}`)}}
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		if err := validateTransactionUniqueStatement(ctx, state, staged); err != nil {
			b.Fatal(err)
		}
	}
}
