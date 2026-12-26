package durable

import (
	"fmt"
	"testing"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/storeio"
)

func BenchmarkBuildTableDictBSI(b *testing.B) {
	const rows = 8192
	_, snap := buildTestDurableDictBSITable(b, rows)
	cols := []string{"/country", "/plan", "/endpoint"}
	var scratch ColumnBlockScratch
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		idx, err := BuildTableDictBSI(snap, cols, 128, &scratch)
		if err != nil {
			b.Fatal(err)
		}
		if idx.RowCount != rows {
			b.Fatalf("unexpected row count %d", idx.RowCount)
		}
	}
}

func BenchmarkAutoSidecarScanTopLevelJSONKinds(b *testing.B) {
	docs := [][]byte{
		[]byte(`{"id":1,"country":"US","plan":"pro","endpoint":"/api/v1/users","price":4200,"ok":true,"tags":["a","b"]}`),
		[]byte(`{"id":2,"country":"DE","plan":"team","endpoint":"/api/v1/orders","price":9900,"region":"eu-central"}`),
		[]byte(`{"id":3,"country":"JP","plan":"enterprise","endpoint":"/api/v2/search","price":-12,"notes":"hello"}`),
		[]byte(`{"id":4,"country":"BR","plan":"free","endpoint":"/health/live","price":0,"extra":null}`),
	}
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		var kinds bytemap.Table[sampleColKind]
		for _, doc := range docs {
			scanTopLevelJSONKinds(doc, &kinds)
		}
		if kinds.Len() == 0 {
			b.Fatal("empty kinds")
		}
	}
}

func BenchmarkDatabaseTableLookup(b *testing.B) {
	for _, count := range []int{4, 32} {
		b.Run(fmt.Sprintf("tables=%d", count), func(b *testing.B) {
			names := make([]string, count)
			for i := range names {
				names[i] = fmt.Sprintf("tbl_%03d", i)
			}
			db := newTestDatabase(b, names...)
			target := names[count/2]
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				c, ok := db.Table(target)
				if !ok || c == nil {
					b.Fatal("missing table")
				}
			}
		})
	}
}

func BenchmarkDatabaseCreateDropTable(b *testing.B) {
	db := newTestDatabase(b, "seed")
	opts := Options{ResidentBytes: 4 << 20, Backend: BackendPortable, MaxBatchDocuments: 16}
	b.ReportAllocs()
	b.ResetTimer()
	for i := range b.N {
		name := fmt.Sprintf("t%d", i%16)
		if _, err := db.CreateTable(name, opts); err != nil {
			b.Fatal(err)
		}
		if err := db.DropTable(name); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkValidateTxnMembers(b *testing.B) {
	for _, count := range []int{8, 24} {
		b.Run(fmt.Sprintf("members=%d", count), func(b *testing.B) {
			names := make([]string, count)
			for i := range names {
				names[i] = fmt.Sprintf("m_%02d", i)
			}
			db := newTestDatabase(b, names...)
			members := make([]NamedTable, count)
			for i, name := range names {
				c, _ := db.Table(name)
				members[i] = NamedTable{Name: name, Table: c}
			}
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				out, err := validateTxnMembers(members)
				if err != nil || len(out) != count {
					b.Fatalf("validateTxnMembers: len=%d err=%v", len(out), err)
				}
			}
		})
	}
}

func BenchmarkOnlineUniqueOwners(b *testing.B) {
	const n = 256
	terms := make([][]byte, n)
	for i := range terms {
		terms[i] = fmt.Appendf(nil, "term-%05d", i)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		var owners onlineUniqueOwners
		for i, t := range terms {
			owners.set(t, storeio.BucketID(i))
		}
		for i, t := range terms {
			got, ok := owners.get(t)
			if !ok || got != storeio.BucketID(i) {
				b.Fatalf("mismatch at %d", i)
			}
		}
	}
}
