package store

import (
	"fmt"
	"testing"
)

func TestWriteBatchNoscanPosTableEdgeCases(t *testing.T) {
	var db Database
	c1, err := db.CreateCollection("c1", Options{})
	if err != nil {
		t.Fatal(err)
	}
	c2, err := db.CreateCollection("c2", Options{})
	if err != nil {
		t.Fatal(err)
	}

	// Exercise empty key, >16 distinct keys (posTable growth), overwrite with
	// larger and smaller payloads, and delete of existing + absent keys.
	err = UpdateCollections([]*Collection{c2, c1}, func(batch *DatabaseBatch) error {
		b1, err := batch.Collection("c1")
		if err != nil {
			return err
		}
		b2, err := batch.Collection("c2")
		if err != nil {
			return err
		}
		if err := b1.Put("", []byte(`{"v":0}`)); err != nil {
			return err
		}
		for i := range 40 {
			key := fmt.Sprintf("k%03d", i)
			if err := b1.Put(key, []byte(fmt.Sprintf(`{"v":%d}`, i))); err != nil {
				return err
			}
		}
		// Overwrite with larger then smaller payload to exercise replaceValue.
		if err := b1.Put("k005", []byte(`{"v":500,"extra":"padding-to-grow-value-buffer"}`)); err != nil {
			return err
		}
		if err := b1.Put("k005", []byte(`{"v":5}`)); err != nil {
			return err
		}
		if err := b1.Delete("k007"); err != nil {
			return err
		}
		if err := b1.Delete("absent"); err != nil {
			return err
		}
		return b2.Put("x", []byte(`{"ok":true}`))
	})
	if err != nil {
		t.Fatal(err)
	}

	if got, ok := c1.GetRaw(""); !ok || string(got.Src) != `{"v":0}` {
		t.Fatalf("empty key = (%q, %v)", got.Src, ok)
	}
	if got, ok := c1.GetRaw("k005"); !ok || string(got.Src) != `{"v":5}` {
		t.Fatalf("k005 = (%q, %v)", got.Src, ok)
	}
	if _, ok := c1.GetRaw("k007"); ok {
		t.Fatal("k007 should be deleted")
	}
	if got, ok := c2.GetRaw("x"); !ok || string(got.Src) != `{"ok":true}` {
		t.Fatalf("c2/x = (%q, %v)", got.Src, ok)
	}

	// Duplicate collection in targets must still fail cleanly without seen map.
	if err := UpdateCollections([]*Collection{c1, c1}, func(*DatabaseBatch) error { return nil }); err == nil {
		t.Fatal("expected duplicate collection error")
	}
}

func TestWriteBatchResetReuseDeduplicatesFirstKey(t *testing.T) {
	b := &WriteBatch{
		active:       true,
		maxDocuments: 64,
		maxBytes:     4096,
	}
	// Populate >= 2 distinct keys so posTable is allocated.
	if err := b.Put("k1", []byte(`{"v":1}`)); err != nil {
		t.Fatal(err)
	}
	if err := b.Put("k2", []byte(`{"v":2}`)); err != nil {
		t.Fatal(err)
	}
	if b.Len() != 2 {
		t.Fatalf("initial Len() = %d, want 2", b.Len())
	}

	// Reset and reuse: overwriting the very first key must deduplicate.
	b.reset()
	if err := b.Put("a", []byte(`{"v":10}`)); err != nil {
		t.Fatal(err)
	}
	if err := b.Put("a", []byte(`{"v":11}`)); err != nil {
		t.Fatal(err)
	}
	if b.Len() != 1 {
		t.Fatalf("after reset + duplicate first key: Len() = %d, want 1", b.Len())
	}
	if got := string(b.value(b.entries[0])); got != `{"v":11}` {
		t.Fatalf("after reset + duplicate first key: value = %q, want %q", got, `{"v":11}`)
	}

	// Add a second distinct key, then update the first key again: must still find entries[0].
	if err := b.Put("b", []byte(`{"v":20}`)); err != nil {
		t.Fatal(err)
	}
	if err := b.Put("a", []byte(`{"v":12}`)); err != nil {
		t.Fatal(err)
	}
	if b.Len() != 2 {
		t.Fatalf("after reset + second key + update first key: Len() = %d, want 2", b.Len())
	}
	if got := string(b.value(b.entries[0])); got != `{"v":12}` {
		t.Fatalf("entries[0] value = %q, want %q", got, `{"v":12}`)
	}
}

func BenchmarkStoreChunkReplace(b *testing.B) {
	c := &Collection{}
	doc := []byte(`{"id":7,"name":"alice","score":42,"active":true}`)
	for i := range MaxChunkDocuments {
		if _, err := c.Put(fmt.Sprintf("user:%04d", i), doc); err != nil {
			b.Fatal(err)
		}
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := c.Put("user:0007", doc); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkStoreDatabaseTxnBatch16(b *testing.B) {
	var db Database
	c1, err := db.CreateCollection("orders", Options{})
	if err != nil {
		b.Fatal(err)
	}
	c2, err := db.CreateCollection("audit", Options{})
	if err != nil {
		b.Fatal(err)
	}
	keys := make([]string, 16)
	for i := range keys {
		keys[i] = fmt.Sprintf("ord:%04d", i)
		if _, err := c1.Put(keys[i], []byte(`{"id":1,"v":0}`)); err != nil {
			b.Fatal(err)
		}
	}
	if _, err := c2.Put("last", []byte(`{"n":0}`)); err != nil {
		b.Fatal(err)
	}
	targets := []*Collection{c1, c2}
	payload := []byte(`{"id":1,"v":1}`)
	auditPayload := []byte(`{"n":1}`)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		err := UpdateCollections(targets, func(batch *DatabaseBatch) error {
			b1, err := batch.Collection("orders")
			if err != nil {
				return err
			}
			for _, k := range keys {
				if err := b1.Put(k, payload); err != nil {
					return err
				}
			}
			b2, err := batch.Collection("audit")
			if err != nil {
				return err
			}
			return b2.Put("last", auditPayload)
		})
		if err != nil {
			b.Fatal(err)
		}
	}
}
