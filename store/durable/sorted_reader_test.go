package durable

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/store"
)

// A reader of ascending keys finds what point reads find, for keys that exist,
// keys that don't and documents that don't fit in their leaf.
func TestSortedReaderMatchesPointReads(t *testing.T) {
	options := ingestTestOptions()
	coll, file, _ := newIngestTable(t, options)
	defer file.Close()
	defer coll.Close()
	var rows []ingestRow
	for i := range 6000 {
		body := "x"
		if i%97 == 0 {
			body = strings.Repeat("wide ", options.InlineValueBytes/4)
		}
		rows = append(rows, ingestRow{key: ingestKey(2 * i), value: fmt.Sprintf(`{"b":%q,"i":%d}`, body, i)})
	}
	if _, err := coll.IngestSorted(&sliceIngestSource{rows: rows}); err != nil {
		t.Fatal(err)
	}
	for _, live := range []bool{false, true} {
		if live {
			if _, err := coll.Put([]byte(ingestKey(11)), []byte(`{"b":"new","i":-1}`)); err != nil {
				t.Fatal(err)
			}
		}
		snapshot, err := coll.Snapshot()
		if err != nil {
			t.Fatal(err)
		}
		r := rand.New(rand.NewPCG(1, 2))
		var reader SortedReader
		for _, step := range []int{1, 2, 3, 40, 900, 5000} {
			reader.Reset(snapshot)
			var got, want []byte
			for k := r.IntN(step); k < 12100; k += 1 + r.IntN(step) {
				key := []byte(ingestKey(k))
				var found, exists bool
				if want, exists, err = snapshot.AppendDocument(append(want[:0], "kept"...), key); err != nil {
					t.Fatal(err)
				}
				if got, found, err = reader.AppendDocument(append(got[:0], "kept"...), key); err != nil {
					t.Fatal(err)
				}
				if found != exists || string(got) != string(want) {
					t.Fatalf("step %d, key %s: got %v %.60s, want %v %.60s", step, key, found, got, exists, want)
				}
			}
		}
		reader.Reset(nil)
		snapshot.Close()
	}
}

// Rows that are checked while their leaves are merged are stored and refused as
// rows that are checked one by one.
func TestIngestSortedChecksRowsReadAhead(t *testing.T) {
	schema, err := store.CompileSchema(store.SchemaDefinition{
		Root:   store.SchemaObject,
		Fields: []store.SchemaField{{Path: "/i", Types: store.SchemaInteger, Required: true}},
	})
	if err != nil {
		t.Fatal(err)
	}
	options := ingestTestOptions()
	options.Table.Schema = schema
	coll, file, _ := newIngestTable(t, options)
	defer file.Close()
	defer coll.Close()
	model := map[string]string{}
	rows := make([]ingestRow, 5000)
	for i := range rows {
		rows[i] = ingestRow{key: ingestKey(i), value: fmt.Sprintf(`{"b":"row %d","i":%d}`, i, i)}
		model[rows[i].key] = rows[i].value
	}
	if _, err := coll.IngestSorted(&sliceIngestSource{rows: rows}); err != nil {
		t.Fatal(err)
	}
	for i := range rows {
		rows[i].value = fmt.Sprintf(`{"i":%d,"b":"row %d"}`, i+1, i) // members out of order
		if i%1000 == 1 {
			rows[i].value = fmt.Sprintf(` { "i" : %d, "b":"row \u0061 %d" } `, i+1, i)
		}
	}
	for _, bad := range []struct {
		value     string
		violation bool
	}{{`{"i":"text"}`, true}, {`{"b":1}`, true}, {`{"i":1`, false}} {
		for _, at := range []int{0, 2500, 4999} {
			broken := append([]ingestRow(nil), rows...)
			broken[at].value = bad.value
			_, err := coll.IngestSorted(&sliceIngestSource{rows: broken})
			var violation *store.SchemaViolationError
			if err == nil || errors.As(err, &violation) != bad.violation {
				t.Fatalf("%s at %d: %v", bad.value, at, err)
			}
			checkIngestContent(t, coll, model)
		}
	}
	if _, err := coll.IngestSorted(&sliceIngestSource{rows: rows}); err != nil {
		t.Fatal(err)
	}
	for i := range rows {
		model[rows[i].key] = fmt.Sprintf(`{"b":"row %d","i":%d}`, i, i+1)
		if i%1000 == 1 {
			model[rows[i].key] = fmt.Sprintf(`{"b":"row a %d","i":%d}`, i, i+1)
		}
	}
	checkIngestContent(t, coll, model)
}
