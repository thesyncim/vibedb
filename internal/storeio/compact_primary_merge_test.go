package storeio

import (
	"bytes"
	"errors"
	"fmt"
	"math/rand"
	"slices"
	"testing"
)

// mergeDocument returns a document from one of several families, so that a leaf
// holds several shapes and every stream codec.
func mergeDocument(r *rand.Rand, i, family int) []byte {
	switch family {
	case 0:
		return fmt.Appendf(nil, `{"id":%d,"n":%d,"s":"user%d"}`, i, r.Intn(1000), r.Intn(100000))
	case 1:
		return fmt.Appendf(nil, `{"s":"user%d","id":%d,"tags":["a","b%d"],"ok":%t}`, r.Intn(50), i, r.Intn(3), r.Intn(2) == 0)
	case 2:
		return fmt.Appendf(nil, `{"at":"2024-%02d-%02d","f":%d.%02d,"z":null,"t":"%x"}`, 1+r.Intn(12), 1+r.Intn(28), r.Intn(100), r.Intn(100), r.Int63())
	case 3:
		return fmt.Appendf(nil, `{"seq":%d,"code":"ORD-%08d","u":"caf\u00e9 %d"}`, i, i, r.Intn(9))
	}
	return fmt.Appendf(nil, `{"a%d":%d}`, r.Intn(6), r.Intn(10)-5)
}

func mergeKey(i int) []byte { return fmt.Appendf(nil, "%08d", i) }

// The merge must write the page that encoding the same rows from their
// documents writes, for every codec, shape order and kind of change.
func TestMergeCompactPrimaryStripeMatchesFullEncode(t *testing.T) {
	store := [16]byte{1}
	for seed := range int64(400) {
		r := rand.New(rand.NewSource(seed))
		families := r.Perm(5)[:1+r.Intn(5)]
		if seed%3 == 0 {
			families = families[:1]
		}
		opaque := seed%13 == 7
		value := func(i int) CommonPrimaryLeafValue {
			if r.Intn(40) == 0 && seed%4 == 1 {
				return CommonPrimaryLeafValue{Overflow: PageRef{
					LogicalID: uint64(1000 + i), Generation: 1, Offset: uint64(4096 * (i + 1)), Length: 4096,
					Kind: PageOverflow,
				}}
			}
			document := mergeDocument(r, i, families[r.Intn(len(families))])
			if opaque {
				document = document[:1+r.Intn(len(document))]
			}
			return CommonPrimaryLeafValue{Inline: document}
		}
		builder, oracle := NewUnifiedPrimaryLeafBuilder(), NewUnifiedPrimaryLeafBuilder()
		if opaque {
			if err := errors.Join(builder.SetOpaqueValues(true), oracle.SetOpaqueValues(true)); err != nil {
				t.Fatal(err)
			}
		}
		rows := map[int]CommonPrimaryLeafValue{}
		// Dense keys give a counter one step per row of the leaf, whatever the
		// row's shape, which has a codec of its own.
		dense := seed%5 == 2
		if dense {
			for i := range 100 + r.Intn(300) {
				rows[i] = value(i)
			}
		}
		for range r.Intn(300) {
			if !dense {
				i := r.Intn(2000)
				rows[i] = value(i)
			}
		}
		encode := func(generation uint64) ([]byte, error) {
			keys := make([]int, 0, len(rows))
			for i := range rows {
				keys = append(keys, i)
			}
			slices.Sort(keys)
			records := make([]CommonPrimaryLeafRecord, len(keys))
			for at, i := range keys {
				records[at] = CommonPrimaryLeafRecord{Key: mergeKey(i), Value: rows[i]}
			}
			return EncodeBestCompactPrimaryStripe(make([]byte, CommonPrimaryLeafMaxExtentBytes),
				CommonPrimaryLeafHeader{StoreID: store, Generation: generation, Bucket: 3}, store, records, oracle)
		}
		page, err := encode(1)
		if err != nil {
			t.Fatal(seed, err)
		}
		for step := range uint64(6) {
			base, ok := AdmittedCompactPrimaryStripe(page, store, 3)
			if !ok {
				t.Fatal(seed, "stored leaf not admitted")
			}
			touched := map[int]bool{}
			for range r.Intn(1 + 30<<(3*r.Intn(2))) {
				touched[r.Intn(2000)] = true
			}
			for i := range rows {
				if !dense && r.Intn(20) == 0 {
					touched[i] = true
				}
			}
			keys := make([]int, 0, len(touched))
			for i := range touched {
				keys = append(keys, i)
			}
			slices.Sort(keys)
			changes := make([]CompactPrimaryChange, len(keys))
			for at, i := range keys {
				changes[at].Key = mergeKey(i)
				if changes[at].Remove = r.Intn(3) == 0; changes[at].Remove {
					delete(rows, i)
					continue
				}
				changes[at].Value = value(i)
				rows[i] = changes[at].Value
			}
			want, wantErr := encode(step + 2)
			got, count, gotErr := MergeCompactPrimaryStripe(make([]byte, CommonPrimaryLeafMaxExtentBytes),
				CommonPrimaryLeafHeader{StoreID: store, Generation: step + 2, Bucket: 3}, &base, changes, CompactPrimaryStripeMaxRows, builder)
			if (wantErr == nil) != (gotErr == nil) || errors.Is(wantErr, ErrCommonPrimaryLeafFull) != errors.Is(gotErr, ErrCommonPrimaryLeafFull) {
				t.Fatalf("seed %d step %d: merge %v, full encode %v", seed, step, gotErr, wantErr)
			}
			if wantErr != nil {
				break
			}
			if count != len(rows) || !bytes.Equal(got, want) {
				t.Fatalf("seed %d step %d families %v: merged page of %d rows differs from the full encode of %d", seed, step, families, count, len(rows))
			}
			page = want
		}
	}
}
