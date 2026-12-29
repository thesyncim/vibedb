package storeio

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"slices"
	"strings"
	"testing"
)

// compactPrefixIntStreamBytes encodes keys with the prefix-integer codec and
// returns the stream bytes and the offset of its data section in them.
func compactPrefixIntStreamBytes(t *testing.T, keys [][]byte) ([]byte, int) {
	t.Helper()
	encoded, ok := encodeCompactPrefixInt(keys)
	if !ok {
		t.Fatalf("prefix-integer codec rejected %q", keys)
	}
	raw, err := encoded.appendBinary(nil)
	if err != nil {
		t.Fatal(err)
	}
	view, err := openCompactStream(raw)
	if err != nil {
		t.Fatalf("writer output refused: %v", err)
	}
	return raw, len(raw) - len(view.data)
}

func requireCompactStreamRefused(t *testing.T, raw []byte, what string) {
	t.Helper()
	_, err := openCompactStream(raw)
	if err == nil || !strings.Contains(err.Error(), what) {
		t.Fatalf("openCompactStream = %v, want a %q refusal", err, what)
	}
}

func compactPrefixIntTestKeys(format string, ids ...int64) [][]byte {
	keys := make([][]byte, len(ids))
	for at, id := range ids {
		keys[at] = fmt.Appendf(nil, format, id)
	}
	slices.SortFunc(keys, bytes.Compare)
	return keys
}

// TestCompactPrefixIntAdmissionRefusesDigitAffix: the writer takes the key's
// only digit run as the integer, so no affix byte is a digit. A stream that
// breaks this would spell keys point lookup can never parse back.
func TestCompactPrefixIntAdmissionRefusesDigitAffix(t *testing.T) {
	keys := compactPrefixIntTestKeys("@k-%d/z", 13, 2, 40, 7, 9)
	for _, test := range []struct {
		name           string
		prefix, suffix string
	}{
		{name: "prefix-ends-in-digit", prefix: "@k-1", suffix: "/z"},
		{name: "suffix-starts-with-digit", prefix: "@k-", suffix: "1/z"},
		{name: "prefix-interior-digit", prefix: "@1-", suffix: "/z"},
		{name: "suffix-interior-digit", prefix: "@k-", suffix: "/1z"},
	} {
		t.Run(test.name, func(t *testing.T) {
			encoded, ok := encodeCompactPrefixInt(keys)
			if !ok {
				t.Fatal("prefix-integer codec rejected the keys")
			}
			encoded.dict = [][]byte{[]byte(test.prefix), []byte(test.suffix)}
			raw, err := encoded.appendBinary(nil)
			if err != nil {
				t.Fatal(err)
			}
			requireCompactStreamRefused(t, raw, "prefix-integer affix")
		})
	}
}

// TestCompactPrefixIntAdmissionRefusesUnspellableValue: every decoded value
// must be one the writer stores: nonnegative, and within the declared width
// of a fixed-width stream.
func TestCompactPrefixIntAdmissionRefusesUnspellableValue(t *testing.T) {
	setHead := func(raw []byte, dataAt int, value int64) {
		cursor := int(binary.LittleEndian.Uint32(raw[dataAt+2:]))
		binary.LittleEndian.PutUint64(raw[dataAt+cursor:], uint64(value))
	}
	head := func(raw []byte, dataAt int) int64 {
		cursor := int(binary.LittleEndian.Uint32(raw[dataAt+2:]))
		return int64(binary.LittleEndian.Uint64(raw[dataAt+cursor:]))
	}
	variable := func(huge bool) [][]byte {
		// Byte order puts "@k-2" after "@k-19": the smallest value is not
		// the block head, so lowering the head drives a later row negative.
		ids := make([]int64, 0, 80)
		for id := int64(2); id < 82; id++ {
			if huge && id%8 == 3 {
				ids = append(ids, 1_000_000_000_000+id)
				continue
			}
			ids = append(ids, id)
		}
		return compactPrefixIntTestKeys("@k-%d", ids...)
	}
	for _, test := range []struct {
		name   string
		keys   [][]byte
		flags  byte
		mutate func(raw []byte, dataAt int)
	}{
		{
			name: "variable-packed-negative-head", keys: variable(false), flags: 4,
			mutate: func(raw []byte, dataAt int) { setHead(raw, dataAt, -1) },
		},
		{
			name: "variable-packed-negative-row", keys: variable(false), flags: 4,
			mutate: func(raw []byte, dataAt int) { setHead(raw, dataAt, head(raw, dataAt)-3) },
		},
		{
			name: "variable-varint-negative-head", keys: variable(true), flags: 0,
			mutate: func(raw []byte, dataAt int) { setHead(raw, dataAt, -1) },
		},
		{
			name: "variable-varint-negative-row", keys: variable(true), flags: 0,
			mutate: func(raw []byte, dataAt int) { setHead(raw, dataAt, head(raw, dataAt)-3) },
		},
		{
			name: "fixed-value-wider-than-width", flags: 1,
			keys:   compactPrefixIntTestKeys("@k-%03d", 1, 5, 6, 9, 30, 31, 33, 70),
			mutate: func(raw []byte, dataAt int) { setHead(raw, dataAt, 1000) },
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			raw, dataAt := compactPrefixIntStreamBytes(t, test.keys)
			if raw[dataAt] != test.flags {
				t.Fatalf("stream flags %d, want %d", raw[dataAt], test.flags)
			}
			test.mutate(raw, dataAt)
			requireCompactStreamRefused(t, raw, "prefix-integer value")
		})
	}
	t.Run("linear-fixed-last-wider-than-width", func(t *testing.T) {
		raw, dataAt := compactPrefixIntStreamBytes(t, compactPrefixIntTestKeys("@k-%02d", 1, 2, 3))
		if raw[dataAt] != 3 {
			t.Fatalf("stream flags %d, want fixed linear", raw[dataAt])
		}
		binary.LittleEndian.PutUint64(raw[dataAt+10:], 50) // rows 1, 51, 101
		requireCompactStreamRefused(t, raw, "linear prefix-integer value")
	})
}

// TestCompactPrimaryStripeRefusesDigitAffixPage seals a leaf whose key
// stream's prefix was rewritten to end in a digit: the page checksum is
// valid, and leaf admission refuses the stream.
func TestCompactPrimaryStripeRefusesDigitAffixPage(t *testing.T) {
	keys := compactPrefixIntTestKeys("@lost-%d\x00\x00", 13, 17, 2, 23, 28, 31, 4, 5, 7)
	records := make([]CommonPrimaryLeafRecord, len(keys))
	for row, key := range keys {
		records[row] = CommonPrimaryLeafRecord{
			Key: key, Value: CommonPrimaryLeafValue{Inline: fmt.Appendf(nil, `{"r":%d}`, row)},
		}
	}
	storeID := unifiedTestStoreID()
	page, err := EncodeBestCompactPrimaryStripe(
		make([]byte, CommonPrimaryLeafMaxExtentBytes),
		CommonPrimaryLeafHeader{StoreID: storeID, Generation: 1, Bucket: 0},
		storeID, records, NewUnifiedPrimaryLeafBuilder(),
	)
	if err != nil {
		t.Fatal(err)
	}
	logicalID, _ := CommonPrimaryLeafLogicalID(0)
	ref := PageRef{
		Offset: 4096, Length: uint32(len(page)), LogicalID: logicalID,
		Generation: 1, Kind: PagePrimaryLeaf,
	}
	view, err := OpenCompactPrimaryStripe(page, storeID, 0, ref, 1, unifiedTestBounds())
	if err != nil {
		t.Fatal(err)
	}
	if view.key.kind != compactStreamPrefixInt {
		t.Fatalf("key stream %s, want a prefix-integer stream", compactKeyStreamShape(view.key))
	}
	if bytes.Count(page, []byte("@lost-")) != 1 {
		t.Fatal("prefix bytes are not unique in the page")
	}
	at := bytes.Index(page, []byte("@lost-"))
	page[at+len("@lost")] = '9'
	if _, err := SealPage(page); err != nil {
		t.Fatal(err)
	}
	_, err = OpenCompactPrimaryStripe(page, storeID, 0, ref, 1, unifiedTestBounds())
	if err == nil || !strings.Contains(err.Error(), "key stream") {
		t.Fatalf("leaf admission of a prefix ending in a digit: %v", err)
	}
}
