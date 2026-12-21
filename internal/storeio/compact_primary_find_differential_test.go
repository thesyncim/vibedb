package storeio

import (
	"bytes"
	"fmt"
	"math/rand"
	"slices"
	"strconv"
	"strings"
	"testing"
)

// compactKeyStreamShape names the encoding the stripe writer chose for a key
// stream: its kind and, for a prefix-integer stream, the fixed-width, linear
// and packed flags.
func compactKeyStreamShape(v compactStreamView) string {
	name := map[uint8]string{
		compactStreamDictionary: "dictionary",
		compactStreamFront:      "front",
		compactStreamFOR:        "for",
		compactStreamDelta:      "delta",
		compactStreamDate:       "date",
		compactStreamPrefixInt:  "prefixint",
		compactStreamDeltaPack:  "deltapack",
		compactStreamAlphabet:   "alphabet",
		compactStreamRankAffine: "rankaffine",
	}[v.kind]
	if name == "" {
		name = fmt.Sprintf("kind%d", v.kind)
	}
	if v.kind != compactStreamPrefixInt {
		return name
	}
	flags := v.data[0]
	width := "variable"
	if flags&1 != 0 {
		width = "fixed"
	}
	layout := "varint"
	switch {
	case flags&2 != 0:
		layout = "linear"
	case flags&4 != 0:
		layout = "packed"
	}
	return name + "/" + width + "/" + layout
}

type compactFindGenerator struct {
	name string
	want string
	keys func(rng *rand.Rand) [][]byte
	// codec builds the key stream with the prefix-integer codec directly,
	// for shapes the leaf planner never picks because another encoding is
	// smaller (one row, or two rows sharing a long prefix).
	codec bool
}

func compactFindSortedKeys(keys [][]byte) [][]byte {
	slices.SortFunc(keys, bytes.Compare)
	return slices.CompactFunc(keys, bytes.Equal)
}

// compactFindPrefixIntKeys spells ids as prefix + decimal + suffix.
func compactFindPrefixIntKeys(prefix, suffix string, ids []int64) [][]byte {
	keys := make([][]byte, 0, len(ids))
	for _, id := range ids {
		keys = append(keys, fmt.Appendf(nil, "%s%d%s", prefix, id, suffix))
	}
	return compactFindSortedKeys(keys)
}

// compactFindRandomIDs draws rows distinct ids below limit, spanning several
// decimal widths whenever limit allows.
func compactFindRandomIDs(rng *rand.Rand, rows, limit int) []int64 {
	taken := make(map[int]bool, rows)
	ids := make([]int64, 0, rows)
	for len(ids) < rows {
		id := rng.Intn(limit)
		if !taken[id] {
			taken[id] = true
			ids = append(ids, int64(id))
		}
	}
	return ids
}

// compactFindGenerators yields one key set per key-stream encoding a compact
// primary leaf can choose. The expected shape pins what the writer picks, so
// a planner change that stops exercising one of them fails loudly.
func compactFindGenerators() []compactFindGenerator {
	gens := []compactFindGenerator{
		{
			name: "signed-small-range", want: "for",
			keys: func(rng *rand.Rand) [][]byte {
				keys := make([][]byte, 0, 120)
				for _, v := range compactFindRandomIDs(rng, 120, 400) {
					keys = append(keys, AppendCanonicalInt(nil, int64(v-200)))
				}
				return compactFindSortedKeys(keys)
			},
		},
		{
			// Same-width values, so byte order is numeric order, with mostly
			// tiny gaps and a huge jump every eighth row: per-row varints beat
			// frame-of-reference and per-block packed widths.
			name: "signed-wide-range", want: "delta",
			keys: func(rng *rand.Rand) [][]byte {
				keys := make([][]byte, 0, 150)
				value := int64(100_000_000_000_000_000)
				for row := range 150 {
					value += 1 + rng.Int63n(3)
					if row%8 == 7 {
						value += rng.Int63n(1_000_000_000_000)
					}
					keys = append(keys, AppendCanonicalInt(nil, value))
				}
				return compactFindSortedKeys(keys)
			},
		},
		{
			name: "quoted-dates", want: "date",
			keys: func(rng *rand.Rand) [][]byte {
				keys := make([][]byte, 0, 90)
				for _, day := range compactFindRandomIDs(rng, 90, 20000) {
					keys = appendCompactDateKey(keys, int32(day))
				}
				return compactFindSortedKeys(keys)
			},
		},
		{
			name: "few-distinct", want: "dictionary",
			keys: func(*rand.Rand) [][]byte {
				return compactFindSortedKeys([][]byte{
					[]byte("blue"), []byte("green"), []byte("red"),
				})
			},
		},
		{
			name: "shared-prefix", want: "front",
			keys: func(rng *rand.Rand) [][]byte {
				// More than 64 distinct bytes rule out the alphabet codec.
				const symbols = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789!#$%&()*+,;<=>?@[]^_{|}~"
				keys := make([][]byte, 0, 200)
				for at := range 200 {
					token := make([]byte, 6)
					for i := range token {
						token[i] = symbols[rng.Intn(len(symbols))]
					}
					keys = append(keys, fmt.Appendf(nil,
						"tenant/%02d/document-collection/%04d/%s", at/64, at, token))
				}
				return compactFindSortedKeys(keys)
			},
		},
		{
			name: "small-alphabet", want: "alphabet",
			keys: func(rng *rand.Rand) [][]byte {
				keys := make([][]byte, 0, 150)
				for range 150 {
					key := make([]byte, 4+rng.Intn(20))
					for at := range key {
						key[at] = "acgt"[rng.Intn(4)]
					}
					keys = append(keys, key)
				}
				return compactFindSortedKeys(keys)
			},
		},
		{
			name: "prefix-int-fixed-zero-padded", want: "prefixint/fixed/packed",
			keys: func(rng *rand.Rand) [][]byte {
				keys := make([][]byte, 0, 150)
				for _, id := range compactFindRandomIDs(rng, 150, 2000) {
					keys = append(keys, fmt.Appendf(nil, "k-%06d!", id))
				}
				return compactFindSortedKeys(keys)
			},
		},
		{
			name: "prefix-int-linear-1-to-91", want: "prefixint/variable/linear",
			keys: func(*rand.Rand) [][]byte {
				ids := make([]int64, 0, 11)
				for id := int64(1); id <= 91; id += 9 {
					ids = append(ids, id)
				}
				return compactFindPrefixIntKeys(
					"order-line/warehouse-north/bin-", "", ids)
			},
		},
		{
			// Value descends while the spelling ascends.
			name: "prefix-int-linear-10-9", want: "prefixint/variable/linear", codec: true,
			keys: func(*rand.Rand) [][]byte {
				return compactFindPrefixIntKeys(
					"order-line/warehouse-north/bin-", "/z", []int64{10, 9})
			},
		},
		{
			// '-' belongs to the prefix: the integer run is unsigned.
			name: "prefix-int-negative", want: "prefixint/variable/varint",
			keys: func(rng *rand.Rand) [][]byte {
				return compactFindPrefixIntKeys(
					"k--", "", compactFindRandomIDs(rng, 120, 1000))
			},
		},
	}
	// Variable-width prefix-integer streams on both sides of one 64-row
	// restart block, in the packed (consecutive ids: every byte-order step
	// fits a few bits) and varint (one huge id per eight rows widens every
	// packed delta) layouts.
	for _, rows := range []int64{1, 63, 64, 65, 300} {
		packedWant, varintWant := "prefixint/variable/packed", "prefixint/variable/varint"
		if rows == 1 {
			// One row has one width and is trivially linear; the planner
			// stores it as a one-entry dictionary.
			packedWant, varintWant = "prefixint/fixed/linear", "prefixint/fixed/linear"
		}
		gens = append(gens,
			compactFindGenerator{
				name: fmt.Sprintf("prefix-int-variable-packed-%d", rows), want: packedWant,
				codec: rows == 1,
				keys: func(rng *rand.Rand) [][]byte {
					ids := make([]int64, rows)
					start := 1 + rng.Intn(9)
					for at := range ids {
						ids[at] = int64(start + at)
					}
					return compactFindPrefixIntKeys("@k-", "\x00\x00", ids)
				},
			},
			compactFindGenerator{
				name: fmt.Sprintf("prefix-int-variable-varint-%d", rows), want: varintWant,
				codec: rows == 1,
				keys: func(rng *rand.Rand) [][]byte {
					ids := make([]int64, 0, rows)
					for at := range rows {
						id := int64(at)
						if at%8 == 3 {
							id = 1_000_000_000_000 + int64(rng.Intn(1_000_000_000))
						}
						ids = append(ids, id)
					}
					return compactFindPrefixIntKeys("@k-", "z", ids)
				},
			},
		)
	}
	return gens
}

func appendCompactDateKey(keys [][]byte, day int32) [][]byte {
	return append(keys, appendCompactDate(nil, int32(compactDaysBeforeYear(2000))+day))
}

// compactFindNeedles derives probe keys around one stored key: the key itself
// and spellings near it that must sort, and be found or missed, exactly like
// the stored bytes do.
func compactFindNeedles(key []byte) [][]byte {
	needles := [][]byte{
		slices.Clone(key),
		append(slices.Clone(key), 0),
		append(slices.Clone(key), '7'),
	}
	if len(key) > 0 {
		needles = append(needles, slices.Clone(key[:len(key)-1]))
	}
	start := bytes.IndexAny(key, "0123456789")
	if start < 0 {
		return needles
	}
	end := start
	for end < len(key) && key[end] >= '0' && key[end] <= '9' {
		end++
	}
	prefix, digits, suffix := key[:start], key[start:end], key[end:]
	spell := func(run string) []byte {
		out := append(slices.Clone(prefix), run...)
		return append(out, suffix...)
	}
	if value, err := strconv.ParseInt(string(digits), 10, 64); err == nil {
		for _, delta := range []int64{-10, -1, 1, 10} {
			if next := value + delta; next >= 0 {
				needles = append(needles, spell(strconv.FormatInt(next, 10)))
				padded := fmt.Sprintf("%0*d", len(digits), next)
				needles = append(needles, spell(padded))
			}
		}
	}
	run := string(digits)
	needles = append(needles,
		spell("0"+run), spell("00"+run),
		spell("+"+run), spell("-"+run),
		spell(strings.Repeat("0", 30)+run),
		spell("12345678901234567890123"),
		spell("9223372036854775808"),
		spell("9223372036854775807"),
		spell(run+"0"), spell(run+"5"),
		append(slices.Clone(prefix), digits...),
		slices.Clone(key[:end]),
	)
	if len(run) > 1 {
		needles = append(needles, spell(run[:len(run)-1]), spell(run[1:]))
	}
	if len(suffix) > 1 {
		needles = append(needles, append(slices.Clone(key[:end]), suffix[:len(suffix)-1]...))
	}
	return needles
}

// compactFindCheck compares FindKey and FirstRankFrom with a linear scan of
// the leaf's own AppendKey rows.
func compactFindCheck(t *testing.T, label string, view *CompactPrimaryStripeView, rows [][]byte, needle []byte) {
	t.Helper()
	want := len(rows)
	for row, key := range rows {
		if bytes.Compare(key, needle) >= 0 {
			want = row
			break
		}
	}
	wantFound := len(needle) != 0 && want < len(rows) && bytes.Equal(rows[want], needle)
	if got := view.FirstRankFrom(needle); got != want {
		t.Fatalf("%s: FirstRankFrom(%q) = %d, want %d", label, needle, got, want)
	}
	rank, found := view.FindKey(needle)
	if found != wantFound || found && rank != want {
		t.Fatalf("%s: FindKey(%q) = %d/%v, want %d/%v", label, needle, rank, found, want, wantFound)
	}
}

// compactFindCodecView wraps a key stream built by the prefix-integer codec
// and admitted from its encoded bytes, as a leaf would admit it.
func compactFindCodecView(t *testing.T, keys [][]byte) CompactPrimaryStripeView {
	t.Helper()
	encoded, ok := encodeCompactPrefixInt(keys)
	if !ok {
		t.Fatalf("prefix-integer codec rejected %q", keys)
	}
	raw, err := encoded.appendBinary(nil)
	if err != nil {
		t.Fatal(err)
	}
	stream, err := openCompactStream(raw)
	if err != nil {
		t.Fatal(err)
	}
	return CompactPrimaryStripeView{rows: len(keys), key: stream}
}

func compactFindCheckLeaf(t *testing.T, label string, codec bool, keys [][]byte, extra ...[]byte) CompactPrimaryStripeView {
	t.Helper()
	var view CompactPrimaryStripeView
	if codec {
		view = compactFindCodecView(t, keys)
	} else {
		view = compactPrefixIntFindStripe(t, keys)
	}
	rows := make([][]byte, view.Len())
	for row := range rows {
		key, ok := view.AppendKey(nil, row)
		if !ok {
			t.Fatalf("%s: AppendKey(%d) failed", label, row)
		}
		rows[row] = key
	}
	if len(rows) != len(keys) {
		t.Fatalf("%s: leaf has %d rows, want %d", label, len(rows), len(keys))
	}
	for row := range rows {
		if !bytes.Equal(rows[row], keys[row]) {
			t.Fatalf("%s: row %d = %q, want %q", label, row, rows[row], keys[row])
		}
	}
	for _, key := range rows {
		for _, needle := range compactFindNeedles(key) {
			compactFindCheck(t, label, &view, rows, needle)
		}
	}
	for _, needle := range extra {
		compactFindCheck(t, label, &view, rows, needle)
	}
	return view
}

// TestCompactPrimaryFindKeyDifferential checks point lookup and lower-bound
// rank on every key-stream encoding against a linear scan of the leaf, for
// each stored key and spellings near it: neighbouring values, leading zeros
// and signs, dropped and added digits, cut suffixes, and digit runs too long
// for an int64.
func TestCompactPrimaryFindKeyDifferential(t *testing.T) {
	rng := rand.New(rand.NewSource(20261202))
	wantShapes := map[string]bool{}
	gotShapes := map[string]bool{}
	for _, gen := range compactFindGenerators() {
		wantShapes[gen.want] = true
		for trial := range 4 {
			keys := gen.keys(rng)
			label := fmt.Sprintf("%s/%d", gen.name, trial)
			view := compactFindCheckLeaf(t, label, gen.codec, keys, nil, []byte{0}, []byte{0xff})
			shape := compactKeyStreamShape(view.key)
			if shape != gen.want {
				t.Fatalf("%s: key stream %s, want %s", label, shape, gen.want)
			}
			gotShapes[shape] = true
		}
	}
	for shape := range wantShapes {
		if !gotShapes[shape] {
			t.Errorf("no generator produced key stream %s", shape)
		}
	}
	for shape := range gotShapes {
		if !wantShapes[shape] {
			t.Errorf("unexpected key stream %s", shape)
		}
	}
}

// FuzzCompactPrimaryFindKey builds a leaf of prefix + integer + suffix keys
// and compares FindKey and FirstRankFrom with a linear scan for the needle
// and every stored key.
func FuzzCompactPrimaryFindKey(f *testing.F) {
	f.Add("@lost-", "\x00\x00", []byte{13, 0, 17, 0, 2, 0, 23, 0, 28, 0, 31, 0, 4, 0, 5, 0, 7, 0}, []byte("@lost-6\x00\x00"))
	f.Add("@k-", "", []byte{1, 0, 10, 0, 100, 0, 0xe8, 3}, []byte("@k-1000"))
	f.Add("k--", "z", []byte{7, 0, 70, 0, 9, 0}, []byte("k--07z"))
	f.Add("bin-", "/x", []byte{10, 0, 9, 0}, []byte("bin-9/x"))
	f.Fuzz(func(t *testing.T, prefix, suffix string, raw, needle []byte) {
		if len(raw) < 2 || len(raw) > 2*CompactPrimaryStripeMaxRows ||
			len(prefix)+len(suffix)+6 > CommonPrimaryLeafMaxKeyBytes {
			return
		}
		ids := make([]int64, 0, len(raw)/2)
		for at := 0; at+1 < len(raw); at += 2 {
			ids = append(ids, int64(raw[at])|int64(raw[at+1])<<8)
		}
		keys := compactFindPrefixIntKeys(prefix, suffix, ids)
		if len(keys) == 0 || len(keys[0]) == 0 {
			return
		}
		records := make([]CommonPrimaryLeafRecord, len(keys))
		for row, key := range keys {
			records[row] = CommonPrimaryLeafRecord{
				Key: key, Value: CommonPrimaryLeafValue{Inline: []byte(`{}`)},
			}
		}
		payload, err := BuildCompactPrimaryStripePayload(records, NewUnifiedPrimaryLeafBuilder())
		if err != nil || compactPrimaryStripeExtentClass(
			PageHeaderSize+len(payload)+PageTrailerSize,
		) > CommonPrimaryLeafMaxExtentBytes {
			return
		}
		compactFindCheckLeaf(t, "fuzz", false, keys, needle)
	})
}

func frontSeekFixture(t testing.TB, keys [][]byte) CompactPrimaryStripeView {
	t.Helper()
	raw, err := encodeCompactFront(keys).appendBinary(nil)
	if err != nil {
		t.Fatal(err)
	}
	stream, err := openCompactStream(raw)
	if err != nil {
		t.Fatal(err)
	}
	return CompactPrimaryStripeView{key: stream, rows: len(keys)}
}

func TestFrontSeekAcrossRestartBlocks(t *testing.T) {
	var keys [][]byte
	for i := range 129 {
		key := fmt.Appendf(nil, "a-long-shared-prefix/%03d/%c", i/4, 'a'+2*(i%4))
		keys = append(keys, key)
	}
	view := frontSeekFixture(t, keys)
	for _, key := range keys {
		for _, needle := range [][]byte{key, key[:len(key)-1], append(slices.Clone(key), 0xff), nil, []byte("z")} {
			compactFindCheck(t, "front", &view, keys, needle)
			want, _ := slices.BinarySearchFunc(keys, needle, bytes.Compare)
			for _, start := range []int{0, 1, 63, 64, 65, 127, 128, 129} {
				cursor := PrimaryGraphCursor{leaf: view, row: start}
				if got, err := cursor.upperRankFromCurrent(needle); err != nil || got != max(start, want) {
					t.Fatalf("upper %q from %d: got %d,%v want %d", needle, start, got, err, max(start, want))
				}
			}
		}
	}
}

func BenchmarkFrontSeekBounds(b *testing.B) {
	keys := make([][]byte, 256)
	for i := range keys {
		keys[i] = fmt.Appendf(nil, "key/%06d", i)
	}
	cursor := PrimaryGraphCursor{leaf: frontSeekFixture(b, keys)}
	b.ReportAllocs()
	i := 0
	for b.Loop() {
		cursor.row = cursor.leaf.FirstRankFrom(keys[i])
		end, err := cursor.upperRankFromCurrent(keys[i+128])
		if err != nil || cursor.row != i || end != i+128 {
			b.Fatal(i, end, err)
		}
		i = (i + 1) & 127
	}
}
