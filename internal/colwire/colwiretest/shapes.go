// Package colwiretest holds the data shapes and the JSON row baseline that
// the colwire tests and the wire format comparison benchmarks share.
package colwiretest

import (
	"encoding/binary"
	"fmt"
	"math"
	"math/rand"
	"strconv"
	"time"

	"github.com/thesyncim/vibedb/query"
)

// Benchmark and test shapes. Cells are built the way a shard cursor yields
// them: projected document values keep their JSON spelling.

// SpellCell parses one spelling into the cell a shard cursor would yield.
func SpellCell(s string) query.Cell {
	if s == "" {
		return query.NullCell()
	}
	c, err := query.ParseJSONCell([]byte(s))
	if err != nil {
		panic(fmt.Sprintf("bad shape spelling %q: %v", s, err))
	}
	return c
}

// Shape is a named row generator. Gen returns each cell's JSON spelling; the
// empty string is NULL. Kinds names each column's natural SQL type for
// typed formats: int, decimal2, text, lowtext (few distinct values),
// timestamp, bool, json.
type Shape struct {
	Name  string
	Cols  int
	Kinds []string
	Gen   func(rng *rand.Rand, row int) []string
}

var (
	Statuses  = []string{"pending", "paid", "shipped", "delivered", "cancelled", "refunded"}
	countries = []string{"PT", "ES", "FR", "DE", "US", "GB", "BR", "JP", "IN", "NL"}
	words     = []string{"alpha", "bravo", "charlie", "delta", "echo", "foxtrot", "golf",
		"hotel", "india", "juliet", "kilo", "lima", "mike", "november", "oscar"}
	baseTime = time.Date(2024, 3, 1, 9, 0, 0, 0, time.UTC)
)

var vocabulary = func() []string {
	rng := rand.New(rand.NewSource(77))
	const heads, tails = "bcdfghjklmnprstvw", "aeiou"
	out := make([]string, 5000)
	for i := range out {
		for range 1 + rng.Intn(4) {
			out[i] += string(heads[rng.Intn(len(heads))]) + string(tails[rng.Intn(len(tails))])
			if rng.Intn(3) == 0 {
				out[i] += string("nrstl"[rng.Intn(5)])
			}
		}
	}
	return out
}()

// Quote spells s as a JSON string without escapes.
func Quote(s string) string { return `"` + s + `"` }

// ISOAt is an ISO-8601 timestamp a few seconds after row's predecessor.
func ISOAt(row int, rng *rand.Rand) string {
	return Quote(baseTime.Add(time.Duration(row*3+rng.Intn(3)) * time.Second).Format("2006-01-02T15:04:05Z"))
}

func cents(rng *rand.Rand) string {
	v := 100 + rng.Intn(99900)
	return strconv.Itoa(v/100) + "." + fmt.Sprintf("%02d", v%100)
}

func sentence(rng *rand.Rand, n int) string {
	s := ""
	for i := 0; i < n; i++ {
		if i > 0 {
			s += " "
		}
		s += words[rng.Intn(len(words))]
	}
	return s
}

// Shapes are the benchmark shapes.
var Shapes = []Shape{
	{Name: "ints3", Cols: 3, Kinds: []string{"int", "int", "int"}, Gen: func(rng *rand.Rand, row int) []string {
		return []string{
			strconv.Itoa(1_000_000 + row),
			strconv.Itoa(1 + rng.Intn(100)),
			strconv.Itoa(rng.Intn(1_000_000)),
		}
	}},
	{Name: "orders6", Cols: 6, Kinds: []string{"int", "int", "lowtext", "decimal2", "timestamp", "text"}, Gen: func(rng *rand.Rand, row int) []string {
		note := ""
		if rng.Intn(4) != 0 {
			note = Quote(sentence(rng, 2+rng.Intn(4)))
		}
		return []string{
			strconv.Itoa(500_000 + row),
			strconv.Itoa(1 + rng.Intn(20_000)),
			Quote(Statuses[rng.Intn(len(Statuses))]),
			cents(rng),
			ISOAt(row, rng),
			note,
		}
	}},
	{Name: "wide12", Cols: 12, Kinds: []string{"int", "int", "text", "lowtext", "lowtext", "int", "decimal2", "decimal2", "bool", "timestamp", "timestamp", "text"}, Gen: func(rng *rand.Rand, row int) []string {
		discount := ""
		if rng.Intn(3) == 0 {
			discount = fmt.Sprintf("0.%02d", 5+rng.Intn(45))
		}
		shipped := ""
		if rng.Intn(5) != 0 {
			shipped = ISOAt(row+rng.Intn(5000), rng)
		}
		return []string{
			strconv.Itoa(9_000_000 + row),
			strconv.Itoa(1 + rng.Intn(20_000)),
			Quote(fmt.Sprintf("user%d@example.com", rng.Intn(50_000))),
			Quote(countries[rng.Intn(len(countries))]),
			Quote(Statuses[rng.Intn(len(Statuses))]),
			strconv.Itoa(1 + rng.Intn(9)),
			cents(rng),
			discount,
			strconv.FormatBool(rng.Intn(2) == 0),
			ISOAt(row, rng),
			shipped,
			Quote(sentence(rng, 3+rng.Intn(6))),
		}
	}},
	{Name: "timestamps", Cols: 1, Kinds: []string{"timestamp"}, Gen: func(rng *rand.Rand, row int) []string {
		return []string{ISOAt(row, rng)}
	}},
	{Name: "lowcard", Cols: 2, Kinds: []string{"lowtext", "lowtext"}, Gen: func(rng *rand.Rand, row int) []string {
		return []string{Quote(Statuses[rng.Intn(len(Statuses))]), Quote(countries[rng.Intn(len(countries))])}
	}},
	{Name: "jsondoc", Cols: 3, Kinds: []string{"int", "json", "lowtext"}, Gen: func(rng *rand.Rand, row int) []string {
		doc := fmt.Sprintf(`{"sku":"SKU-%05d","qty":%d,"price":%s,"tags":["%s","%s"],"addr":{"city":"%s","zip":"%04d"}}`,
			rng.Intn(100_000), 1+rng.Intn(9), cents(rng), words[rng.Intn(len(words))],
			words[rng.Intn(len(words))], words[rng.Intn(len(words))], rng.Intn(10_000))
		return []string{strconv.Itoa(row), doc, Quote(countries[rng.Intn(len(countries))])}
	}},
	// Numbers as applications store them: a sequential id, a skewed reference,
	// a clock in milliseconds, small counts, a duration and an amount.
	{Name: "events7", Cols: 7, Kinds: []string{"int", "int", "int", "int", "int", "int", "decimal2"}, Gen: func(rng *rand.Rand, row int) []string {
		return []string{
			strconv.Itoa(48_210_000 + row),
			strconv.Itoa(1 + int(math.Exp(rng.Float64()*math.Log(50_000)))),
			strconv.FormatInt(baseTime.UnixMilli()+int64(row)*250+int64(rng.Intn(250)), 10),
			strconv.Itoa(1 + rng.Intn(4)),
			strconv.Itoa(rng.Intn(10) * rng.Intn(3)),
			strconv.Itoa(20 + int(rng.ExpFloat64()*80)),
			cents(rng),
		}
	}},
	// Text that repeats little: comments over a skewed vocabulary of 5,000
	// made-up words, page addresses, and random identifiers.
	{Name: "text3", Cols: 3, Kinds: []string{"text", "text", "text"}, Gen: func(rng *rand.Rand, row int) []string {
		comment := ""
		for i := range 4 + rng.Intn(20) {
			if i > 0 {
				comment += " "
			}
			comment += vocabulary[int(math.Exp(rng.Float64()*math.Log(float64(len(vocabulary)))))-1]
		}
		return []string{
			Quote(comment),
			Quote(fmt.Sprintf("https://shop.example.com/%s/%s-%d?ref=%s", vocabulary[rng.Intn(40)],
				vocabulary[rng.Intn(len(vocabulary))], rng.Intn(1_000_000), vocabulary[rng.Intn(12)])),
			Quote(fmt.Sprintf("%016x%016x", rng.Uint64(), rng.Uint64())),
		}
	}},
}

// Rows generates rows of s from seed.
func Rows(s Shape, rows int, seed int64) [][]query.Cell {
	return Cells(Spelled(s, rows, seed))
}

// Spelled generates rows of s from seed as JSON spellings ("" is NULL).
func Spelled(s Shape, rows int, seed int64) [][]string {
	rng := rand.New(rand.NewSource(seed))
	out := make([][]string, rows)
	for r := range out {
		out[r] = s.Gen(rng, r)
	}
	return out
}

// Cells parses spelled rows into cells.
func Cells(spelled [][]string) [][]query.Cell {
	out := make([][]query.Cell, len(spelled))
	for r, spellings := range spelled {
		row := make([]query.Cell, len(spellings))
		for c, sp := range spellings {
			row[c] = SpellCell(sp)
		}
		out[r] = row
	}
	return out
}

// AppendJSONRows is the row grammar shards send today: per cell a null flag
// and, when not NULL, a big-endian length and the cell's JSON spelling.
func AppendJSONRows(dst []byte, rows [][]query.Cell) []byte {
	for _, row := range rows {
		for _, cell := range row {
			if cell.IsNull() {
				dst = append(dst, 1)
				continue
			}
			if payload := cell.Payload(); payload != nil {
				dst = append(dst, 0)
				dst = binary.BigEndian.AppendUint32(dst, uint32(len(payload)))
				dst = append(dst, payload...)
				continue
			}
			dst = append(dst, 0)
			at := len(dst)
			dst = append(dst, 0, 0, 0, 0)
			dst = cell.AppendJSON(dst)
			binary.BigEndian.PutUint32(dst[at:], uint32(len(dst)-at-4))
		}
	}
	return dst
}

// DecodeJSONRows is the gateway's decode of that grammar into result columns.
func DecodeJSONRows(src []byte, cols [][]query.Cell, scratch *[]byte) error {
	*scratch = (*scratch)[:0]
	pos := 0
	for r := range cols[0] {
		for c := range cols {
			if src[pos] == 1 {
				pos++
				cols[c][r] = query.NullCell()
				continue
			}
			n := int(binary.BigEndian.Uint32(src[pos+1:]))
			pos += 5
			cell, err := query.ParseJSONCellInto(src[pos:pos+n:pos+n], scratch)
			if err != nil {
				return err
			}
			cols[c][r] = cell
			pos += n
		}
	}
	return nil
}
