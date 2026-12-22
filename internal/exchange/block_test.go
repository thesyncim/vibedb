package exchange

import (
	"bytes"
	"context"
	"errors"
	"math/rand"
	"slices"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/internal/colwire"
	"github.com/thesyncim/vibedb/query"
)

func jsonRows(tb testing.TB, rows ...[]string) colwire.Rows {
	tb.Helper()
	var out colwire.Rows
	for _, row := range rows {
		cells := make([]query.Cell, len(row))
		for i, text := range row {
			cell, err := query.ParseJSONCell([]byte(text))
			if err != nil {
				tb.Fatal(err)
			}
			cells[i] = cell
		}
		out.AppendRow(cells...)
	}
	return out
}

type sentBatch struct {
	partition uint32
	batch     Batch
}

type recordingSink struct {
	sent []sentBatch
	fail bool
}

func (s *recordingSink) Push(_ context.Context, partition uint32, batch Batch) error {
	if s.fail {
		return errors.New("injected sink failure")
	}
	batch.Data = bytes.Clone(batch.Data)
	s.sent = append(s.sent, sentBatch{partition, batch})
	return nil
}

func TestPartitionerUsesGroupIdentity(t *testing.T) {
	p, err := NewPartitioner([]uint16{0, 1}, 127)
	if err != nil {
		t.Fatal(err)
	}
	for _, pair := range [][2][]string{
		{{`1`, `"same"`}, {`1.0`, `"sa\u006de"`}},
		{{`-0`, `null`}, {`0e999`, `null`}},
		{{`100`, `true`}, {`1e2`, `true`}},
	} {
		rows := jsonRows(t, pair[0], pair[1])
		left, err := p.Partition(&rows, 0)
		if err != nil {
			t.Fatal(err)
		}
		if right, err := p.Partition(&rows, 1); err != nil || left != right {
			t.Errorf("%q and %q went to %d and %d, %v", pair[0], pair[1], left, right, err)
		}
	}
	short := jsonRows(t, []string{`1`})
	if _, err := p.Partition(&short, 0); !errors.Is(err, ErrPartitionKey) {
		t.Fatalf("row without the key column: %v", err)
	}
	for _, columns := range [][]uint16{nil, {1, 1}} {
		if _, err := NewPartitioner(columns, 2); !errors.Is(err, ErrPartitionKey) {
			t.Errorf("key columns %v: %v", columns, err)
		}
	}
	if _, err := NewPartitioner([]uint16{0}, 0); !errors.Is(err, ErrPartitionKey) {
		t.Errorf("no partitions: %v", err)
	}
}

// Every row arrives once, in the partition of its key, with sequences without
// gaps and one final batch per partition; the source's memory can be reused.
func TestProducerPartitionsAndTerminates(t *testing.T) {
	const partitions = 7
	p, err := NewPartitioner([]uint16{0}, partitions)
	if err != nil {
		t.Fatal(err)
	}
	sink := new(recordingSink)
	producer, err := NewProducer(p, 2, 20, 4096, partitions*4096, 3, sink)
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]bool{}
	for i := range 500 {
		key := []byte(`"k` + strings.Repeat("x", i%40) + string(rune('a'+i%26)) + `"`)
		value := query.Int64Cell(int64(i))
		rows := colwire.RowsOf([]query.Cell{query.QuotedStringCell(key), value})
		if err := producer.Add(t.Context(), &rows); err != nil {
			t.Fatal(err)
		}
		want[string(key)+value.String()] = true
		clear(key)
	}
	if err := producer.Finish(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := producer.Finish(t.Context()); !errors.Is(err, ErrProducerState) {
		t.Fatalf("second Finish = %v", err)
	}
	var next [partitions]uint32
	var final [partitions]bool
	var decoder colwire.Decoder
	var rows colwire.Rows
	for _, s := range sink.sent {
		if s.batch.Producer != 3 || s.batch.Sequence != next[s.partition] || final[s.partition] {
			t.Fatalf("partition %d got %+v after sequence %d", s.partition, s.batch, next[s.partition])
		}
		next[s.partition]++
		final[s.partition] = s.batch.Final
		if s.batch.Rows == 0 {
			if !s.batch.Final || len(s.batch.Data) != 0 {
				t.Fatalf("empty batch %+v", s.batch)
			}
			continue
		}
		if s.batch.Rows > 20 || len(s.batch.Data) > 4096 {
			t.Fatalf("batch of %d rows, %d bytes", s.batch.Rows, len(s.batch.Data))
		}
		if err := ReadBlock(&decoder, &rows, &s.batch, 2); err != nil {
			t.Fatal(err)
		}
		for i := range rows.Len() {
			if at, err := p.Partition(&rows, i); err != nil || at != s.partition {
				t.Fatalf("row of partition %d sent to %d, %v", at, s.partition, err)
			}
			row := rows.Cell(i, 0).String() + rows.Cell(i, 1).String()
			if !want[row] {
				t.Fatalf("unexpected or repeated row %s", row)
			}
			delete(want, row)
		}
	}
	if len(want) != 0 || final != [partitions]bool{true, true, true, true, true, true, true} {
		t.Fatalf("%d rows lost, final %v", len(want), final)
	}
}

// The blocks of a producer are open side by side, whatever the size of the
// pieces they are filled with.
func TestProducerBlocksKeepApart(t *testing.T) {
	const partitions = 3
	rng := rand.New(rand.NewSource(1))
	for round := range 60 {
		p, err := NewPartitioner([]uint16{0}, partitions)
		if err != nil {
			t.Fatal(err)
		}
		sink := new(recordingSink)
		producer, err := NewProducer(p, 2, 1500, 64<<10, partitions*64<<10, 0, sink)
		if err != nil {
			t.Fatal(err)
		}
		total := 0
		for range 40 {
			var rows colwire.Rows
			for range 1 + rng.Intn([]int{3, 40, 900, 6000}[rng.Intn(4)]) {
				key := rng.Intn(1 << 20)
				if round%3 == 0 {
					key = rng.Intn(4)
				}
				rows.AppendRow(query.Int64Cell(int64(key)), query.Int64Cell(int64(total)))
				total++
			}
			if err := producer.Add(t.Context(), &rows); err != nil {
				t.Fatal(err)
			}
		}
		if err := producer.Finish(t.Context()); err != nil {
			t.Fatal(err)
		}
		seen := make([]bool, total)
		var decoder colwire.Decoder
		var rows colwire.Rows
		for _, s := range sink.sent {
			if s.batch.Rows == 0 {
				continue
			}
			if err := ReadBlock(&decoder, &rows, &s.batch, 2); err != nil {
				t.Fatalf("round %d, partition %d, sequence %d: %v", round, s.partition, s.batch.Sequence, err)
			}
			for i := range rows.Len() {
				id, ok := rows.Column(1)[i].Int64()
				if !ok || seen[id] {
					t.Fatalf("round %d: row %d is repeated or damaged", round, id)
				}
				seen[id] = true
				if at, err := p.Partition(&rows, i); err != nil || at != s.partition {
					t.Fatalf("round %d: row %d of partition %d went to %d, %v", round, id, at, s.partition, err)
				}
			}
		}
		if at := slices.Index(seen, false); at >= 0 {
			t.Fatalf("round %d: row %d of %d is lost", round, at, total)
		}
	}
}

func TestProducerStopsOnPushFailure(t *testing.T) {
	p, _ := NewPartitioner([]uint16{0}, 2)
	producer, err := NewProducer(p, 1, 1, 64, 2*64, 0, &recordingSink{fail: true})
	if err != nil {
		t.Fatal(err)
	}
	rows := jsonRows(t, []string{`1`})
	if err := producer.Add(t.Context(), &rows); err != nil {
		t.Fatal(err)
	}
	if err := producer.Finish(t.Context()); !errors.Is(err, ErrProducerState) {
		t.Fatalf("Finish = %v", err)
	}
}

func TestBlockLimits(t *testing.T) {
	big := jsonRows(t, []string{`"` + strings.Repeat("x", 300) + `"`})
	if _, err := AppendBlock(nil, &big, 256); !errors.Is(err, ErrBlockLimit) {
		t.Fatalf("oversized block: %v", err)
	}
	if out, err := AppendBlock([]byte("ab"), &big, 1024); err != nil || string(out[:2]) != "ab" {
		t.Fatalf("append: %q, %v", out, err)
	}
	p, _ := NewPartitioner([]uint16{0}, 4)
	if _, err := NewProducer(p, 1, 1, 64, 4*64-1, 0, new(recordingSink)); !errors.Is(err, ErrBlockLimit) {
		t.Fatalf("producer over its memory: %v", err)
	}

	rows := jsonRows(t, []string{`1`}, []string{`2`}, []string{`"` + strings.Repeat("y", 200) + `"`}, []string{`3`})
	var got []int
	for from := 0; from < rows.Len(); from += got[len(got)-1] {
		got = append(got, Fit(&rows, from, 10, uint32(colwire.EmptyBound(1)+30)))
	}
	if len(got) != 3 || got[0] != 2 || got[1] != 1 || got[2] != 1 {
		t.Fatalf("split into %v rows, want 2, 1 and 1", got)
	}
}

func TestReadBlockRefusesDamage(t *testing.T) {
	rows := jsonRows(t, []string{`1`, `"a"`}, []string{`2`, `null`})
	data, err := AppendBlock(nil, &rows, 1<<10)
	if err != nil {
		t.Fatal(err)
	}
	var decoder colwire.Decoder
	var out colwire.Rows
	for i := range data {
		bad := bytes.Clone(data)
		bad[i] ^= 0x10
		if err := ReadBlock(&decoder, &out, &Batch{Rows: 2, Data: bad}, 2); !errors.Is(err, ErrBlockData) {
			t.Fatalf("flipped byte %d: %v", i, err)
		}
	}
	for _, batch := range []Batch{{Rows: 1, Data: data}, {Rows: 3, Data: data}, {Rows: 2, Data: data[:len(data)-1]}, {Rows: 2}} {
		if err := ReadBlock(&decoder, &out, &batch, 2); !errors.Is(err, ErrBlockData) {
			t.Fatalf("%d rows in %d bytes: %v", batch.Rows, len(batch.Data), err)
		}
	}
	if err := ReadBlock(&decoder, &out, &Batch{Rows: 2, Data: data}, 3); !errors.Is(err, ErrBlockData) {
		t.Fatalf("wrong column count: %v", err)
	}
}

// A block's bound holds for every kind of cell, so a full block never fails to
// encode, and it holds many more rows than their cells would take in memory.
func TestBlocksFillUp(t *testing.T) {
	const limit = 32 << 10
	texts := []string{`null`, `true`, `-9223372036854775808`, `12345.678901`, `1e400`, `""`, `"a\"b\u0001"`,
		`"2026-12-22T10:00:00.123456Z"`, `{"a":[1,2,{"b":null}]}`, `"` + strings.Repeat("é", 90) + `"`}
	for _, kinds := range []int{1, 3, len(texts)} {
		p, _ := NewPartitioner([]uint16{0}, 2)
		sink := new(recordingSink)
		producer, err := NewProducer(p, 3, 4096, limit, 2*limit, 0, sink)
		if err != nil {
			t.Fatal(err)
		}
		var rows colwire.Rows
		for i := range 3000 {
			row := jsonRows(t, []string{texts[i%kinds], texts[(i*7+3)%len(texts)], query.Int64Cell(int64(i)).String()})
			rows.AppendRange(&row, 0, 1)
		}
		if err := producer.Add(t.Context(), &rows); err != nil {
			t.Fatal(err)
		}
		if err := producer.Finish(t.Context()); err != nil {
			t.Fatal(err)
		}
		total := 0
		var decoder colwire.Decoder
		var got colwire.Rows
		for _, s := range sink.sent {
			total += int(s.batch.Rows)
			if s.batch.Rows == 0 {
				continue
			}
			if err := ReadBlock(&decoder, &got, &s.batch, 3); err != nil || len(s.batch.Data) > limit {
				t.Fatalf("%d bytes, %v", len(s.batch.Data), err)
			}
		}
		if total != rows.Len() {
			t.Fatalf("%d rows arrived, want %d", total, rows.Len())
		}
	}
}

type discardSink struct{}

func (discardSink) Push(context.Context, uint32, Batch) error { return nil }

func benchmarkInput(tb testing.TB) colwire.Rows {
	var rows [][]string
	for i := range 1024 {
		n := query.Int64Cell(int64(i * 7919 % 100_000)).String()
		rows = append(rows, []string{`"customer-` + n + `"`, n, n + `.25`})
	}
	return jsonRows(tb, rows...)
}

func TestProducerWarmAllocations(t *testing.T) {
	rows := benchmarkInput(t)
	p, _ := NewPartitioner([]uint16{0}, 4)
	producer, err := NewProducer(p, 3, 256, 64<<10, 4*64<<10, 0, discardSink{})
	if err != nil {
		t.Fatal(err)
	}
	add := func() {
		if err := producer.Add(context.Background(), &rows); err != nil {
			panic(err)
		}
	}
	for range 200 {
		add()
	}
	if allocs := testing.AllocsPerRun(50, add); allocs != 0 {
		t.Fatalf("1,024 rows allocated %.2f times", allocs)
	}
}

func BenchmarkProducer(b *testing.B) {
	rows := benchmarkInput(b)
	p, _ := NewPartitioner([]uint16{0}, 4)
	sink := &countingSink{}
	producer, err := NewProducer(p, 3, 1024, 256<<10, 4*256<<10, 0, sink)
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	for b.Loop() {
		if err := producer.Add(b.Context(), &rows); err != nil {
			b.Fatal(err)
		}
	}
	if err := producer.Finish(b.Context()); err != nil {
		b.Fatal(err)
	}
	b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*rows.Len()), "ns/row")
	b.ReportMetric(float64(sink.bytes)/float64(b.N*rows.Len()), "wireB/row")
}

type countingSink struct{ bytes int }

func (s *countingSink) Push(_ context.Context, _ uint32, batch Batch) error {
	s.bytes += len(batch.Data)
	return nil
}
