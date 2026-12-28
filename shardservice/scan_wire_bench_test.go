package shardservice

import (
	"fmt"
	"math/rand"
	"os"
	"runtime"
	"strconv"
	"strings"
	"testing"

	"github.com/thesyncim/vibedb/internal/benchstats"
	"github.com/thesyncim/vibedb/internal/colwire"
	"github.com/thesyncim/vibedb/internal/colwire/colwiretest"
	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
)

const scanWireRows = 16384

// openWireShape stores rows of shape in a durable collection as documents
// {"id":key,"c0":...}; a NULL cell is an absent member.
func openWireShape(tb testing.TB, shape colwiretest.Shape, rows int) *durable.Table {
	tb.Helper()
	built := buildWireShape(tb, shape, rows)
	file, err := os.CreateTemp(tb.TempDir(), "wire-*")
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() { file.Close() })
	opts := durable.Options{ResidentBytes: 256 << 20, Backend: durable.BackendPortable}
	if _, err := durable.CreateFromPrimary(built, file, opts); err != nil {
		tb.Fatal(err)
	}
	collection, err := durable.Open(file, opts)
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() { collection.Close() })
	return collection
}

// insertWireShape stores the same documents through write batches of 64, in
// key order, which leaves far smaller leaves than a bulk load.
func insertWireShape(tb testing.TB, shape colwiretest.Shape, rows int) *durable.Table {
	tb.Helper()
	file, err := os.CreateTemp(tb.TempDir(), "wire-*")
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() { file.Close() })
	table, err := durable.Create(file, durable.Options{ResidentBytes: 256 << 20, Backend: durable.BackendPortable, MaxBatchDocuments: 64})
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() { table.Close() })
	spelled := colwiretest.Spelled(shape, rows, 7)
	for at := 0; at < rows; at += 64 {
		if err := table.Update(func(batch *durable.WriteBatch) error {
			for i := at; i < min(rows, at+64); i++ {
				key, doc := wireRow(i, spelled[i])
				if err := batch.Put([]byte(key), doc); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			tb.Fatal(err)
		}
	}
	return table
}

func wireRow(i int, row []string) (string, []byte) {
	key := fmt.Sprintf("k-%09d", i)
	doc := append([]byte(`{"id":"`+key), '"')
	for c, spelling := range row {
		if spelling != "" {
			doc = append(doc, `,"c`+strconv.Itoa(c)+`":`+spelling...)
		}
	}
	return key, append(doc, '}')
}

func buildWireShape(tb testing.TB, shape colwiretest.Shape, rows int) *store.Table {
	tb.Helper()
	builder, err := store.NewBuilder(store.Options{})
	if err != nil {
		tb.Fatal(err)
	}
	for i, row := range colwiretest.Spelled(shape, rows, 7) {
		key, doc := wireRow(i, row)
		if err := builder.Append([]byte(key), doc); err != nil {
			tb.Fatal(err)
		}
	}
	built, err := builder.Build()
	if err != nil {
		tb.Fatal(err)
	}
	return built
}

func wireSnapshot(tb testing.TB, table *durable.Table) *durable.Snapshot {
	tb.Helper()
	snapshot, err := table.Snapshot()
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() { snapshot.Close() })
	return snapshot
}

func wireShapeSQL(shape colwiretest.Shape) string {
	names := make([]string, shape.Cols)
	for c := range names {
		names[c] = "c" + strconv.Itoa(c)
	}
	return "SELECT " + strings.Join(names, ", ") + " FROM docs"
}

// sparseShape has optional columns, so most rows of a leaf differ in shape.
var sparseShape = colwiretest.Shape{Name: "sparse12", Cols: 12, Gen: func(rng *rand.Rand, row int) []string {
	out := make([]string, 12)
	for c := range out {
		if rng.Intn(2) == 0 {
			out[c] = strconv.Itoa(rng.Intn(1000))
		}
	}
	return out
}}

// discardColumns leaves only the cost of reading stored columns.
type discardColumns struct{}

func (discardColumns) AppendBlocks(int, []storeio.ColumnBlock, []int) error { return nil }
func (discardColumns) AppendSpellings([][]byte, []int) error                { return nil }
func (discardColumns) SplitShapes() bool                                    { return false }

// BenchmarkScanToWire is the shard's whole cost of a passthrough read, from
// stored leaves to reply bytes, in process CPU time per row: a complete scan
// and primary ranges of a few rows. "reply" is what a shard sends for them;
// "cursor" builds cells first, as other plans do. "cells" and "blocks" stop
// before the reply is encoded. The complete scan runs as a shard's SELECT does: cells
// from the whole-table source with the driver's worker count for its size.
func BenchmarkScanToWire(b *testing.B) { benchmarkScanToWire(b, openWireShape) }

// BenchmarkInsertedScanToWire is BenchmarkScanToWire on a table filled by
// ordinary writes.
func BenchmarkInsertedScanToWire(b *testing.B) { benchmarkScanToWire(b, insertWireShape) }

func benchmarkScanToWire(b *testing.B, fill func(testing.TB, colwiretest.Shape, int) *durable.Table) {
	for _, shape := range append(append([]colwiretest.Shape(nil), colwiretest.Shapes...), sparseShape) {
		snapshot := wireSnapshot(b, fill(b, shape, scanWireRows))
		statement, err := query.PrepareStatement(wireShapeSQL(shape))
		if err != nil {
			b.Fatal(err)
		}
		names := statement.Columns()
		for _, rows := range []int{1, 32, 256, 4096, scanWireRows} {
			span := query.NewFileRangeSource([]byte("k-000001000"), fmt.Appendf(nil, "k-%09d", 1000+rows), false)
			span.BindPrimaryOrder("/id")
			span.BindPrimaryPredicate("/id")
			source := query.FromFileRange(snapshot, &span)
			if rows == scanWireRows {
				source = query.FromFile(snapshot)
			}
			for _, wire := range []string{"cells", "cursor", "blocks", "reply"} {
				b.Run(fmt.Sprintf("%s/rows=%d/%s", shape.Name, rows, wire), func(b *testing.B) {
					workers := 1
					if rows == scanWireRows {
						workers = min(runtime.GOMAXPROCS(0), 8)
					}
					exec := query.Exec{Options: query.ExecOptions{Workers: workers}}
					defer exec.Release()
					var frame []byte
					run := func() {
						if wire == "blocks" {
							if served, err := statement.StreamColumns(&exec, source, nil, discardColumns{}); err != nil || !served {
								b.Fatal(served, err)
							}
							return
						}
						if wire == "reply" {
							sink := &sqlReadSink{dst: frame, names: names, limit: MaxReplicatedSQLResultBytes}
							served, err := statement.StreamColumns(&exec, source, nil, sink)
							if err != nil || !served || !sink.started {
								b.Fatal(served, err)
							}
							encoded, n := sink.w.finishRead(nil)
							if frame, err = finishSQLRead(encoded, n, nil, names, MaxReplicatedSQLResultBytes); err != nil {
								b.Fatal(err)
							}
							if exec.Stats.RowsScanned != uint64(rows) {
								b.Fatal(exec.Stats.RowsScanned)
							}
							return
						}
						cursor, err := statement.RunInto(&exec, source, nil)
						if err != nil {
							b.Fatal(err)
						}
						if exec.Result.RowCount != rows {
							b.Fatalf("rows = %d, want %d", exec.Result.RowCount, rows)
						}
						if wire == "cells" {
							return
						}
						if frame, err = encodeSQLReadCursorInto(frame, cursor, names, MaxReplicatedSQLResultBytes, nil); err != nil {
							b.Fatal(err)
						}
					}
					measureWire(b, rows, run)
					b.ReportMetric(float64(len(frame))/float64(rows), "B/row")
					b.ReportMetric(float64(exec.Stats.ProjectedRows)/float64(rows), "native/row")
				})
			}
		}
	}
}

// measureWire reports process CPU time per row. A small reply is repeated so
// every iteration covers thousands of rows.
func measureWire(b *testing.B, rows int, run func()) {
	repeat := max(1, 8192/max(rows, 1))
	for range 3 {
		run()
	}
	b.ReportAllocs()
	b.ResetTimer()
	start := benchstats.ProcessCPU()
	for range b.N * repeat {
		run()
	}
	b.ReportMetric(float64(benchstats.ProcessCPU()-start)/float64(b.N*repeat*max(rows, 1)), "cpu-ns/row")
}

// BenchmarkQueryToWire is the shard's whole cost, stored rows to reply bytes,
// of the plans that produce cells rather than stored columns.
func BenchmarkQueryToWire(b *testing.B) {
	table := openWireShape(b, colwiretest.Shapes[1], scanWireRows)
	snapshot := wireSnapshot(b, table)
	// Joined columns are produced from memory tables, as the driver does.
	joined := make([]query.NamedSnapshot, 2)
	for i, name := range []string{"docs", "other"} {
		memory, err := buildWireShape(b, colwiretest.Shapes[1+3*i], scanWireRows).Snapshot()
		if err != nil {
			b.Fatal(err)
		}
		joined[i] = query.NamedSnapshot{Name: name, Snapshot: memory}
	}
	const all = "SELECT c0, c1, c2, c3, c4, c5 FROM docs"
	for _, q := range []struct {
		name, sql string
		join      bool
	}{
		{"filter50", all + " WHERE c1 > 10000", false},
		{"filter1", all + " WHERE c1 > 19800", false},
		{"filter0.1", all + " WHERE c1 > 19980", false},
		{"expression", "SELECT c0, c1 + 1, c3 * 2, c2 FROM docs", false},
		{"join", "SELECT d.c0, d.c1, d.c3, o.c0, o.c1 FROM docs d JOIN other o ON d.id = o.id", true},
		{"sort", all + " ORDER BY c3", false},
		{"topk", all + " ORDER BY c3 LIMIT 100", false},
		{"group", "SELECT c1, COUNT(*), SUM(c3) FROM docs GROUP BY c1", false},
		{"aggregate", "SELECT COUNT(*), SUM(c3), MIN(c4) FROM docs", false},
	} {
		statement, err := query.PrepareStatement(q.sql)
		if err != nil {
			b.Fatal(q.name, err)
		}
		names := statement.Columns()
		source := query.FromFile(snapshot)
		if q.join {
			source = query.FromNamedSnapshots(joined, "docs")
		}
		for _, wire := range []string{"cells", "json", "columns"} {
			b.Run(q.name+"/"+wire, func(b *testing.B) {
				exec := query.Exec{Options: query.ExecOptions{Workers: 1}}
				defer exec.Release()
				var frame []byte
				stream := colwire.NewStreamWriter(len(names), colwire.StreamOptions{})
				rows := 0
				run := func() {
					cursor, err := statement.RunInto(&exec, source, nil)
					if err != nil {
						b.Fatal(err)
					}
					rows = exec.Result.RowCount
					switch wire {
					case "json":
						if frame, err = encodeSQLReadCursorInto(frame, cursor, names, 64<<20, nil); err != nil {
							b.Fatal(err)
						}
					case "columns":
						stream.Reset(len(names), frame[:0])
						if err := stream.AppendCursor(&cursor, nil); err != nil {
							b.Fatal(err)
						}
						frame = stream.Finish()
					}
				}
				run()
				measureWire(b, scanWireRows, run)
				b.ReportMetric(float64(len(frame))/float64(rows), "B/row")
				b.ReportMetric(float64(rows), "rows")
			})
		}
	}
}

// BenchmarkReplyEncode is everything the reply format costs an executed
// result: encoding it, and with "trip" also decoding it into cells.
func BenchmarkReplyEncode(b *testing.B) {
	for _, shape := range colwiretest.Shapes {
		snapshot := wireSnapshot(b, openWireShape(b, shape, 256))
		for _, rows := range []int{1, 32} {
			statement, err := query.PrepareStatement(wireShapeSQL(shape) + " LIMIT " + strconv.Itoa(rows))
			if err != nil {
				b.Fatal(err)
			}
			names := statement.Columns()
			var exec query.Exec
			first, err := statement.RunInto(&exec, query.FromFile(snapshot), nil)
			if err != nil {
				b.Fatal(err)
			}
			for _, lane := range []string{"encode", "trip"} {
				for _, wire := range []string{"json", "columns"} {
					b.Run(fmt.Sprintf("%s/%s/rows=%d/%s", shape.Name, lane, rows, wire), func(b *testing.B) {
						var workspace ResponseDecodeWorkspace
						var decoder colwire.Decoder
						parsed := make([]query.Cell, rows*shape.Cols)
						stream := colwire.NewStreamWriter(shape.Cols, colwire.StreamOptions{})
						var frame []byte
						run := func() {
							cursor := first
							var err error
							if wire == "json" {
								frame, err = encodeSQLReadCursorInto(frame, cursor, names, MaxReplicatedSQLResultBytes, nil)
							} else {
								stream.Reset(shape.Cols, frame[:0])
								err = stream.AppendCursor(&cursor, nil)
								frame = stream.Finish()
							}
							if err != nil {
								b.Fatal(err)
							}
							if lane == "encode" {
								return
							}
							if wire == "columns" {
								if _, err := decoder.Decode(frame); err != nil {
									b.Fatal(err)
								}
								for col := range shape.Cols {
									if _, err := decoder.Column(col); err != nil {
										b.Fatal(err)
									}
								}
								return
							}
							response, err := DecodeReplicatedSQLResponseInto(frame, &workspace)
							if err != nil {
								b.Fatal(err)
							}
							for r, row := range JSONRows(&response.Rows) {
								for c, cell := range row {
									if cell.Null {
										parsed[c*rows+r] = query.NullCell()
									} else if parsed[c*rows+r], err = query.ParseJSONCell(cell.Bytes); err != nil {
										b.Fatal(err)
									}
								}
							}
						}
						measureWire(b, rows, run)
						b.ReportMetric(float64(len(frame))/float64(rows), "B/row")
					})
				}
			}
			exec.Release()
		}
	}
}
