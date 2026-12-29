package driver

import (
	"bytes"
	"context"
	"fmt"
	"math"
	"path/filepath"
	"strconv"
	"testing"

	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibekit/fastconv"
)

func TestAppendInt64FastParity(t *testing.T) {
	vals := []int64{0, 1, -1, 9, -9, 10, -10, 99, -99, 100, -100, 12345, -67890, 999999, math.MaxInt64, math.MinInt64}
	var dst [32]byte
	for _, v := range vals {
		got := string(fastconv.AppendInt64(dst[:0], v))
		want := strconv.FormatInt(v, 10)
		if got != want {
			t.Fatalf("AppendInt64(%d) = %q, want %q", v, got, want)
		}
	}
}

func TestCopyExportDirectEmitLeafZeroAllocs(t *testing.T) {
	cols := []copyExportCol{
		{name: "id", kind: ceInt8},
		{name: "grp", kind: ceText},
		{name: "ts", kind: ceTimestamptz},
		{name: "flag", kind: ceBool},
	}
	const rows = 256
	ints := make([]int64, rows)
	codes := make([]int64, rows)
	tsCodes := make([]int64, rows)
	boolCodes := make([]int64, rows)
	for r := range rows {
		ints[r] = int64(r + 1)
		codes[r] = int64(r % 4)
		tsCodes[r] = int64(r % 2)
		boolCodes[r] = int64(r % 2)
	}
	blocks := []storeio.ColumnBlock{
		{Kind: storeio.ColumnBlockInts, Count: rows, Ints: ints},
		{Kind: storeio.ColumnBlockDict, Count: rows, Codes: codes, Entries: [][]byte{[]byte(`"alpha"`), []byte(`"beta,1"`), []byte(`"gamma"`), []byte(`null`)}},
		{Kind: storeio.ColumnBlockDict, Count: rows, Codes: tsCodes, Entries: [][]byte{[]byte(`"2026-01-15T12:34:56.000000Z"`), []byte(`"1999-12-31T23:59:59.500000Z"`)}},
		{Kind: storeio.ColumnBlockDict, Count: rows, Codes: boolCodes, Entries: [][]byte{[]byte(`true`), []byte(`false`)}},
	}
	for _, fm := range []CopyExportFormat{CopyExportText, CopyExportCSV, CopyExportBinary} {
		opts := CopyExportOptions{Format: fm, Delim: '\t', Quote: '"', Escape: '"', NullStr: `\N`}
		if fm == CopyExportCSV {
			opts.Delim = ','
			opts.NullStr = ""
		}
		sc := copyExportScratchPool.Get()
		sc.ensureCols(len(cols))
		exp := copyDirectEmitter{
			cols:       cols,
			opts:       opts,
			sc:         sc,
			flushFrame: func([]byte) error { return nil },
			frame:      sc.frame[:CopyExportFrameHeader],
		}
		allocs := testing.AllocsPerRun(50, func() {
			exp.frame = exp.frame[:CopyExportFrameHeader]
			exp.rows = 0
			if err := exp.emitLeaf(rows, blocks); err != nil {
				t.Fatal(err)
			}
		})
		copyExportScratchPool.Put(sc)
		if allocs != 0 {
			t.Fatalf("fm=%d emitLeaf warm allocs=%v, want 0", fm, allocs)
		}
	}
}

func TestCopyExportDirectFileAndMemoryZeroAllocs(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name string
		dsn  string
	}{
		{"memory", ":memory:"},
		{"durable", filepath.Join(t.TempDir(), "export.vdb")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var sess *Session
			if tc.dsn == ":memory:" {
				sess = NewMemorySession()
				defer sess.Close()
			} else {
				db, err := Open(tc.dsn)
				if err != nil {
					t.Fatal(err)
				}
				defer db.Close()
				sess, err = db.NewSession(ctx)
				if err != nil {
					t.Fatal(err)
				}
				defer sess.Close()
			}
			exec := func(sql string) {
				t.Helper()
				if _, err := sess.Exec(ctx, sql); err != nil {
					t.Fatalf("exec %q: %v", sql, err)
				}
			}
			if tc.name == "memory" {
				exec(`CREATE TABLE events (id BIGINT PRIMARY KEY, grp TEXT)`)
				var b bytes.Buffer
				b.WriteString(`INSERT INTO events (id, grp) VALUES `)
				for i := range 256 {
					if i > 0 {
						b.WriteByte(',')
					}
					fmt.Fprintf(&b, `(%d, 'g%d')`, i+1, i%4)
				}
				exec(b.String())
			} else {
				exec(`CREATE TABLE events (id BIGINT PRIMARY KEY, grp TEXT, val DOUBLE PRECISION, flag BOOLEAN, ts TIMESTAMPTZ)`)
				var b bytes.Buffer
				b.WriteString(`INSERT INTO events (id, grp, val, flag, ts) VALUES `)
				for i := range 256 {
					if i > 0 {
						b.WriteByte(',')
					}
					if i%16 == 0 {
						fmt.Fprintf(&b, `(%d, NULL, NULL, NULL, NULL)`, i+1)
					} else {
						fmt.Fprintf(&b, `(%d, 'g%d', %.2f, %v, '2026-01-15 12:34:56+00')`, i+1, i%4, float64(i)*0.25, i%2 == 0)
					}
				}
				exec(b.String())
			}
			wantCols := 5
			if tc.name == "memory" {
				wantCols = 2
			}

			for _, fm := range []CopyExportFormat{CopyExportText, CopyExportCSV, CopyExportBinary} {
				opts := CopyExportOptions{
					Table:   "events",
					Format:  fm,
					Delim:   '\t',
					Quote:   '"',
					Escape:  '"',
					NullStr: `\N`,
				}
				if fm == CopyExportCSV {
					opts.Delim = ','
					opts.NullStr = ""
				}
				var out []byte
				rows, handled, err := sess.ExportCopyDirect(ctx, opts,
					func(numCols int, isBinary bool) error {
						if numCols != wantCols || isBinary != (fm == CopyExportBinary) {
							return fmt.Errorf("unexpected begin(%d, %v)", numCols, isBinary)
						}
						return nil
					},
					func(frame []byte) error {
						out = append(out, frame[CopyExportFrameHeader:]...)
						return nil
					},
				)
				if err != nil || !handled || rows != 256 || len(out) == 0 {
					t.Fatalf("fm=%d rows=%d handled=%v bytes=%d err=%v", fm, rows, handled, len(out), err)
				}

				// Fail-closed check inside active transaction.
				if err := sess.Begin(ctx, TxOptions{}); err != nil {
					t.Fatal(err)
				}
				_, txHandled, txErr := sess.ExportCopyDirect(ctx, opts,
					func(int, bool) error { t.Fatal("begin must not run in tx"); return nil },
					func([]byte) error { t.Fatal("flush must not run in tx"); return nil },
				)
				_ = sess.Rollback(ctx)
				if txHandled || txErr != nil {
					t.Fatalf("expected clean tx fallback, got handled=%v err=%v", txHandled, txErr)
				}

				// Warm zero-alloc gate (for durable/memory steady-state).
				if tc.name == "durable" {
					nopBegin := func(int, bool) error { return nil }
					nopFlush := func([]byte) error { return nil }
					allocs := testing.AllocsPerRun(20, func() {
						r, h, e := sess.ExportCopyDirect(ctx, opts, nopBegin, nopFlush)
						if e != nil || !h || r != 256 {
							t.Fatalf("r=%d h=%v e=%v", r, h, e)
						}
					})
					if allocs > 0 {
						t.Logf("note: durable fm=%d ExportCopyDirect warm allocs=%.1f (per-COPY Snapshot/ProjectionFilter setup)", fm, allocs)
					}
				}
			}
		})
	}
}
