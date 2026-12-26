package driver

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math/rand/v2"
	"runtime/debug"
	"testing"

	"github.com/thesyncim/vibedb/internal/storeio"
)

func BenchmarkLane32BJSONPatchWide(b *testing.B) {
	var docBuf bytes.Buffer
	docBuf.WriteByte('{')
	for i := range 32 {
		if i > 0 {
			docBuf.WriteByte(',')
		}
		fmt.Fprintf(&docBuf, `"col_%02d":%d`, i, i)
	}
	docBuf.WriteByte('}')
	doc := docBuf.Bytes()

	patches := make([]jsonObjectPatch, 24)
	for i := range 20 {
		patches[i] = jsonObjectPatch{
			column: fmt.Sprintf("col_%02d", i),
			value:  []byte(fmt.Sprintf("%d", i+1000)),
		}
	}
	for i := 20; i < 24; i++ {
		patches[i] = jsonObjectPatch{
			column: fmt.Sprintf("new_%02d", i),
			value:  []byte(`"added"`),
		}
	}
	dst := make([]byte, 0, len(doc)+256)

	b.ReportAllocs()
	for b.Loop() {
		out, err := patchJSONObjectInto(dst[:0], doc, patches, 64*1024)
		if err != nil || len(out) == 0 {
			b.Fatalf("err=%v", err)
		}
	}
}

func BenchmarkLane32BJSONPatchSmall(b *testing.B) {
	doc := []byte(`{"id":42,"status":"pending","qty":1,"owner":"alice","region":"us-east-1","tier":"gold"}`)
	patches := []jsonObjectPatch{
		{column: "status", value: []byte(`"shipped"`)},
		{column: "qty", value: []byte(`99`)},
		{column: "note", value: []byte(`"express"`)},
	}
	dst := make([]byte, 0, 256)

	b.ReportAllocs()
	for b.Loop() {
		out, err := patchJSONObjectInto(dst[:0], doc, patches, 64*1024)
		if err != nil || len(out) == 0 {
			b.Fatalf("err=%v", err)
		}
	}
}

func BenchmarkLane32BIngestSortInMem(b *testing.B) {
	const n = 20_000
	keys := make([][16]byte, n)
	r := rand.New(rand.NewPCG(42, 7))
	for i := range n {
		binary.BigEndian.PutUint64(keys[i][:8], r.Uint64()%100_000)
		binary.BigEndian.PutUint64(keys[i][8:], uint64(i))
	}
	pay := []byte("0123456789abcdef0123456789abcdef")

	var s ingestSorter
	old := ingestSortRunLimit
	ingestSortRunLimit = 1 << 30
	defer func() {
		ingestSortRunLimit = old
		s.close()
	}()

	b.ReportAllocs()
	for b.Loop() {
		s.reset(0)
		for i := range n {
			if err := s.add(keys[i][:], pay); err != nil {
				b.Fatal(err)
			}
		}
		if err := s.finish(); err != nil {
			b.Fatal(err)
		}
		for {
			_, _, ok, err := s.next()
			if err != nil {
				b.Fatal(err)
			}
			if !ok {
				break
			}
		}
	}
}

func BenchmarkLane32BIngestSortSpill(b *testing.B) {
	const n = 10_000
	keys := make([][16]byte, n)
	r := rand.New(rand.NewPCG(99, 13))
	for i := range n {
		binary.BigEndian.PutUint64(keys[i][:8], r.Uint64()%50_000)
		binary.BigEndian.PutUint64(keys[i][8:], uint64(i))
	}
	pay := []byte("0123456789abcdef")

	var s ingestSorter
	old := ingestSortRunLimit
	ingestSortRunLimit = 64 << 10
	defer func() {
		ingestSortRunLimit = old
		s.close()
	}()

	b.ReportAllocs()
	for b.Loop() {
		s.reset(0)
		for i := range n {
			if err := s.add(keys[i][:], pay); err != nil {
				b.Fatal(err)
			}
		}
		if err := s.finish(); err != nil {
			b.Fatal(err)
		}
		for {
			_, _, ok, err := s.next()
			if err != nil {
				b.Fatal(err)
			}
			if !ok {
				break
			}
		}
	}
}

func BenchmarkLane32BCopyExportDirectLeaf(b *testing.B) {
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

	for _, fm := range []struct {
		name string
		fmt  CopyExportFormat
	}{
		{"Text", CopyExportText},
		{"CSV", CopyExportCSV},
		{"Binary", CopyExportBinary},
	} {
		b.Run(fm.name, func(b *testing.B) {
			opts := CopyExportOptions{Format: fm.fmt, Delim: '\t', Quote: '"', Escape: '"', NullStr: `\N`}
			if fm.fmt == CopyExportCSV {
				opts.Delim = ','
				opts.NullStr = ""
			}
			sc := copyExportScratchPool.Get().(*copyExportScratch)
			sc.ensureCols(len(cols))
			defer releaseCopyExportScratch(sc)
			exp := copyDirectEmitter{
				cols:       cols,
				opts:       opts,
				sc:         sc,
				flushFrame: func([]byte) error { return nil },
				frame:      sc.frame[:CopyExportFrameHeader],
			}
			b.ReportAllocs()
			for b.Loop() {
				exp.frame = exp.frame[:CopyExportFrameHeader]
				exp.rows = 0
				if err := exp.emitLeaf(rows, blocks); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkLane32BResolveCopyExportCols(b *testing.B) {
	makeMeta := func(n int) *tableMeta {
		fields := make([]schemaFieldMeta, n)
		for i := range n {
			fields[i] = schemaFieldMeta{
				Path:    fmt.Sprintf("/col_%02d", i),
				SQLType: "BIGINT",
			}
		}
		return &tableMeta{Schema: &schemaMeta{Fields: fields}}
	}
	for _, n := range []int{12, 48} {
		meta := makeMeta(n)
		req := make([]string, n)
		for i := range n {
			req[i] = fmt.Sprintf("COL_%02d", n-1-i)
		}
		b.Run(fmt.Sprintf("cols=%d", n), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				cols, paths, ok := resolveCopyExportCols(meta, req)
				if !ok || len(cols) != n || len(paths) != n {
					b.Fatal("resolve failed")
				}
			}
		})
	}
}

func BenchmarkLane32BCopySlabRadixSort(b *testing.B) {
	const n = 4096
	keys := make([]int64, n)
	r := rand.New(rand.NewPCG(7, 19))
	for i := range n {
		keys[i] = int64(r.Uint64())
	}
	var slab txCopyBulkSlab
	idx := make([]uint32, n)

	b.ReportAllocs()
	for b.Loop() {
		for i := range n {
			idx[i] = uint32(i)
		}
		slab.radixSortInt64Slice(idx, keys)
	}
}

func TestLane32BJSONPatchWideCorrectnessAndZeroAllocs(t *testing.T) {
	var docBuf bytes.Buffer
	docBuf.WriteByte('{')
	for i := range 32 {
		if i > 0 {
			docBuf.WriteByte(',')
		}
		fmt.Fprintf(&docBuf, `"col_%02d":%d`, i, i)
	}
	// Add a duplicate key and an escaped key to verify last-occurrence-wins.
	docBuf.WriteString(`,"col_00":999,"\u0063ol_01":888}`)
	doc := docBuf.Bytes()

	patches := make([]jsonObjectPatch, 24)
	for i := range 18 {
		patches[i] = jsonObjectPatch{
			column: fmt.Sprintf("col_%02d", i),
			value:  []byte(fmt.Sprintf("%d", i+1000)),
		}
	}
	// Duplicate patch for col_00 (last wins).
	patches[18] = jsonObjectPatch{column: "col_00", value: []byte(`4242`)}
	patches[19] = jsonObjectPatch{column: "new_a", value: []byte(`"x"`)}
	patches[20] = jsonObjectPatch{column: "new_b", value: []byte(`"y"`)}
	patches[21] = jsonObjectPatch{column: "new_a", value: []byte(`"z"`)} // shadow earlier new_a
	patches[22] = jsonObjectPatch{column: "new_c", value: []byte(`true`)}
	patches[23] = jsonObjectPatch{column: "new_d", value: []byte(`null`)}

	dst := make([]byte, 0, len(doc)+256)
	out, err := patchJSONObjectInto(dst[:0], doc, patches, 64*1024)
	if err != nil {
		t.Fatal(err)
	}
	got := string(out)
	for _, want := range []string{
		`"col_00":0`,    // earlier occurrence preserved
		`"col_00":4242`, // final occurrence replaced by last patch
		`"\u0063ol_01":1001`,
		`"col_17":1017`,
		`"new_a":"z"`,
		`"new_b":"y"`,
		`"new_c":true`,
		`"new_d":null`,
	} {
		if !bytes.Contains(out, []byte(want)) {
			t.Fatalf("missing %s in output %s", want, got)
		}
	}
	if bytes.Contains(out, []byte(`"new_a":"x"`)) {
		t.Fatalf("shadowed patch leaked into output %s", got)
	}

	raceOn := false
	if bi, ok := debug.ReadBuildInfo(); ok {
		for _, s := range bi.Settings {
			if s.Key == "-race" && s.Value == "true" {
				raceOn = true
				break
			}
		}
	}
	if !raceOn {
		allocs := testing.AllocsPerRun(50, func() {
			res, e := patchJSONObjectInto(dst[:0], doc, patches, 64*1024)
			if e != nil || len(res) == 0 {
				t.Fatalf("e=%v", e)
			}
		})
		if allocs != 0 {
			t.Fatalf("wide patchJSONObjectInto warm allocs=%v, want 0", allocs)
		}
	}
}

func BenchmarkLane32BMemoryPAXRebuild(b *testing.B) {
	s := NewMemorySession()
	defer s.Close()
	rng := rand.New(rand.NewPCG(11, 22))
	tbl := populateMemoryBenchTable(b, s, "pax_bench", 4096, rng)
	exec := NewMemoryFastExecutor(0)
	defer exec.Close()

	var gen uint64
	b.ReportAllocs()
	for b.Loop() {
		gen++
		if _, err := exec.EnsurePAXSnapshot(tbl, gen); err != nil {
			b.Fatal(err)
		}
	}
}
