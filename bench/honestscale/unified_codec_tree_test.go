package honestscale

import (
	"bytes"
	"math"
	"testing"

	"github.com/thesyncim/vibedb/internal/codec"
)

func corpusToTreeCols(c *corpusTable) []codec.TreeColumn {
	var cols []codec.TreeColumn
	for _, ic := range c.ints {
		cols = append(cols, codec.TreeColumn{Kind: codec.TreeInt64, Ints: ic})
	}
	for _, fc := range c.floats {
		cols = append(cols, codec.TreeColumn{Kind: codec.TreeFloat64, Floats: fc})
	}
	for _, sc := range c.strs {
		cols = append(cols, codec.TreeColumn{Kind: codec.TreeBytes, Bytes: sc})
	}
	return cols
}

func makeTelemetryFloatsCorpus(rows int) *corpusTable {
	fin := make([]float64, rows)
	gpsLat := make([]float64, rows)
	gpsLon := make([]float64, rows)
	sensor := make([]float64, rows)
	sparse := make([]float64, rows)
	devID := make([]int64, rows)
	for i := range rows {
		devID[i] = int64(1 + (i % 64))
		fin[i] = math.Round(10000+float64((i*73)%50000)) / 100.0
		gpsLat[i] = math.Round(37_774929+float64((i%5000)-2500)) / 1_000_000.0
		gpsLon[i] = math.Round(-122_419416+float64((i%4000)-2000)) / 1_000_000.0
		sensor[i] = math.Round((21.5+math.Sin(float64(i)*0.01)*3.0)*1000) / 1000.0
		switch i {
		case 0:
			sparse[i] = math.Copysign(0, -1) // -0.0
		case 7:
			sparse[i] = math.Float64frombits(0x7ff8000000001234) // NaN payload
		case 19:
			sparse[i] = math.Inf(1)
		case 41:
			sparse[i] = math.Inf(-1)
		case 113:
			sparse[i] = math.SmallestNonzeroFloat64
		default:
			sparse[i] = math.Round(float64(1000+i%1000)) / 100.0
		}
	}
	return &corpusTable{
		name:   "telemetry_floats",
		rows:   rows,
		ints:   [][]int64{devID},
		floats: [][]float64{fin, gpsLat, gpsLon, sensor, sparse},
	}
}

func TestUnifiedCodecTreeBeatsGzipAllCorpora(t *testing.T) {
	rows := *honestRows
	if rows > 65536 {
		rows = 65536
	}
	corpora := []*corpusTable{
		makeWebAnalyticsCorpus(rows),
		makeStarSchemaCorpus(rows),
		makeAPILogsCorpus(rows),
		makeTelemetryFloatsCorpus(rows),
		makeIncompressibleCorpus(rows),
	}

	t.Logf("=== Unified CTR1+AFM1 Tree vs Raw / LZ4 / gzip / VPC2+VCC (%d rows/corpus) ===", rows)
	t.Logf("%-20s | %10s | %12s | %12s | %12s | %12s",
		"Corpus", "Raw (B)", "LZ4 (x)", "gzip (x)", "VPC2+VCC(x)", "CTR1 (x)")

	var lz4All, gzAll, vccAll, ctrAll []float64
	for _, c := range corpora {
		rawBytes := c.rawBytes()
		colRaw := c.columnRawBytes()
		lB := lz4Size(colRaw)
		gB := gzipSize(colRaw)
		_, vccB, err := cascadeAndVCCSize(c)
		if err != nil {
			t.Fatalf("%s cascade error: %v", c.name, err)
		}

		tCols := corpusToTreeCols(c)
		framed, st, err := codec.EncodeTreeInto(nil, tCols)
		if err != nil {
			t.Fatalf("%s EncodeTreeInto error: %v", c.name, err)
		}

		// Verify 100% bit-exact roundtrip parity on every column of every corpus!
		tf, err := codec.OpenTree(framed)
		if err != nil {
			t.Fatalf("%s OpenTree error: %v", c.name, err)
		}
		var dsc codec.TreeDecodeScratch
		var iBuf []int64
		var fBuf []float64
		var bBuf [][]byte
		var ar []byte
		for ci, tc := range tCols {
			switch tc.Kind {
			case codec.TreeInt64:
				iBuf, err = tf.DecodeColumnInt64Into(iBuf, ci, &dsc)
				if err != nil {
					t.Fatalf("%s col %d decode error: %v", c.name, ci, err)
				}
				for r := range rows {
					if iBuf[r] != tc.Ints[r] {
						t.Fatalf("%s col %d row %d int mismatch", c.name, ci, r)
					}
				}
			case codec.TreeFloat64:
				fBuf, err = tf.DecodeColumnFloat64Into(fBuf, ci, &dsc)
				if err != nil {
					t.Fatalf("%s col %d decode error: %v", c.name, ci, err)
				}
				for r := range rows {
					if math.Float64bits(fBuf[r]) != math.Float64bits(tc.Floats[r]) {
						t.Fatalf("%s col %d row %d float mismatch", c.name, ci, r)
					}
				}
			case codec.TreeBytes:
				bBuf, ar, err = tf.DecodeColumnBytesInto(bBuf, ar, ci, &dsc)
				if err != nil {
					t.Fatalf("%s col %d decode error: %v", c.name, ci, err)
				}
				for r := range rows {
					if !bytes.Equal(bBuf[r], tc.Bytes[r]) {
						t.Fatalf("%s col %d row %d bytes mismatch", c.name, ci, r)
					}
				}
			}
		}

		lr := float64(rawBytes) / float64(lB)
		gr := float64(rawBytes) / float64(gB)
		vcr := float64(rawBytes) / float64(vccB)
		cr := float64(rawBytes) / float64(len(framed))
		lz4All = append(lz4All, lr)
		gzAll = append(gzAll, gr)
		vccAll = append(vccAll, vcr)
		ctrAll = append(ctrAll, cr)
		t.Logf("%-20s | %10d | %6d(%4.2fx) | %6d(%4.2fx) | %6d(%4.2fx) | %6d(%4.2fx)",
			c.name, rawBytes, lB, lr, gB, gr, vccB, vcr, len(framed), cr)
		for _, cs := range st.Cols {
			t.Logf("    col %2d kind=%d strat=%2d raw=%7d enc=%7d (%.2fx)",
				cs.Index, cs.Kind, cs.Strategy, cs.RawBytes, cs.EncBytes, float64(cs.RawBytes)/float64(max(1, cs.EncBytes)))
		}
		if len(framed) >= gB {
			t.Errorf("%s: CTR1 (%d B, %.2fx) did not beat gzip (%d B, %.2fx)", c.name, len(framed), cr, gB, gr)
		}
		if len(framed) >= lB {
			t.Errorf("%s: CTR1 (%d B, %.2fx) did not beat LZ4 (%d B, %.2fx)", c.name, len(framed), cr, lB, lr)
		}
	}

	geoMean := func(xs []float64) float64 {
		sum := 0.0
		for _, x := range xs {
			sum += math.Log(x)
		}
		return math.Exp(sum / float64(len(xs)))
	}
	t.Logf("GEO-MEAN (all 5, incl. uuid_hex_ctrl): LZ4=%.2fx | gzip=%.2fx | VPC2+VCC=%.2fx | CTR1=%.2fx",
		geoMean(lz4All), geoMean(gzAll), geoMean(vccAll), geoMean(ctrAll))
	t.Logf("GEO-MEAN (4 compressible corpora)     : LZ4=%.2fx | gzip=%.2fx | VPC2+VCC=%.2fx | CTR1=%.2fx",
		geoMean(lz4All[:4]), geoMean(gzAll[:4]), geoMean(vccAll[:4]), geoMean(ctrAll[:4]))
	if gm := geoMean(ctrAll); gm < 6.0 {
		t.Errorf("CTR1 geo-mean=%.2fx below 6.00x target", gm)
	}
}

func TestUnifiedTableCodecNeverWorseThanCTR1OrXCR1(t *testing.T) {
	rows := *honestRows
	if rows > 65536 {
		rows = 65536
	}
	corpora := []*corpusTable{
		makeWebAnalyticsCorpus(rows),
		makeStarSchemaCorpus(rows),
		makeAPILogsCorpus(rows),
		makeTelemetryFloatsCorpus(rows),
		makeIncompressibleCorpus(rows),
	}
	var sc codec.UnifiedTableScratch
	var dec codec.UnifiedDecoded
	for _, c := range corpora {
		var uCols []codec.UnifiedColumn
		for _, ic := range c.ints {
			uCols = append(uCols, codec.UnifiedColumn{Kind: codec.UnifiedInt64, Ints: ic})
		}
		for _, fc := range c.floats {
			uCols = append(uCols, codec.UnifiedColumn{Kind: codec.UnifiedFloat64, Floats: fc})
		}
		for _, bc := range c.strs {
			uCols = append(uCols, codec.UnifiedColumn{Kind: codec.UnifiedBytes, Bytes: bc})
		}
		frame, st, err := codec.EncodeUnifiedTableInto(nil, uCols, &sc)
		if err != nil {
			t.Fatalf("%s UCT1 encode: %v", c.name, err)
		}
		if st.CTR1Bytes > 0 && st.EncBytes > st.CTR1Bytes+24 {
			t.Errorf("%s UCT1 (%d) worse than CTR1 (%d)+24", c.name, st.EncBytes, st.CTR1Bytes)
		}
		if st.XCR1Bytes > 0 && st.EncBytes > st.XCR1Bytes+24 {
			t.Errorf("%s UCT1 (%d) worse than XCR1 (%d)+24", c.name, st.EncBytes, st.XCR1Bytes)
		}
		if err := codec.DecodeUnifiedTableInto(&dec, frame, &sc); err != nil {
			t.Fatalf("%s UCT1 decode: %v", c.name, err)
		}
		if a := testing.AllocsPerRun(10, func() {
			if e := codec.DecodeUnifiedTableInto(&dec, frame, &sc); e != nil {
				panic(e)
			}
		}); a != 0 {
			t.Errorf("%s UCT1 warm decode allocated %.2f allocs/run, want 0", c.name, a)
		}
		t.Logf("%-20s | backend=%d | raw=%7d | ctr1=%7d | xcr1=%7d | uct1=%7d (%.2fx)",
			c.name, st.Backend, c.rawBytes(), st.CTR1Bytes, st.XCR1Bytes, st.EncBytes, float64(c.rawBytes())/float64(st.EncBytes))
	}
}
