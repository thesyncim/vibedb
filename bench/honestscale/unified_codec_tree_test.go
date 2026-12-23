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

func TestUnifiedCodecTreeBeatsGzipAllCorpora(t *testing.T) {
	rows := *honestRows
	if rows > 65536 {
		rows = 65536
	}
	corpora := []*corpusTable{
		makeWebAnalyticsCorpus(rows),
		makeStarSchemaCorpus(rows),
		makeAPILogsCorpus(rows),
		makeIncompressibleCorpus(rows),
	}

	t.Logf("=== Unified CTR1 Tree vs Raw / LZ4 / gzip / VPC2+VCC (%d rows/corpus) ===", rows)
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
	}

	geoMean := func(xs []float64) float64 {
		sum := 0.0
		for _, x := range xs {
			sum += math.Log(x)
		}
		return math.Exp(sum / float64(len(xs)))
	}
	t.Logf("GEO-MEAN (all 4, incl. uuid_hex_ctrl): LZ4=%.2fx | gzip=%.2fx | VPC2+VCC=%.2fx | CTR1=%.2fx",
		geoMean(lz4All), geoMean(gzAll), geoMean(vccAll), geoMean(ctrAll))
	t.Logf("GEO-MEAN (3 compressible corpora)     : LZ4=%.2fx | gzip=%.2fx | VPC2+VCC=%.2fx | CTR1=%.2fx",
		geoMean(lz4All[:3]), geoMean(gzAll[:3]), geoMean(vccAll[:3]), geoMean(ctrAll[:3]))
	if gm := geoMean(ctrAll); gm < 6.0 {
		t.Errorf("CTR1 geo-mean=%.2fx below 6.00x target", gm)
	}
}
