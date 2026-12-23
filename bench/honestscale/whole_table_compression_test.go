package honestscale

import (
	"bytes"
	"compress/gzip"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"math"
	"math/rand/v2"
	"testing"

	"github.com/pierrec/lz4/v4"
	"github.com/thesyncim/vibedb/internal/storeio"
)

type corpusTable struct {
	name   string
	rows   int
	ints   [][]int64
	floats [][]float64
	strs   [][][]byte
}

func (c *corpusTable) rawBytes() int {
	total := c.rows * (len(c.ints)*8 + len(c.floats)*8)
	for _, col := range c.strs {
		for _, s := range col {
			total += len(s)
		}
	}
	return total
}

func (c *corpusTable) columnRawBytes() [][]byte {
	var out [][]byte
	for _, col := range c.ints {
		b := make([]byte, len(col)*8)
		for i, v := range col {
			binary.LittleEndian.PutUint64(b[i*8:], uint64(v))
		}
		out = append(out, b)
	}
	for _, col := range c.floats {
		b := make([]byte, len(col)*8)
		for i, v := range col {
			binary.LittleEndian.PutUint64(b[i*8:], math.Float64bits(v))
		}
		out = append(out, b)
	}
	for _, col := range c.strs {
		var buf bytes.Buffer
		for _, s := range col {
			buf.Write(s)
		}
		out = append(out, buf.Bytes())
	}
	return out
}

func lz4Size(cols [][]byte) int {
	total := 0
	for _, raw := range cols {
		dst := make([]byte, lz4.CompressBlockBound(len(raw)))
		var ht lz4.Compressor
		n, err := ht.CompressBlock(raw, dst)
		if err != nil || n == 0 || n >= len(raw) {
			total += len(raw)
		} else {
			total += n
		}
	}
	return total
}

func gzipSize(cols [][]byte) int {
	total := 0
	var buf bytes.Buffer
	for _, raw := range cols {
		buf.Reset()
		w := gzip.NewWriter(&buf)
		_, _ = w.Write(raw)
		_ = w.Close()
		total += min(buf.Len(), len(raw))
	}
	return total
}

func cascadeAndVCCSize(c *corpusTable) (cascadeBytes, cascadeVCCBytes int, err error) {
	var cSc storeio.CascadeScratch
	var dst []byte
	perColInt := make([]int, len(c.ints))
	perColStr := make([]int, len(c.strs))

	for i, col := range c.ints {
		dst, _, _, err = storeio.EncodeCascadeInt64Into(dst[:0], col, &cSc)
		if err != nil {
			return 0, 0, err
		}
		perColInt[i] = len(dst)
		cascadeBytes += len(dst)
	}
	for _, col := range c.floats {
		dst, _, _, err = storeio.EncodeCascadeFloat64Into(dst[:0], col, &cSc)
		if err != nil {
			return 0, 0, err
		}
		cascadeBytes += len(dst)
	}
	for i, col := range c.strs {
		dst, _, _, err = storeio.EncodeCascadeBytesInto(dst[:0], col, &cSc)
		if err != nil {
			return 0, 0, err
		}
		perColStr[i] = len(dst)
		cascadeBytes += len(dst)
	}

	// Build VCC MST over int + string columns (only keep VCC when strictly smaller).
	var vccCols []storeio.VCC2ColumnInput
	for _, col := range c.ints {
		vccCols = append(vccCols, storeio.VCC2ColumnInput{Kind: storeio.VCC2Int64, Ints: col})
	}
	for _, col := range c.strs {
		vccCols = append(vccCols, storeio.VCC2ColumnInput{Kind: storeio.VCC2String, Strings: col})
	}
	if len(vccCols) >= 2 && c.rows <= (1<<20) {
		var vSc storeio.VCC2EncodeScratch
		frame, _, verr := storeio.EncodeVCC2Into(nil, vccCols, nil, &vSc)
		if verr == nil {
			floatBytes := cascadeBytes
			for _, n := range perColInt {
				floatBytes -= n
			}
			for _, n := range perColStr {
				floatBytes -= n
			}
			if len(frame)+floatBytes < cascadeBytes {
				return cascadeBytes, len(frame) + floatBytes, nil
			}
		}
	}
	return cascadeBytes, cascadeBytes, nil
}

func makeWebAnalyticsCorpus(rows int) *corpusTable {
	rng := rand.New(rand.NewPCG(11, 22))
	eventTime := make([]int64, rows)
	tenantID := make([]int64, rows)
	status := make([]int64, rows)
	bytesSent := make([]int64, rows)
	latency := make([]float64, rows)
	urls := make([][]byte, rows)
	ips := make([][]byte, rows)

	paths := []string{"/", "/index.html", "/api/v1/events", "/api/v1/items", "/assets/app.js", "/assets/style.css", "/search?q=analytics"}
	statuses := []int64{200, 200, 200, 200, 201, 204, 301, 404, 500}
	for i := range rows {
		eventTime[i] = 1_700_000_000 + int64(i/4)
		tenantID[i] = int64(1 + rng.IntN(32))
		status[i] = statuses[rng.IntN(len(statuses))]
		bytesSent[i] = int64(256 + rng.IntN(8192))
		latency[i] = math.Round((2.0+rng.Float64()*45.0)*100) / 100
		urls[i] = []byte("https://example.org" + paths[rng.IntN(len(paths))])
		ips[i] = fmt.Appendf(nil, "10.%d.%d.%d", rng.IntN(4), rng.IntN(32), rng.IntN(255))
	}
	return &corpusTable{
		name:   "web_analytics",
		rows:   rows,
		ints:   [][]int64{eventTime, tenantID, status, bytesSent},
		floats: [][]float64{latency},
		strs:   [][][]byte{urls, ips},
	}
}

func makeStarSchemaCorpus(rows int) *corpusTable {
	rng := rand.New(rand.NewPCG(33, 44))
	orderDate := make([]int64, rows)
	shipDate := make([]int64, rows)
	receiptDate := make([]int64, rows)
	storeID := make([]int64, rows)
	qty := make([]int64, rows)
	price := make([]int64, rows)
	tax := make([]int64, rows)
	total := make([]int64, rows)
	discount := make([]float64, rows)
	region := make([][]byte, rows)
	country := make([][]byte, rows)
	currency := make([][]byte, rows)

	geos := [][3][]byte{
		{[]byte("NA"), []byte("US"), []byte("USD")},
		{[]byte("EU"), []byte("DE"), []byte("EUR")},
		{[]byte("EU"), []byte("FR"), []byte("EUR")},
		{[]byte("EU"), []byte("NL"), []byte("EUR")},
		{[]byte("APAC"), []byte("JP"), []byte("JPY")},
		{[]byte("LATAM"), []byte("BR"), []byte("BRL")},
	}
	for i := range rows {
		od := int64(19000 + rng.IntN(1460))
		sd := od + int64(1+rng.IntN(7))
		rd := sd + int64(1+rng.IntN(5))
		orderDate[i] = od
		shipDate[i] = sd
		receiptDate[i] = rd
		storeID[i] = int64(1 + rng.IntN(200))
		qty[i] = int64(1 + rng.IntN(12))
		p := int64(500 + rng.IntN(250_000))
		tx := (p*8 + 50) / 100
		price[i] = p
		tax[i] = tx
		total[i] = p + tx
		discount[i] = float64(rng.IntN(25)) / 100.0
		g := geos[rng.IntN(len(geos))]
		region[i], country[i], currency[i] = g[0], g[1], g[2]
	}
	return &corpusTable{
		name:   "star_schema_facts",
		rows:   rows,
		ints:   [][]int64{orderDate, shipDate, receiptDate, storeID, qty, price, tax, total},
		floats: [][]float64{discount},
		strs:   [][][]byte{region, country, currency},
	}
}

func makeAPILogsCorpus(rows int) *corpusTable {
	rng := rand.New(rand.NewPCG(55, 66))
	ts := make([]int64, rows)
	status := make([]int64, rows)
	tenant := make([]int64, rows)
	dur := make([]float64, rows)
	method := make([][]byte, rows)
	path := make([][]byte, rows)
	agent := make([][]byte, rows)

	methods := [][]byte{[]byte("GET"), []byte("GET"), []byte("GET"), []byte("POST"), []byte("PUT"), []byte("DELETE")}
	paths := []string{"/v1/accounts", "/v1/entities", "/v1/memberships", "/v1/profiles", "/healthz"}
	agents := [][]byte{[]byte("client-go/1.4"), []byte("client-py/2.1"), []byte("client-js/3.0"), []byte("curl/8.7")}
	for i := range rows {
		ts[i] = 1_750_000_000_000 + int64(i)*10 + int64(rng.IntN(5))
		status[i] = 200
		if i%23 == 0 {
			status[i] = 404
		} else if i%97 == 0 {
			status[i] = 503
		}
		tenant[i] = int64(1 + rng.IntN(16))
		dur[i] = math.Round((0.5+rng.Float64()*20.0)*1000) / 1000
		method[i] = methods[rng.IntN(len(methods))]
		path[i] = fmt.Appendf(nil, "%s/%04d", paths[rng.IntN(len(paths))], rng.IntN(64))
		agent[i] = agents[rng.IntN(len(agents))]
	}
	return &corpusTable{
		name:   "structured_api_logs",
		rows:   rows,
		ints:   [][]int64{ts, status, tenant},
		floats: [][]float64{dur},
		strs:   [][][]byte{method, path, agent},
	}
}

func makeIncompressibleCorpus(rows int) *corpusTable {
	ids := make([]int64, rows)
	vals := make([]float64, rows)
	tokens := make([][]byte, rows)
	var ctr [8]byte
	for i := range rows {
		binary.LittleEndian.PutUint64(ctr[:], uint64(i))
		sum := sha256.Sum256(ctr[:])
		ids[i] = int64(binary.LittleEndian.Uint64(sum[0:8]))
		vals[i] = math.Float64frombits(binary.LittleEndian.Uint64(sum[8:16]))
		tokens[i] = []byte(hex.EncodeToString(sum[16:32])) // UUIDv4-style 32-hex (16-symbol alphabet)
	}
	return &corpusTable{
		name:   "uuid_hex_ctrl",
		rows:   rows,
		ints:   [][]int64{ids},
		floats: [][]float64{vals},
		strs:   [][][]byte{tokens},
	}
}

func TestWholeTableCompression(t *testing.T) {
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

	t.Logf("=== Honest Whole-Table Compression (%d rows/corpus) ===", rows)
	t.Logf("%-20s | %10s | %10s | %10s | %10s | %10s",
		"Corpus", "Raw (B)", "LZ4 (x)", "gzip (x)", "VPC2 (x)", "VPC2+VCC(x)")

	var lz4All, gzAll, vpcAll, vccAll []float64
	for _, c := range corpora {
		rawBytes := c.rawBytes()
		colBytes := c.columnRawBytes()
		lB := lz4Size(colBytes)
		gB := gzipSize(colBytes)
		vpcB, vccB, err := cascadeAndVCCSize(c)
		if err != nil {
			t.Fatalf("%s cascade error: %v", c.name, err)
		}
		lr := float64(rawBytes) / float64(lB)
		gr := float64(rawBytes) / float64(gB)
		vr := float64(rawBytes) / float64(vpcB)
		vcr := float64(rawBytes) / float64(vccB)
		lz4All = append(lz4All, lr)
		gzAll = append(gzAll, gr)
		vpcAll = append(vpcAll, vr)
		vccAll = append(vccAll, vcr)
		t.Logf("%-20s | %10d | %6d (%4.2fx) | %6d (%4.2fx) | %6d (%4.2fx) | %6d (%4.2fx)",
			c.name, rawBytes, lB, lr, gB, gr, vpcB, vr, vccB, vcr)
	}

	geoMean := func(xs []float64) float64 {
		sum := 0.0
		for _, x := range xs {
			sum += math.Log(x)
		}
		return math.Exp(sum / float64(len(xs)))
	}
	t.Logf("GEO-MEAN (all 4, incl. uuid_hex_ctrl): LZ4=%.2fx | gzip=%.2fx | VPC2=%.2fx | VPC2+VCC=%.2fx",
		geoMean(lz4All), geoMean(gzAll), geoMean(vpcAll), geoMean(vccAll))
	t.Logf("GEO-MEAN (3 compressible corpora)     : LZ4=%.2fx | gzip=%.2fx | VPC2=%.2fx | VPC2+VCC=%.2fx",
		geoMean(lz4All[:3]), geoMean(gzAll[:3]), geoMean(vpcAll[:3]), geoMean(vccAll[:3]))
}
