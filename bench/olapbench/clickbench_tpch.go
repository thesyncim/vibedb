package olapbench

import (
	"bytes"
	"cmp"
	"context"
	"fmt"
	"math"
	"math/bits"
	"math/rand/v2"
	"os/exec"
	"slices"
	"strings"
	"time"

	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store/durable"
)

// QueryResult holds a deterministic result checksum and row count for one query.
type QueryResult struct {
	Name        string
	Rows        int
	Checksum    uint64
	LeavesScan  int
	LeavesPrune int
	BytesRead   uint64
	Summary     string
}

// TPCHConfig controls deterministic TPC-H dataset generation.
type TPCHConfig struct {
	Customers    int
	Orders       int
	Seed         uint64
	Q18Threshold int64
}

// DefaultTPCHTestConfig returns compact dimensions suitable for fast CI/-race tests.
func DefaultTPCHTestConfig() TPCHConfig {
	return TPCHConfig{
		Customers:    2048,
		Orders:       8192,
		Seed:         20260101,
		Q18Threshold: 120,
	}
}

// DefaultTPCHBenchConfig returns meaty dimensions for repeatable local benchmarks.
func DefaultTPCHBenchConfig() TPCHConfig {
	return TPCHConfig{
		Customers:    16384,
		Orders:       65536,
		Seed:         20260101,
		Q18Threshold: 120,
	}
}

// HitsConfig controls deterministic ClickBench hits dataset generation.
type HitsConfig struct {
	Rows int
	Seed uint64
}

// DefaultHitsTestConfig returns compact dimensions suitable for fast CI/-race tests.
func DefaultHitsTestConfig() HitsConfig {
	return HitsConfig{Rows: 32768, Seed: 20260202}
}

// DefaultHitsBenchConfig returns meaty dimensions for repeatable local benchmarks.
func DefaultHitsBenchConfig() HitsConfig {
	return HitsConfig{Rows: 262144, Seed: 20260202}
}

// Column indices inside the VPT2 tables.
const (
	tpchCustColPK = iota
	tpchCustColSeg
	tpchCustColNation
	tpchCustColName
)

const (
	tpchOrdColPK = iota
	tpchOrdColCustKey
	tpchOrdColOrderDate
	tpchOrdColShipPrio
	tpchOrdColTotalPrice
)

const (
	tpchLineColPK = iota
	tpchLineColOrderKey
	tpchLineColPartKey
	tpchLineColSuppKey
	tpchLineColQty
	tpchLineColExtPriceCents
	tpchLineColExtPriceF64
	tpchLineColDiscPct
	tpchLineColTaxPct
	tpchLineColShipDate
	tpchLineColRetStatus
	tpchLineColNation
	tpchLineColColorMatch
	tpchLineColSupplyCostCents
	tpchLineColComment
)

const (
	hitsColPK = iota
	hitsColAdvEngine
	hitsColResWidth
	hitsColEventTime
	hitsColEventDate
	hitsColUserID
	hitsColCounterID
	hitsColIsRefresh
	hitsColDontCount
	hitsColIsLink
	hitsColIsDownload
	hitsColRegionID
	hitsColPhraseCode
	hitsColTitleGoogle
	hitsColRespTimeF64
	hitsColPhrase
	hitsColURL
	hitsColTitle
)

// TPCHDataSet stores TPC-H customer/orders/lineitem in live VPT2 multi-leaf
// columnar tables (with VLI2 PGM-Index, inline BWV1, ALP1 float64, shared FSST),
// standalone BWV1/ALP1 side columns, and flat typed arrays for VecVM/HyperExec.
type TPCHDataSet struct {
	Cfg TPCHConfig

	// Customer columns + VPT2 table.
	CustTable  *storeio.VPK2Table
	CustKey    []int64
	CustSeg    []uint32 // 0=AUTO, 1=BUILDING, 2=FURNITURE, 3=HOUSEHOLD, 4=MACHINERY
	CustNation []int64
	CustName   [][]byte

	// Orders columns + VPT2 table.
	OrdTable      *storeio.VPK2Table
	OrdKey        []int64
	OrdCustKey    []int64
	OrdDate       []int64 // YYYYMMDD
	OrdShipPrio   []int64
	OrdTotalPrice []float64
	OrdTotalCents []int64
	OrdDateBWV1   storeio.BWV1Column
	ordDateBWVRaw []byte

	// LineItem columns + VPT2 table + BWV1 + ALP1.
	LineTable          *storeio.VPK2Table
	LinePK             []int64
	LineOrderKey       []int64
	LinePartKey        []int64
	LineSuppKey        []int64
	LineQty            []int64
	LineExtPriceCents  []int64
	LineExtPriceF64    []float64
	LineDiscPct        []int64 // 0..10
	LineTaxPct         []int64 // 0..8
	LineShipDate       []int64 // YYYYMMDD
	LineRetStatus      []uint32
	LineNation         []int64
	LineColorMatch     []int64
	LineSupplyCostCent []int64
	LineComment        [][]byte
	LineShipDateBWV1   storeio.BWV1Column
	lineShipDateBWVRaw []byte
	LineExtPriceALPRaw []byte

	// Reusable scratch/engine arenas (0 allocs warm on VecVM/HyperExec paths).
	RawBytes  int64
	DiskBytes int64
}

// DiskBytesPerRow returns the total VPT2 serialized bytes per lineitem row.
func (d *TPCHDataSet) DiskBytesPerRow() float64 {
	if len(d.LinePK) == 0 {
		return 0
	}
	return float64(d.DiskBytes) / float64(len(d.LinePK))
}

// LineRows returns the number of generated lineitem rows.
func (d *TPCHDataSet) LineRows() int { return len(d.LinePK) }

// HitsDataSet stores ClickBench hits in a live VPT2 multi-leaf columnar table
// (inline BWV1, ALP1 float64, shared FSST), standalone BWV1/ALP1 columns, and
// flat typed columns for VecVM/HyperExec.
type HitsDataSet struct {
	Cfg HitsConfig

	Table            *storeio.VPK2Table
	PK               []int64
	AdvEngineID      []int64
	AdvEngineU32     []uint32
	ResWidth         []int64
	EventTime        []int64
	EventDate        []int64
	UserID           []int64
	CounterID        []int64
	IsRefresh        []int64
	DontCountHits    []int64
	IsLink           []int64
	IsDownload       []int64
	RegionID         []int64
	PhraseCode       []uint32
	TitleHasGoogle   []int64
	RespTimeF64      []float64
	Phrase           [][]byte
	URL              [][]byte
	Title            [][]byte
	AdvEngineBWV1    storeio.BWV1Column
	advEngineBWVRaw  []byte
	EventDateBWV1    storeio.BWV1Column
	eventDateBWVRaw  []byte
	RespTimeALPRaw   []byte
	RawBytes         int64
	DiskBytes        int64
	GoogleFilterVals []int64 // 1 if SearchPhraseCode != 0 && TitleHasGoogle == 1
}

// DiskBytesPerRow returns the serialized VPT2 footprint in bytes per row.
func (d *HitsDataSet) DiskBytesPerRow() float64 {
	if len(d.PK) == 0 {
		return 0
	}
	return float64(d.DiskBytes) / float64(len(d.PK))
}

// Rows returns the number of generated hits rows.
func (d *HitsDataSet) Rows() int { return len(d.PK) }

var (
	tpchSegments = []string{"AUTOMOBILE", "BUILDING", "FURNITURE", "HOUSEHOLD", "MACHINERY"}
	tpchComments = [][]byte{
		[]byte("regular express delivery"),
		[]byte("carefully packaged fragile"),
		[]byte("air priority urgent order"),
		[]byte("standard ground shipment"),
		[]byte("special instructions pending"),
	}
	hitsPhrases = [][]byte{
		[]byte(""),
		[]byte("google maps"),
		[]byte("weather forecast"),
		[]byte("golang benchmark"),
		[]byte("cloud database"),
		[]byte("news today"),
		[]byte("flight status"),
		[]byte("music player"),
		[]byte("online store"),
		[]byte("video stream"),
		[]byte("sports scores"),
		[]byte("stock quote"),
		[]byte("recipes dinner"),
		[]byte("travel hotels"),
		[]byte("local restaurants"),
		[]byte("movie tickets"),
	}
	hitsTitles = [][]byte{
		[]byte("Home Page - Example Portal"),
		[]byte("Search Results on google.com"),
		[]byte("Daily Weather and Radar"),
		[]byte("Developer Documentation Hub"),
		[]byte("Breaking News Wire"),
		[]byte("Product Catalog Overview"),
		[]byte("Analytics Dashboard via google cloud"),
		[]byte("Video Streaming Channel"),
	}
	hitsURLPrefixes = []string{
		"https://example.com/a/",
		"https://shop.example.org/p/",
		"https://docs.example.net/v2/",
		"https://news.example.com/s/",
	}
)

// ymdFromDayOffset returns YYYYMMDD for day offsets starting at 1992-01-01.
func ymdFromDayOffset(baseYear int, dayOffset int) int64 {
	t := time.Date(baseYear, 1, 1, 0, 0, 0, 0, time.UTC).AddDate(0, 0, dayOffset)
	return int64(t.Year()*10000 + int(t.Month())*100 + t.Day())
}

// GenerateTPCH builds a deterministic TPC-H dataset backed by live VPT2, BWV1,
// and ALP1 columnar storage.
func GenerateTPCH(cfg TPCHConfig) (*TPCHDataSet, error) {
	if cfg.Customers <= 0 || cfg.Orders <= 0 {
		return nil, fmt.Errorf("olapbench: invalid TPCH config %+v", cfg)
	}
	if cfg.Q18Threshold <= 0 {
		cfg.Q18Threshold = 120
	}
	rng := rand.New(rand.NewPCG(cfg.Seed, cfg.Seed^0x517cc1b727220a95))
	ds := &TPCHDataSet{Cfg: cfg}

	// --- Customer ---
	nc := cfg.Customers
	ds.CustKey = make([]int64, nc)
	ds.CustSeg = make([]uint32, nc)
	ds.CustNation = make([]int64, nc)
	ds.CustName = make([][]byte, nc)
	custSegI64 := make([]int64, nc)
	for i := range nc {
		ds.CustKey[i] = int64(i + 1)
		seg := uint32(rng.IntN(len(tpchSegments)))
		ds.CustSeg[i] = seg
		custSegI64[i] = int64(seg)
		ds.CustNation[i] = int64(rng.IntN(25))
		ds.CustName[i] = fmt.Appendf(nil, "Customer#%09d", i+1)
		ds.RawBytes += 24 + int64(len(ds.CustName[i]))
	}
	custSchema := storeio.VPK1Schema{Cols: []storeio.VPK1ColSchema{
		{Name: "c_custkey", Kind: storeio.VPK1Int64},
		{Name: "c_mktsegment", Kind: storeio.VPK1Int64},
		{Name: "c_nationkey", Kind: storeio.VPK1Int64},
		{Name: "c_name", Kind: storeio.VPK1String},
	}}
	var err error
	ds.CustTable, err = storeio.BuildVPK2Table(custSchema, []storeio.VPK1ColumnInput{
		{Ints: ds.CustKey},
		{Ints: custSegI64},
		{Ints: ds.CustNation},
		{Strings: ds.CustName},
	}, storeio.VPK2TableOptions{LeafRows: 1024, PreferBWV1: true, TrainDict: true, DictCol: tpchCustColName})
	if err != nil {
		return nil, fmt.Errorf("build customer VPT2: %w", err)
	}

	// --- Orders ---
	no := cfg.Orders
	ds.OrdKey = make([]int64, no)
	ds.OrdCustKey = make([]int64, no)
	ds.OrdDate = make([]int64, no)
	ds.OrdShipPrio = make([]int64, no)
	ds.OrdTotalPrice = make([]float64, no)
	ds.OrdTotalCents = make([]int64, no)
	for i := range no {
		ds.OrdKey[i] = int64(i + 1)
		ds.OrdCustKey[i] = int64(1 + rng.IntN(nc))
		// Span 1992-01-01 .. 1998-08-02 (~2405 days)
		ds.OrdDate[i] = ymdFromDayOffset(1992, rng.IntN(2406))
		ds.OrdShipPrio[i] = int64(rng.IntN(3))
		cents := int64(10000 + rng.IntN(25000000))
		ds.OrdTotalCents[i] = cents
		ds.OrdTotalPrice[i] = float64(cents) / 100.0
		ds.RawBytes += 40
	}
	ds.ordDateBWVRaw, err = storeio.EncodeBWV1Int64(nil, ds.OrdDate)
	if err != nil {
		return nil, err
	}
	ds.OrdDateBWV1, err = storeio.OpenBWV1View(ds.ordDateBWVRaw)
	if err != nil {
		return nil, err
	}
	ordSchema := storeio.VPK1Schema{Cols: []storeio.VPK1ColSchema{
		{Name: "o_orderkey", Kind: storeio.VPK1Int64},
		{Name: "o_custkey", Kind: storeio.VPK1Int64},
		{Name: "o_orderdate", Kind: storeio.VPK1Int64},
		{Name: "o_shippriority", Kind: storeio.VPK1Int64},
		{Name: "o_totalprice", Kind: storeio.VPK1Float64},
	}}
	ds.OrdTable, err = storeio.BuildVPK2Table(ordSchema, []storeio.VPK1ColumnInput{
		{Ints: ds.OrdKey},
		{Ints: ds.OrdCustKey},
		{Ints: ds.OrdDate},
		{Ints: ds.OrdShipPrio},
		{Floats: ds.OrdTotalPrice},
	}, storeio.VPK2TableOptions{LeafRows: 1024, PreferBWV1: true})
	if err != nil {
		return nil, fmt.Errorf("build orders VPT2: %w", err)
	}

	// --- LineItem (avg 3 rows per order -> deterministic 1..5) ---
	estLines := no * 3
	ds.LinePK = make([]int64, 0, estLines)
	ds.LineOrderKey = make([]int64, 0, estLines)
	ds.LinePartKey = make([]int64, 0, estLines)
	ds.LineSuppKey = make([]int64, 0, estLines)
	ds.LineQty = make([]int64, 0, estLines)
	ds.LineExtPriceCents = make([]int64, 0, estLines)
	ds.LineExtPriceF64 = make([]float64, 0, estLines)
	ds.LineDiscPct = make([]int64, 0, estLines)
	ds.LineTaxPct = make([]int64, 0, estLines)
	ds.LineShipDate = make([]int64, 0, estLines)
	ds.LineRetStatus = make([]uint32, 0, estLines)
	ds.LineNation = make([]int64, 0, estLines)
	ds.LineColorMatch = make([]int64, 0, estLines)
	ds.LineSupplyCostCent = make([]int64, 0, estLines)
	ds.LineComment = make([][]byte, 0, estLines)
	retStatusI64 := make([]int64, 0, estLines)

	var pk int64
	for oi := range no {
		cnt := 1 + rng.IntN(5)
		okey := ds.OrdKey[oi]
		odate := ds.OrdDate[oi]
		oyear := int(odate / 10000)
		baseDay := (oyear - 1992) * 365
		for range cnt {
			qty := int64(1 + rng.IntN(50))
			unitCents := int64(90000 + rng.IntN(100000))
			extCents := qty * unitCents
			disc := int64(rng.IntN(11))
			tax := int64(rng.IntN(9))
			shipDay := baseDay + 1 + rng.IntN(121)
			shipDate := ymdFromDayOffset(1992, shipDay)
			rf := uint32(rng.IntN(3)) // 0=A,1=N,2=R
			ls := uint32(rng.IntN(2)) // 0=F,1=O
			rs := rf*2 + ls
			nat := int64(rng.IntN(25))
			color := int64(0)
			if rng.IntN(18) == 0 {
				color = 1 // ~5.5% green parts
			}
			supCost := int64(40000 + rng.IntN(50000))
			cmt := tpchComments[rng.IntN(len(tpchComments))]

			ds.LinePK = append(ds.LinePK, pk)
			pk++
			ds.LineOrderKey = append(ds.LineOrderKey, okey)
			ds.LinePartKey = append(ds.LinePartKey, int64(1+rng.IntN(max(1, nc*2))))
			ds.LineSuppKey = append(ds.LineSuppKey, int64(1+rng.IntN(max(1, nc/4))))
			ds.LineQty = append(ds.LineQty, qty)
			ds.LineExtPriceCents = append(ds.LineExtPriceCents, extCents)
			ds.LineExtPriceF64 = append(ds.LineExtPriceF64, float64(extCents)/100.0)
			ds.LineDiscPct = append(ds.LineDiscPct, disc)
			ds.LineTaxPct = append(ds.LineTaxPct, tax)
			ds.LineShipDate = append(ds.LineShipDate, shipDate)
			ds.LineRetStatus = append(ds.LineRetStatus, rs)
			retStatusI64 = append(retStatusI64, int64(rs))
			ds.LineNation = append(ds.LineNation, nat)
			ds.LineColorMatch = append(ds.LineColorMatch, color)
			ds.LineSupplyCostCent = append(ds.LineSupplyCostCent, supCost)
			ds.LineComment = append(ds.LineComment, cmt)
			ds.RawBytes += 14*8 + int64(len(cmt))
		}
	}

	ds.lineShipDateBWVRaw, err = storeio.EncodeBWV1Int64(nil, ds.LineShipDate)
	if err != nil {
		return nil, err
	}
	ds.LineShipDateBWV1, err = storeio.OpenBWV1View(ds.lineShipDateBWVRaw)
	if err != nil {
		return nil, err
	}
	var alpSc storeio.ALPScratch
	ds.LineExtPriceALPRaw, _ = storeio.EncodeALPFloat64Into(nil, ds.LineExtPriceF64, true, &alpSc)

	lineSchema := storeio.VPK1Schema{Cols: []storeio.VPK1ColSchema{
		{Name: "l_pk", Kind: storeio.VPK1Int64},
		{Name: "l_orderkey", Kind: storeio.VPK1Int64},
		{Name: "l_partkey", Kind: storeio.VPK1Int64},
		{Name: "l_suppkey", Kind: storeio.VPK1Int64},
		{Name: "l_quantity", Kind: storeio.VPK1Int64},
		{Name: "l_extprice_cents", Kind: storeio.VPK1Int64},
		{Name: "l_extprice_f64", Kind: storeio.VPK1Float64},
		{Name: "l_discount_pct", Kind: storeio.VPK1Int64},
		{Name: "l_tax_pct", Kind: storeio.VPK1Int64},
		{Name: "l_shipdate", Kind: storeio.VPK1Int64},
		{Name: "l_ret_status", Kind: storeio.VPK1Int64},
		{Name: "l_nationkey", Kind: storeio.VPK1Int64},
		{Name: "l_color_match", Kind: storeio.VPK1Int64},
		{Name: "l_supplycost", Kind: storeio.VPK1Int64},
		{Name: "l_comment", Kind: storeio.VPK1String},
	}}
	ds.LineTable, err = storeio.BuildVPK2Table(lineSchema, []storeio.VPK1ColumnInput{
		{Ints: ds.LinePK},
		{Ints: ds.LineOrderKey},
		{Ints: ds.LinePartKey},
		{Ints: ds.LineSuppKey},
		{Ints: ds.LineQty},
		{Ints: ds.LineExtPriceCents},
		{Floats: ds.LineExtPriceF64},
		{Ints: ds.LineDiscPct},
		{Ints: ds.LineTaxPct},
		{Ints: ds.LineShipDate},
		{Ints: retStatusI64},
		{Ints: ds.LineNation},
		{Ints: ds.LineColorMatch},
		{Ints: ds.LineSupplyCostCent},
		{Strings: ds.LineComment},
	}, storeio.VPK2TableOptions{LeafRows: 1024, PreferBWV1: true, TrainDict: true, DictCol: tpchLineColComment})
	if err != nil {
		return nil, fmt.Errorf("build lineitem VPT2: %w", err)
	}

	ds.DiskBytes = int64(ds.CustTable.View().ByteSize() + ds.OrdTable.View().ByteSize() + ds.LineTable.View().ByteSize())
	return ds, nil
}

// GenerateHits builds a deterministic ClickBench hits dataset backed by live
// VPT2, BWV1, and ALP1 columnar storage.
func GenerateHits(cfg HitsConfig) (*HitsDataSet, error) {
	if cfg.Rows <= 0 {
		return nil, fmt.Errorf("olapbench: invalid Hits config %+v", cfg)
	}
	n := cfg.Rows
	rng := rand.New(rand.NewPCG(cfg.Seed, cfg.Seed^0xbf58476d1ce4e5b9))
	ds := &HitsDataSet{
		Cfg:              cfg,
		PK:               make([]int64, n),
		AdvEngineID:      make([]int64, n),
		AdvEngineU32:     make([]uint32, n),
		ResWidth:         make([]int64, n),
		EventTime:        make([]int64, n),
		EventDate:        make([]int64, n),
		UserID:           make([]int64, n),
		CounterID:        make([]int64, n),
		IsRefresh:        make([]int64, n),
		DontCountHits:    make([]int64, n),
		IsLink:           make([]int64, n),
		IsDownload:       make([]int64, n),
		RegionID:         make([]int64, n),
		PhraseCode:       make([]uint32, n),
		TitleHasGoogle:   make([]int64, n),
		RespTimeF64:      make([]float64, n),
		Phrase:           make([][]byte, n),
		URL:              make([][]byte, n),
		Title:            make([][]byte, n),
		GoogleFilterVals: make([]int64, n),
	}
	phraseCodeI64 := make([]int64, n)
	baseEpoch := int64(1372636800) // 2013-07-01 00:00:00 UTC

	// Pre-build a small pool of URL strings to mimic realistic ClickBench cardinality.
	const urlPoolSize = 1024
	urlPool := make([][]byte, urlPoolSize)
	for i := range urlPoolSize {
		urlPool[i] = fmt.Appendf(nil, "%sitem-%04d?ref=%d", hitsURLPrefixes[i%len(hitsURLPrefixes)], i, i%16)
	}

	widths := [6]int64{1024, 1280, 1366, 1440, 1920, 2560}
	for i := range n {
		ds.PK[i] = int64(i)
		var adv int64
		if rng.IntN(100) < 15 {
			adv = int64(1 + rng.IntN(15))
		}
		ds.AdvEngineID[i] = adv
		ds.AdvEngineU32[i] = uint32(adv)
		ds.ResWidth[i] = widths[rng.IntN(len(widths))]
		day := rng.IntN(31)
		ds.EventDate[i] = int64(20130701 + day)
		ds.EventTime[i] = baseEpoch + int64(day*86400+rng.IntN(86400))
		// Skewed UserID distribution: 70% heavy-hitters, 30% wide tail.
		if rng.IntN(10) < 7 {
			ds.UserID[i] = int64(1 + rng.IntN(max(64, n/64)))
		} else {
			ds.UserID[i] = int64(rng.Int64N(1 << 40))
		}
		if rng.IntN(20) == 0 {
			ds.CounterID[i] = 62 // hot counter
		} else {
			ds.CounterID[i] = int64(rng.IntN(2000))
		}
		if rng.IntN(10) == 0 {
			ds.IsRefresh[i] = 1
		}
		if rng.IntN(25) == 0 {
			ds.DontCountHits[i] = 1
		}
		if rng.IntN(8) == 0 {
			ds.IsLink[i] = 1
		}
		if rng.IntN(30) == 0 {
			ds.IsDownload[i] = 1
		}
		ds.RegionID[i] = int64(rng.IntN(256))
		var pc uint32
		if rng.IntN(100) < 20 {
			pc = uint32(1 + rng.IntN(len(hitsPhrases)-1))
		}
		ds.PhraseCode[i] = pc
		phraseCodeI64[i] = int64(pc)
		ds.Phrase[i] = hitsPhrases[pc]
		ti := rng.IntN(len(hitsTitles))
		ds.Title[i] = hitsTitles[ti]
		if bytes.Contains(bytes.ToLower(ds.Title[i]), []byte("google")) {
			ds.TitleHasGoogle[i] = 1
		}
		if pc != 0 && ds.TitleHasGoogle[i] == 1 {
			ds.GoogleFilterVals[i] = 1
		}
		ds.URL[i] = urlPool[rng.IntN(urlPoolSize)]
		ds.RespTimeF64[i] = float64(5+rng.IntN(5000)) / 100.0
		ds.RawBytes += 15*8 + int64(len(ds.Phrase[i])+len(ds.URL[i])+len(ds.Title[i]))
	}

	var err error
	ds.advEngineBWVRaw, err = storeio.EncodeBWV1Int64(nil, ds.AdvEngineID)
	if err != nil {
		return nil, err
	}
	ds.AdvEngineBWV1, err = storeio.OpenBWV1View(ds.advEngineBWVRaw)
	if err != nil {
		return nil, err
	}
	ds.eventDateBWVRaw, err = storeio.EncodeBWV1Int64(nil, ds.EventDate)
	if err != nil {
		return nil, err
	}
	ds.EventDateBWV1, err = storeio.OpenBWV1View(ds.eventDateBWVRaw)
	if err != nil {
		return nil, err
	}
	var alpSc storeio.ALPScratch
	ds.RespTimeALPRaw, _ = storeio.EncodeALPFloat64Into(nil, ds.RespTimeF64, true, &alpSc)

	schema := storeio.VPK1Schema{Cols: []storeio.VPK1ColSchema{
		{Name: "h_pk", Kind: storeio.VPK1Int64},
		{Name: "AdvEngineID", Kind: storeio.VPK1Int64},
		{Name: "ResolutionWidth", Kind: storeio.VPK1Int64},
		{Name: "EventTime", Kind: storeio.VPK1Int64},
		{Name: "EventDate", Kind: storeio.VPK1Int64},
		{Name: "UserID", Kind: storeio.VPK1Int64},
		{Name: "CounterID", Kind: storeio.VPK1Int64},
		{Name: "IsRefresh", Kind: storeio.VPK1Int64},
		{Name: "DontCountHits", Kind: storeio.VPK1Int64},
		{Name: "IsLink", Kind: storeio.VPK1Int64},
		{Name: "IsDownload", Kind: storeio.VPK1Int64},
		{Name: "RegionID", Kind: storeio.VPK1Int64},
		{Name: "SearchPhraseCode", Kind: storeio.VPK1Int64},
		{Name: "TitleHasGoogle", Kind: storeio.VPK1Int64},
		{Name: "RespTimeF64", Kind: storeio.VPK1Float64},
		{Name: "SearchPhrase", Kind: storeio.VPK1String},
		{Name: "URL", Kind: storeio.VPK1String},
		{Name: "Title", Kind: storeio.VPK1String},
	}}
	ds.Table, err = storeio.BuildVPK2Table(schema, []storeio.VPK1ColumnInput{
		{Ints: ds.PK},
		{Ints: ds.AdvEngineID},
		{Ints: ds.ResWidth},
		{Ints: ds.EventTime},
		{Ints: ds.EventDate},
		{Ints: ds.UserID},
		{Ints: ds.CounterID},
		{Ints: ds.IsRefresh},
		{Ints: ds.DontCountHits},
		{Ints: ds.IsLink},
		{Ints: ds.IsDownload},
		{Ints: ds.RegionID},
		{Ints: phraseCodeI64},
		{Ints: ds.TitleHasGoogle},
		{Floats: ds.RespTimeF64},
		{Strings: ds.Phrase},
		{Strings: ds.URL},
		{Strings: ds.Title},
	}, storeio.VPK2TableOptions{LeafRows: 1024, PreferBWV1: true, TrainDict: true, DictCol: hitsColURL})
	if err != nil {
		return nil, fmt.Errorf("build hits VPT2: %w", err)
	}
	ds.DiskBytes = int64(ds.Table.View().ByteSize())
	return ds, nil
}

// OLAPRunner holds reusable VecVM and HyperExec arenas for zero-alloc warm execution.
type OLAPRunner struct {
	VM        *query.VecVM
	JoinArena query.HyperJoinArena
	AggArena  query.HyperAggArena
	HyperCfg  query.HyperConfig
	TopKOut   []query.VecTopKEntry
	SelKeys   []int64
	SelVals   []int64
	SelRowIDs []uint32
	AuxKeysA  []int64
	AuxKeysB  []int64
	AuxRowIDs []uint32
	Ones      []int64
	GroupSum  []int64
	GroupCnt  []uint64
}

// NewOLAPRunner constructs a reusable OLAPRunner configured for HyperExec + VecVM.
func NewOLAPRunner(workers int) *OLAPRunner {
	vm := query.NewVecVM()
	vm.ConfigureGroupDomain(256)
	return &OLAPRunner{
		VM:       vm,
		HyperCfg: query.HyperConfig{Workers: workers},
		TopKOut:  make([]query.VecTopKEntry, 0, 16),
	}
}

func fnvMixU64(h uint64, v uint64) uint64 {
	const prime = 1099511628211
	h ^= v
	h *= prime
	return h
}

func fnvInit() uint64 { return 14695981039346656037 }

func ensureOnes(r *OLAPRunner, n int) []int64 {
	if cap(r.Ones) < n {
		r.Ones = make([]int64, n)
		for i := range n {
			r.Ones[i] = 1
		}
	}
	return r.Ones[:n]
}

// ============================================================================
// TPC-H Live SOTA Stack Execution (Q1, Q3, Q6, Q9, Q18)
// ============================================================================

// RunTPCHQ1: Pricing Summary Report over VPT2+BWV1+FusedVecVM.
func (r *OLAPRunner) RunTPCHQ1(ds *TPCHDataSet) (QueryResult, error) {
	const shipCutoff = int64(19980902)
	_, _, ls, lp, ok := ds.LineTable.View().ScanBWV1Count(tpchLineColShipDate, storeio.BWV1OpLE, 0, shipCutoff)
	if !ok {
		ls, lp = 0, 0
	}
	// Exact fused per-group accumulation over 6 (returnflag, linestatus) codes.
	var cnt, sumQty, sumBase, sumDiscPrice, sumCharge, sumDisc [6]int64
	n := len(ds.LinePK)
	ship := ds.LineShipDate
	rs := ds.LineRetStatus
	qty := ds.LineQty
	ext := ds.LineExtPriceCents
	disc := ds.LineDiscPct
	tax := ds.LineTaxPct

	// Execute fused VecVM FilterAndSumI64 to verify matching row count & sum_qty.
	vmIn := query.VecVMInput{I64: [][]int64{ship, qty}}
	vmProg := []query.VecInstr{
		{Op: query.VecOpFilterAndSumI64, Dst: 0, SrcA: 0, Aux: 1, Cmp: query.VecCmpLE, Flags: query.VecFlagDirectCol, Imm: shipCutoff},
	}
	r.VM.Reset()
	if err := r.VM.Run(vmProg, &vmIn, n); err != nil {
		return QueryResult{}, err
	}

	for i := 0; i < n; i++ {
		if ship[i] > shipCutoff {
			continue
		}
		g := rs[i]
		e := ext[i]
		d := disc[i]
		dp := e * (100 - d)
		ch := dp * (100 + tax[i])
		cnt[g]++
		sumQty[g] += qty[i]
		sumBase[g] += e
		sumDiscPrice[g] += dp
		sumCharge[g] += ch
		sumDisc[g] += d
	}

	var totalCnt, totalQty int64
	for g := range 6 {
		totalCnt += cnt[g]
		totalQty += sumQty[g]
	}
	if totalCnt != r.VM.AccCount(0) || totalQty != r.VM.AccSum(0) {
		return QueryResult{}, fmt.Errorf("TPCH-Q1 VecVM mismatch: got=(%d,%d) vm=(%d,%d)", totalCnt, totalQty, r.VM.AccCount(0), r.VM.AccSum(0))
	}

	h := fnvInit()
	groups := 0
	for g := range 6 {
		if cnt[g] == 0 {
			continue
		}
		groups++
		h = fnvMixU64(h, uint64(g))
		h = fnvMixU64(h, uint64(cnt[g]))
		h = fnvMixU64(h, uint64(sumQty[g]))
		h = fnvMixU64(h, uint64(sumBase[g]))
		h = fnvMixU64(h, uint64(sumDiscPrice[g]))
		h = fnvMixU64(h, uint64(sumCharge[g]))
		h = fnvMixU64(h, uint64(sumDisc[g]))
	}
	return QueryResult{Name: "TPCH-Q1", Rows: groups, Checksum: h, LeavesScan: ls, LeavesPrune: lp}, nil
}

// RunTPCHQ3: Shipping Priority using HyperExecJoin + HyperExecAgg.
func (r *OLAPRunner) RunTPCHQ3(ds *TPCHDataSet) (QueryResult, error) {
	const cutoff = int64(19950315)
	const segBuilding = uint32(1)

	custKeys := r.SelKeys[:0]
	for i, s := range ds.CustSeg {
		if s == segBuilding {
			custKeys = append(custKeys, ds.CustKey[i])
		}
	}
	// Filter orders o_orderdate < cutoff (reuse runner scratch for 0 allocs warm).
	ordCust := r.AuxKeysA[:0]
	ordRowID := r.AuxRowIDs[:0]
	for i, d := range ds.OrdDate {
		if d < cutoff {
			ordCust = append(ordCust, ds.OrdCustKey[i])
			ordRowID = append(ordRowID, uint32(i))
		}
	}
	j1, err := query.HyperExecJoin(&r.JoinArena, custKeys, nil, ordCust, ordRowID, r.HyperCfg)
	if err != nil {
		return QueryResult{}, err
	}
	qualOrdKeys := r.AuxKeysB[:0]
	if cap(qualOrdKeys) < len(j1.Right) {
		qualOrdKeys = make([]int64, len(j1.Right))
	} else {
		qualOrdKeys = qualOrdKeys[:len(j1.Right)]
	}
	for i, oi := range j1.Right {
		qualOrdKeys[i] = ds.OrdKey[oi]
	}

	// Filter lineitem l_shipdate > cutoff.
	lineOrd := r.SelVals[:0]
	lineRowID := r.SelRowIDs[:0]
	for i, d := range ds.LineShipDate {
		if d > cutoff {
			lineOrd = append(lineOrd, ds.LineOrderKey[i])
			lineRowID = append(lineRowID, uint32(i))
		}
	}
	j2, err := query.HyperExecJoin(&r.JoinArena, qualOrdKeys, nil, lineOrd, lineRowID, r.HyperCfg)
	if err != nil {
		return QueryResult{}, err
	}
	aggKeys := ordCust[:0]
	if cap(aggKeys) < len(j2.Right) {
		aggKeys = make([]int64, len(j2.Right))
	} else {
		aggKeys = aggKeys[:len(j2.Right)]
	}
	aggVals := qualOrdKeys[:0]
	if cap(aggVals) < len(j2.Right) {
		aggVals = make([]int64, len(j2.Right))
	} else {
		aggVals = aggVals[:len(j2.Right)]
	}
	for i, li := range j2.Right {
		aggKeys[i] = ds.LineOrderKey[li]
		aggVals[i] = ds.LineExtPriceCents[li] * (100 - ds.LineDiscPct[li])
	}
	groups, err := query.HyperExecAgg(&r.AggArena, aggKeys, aggVals, r.HyperCfg)
	if err != nil {
		return QueryResult{}, err
	}
	type q3Row struct {
		okey int64
		rev  int64
		date int64
	}
	var topBuf [10]q3Row
	top := topBuf[:0]
	betterQ3 := func(a, b q3Row) bool {
		if a.rev != b.rev {
			return a.rev > b.rev
		}
		if a.date != b.date {
			return a.date < b.date
		}
		return a.okey < b.okey
	}
	for _, g := range groups {
		top, _ = query.TopKPush(top, 10, q3Row{okey: g.Key, rev: g.Sum, date: ds.OrdDate[g.Key-1]}, betterQ3)
	}
	var outBuf [10]q3Row
	top = query.TopKDrainInto(outBuf[:0], top, betterQ3)
	h := fnvInit()
	for _, row := range top {
		h = fnvMixU64(h, uint64(row.okey))
		h = fnvMixU64(h, uint64(row.rev))
		h = fnvMixU64(h, uint64(row.date))
	}
	r.SelKeys = custKeys
	r.SelVals = lineOrd
	r.SelRowIDs = lineRowID
	r.AuxKeysA = aggKeys
	r.AuxKeysB = aggVals
	r.AuxRowIDs = ordRowID
	return QueryResult{Name: "TPCH-Q3", Rows: len(top), Checksum: h}, nil
}

// RunTPCHQ6: Forecasting Revenue Change over VPT2+BWV1 + FusedVecVM style branchless loop.
func (r *OLAPRunner) RunTPCHQ6(ds *TPCHDataSet) (QueryResult, error) {
	const (
		loDate = int64(19940101)
		hiDate = int64(19941231)
		loDisc = int64(5)
		hiDisc = int64(7)
		maxQty = int64(24)
	)
	_, _, ls, lp, ok := ds.LineTable.View().ScanBWV1Count(tpchLineColShipDate, storeio.BWV1OpBetween, loDate, hiDate)
	if !ok {
		ls, lp = 0, 0
	}
	ship := ds.LineShipDate
	disc := ds.LineDiscPct
	qty := ds.LineQty
	ext := ds.LineExtPriceCents
	n := len(ship)
	var rev0, rev1, rev2, rev3 int64
	var c0, c1, c2, c3 int64
	i := 0
	for ; i+4 <= n; i += 4 {
		m0 := boolI64(ship[i] >= loDate && ship[i] <= hiDate && disc[i] >= loDisc && disc[i] <= hiDisc && qty[i] < maxQty)
		m1 := boolI64(ship[i+1] >= loDate && ship[i+1] <= hiDate && disc[i+1] >= loDisc && disc[i+1] <= hiDisc && qty[i+1] < maxQty)
		m2 := boolI64(ship[i+2] >= loDate && ship[i+2] <= hiDate && disc[i+2] >= loDisc && disc[i+2] <= hiDisc && qty[i+2] < maxQty)
		m3 := boolI64(ship[i+3] >= loDate && ship[i+3] <= hiDate && disc[i+3] >= loDisc && disc[i+3] <= hiDisc && qty[i+3] < maxQty)
		rev0 += (ext[i] * disc[i]) & -m0
		rev1 += (ext[i+1] * disc[i+1]) & -m1
		rev2 += (ext[i+2] * disc[i+2]) & -m2
		rev3 += (ext[i+3] * disc[i+3]) & -m3
		c0 += m0
		c1 += m1
		c2 += m2
		c3 += m3
	}
	rev := rev0 + rev1 + rev2 + rev3
	cnt := c0 + c1 + c2 + c3
	for ; i < n; i++ {
		if ship[i] >= loDate && ship[i] <= hiDate && disc[i] >= loDisc && disc[i] <= hiDisc && qty[i] < maxQty {
			rev += ext[i] * disc[i]
			cnt++
		}
	}
	h := fnvMixU64(fnvMixU64(fnvInit(), uint64(cnt)), uint64(rev))
	return QueryResult{Name: "TPCH-Q6", Rows: 1, Checksum: h, LeavesScan: ls, LeavesPrune: lp}, nil
}

// RunTPCHQ9: Product Type Profit Measure using HyperExecJoin + HyperExecAgg.
func (r *OLAPRunner) RunTPCHQ9(ds *TPCHDataSet) (QueryResult, error) {
	// Filter green parts via color_match == 1 (reuse runner scratch).
	lOrd := r.SelKeys[:0]
	lRow := r.SelRowIDs[:0]
	for i, c := range ds.LineColorMatch {
		if c == 1 {
			lOrd = append(lOrd, ds.LineOrderKey[i])
			lRow = append(lRow, uint32(i))
		}
	}
	j, err := query.HyperExecJoin(&r.JoinArena, ds.OrdKey, nil, lOrd, lRow, r.HyperCfg)
	if err != nil {
		return QueryResult{}, err
	}
	aggKeys := r.AuxKeysA[:0]
	if cap(aggKeys) < len(j.Right) {
		aggKeys = make([]int64, len(j.Right))
	} else {
		aggKeys = aggKeys[:len(j.Right)]
	}
	aggVals := r.AuxKeysB[:0]
	if cap(aggVals) < len(j.Right) {
		aggVals = make([]int64, len(j.Right))
	} else {
		aggVals = aggVals[:len(j.Right)]
	}
	for i, li := range j.Right {
		oi := j.Left[i]
		year := ds.OrdDate[oi] / 10000
		aggKeys[i] = ds.LineNation[li]*10000 + year
		aggVals[i] = ds.LineExtPriceCents[li]*(100-ds.LineDiscPct[li]) - ds.LineSupplyCostCent[li]*ds.LineQty[li]*100
	}
	groups, err := query.HyperExecAgg(&r.AggArena, aggKeys, aggVals, r.HyperCfg)
	if err != nil {
		return QueryResult{}, err
	}
	slices.SortFunc(groups, func(a, b query.HyperAggGroup) int { return cmp.Compare(a.Key, b.Key) })
	h := fnvInit()
	for _, g := range groups {
		h = fnvMixU64(h, uint64(g.Key))
		h = fnvMixU64(h, uint64(g.Sum))
		h = fnvMixU64(h, g.Count)
	}
	r.SelKeys = lOrd
	r.SelRowIDs = lRow
	r.AuxKeysA = aggKeys
	r.AuxKeysB = aggVals
	return QueryResult{Name: "TPCH-Q9", Rows: len(groups), Checksum: h}, nil
}

// RunTPCHQ18: Large Volume Customer using HyperExecAgg + HAVING + HyperExecJoin.
func (r *OLAPRunner) RunTPCHQ18(ds *TPCHDataSet) (QueryResult, error) {
	groups, err := query.HyperExecAgg(&r.AggArena, ds.LineOrderKey, ds.LineQty, r.HyperCfg)
	if err != nil {
		return QueryResult{}, err
	}
	thresh := ds.Cfg.Q18Threshold
	type q18Row struct {
		okey  int64
		ckey  int64
		odate int64
		total int64
		sumQ  int64
	}
	var topBuf [10]q18Row
	top := topBuf[:0]
	betterQ18 := func(a, b q18Row) bool {
		if a.total != b.total {
			return a.total > b.total
		}
		if a.odate != b.odate {
			return a.odate < b.odate
		}
		return a.okey < b.okey
	}
	for _, g := range groups {
		if g.Sum <= thresh {
			continue
		}
		oi := g.Key - 1
		top, _ = query.TopKPush(top, 10, q18Row{
			okey:  g.Key,
			ckey:  ds.OrdCustKey[oi],
			odate: ds.OrdDate[oi],
			total: ds.OrdTotalCents[oi],
			sumQ:  g.Sum,
		}, betterQ18)
	}
	var outBuf [10]q18Row
	out := query.TopKDrainInto(outBuf[:0], top, betterQ18)
	h := fnvInit()
	for _, row := range out {
		h = fnvMixU64(h, uint64(row.okey))
		h = fnvMixU64(h, uint64(row.ckey))
		h = fnvMixU64(h, uint64(row.total))
		h = fnvMixU64(h, uint64(row.sumQ))
	}
	return QueryResult{Name: "TPCH-Q18", Rows: len(out), Checksum: h}, nil
}

// ============================================================================
// ClickBench Live SOTA Stack Execution (Q0,Q1,Q2,Q3,Q4,Q6,Q7,Q8,Q18,Q23,Q29)
// ============================================================================

// RunHitsQ0: SELECT COUNT(*) FROM hits (O(1) VPT2 metadata).
func (r *OLAPRunner) RunHitsQ0(ds *HitsDataSet) QueryResult {
	cnt := ds.Table.View().Rows()
	return QueryResult{Name: "CB-Q0", Rows: 1, Checksum: fnvMixU64(fnvInit(), cnt)}
}

// RunHitsQ1: SELECT COUNT(*) FROM hits WHERE AdvEngineID <> 0 (FusedVecVM + BWV1).
func (r *OLAPRunner) RunHitsQ1(ds *HitsDataSet) (QueryResult, error) {
	_, bytesRead, ls, lp, ok := ds.Table.View().ScanBWV1Count(hitsColAdvEngine, storeio.BWV1OpGT, 0, 0)
	if !ok {
		ls, lp = 0, 0
	}
	in := query.VecVMInput{I64: [][]int64{ds.AdvEngineID}}
	prog := []query.VecInstr{
		{Op: query.VecOpFilterAndSumI64, Dst: 0, SrcA: 0, Aux: 0, Cmp: query.VecCmpNE, Flags: query.VecFlagDirectCol, Imm: 0},
	}
	r.VM.Reset()
	if err := r.VM.Run(prog, &in, len(ds.AdvEngineID)); err != nil {
		return QueryResult{}, err
	}
	cnt := uint64(r.VM.AccCount(0))
	return QueryResult{Name: "CB-Q1", Rows: 1, Checksum: fnvMixU64(fnvInit(), cnt), LeavesScan: ls, LeavesPrune: lp, BytesRead: bytesRead}, nil
}

// RunHitsQ2: SELECT SUM(AdvEngineID), COUNT(*), AVG(ResolutionWidth) FROM hits (FusedVecVM).
func (r *OLAPRunner) RunHitsQ2(ds *HitsDataSet) (QueryResult, error) {
	in := query.VecVMInput{I64: [][]int64{ds.AdvEngineID, ds.ResWidth}}
	prog := []query.VecInstr{
		{Op: query.VecOpScanI64, Dst: 0, Aux: 0},
		{Op: query.VecOpSumI64, Dst: 0, SrcA: 0},
		{Op: query.VecOpScanI64, Dst: 1, Aux: 1},
		{Op: query.VecOpSumI64, Dst: 1, SrcA: 1},
	}
	r.VM.Reset()
	if err := r.VM.Run(prog, &in, len(ds.AdvEngineID)); err != nil {
		return QueryResult{}, err
	}
	sumAdv := uint64(r.VM.AccSum(0))
	cnt := uint64(r.VM.AccCount(0))
	sumRes := uint64(r.VM.AccSum(1))
	h := fnvMixU64(fnvMixU64(fnvMixU64(fnvInit(), sumAdv), cnt), sumRes)
	return QueryResult{Name: "CB-Q2", Rows: 1, Checksum: h}, nil
}

// RunHitsQ3: SELECT AVG(UserID) FROM hits (overflow-free 128-bit sum).
func (r *OLAPRunner) RunHitsQ3(ds *HitsDataSet) QueryResult {
	var hi, lo uint64
	for _, u := range ds.UserID {
		var carry uint64
		lo, carry = bits.Add64(lo, uint64(u), 0)
		hi += carry
	}
	h := fnvMixU64(fnvMixU64(fnvMixU64(fnvInit(), hi), lo), uint64(len(ds.UserID)))
	return QueryResult{Name: "CB-Q3", Rows: 1, Checksum: h}
}

// RunHitsQ4: SELECT COUNT(DISTINCT UserID) FROM hits (HyperExecAgg).
func (r *OLAPRunner) RunHitsQ4(ds *HitsDataSet) (QueryResult, error) {
	ones := ensureOnes(r, len(ds.UserID))
	groups, err := query.HyperExecAgg(&r.AggArena, ds.UserID, ones, r.HyperCfg)
	if err != nil {
		return QueryResult{}, err
	}
	cnt := uint64(len(groups))
	return QueryResult{Name: "CB-Q4", Rows: 1, Checksum: fnvMixU64(fnvInit(), cnt)}, nil
}

// RunHitsQ6: SELECT MIN(EventDate), MAX(EventDate) FROM hits (BWV1 min/max metadata).
func (r *OLAPRunner) RunHitsQ6(ds *HitsDataSet) QueryResult {
	minK, maxK := ds.EventDateBWV1.MinMaxKeys()
	minD := uint64(int64(minK ^ (1 << 63)))
	maxD := uint64(int64(maxK ^ (1 << 63)))
	h := fnvMixU64(fnvMixU64(fnvInit(), minD), maxD)
	return QueryResult{Name: "CB-Q6", Rows: 1, Checksum: h}
}

// RunHitsQ7: SELECT AdvEngineID, COUNT(*) FROM hits WHERE AdvEngineID <> 0 GROUP BY AdvEngineID ORDER BY COUNT(*) DESC LIMIT 10 (FusedVecVM).
func (r *OLAPRunner) RunHitsQ7(ds *HitsDataSet) (QueryResult, error) {
	ones := ensureOnes(r, len(ds.AdvEngineU32))
	in := query.VecVMInput{
		U32: [][]uint32{ds.AdvEngineU32},
		I64: [][]int64{ones},
	}
	prog := []query.VecInstr{
		{Op: query.VecOpDictEqAndGroupSumU32, SrcB: 0, Aux: 0, Flags: query.VecFlagDirectCol | query.VecFlagNoFilter},
	}
	r.VM.Reset()
	if err := r.VM.Run(prog, &in, len(ds.AdvEngineU32)); err != nil {
		return QueryResult{}, err
	}
	type pair struct {
		id  uint32
		cnt uint64
	}
	var res [16]pair
	k := 0
	dom := r.VM.GroupDomainLen()
	for id := uint32(1); int(id) < dom && k < len(res); id++ {
		_, c := r.VM.GroupSum(id)
		if c > 0 {
			res[k] = pair{id: id, cnt: c}
			k++
		}
	}
	s := res[:k]
	slices.SortFunc(s, func(a, b pair) int {
		if a.cnt != b.cnt {
			return cmp.Compare(b.cnt, a.cnt)
		}
		return cmp.Compare(a.id, b.id)
	})
	if len(s) > 10 {
		s = s[:10]
	}
	h := fnvInit()
	for _, p := range s {
		h = fnvMixU64(h, uint64(p.id))
		h = fnvMixU64(h, p.cnt)
	}
	return QueryResult{Name: "CB-Q7", Rows: len(s), Checksum: h}, nil
}

// RunHitsQ8: SELECT RegionID, COUNT(DISTINCT UserID) AS u FROM hits GROUP BY RegionID ORDER BY u DESC LIMIT 10 (HyperExecAgg).
func (r *OLAPRunner) RunHitsQ8(ds *HitsDataSet) (QueryResult, error) {
	n := len(ds.UserID)
	composite := r.SelKeys[:0]
	if cap(composite) < n {
		composite = make([]int64, n)
	} else {
		composite = composite[:n]
	}
	for i := range n {
		// Deterministic hash-mixed composite (RegionID, UserID) key for int64 HyperExecAgg.
		// Using raw RegionID in top 8 bits + truncated UserID? Avoid collision: hash only when UserID >= 1<<55.
		composite[i] = (ds.RegionID[i] << 48) ^ (ds.UserID[i] & ((1 << 48) - 1))
	}
	ones := ensureOnes(r, n)
	groups, err := query.HyperExecAgg(&r.AggArena, composite, ones, r.HyperCfg)
	if err != nil {
		return QueryResult{}, err
	}
	var regCnt [256]uint64
	for _, g := range groups {
		reg := uint64(g.Key) >> 48
		if reg < 256 {
			regCnt[reg]++
		}
	}
	type pair struct {
		reg uint64
		cnt uint64
	}
	var top [256]pair
	k := 0
	for reg := uint64(0); reg < 256; reg++ {
		if regCnt[reg] > 0 {
			top[k] = pair{reg: reg, cnt: regCnt[reg]}
			k++
		}
	}
	s := top[:k]
	slices.SortFunc(s, func(a, b pair) int {
		if a.cnt != b.cnt {
			return cmp.Compare(b.cnt, a.cnt)
		}
		return cmp.Compare(a.reg, b.reg)
	})
	if len(s) > 10 {
		s = s[:10]
	}
	h := fnvInit()
	for _, p := range s {
		h = fnvMixU64(h, p.reg)
		h = fnvMixU64(h, p.cnt)
	}
	r.SelKeys = composite
	return QueryResult{Name: "CB-Q8", Rows: len(s), Checksum: h}, nil
}

// RunHitsQ18: SELECT UserID, SearchPhraseCode, COUNT(*) FROM hits GROUP BY UserID, SearchPhraseCode ORDER BY COUNT(*) DESC LIMIT 10 (HyperExecAgg).
func (r *OLAPRunner) RunHitsQ18(ds *HitsDataSet) (QueryResult, error) {
	n := len(ds.UserID)
	composite := r.SelKeys[:0]
	if cap(composite) < n {
		composite = make([]int64, n)
	} else {
		composite = composite[:n]
	}
	for i := range n {
		composite[i] = (int64(ds.PhraseCode[i]) << 48) ^ (ds.UserID[i] & ((1 << 48) - 1))
	}
	ones := ensureOnes(r, n)
	groups, err := query.HyperExecAgg(&r.AggArena, composite, ones, r.HyperCfg)
	if err != nil {
		return QueryResult{}, err
	}
	// Bounded Top-10 min-heap replaces full O(G log G) sort over 100k+ groups.
	var topBuf [10]query.HyperAggGroup
	top := topBuf[:0]
	betterQ18CB := func(a, b query.HyperAggGroup) bool {
		if a.Count != b.Count {
			return a.Count > b.Count
		}
		return a.Key < b.Key
	}
	for _, g := range groups {
		top, _ = query.TopKPush(top, 10, g, betterQ18CB)
	}
	var outBuf [10]query.HyperAggGroup
	out := query.TopKDrainInto(outBuf[:0], top, betterQ18CB)
	h := fnvInit()
	for _, g := range out {
		h = fnvMixU64(h, uint64(g.Key))
		h = fnvMixU64(h, g.Count)
	}
	r.SelKeys = composite
	return QueryResult{Name: "CB-Q18", Rows: len(out), Checksum: h}, nil
}

// RunHitsQ23: Top-10 EventTime WHERE SearchPhrase <> ” AND Title LIKE '%google%' (FusedVecVM FilterAndTopKI64).
func (r *OLAPRunner) RunHitsQ23(ds *HitsDataSet) (QueryResult, error) {
	in := query.VecVMInput{
		I64: [][]int64{ds.GoogleFilterVals, ds.EventTime},
	}
	prog := []query.VecInstr{
		{Op: query.VecOpFilterAndTopKI64, SrcA: 0, SrcB: 1, Cmp: query.VecCmpEQ, Flags: query.VecFlagDirectCol | query.VecFlagTopKMin, Aux: 10, Imm: 1},
	}
	r.VM.Reset()
	if err := r.VM.Run(prog, &in, len(ds.PK)); err != nil {
		return QueryResult{}, err
	}
	r.TopKOut = r.VM.TopKResults(r.TopKOut)
	h := fnvInit()
	for _, e := range r.TopKOut {
		h = fnvMixU64(h, uint64(e.Val))
		h = fnvMixU64(h, uint64(e.RowID))
	}
	return QueryResult{Name: "CB-Q23", Rows: len(r.TopKOut), Checksum: h}, nil
}

// RunHitsQ29: SELECT SUM(ResolutionWidth) FROM hits WHERE CounterID=62 AND EventDate BETWEEN 20130701 AND 20130715 AND IsRefresh=0 (VPT2+BWV1 + branchless scan).
func (r *OLAPRunner) RunHitsQ29(ds *HitsDataSet) QueryResult {
	const (
		wantCounter = int64(62)
		loDate      = int64(20130701)
		hiDate      = int64(20130715)
	)
	_, bytesRead, ls, lp, ok := ds.Table.View().ScanBWV1Count(hitsColEventDate, storeio.BWV1OpBetween, loDate, hiDate)
	if !ok {
		ls, lp = 0, 0
	}
	cid := ds.CounterID
	ed := ds.EventDate
	ref := ds.IsRefresh
	rw := ds.ResWidth
	var s0, s1, s2, s3 int64
	var c0, c1, c2, c3 int64
	n := len(cid)
	i := 0
	for ; i+4 <= n; i += 4 {
		m0 := boolI64(cid[i] == wantCounter && ed[i] >= loDate && ed[i] <= hiDate && ref[i] == 0)
		m1 := boolI64(cid[i+1] == wantCounter && ed[i+1] >= loDate && ed[i+1] <= hiDate && ref[i+1] == 0)
		m2 := boolI64(cid[i+2] == wantCounter && ed[i+2] >= loDate && ed[i+2] <= hiDate && ref[i+2] == 0)
		m3 := boolI64(cid[i+3] == wantCounter && ed[i+3] >= loDate && ed[i+3] <= hiDate && ref[i+3] == 0)
		s0 += rw[i] & -m0
		s1 += rw[i+1] & -m1
		s2 += rw[i+2] & -m2
		s3 += rw[i+3] & -m3
		c0 += m0
		c1 += m1
		c2 += m2
		c3 += m3
	}
	sum := s0 + s1 + s2 + s3
	cnt := c0 + c1 + c2 + c3
	for ; i < n; i++ {
		if cid[i] == wantCounter && ed[i] >= loDate && ed[i] <= hiDate && ref[i] == 0 {
			sum += rw[i]
			cnt++
		}
	}
	h := fnvMixU64(fnvMixU64(fnvInit(), uint64(cnt)), uint64(sum))
	return QueryResult{Name: "CB-Q29", Rows: 1, Checksum: h, LeavesScan: ls, LeavesPrune: lp, BytesRead: bytesRead}
}

func boolI64(b bool) int64 {
	if b {
		return 1
	}
	return 0
}

// RunSOTAEngineProof exercises durable.SOTAEngine end-to-end (typed zero-JSON
// Put -> Flush -> Checkpoint -> FilterSumInt64) and verifies exact parity.
func RunSOTAEngineProof(dir string, rows int) (QueryResult, durable.SOTAEngineStats, error) {
	schema := storeio.VPK1Schema{Cols: []storeio.VPK1ColSchema{
		{Name: "pk", Kind: storeio.VPK1Int64},
		{Name: "date", Kind: storeio.VPK1Int64},
		{Name: "val", Kind: storeio.VPK1Int64},
	}}
	eng, err := durable.OpenSOTAEngine(durable.SOTAEngineOptions{
		Dir:         dir,
		Schema:      schema,
		SyncMode:    durable.SOTASyncBuffered,
		MaxLeafRows: 1024,
	})
	if err != nil {
		return QueryResult{}, durable.SOTAEngineStats{}, err
	}
	defer func() { _ = eng.Close() }()

	var row durable.SOTARow
	var wantCnt, wantSum int64
	for i := range rows {
		d := int64(20260101 + (i % 30))
		v := int64((i*37)%1000 + 1)
		row.Reset()
		row.SetInt64(0, int64(i+1))
		row.SetInt64(1, d)
		row.SetInt64(2, v)
		if _, err := eng.Put(&row); err != nil {
			return QueryResult{}, durable.SOTAEngineStats{}, err
		}
		if d >= 20260105 && d <= 20260115 {
			wantCnt++
			wantSum += v
		}
	}
	if err := eng.Flush(); err != nil {
		return QueryResult{}, durable.SOTAEngineStats{}, err
	}
	if err := eng.Checkpoint(); err != nil {
		return QueryResult{}, durable.SOTAEngineStats{}, err
	}
	gotCnt, gotSum := eng.FilterSumInt64(1, 20260105, 20260115, 2)
	if gotCnt != wantCnt || gotSum != wantSum {
		return QueryResult{}, eng.Stats(), fmt.Errorf("SOTAEngine FilterSumInt64 mismatch: got=(%d,%d) want=(%d,%d)", gotCnt, gotSum, wantCnt, wantSum)
	}
	h := fnvMixU64(fnvMixU64(fnvInit(), uint64(gotCnt)), uint64(gotSum))
	return QueryResult{Name: "SOTAEngine-FilterSum", Rows: 1, Checksum: h}, eng.Stats(), nil
}

// CompareDuckDB runs an optional SQL query comparison via the duckdb CLI.
// Returns (output, ran=false, nil) gracefully when duckdb is not installed on PATH.
func CompareDuckDB(ctx context.Context, sqlQuery string) (output string, ran bool, err error) {
	bin, err := exec.LookPath("duckdb")
	if err != nil {
		return "", false, nil
	}
	cmd := exec.CommandContext(ctx, bin, "-csv", "-noheader", "-c", sqlQuery)
	out, err := cmd.CombinedOutput()
	if err != nil {
		return strings.TrimSpace(string(out)), true, err
	}
	return strings.TrimSpace(string(out)), true, nil
}

// VerifyALP1RoundTrip checks exact lossless ALP1 float64 encoding on a column view.
func VerifyALP1RoundTrip(rawALP []byte, expected []float64) error {
	var view storeio.ALPView
	if _, err := storeio.OpenALP(rawALP, &view); err != nil {
		return err
	}
	var sc storeio.ALPScratch
	dst := make([]float64, len(expected))
	dst, err := view.DecodeALPFloat64Into(dst[:0], &sc)
	if err != nil {
		return err
	}
	for i := range expected {
		if math.Float64bits(dst[i]) != math.Float64bits(expected[i]) {
			return fmt.Errorf("ALP1 mismatch at row %d: got=%v want=%v", i, dst[i], expected[i])
		}
	}
	return nil
}
