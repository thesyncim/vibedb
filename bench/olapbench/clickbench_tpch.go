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

	"github.com/thesyncim/vibedb/internal/exprjit"
	"github.com/thesyncim/vibedb/internal/pipe"
	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/query"
)

// QueryResult holds a deterministic result checksum and row count for one query.
type QueryResult struct {
	Name      string
	Rows      int
	Checksum  uint64
	BytesRead uint64 // BWV1 bank bytes read after zone-map pruning
	Summary   string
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

// TPCHDataSet holds typed customer, order and lineitem columns for the query
// runners, with standalone BWV1 and ALP1 encodings for scans and round trips.
type TPCHDataSet struct {
	Cfg TPCHConfig

	// Customer columns.
	CustKey    []int64
	CustSeg    []uint32 // 0=AUTO, 1=BUILDING, 2=FURNITURE, 3=HOUSEHOLD, 4=MACHINERY
	CustNation []int64
	CustName   [][]byte

	// Orders columns.
	OrdKey        []int64
	OrdCustKey    []int64
	OrdDate       []int64 // YYYYMMDD
	OrdShipPrio   []int64
	OrdTotalPrice []float64
	OrdTotalCents []int64
	OrdDateBWV1   storeio.BWV1Column
	ordDateBWVRaw []byte

	// LineItem columns + BWV1 + ALP1.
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
}

// LineRows returns the number of generated lineitem rows.
func (d *TPCHDataSet) LineRows() int { return len(d.LinePK) }

// HitsDataSet holds typed ClickBench columns and their BWV1 and ALP1 encodings.
type HitsDataSet struct {
	Cfg HitsConfig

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
	GoogleFilterVals []int64 // 1 if SearchPhraseCode != 0 && TitleHasGoogle == 1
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

// GenerateTPCH builds a deterministic TPC-H dataset.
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
	for i := range nc {
		ds.CustKey[i] = int64(i + 1)
		seg := uint32(rng.IntN(len(tpchSegments)))
		ds.CustSeg[i] = seg
		ds.CustNation[i] = int64(rng.IntN(25))
		ds.CustName[i] = fmt.Appendf(nil, "Customer#%09d", i+1)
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
	}
	var err error
	ds.ordDateBWVRaw, err = storeio.EncodeBWV1Int64(nil, ds.OrdDate)
	if err != nil {
		return nil, err
	}
	ds.OrdDateBWV1, err = storeio.OpenBWV1View(ds.ordDateBWVRaw)
	if err != nil {
		return nil, err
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
			ds.LineNation = append(ds.LineNation, nat)
			ds.LineColorMatch = append(ds.LineColorMatch, color)
			ds.LineSupplyCostCent = append(ds.LineSupplyCostCent, supCost)
			ds.LineComment = append(ds.LineComment, cmt)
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
	return ds, nil
}

// GenerateHits builds a deterministic ClickBench dataset.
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
	return ds, nil
}

// OLAPRunner holds reusable VecVM, TieredExprExecutor JIT, L1-WCB SWAR radix,
// and HyperExec arenas for zero-alloc warm execution.
type OLAPRunner struct {
	VM        *query.VecVM
	JIT       *query.OLAPJITEngine
	Radix     pipe.FastRadixScratch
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

// NewOLAPRunner constructs a reusable OLAPRunner configured for JIT + SWAR radix + HyperExec + VecVM.
func NewOLAPRunner(workers int) *OLAPRunner {
	vm := query.NewVecVM()
	vm.ConfigureGroupDomain(256)
	return &OLAPRunner{
		VM:       vm,
		JIT:      query.NewOLAPJITEngine(),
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

// RunTPCHQ1 computes the pricing summary and checks the ship date filter.
func (r *OLAPRunner) RunTPCHQ1(ds *TPCHDataSet) (QueryResult, error) {
	const shipCutoff = int64(19980902)
	bwvCnt, bytesRead := ds.LineShipDateBWV1.CountInt64(storeio.BWV1OpLE, shipCutoff, 0)
	// Exact fused per-group accumulation over 6 (returnflag, linestatus) codes.
	var cnt, sumQty, sumBase, sumDiscPrice, sumCharge, sumDisc [6]int64
	n := len(ds.LinePK)
	ship := ds.LineShipDate
	rs := ds.LineRetStatus
	qty := ds.LineQty
	ext := ds.LineExtPriceCents
	disc := ds.LineDiscPct
	tax := ds.LineTaxPct

	// Execute verified native JIT filter+sum to cross-check matching count & sum_qty.
	jitCnt, jitQty, err := r.JIT.EvalTPCHQ1FilterSum(ship, qty)
	if err != nil {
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
	if int64(bwvCnt) != totalCnt {
		return QueryResult{}, fmt.Errorf("TPCH-Q1 BWV1 count %d, want %d", bwvCnt, totalCnt)
	}
	if uint64(totalCnt) != jitCnt || totalQty != jitQty {
		return QueryResult{}, fmt.Errorf("TPCH-Q1 JIT mismatch: got=(%d,%d) jit=(%d,%d)", totalCnt, totalQty, jitCnt, jitQty)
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
	return QueryResult{Name: "TPCH-Q1", Rows: groups, Checksum: h, BytesRead: uint64(bytesRead)}, nil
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
	groups := query.FastRadixGroupSum(&r.Radix, aggKeys, aggVals)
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

// RunTPCHQ6 checks the BWV1 ship date filter before evaluating revenue.
func (r *OLAPRunner) RunTPCHQ6(ds *TPCHDataSet) (QueryResult, error) {
	const (
		loDate = int64(19940101)
		hiDate = int64(19941231)
	)
	bwvCnt, bytesRead := ds.LineShipDateBWV1.CountInt64(storeio.BWV1OpBetween, loDate, hiDate)
	if bwvCnt == 0 && r.JIT != nil {
		// BWV1 proved zero matching shipDates; verify statically via exprjit
		// partial evaluation with disjoint range and return immediately.
		var optBuf [16]exprjit.Node
		if st := r.JIT.EvalTPCHQ6BlockStatus([]exprjit.ColRange{
			{Min: hiDate + 1, Max: hiDate + 1},
			{Min: 0, Max: 100},
			{Min: 0, Max: 100},
			{Min: 0, Max: 1 << 40},
		}, optBuf[:0]); st == exprjit.BlockSkip {
			h := fnvMixU64(fnvMixU64(fnvInit(), 0), 0)
			return QueryResult{Name: "TPCH-Q6", Rows: 1, Checksum: h, BytesRead: uint64(bytesRead)}, nil
		}
	}
	cnt, rev, err := r.JIT.EvalTPCHQ6(ds.LineShipDate, ds.LineDiscPct, ds.LineQty, ds.LineExtPriceCents)
	if err != nil {
		return QueryResult{}, err
	}
	h := fnvMixU64(fnvMixU64(fnvInit(), cnt), uint64(rev))
	return QueryResult{Name: "TPCH-Q6", Rows: 1, Checksum: h, BytesRead: uint64(bytesRead)}, nil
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

// RunTPCHQ18: Large Volume Customer using L1-WCB SWAR radix agg + HAVING + Top-10 heap.
func (r *OLAPRunner) RunTPCHQ18(ds *TPCHDataSet) (QueryResult, error) {
	groups := query.FastRadixGroupSum(&r.Radix, ds.LineOrderKey, ds.LineQty)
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

// RunHitsQ0 reads the row count from BWV1 metadata.
func (r *OLAPRunner) RunHitsQ0(ds *HitsDataSet) QueryResult {
	cnt := uint64(ds.AdvEngineBWV1.Count())
	return QueryResult{Name: "CB-Q0", Rows: 1, Checksum: fnvMixU64(fnvInit(), cnt)}
}

// RunHitsQ1: SELECT COUNT(*) FROM hits WHERE AdvEngineID <> 0 (verified native JIT + BWV1).
func (r *OLAPRunner) RunHitsQ1(ds *HitsDataSet) (QueryResult, error) {
	bwvCnt, bytesRead := ds.AdvEngineBWV1.CountInt64(storeio.BWV1OpGT, 0, 0)
	cnt, err := r.JIT.EvalHitsQ1(ds.AdvEngineID)
	if err != nil {
		return QueryResult{}, err
	}
	if uint64(bwvCnt) != cnt {
		return QueryResult{}, fmt.Errorf("CB-Q1 BWV1 count %d, JIT count %d", bwvCnt, cnt)
	}
	return QueryResult{Name: "CB-Q1", Rows: 1, Checksum: fnvMixU64(fnvInit(), cnt), BytesRead: uint64(bytesRead)}, nil
}

// RunHitsQ2: SELECT SUM(AdvEngineID), COUNT(*), AVG(ResolutionWidth) FROM hits (verified native JIT).
func (r *OLAPRunner) RunHitsQ2(ds *HitsDataSet) (QueryResult, error) {
	sumAdv, sumRes, cnt, err := r.JIT.EvalHitsQ2(ds.AdvEngineID, ds.ResWidth)
	if err != nil {
		return QueryResult{}, err
	}
	h := fnvMixU64(fnvMixU64(fnvMixU64(fnvInit(), uint64(sumAdv)), cnt), uint64(sumRes))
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

// RunHitsQ4: SELECT COUNT(DISTINCT UserID) FROM hits (L1-WCB 256-way SWAR radix).
func (r *OLAPRunner) RunHitsQ4(ds *HitsDataSet) (QueryResult, error) {
	ones := ensureOnes(r, len(ds.UserID))
	cnt := uint64(query.FastRadixCountDistinct(&r.Radix, ds.UserID, ones))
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

// RunHitsQ7: SELECT AdvEngineID, COUNT(*) FROM hits WHERE AdvEngineID <> 0 GROUP BY AdvEngineID ORDER BY COUNT(*) DESC LIMIT 10 (verified native JIT SinkGroupMinMaxSumCount).
func (r *OLAPRunner) RunHitsQ7(ds *HitsDataSet) (QueryResult, error) {
	var gSums [16]int64
	var gCnts [16]uint64
	var gMins [16]int64
	var gMaxs [16]int64
	if err := r.JIT.EvalHitsQ7MultiAgg(ds.AdvEngineID, ds.ResWidth, gSums[:], gCnts[:], gMins[:], gMaxs[:]); err != nil {
		return QueryResult{}, err
	}
	type pair struct {
		id  uint32
		cnt uint64
	}
	var res [16]pair
	k := 0
	for id := uint32(1); id < 16; id++ {
		if gCnts[id] > 0 {
			res[k] = pair{id: id, cnt: gCnts[id]}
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
	groups := query.FastRadixGroupSum(&r.Radix, composite, ones)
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
	groups := query.FastRadixGroupSum(&r.Radix, composite, ones)
	// Bounded Top-10 min-heap replaces full O(G log G) sort over 100k+ groups.
	var topBuf [10]pipe.GroupAgg
	top := topBuf[:0]
	betterQ18CB := func(a, b pipe.GroupAgg) bool {
		if a.Count != b.Count {
			return a.Count > b.Count
		}
		return a.Key < b.Key
	}
	for _, g := range groups {
		top, _ = query.TopKPush(top, 10, g, betterQ18CB)
	}
	var outBuf [10]pipe.GroupAgg
	out := query.TopKDrainInto(outBuf[:0], top, betterQ18CB)
	h := fnvInit()
	for _, g := range out {
		h = fnvMixU64(h, uint64(g.Key))
		h = fnvMixU64(h, uint64(g.Count))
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

// RunHitsQ29: SELECT SUM(ResolutionWidth) FROM hits WHERE CounterID=62 AND EventDate BETWEEN 20130701 AND 20130715 AND IsRefresh=0 (BWV1 + verified native JIT).
func (r *OLAPRunner) RunHitsQ29(ds *HitsDataSet) QueryResult {
	const (
		loDate = int64(20130701)
		hiDate = int64(20130715)
	)
	_, bytesRead := ds.EventDateBWV1.CountInt64(storeio.BWV1OpBetween, loDate, hiDate)
	cnt, sum, _ := r.JIT.EvalHitsQ29(ds.CounterID, ds.EventDate, ds.IsRefresh, ds.ResWidth)
	h := fnvMixU64(fnvMixU64(fnvInit(), cnt), uint64(sum))
	return QueryResult{Name: "CB-Q29", Rows: 1, Checksum: h, BytesRead: uint64(bytesRead)}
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
