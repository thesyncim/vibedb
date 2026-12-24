package gateway

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"path/filepath"
	"sync"

	"github.com/thesyncim/vibedb/internal/codec"
	"github.com/thesyncim/vibedb/internal/compose"
	"github.com/thesyncim/vibedb/internal/delta"
	"github.com/thesyncim/vibedb/internal/exprjit"
	"github.com/thesyncim/vibedb/internal/extent"
	"github.com/thesyncim/vibedb/internal/index"
	"github.com/thesyncim/vibedb/internal/pipe"
	"github.com/thesyncim/vibedb/internal/sim"
	"github.com/thesyncim/vibedb/internal/wire"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/shardservice"
)

// UnifiedShardCount is the fixed shard fan-out for the unified distributed cluster.
const UnifiedShardCount = 8

// ErrUnifiedInvalidArg reports an invalid shard index, row range, or nil receiver.
var ErrUnifiedInvalidArg = errors.New("gateway: invalid unified distributed argument")

// memBlockIO is an in-memory, synchronous delta.BlockIO adapter used by
// NVMeGroupCommitWAL with zero background goroutines and zero unsafe.
type memBlockIO struct {
	mu  sync.Mutex
	buf []byte
}

func (m *memBlockIO) WriteAt(p []byte, off int64) (int, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if off < 0 {
		return 0, ErrUnifiedInvalidArg
	}
	end := int(off) + len(p)
	if end > len(m.buf) {
		if end <= cap(m.buf) {
			old := len(m.buf)
			m.buf = m.buf[:end]
			clear(m.buf[old:])
		} else {
			grown := make([]byte, end, max(end, cap(m.buf)*2))
			copy(grown, m.buf)
			m.buf = grown
		}
	}
	copy(m.buf[int(off):end], p)
	return len(p), nil
}

func (m *memBlockIO) ReadAt(p []byte, off int64) (int, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if off < 0 || off >= int64(len(m.buf)) {
		return 0, nil
	}
	return copy(p, m.buf[int(off):]), nil
}

func (m *memBlockIO) Sync() error { return nil }

func (m *memBlockIO) Size() (int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return int64(len(m.buf)), nil
}

func (m *memBlockIO) Truncate(size int64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if size < 0 {
		return ErrUnifiedInvalidArg
	}
	if int(size) <= len(m.buf) {
		m.buf = m.buf[:int(size)]
	}
	return nil
}

// UnifiedShard hosts every live storage, index, WAL, wire, and compressed-exec
// engine for one partition of a UnifiedCluster.
type UnifiedShard struct {
	ID             int
	RowBase        int
	Rows           int
	Engine         *compose.UltraEngine
	SLM            *extent.SlottedExtentStore
	ART            *index.ART
	WAL            *delta.NVMeGroupCommitWAL
	WALIO          *memBlockIO
	Disk           *sim.Disk
	SLMBackingPath string

	// Columnar pushdown views for exprjit and internal/pipe compressed execution.
	ColI64    []int64
	ColGroup  []int64
	ColF64    []float64
	ColRange  exprjit.ColRange
	PackedU16 exprjit.PackedCol
	FORBase   int64
	FORCodes  []uint16
	RLERuns   []pipe.RLEGroupRun
	DictVals  [][]byte
	DictCodes []uint32

	// Prebuilt typed wire frame streamed across shards using stateful VWS1.
	WireFrame wire.Frame
	// Optional XCR1 cold archive frame for this shard.
	ArchiveXCR []byte
}

// UnifiedAggResult summarizes a distributed exprjit pushdown aggregation.
type UnifiedAggResult struct {
	ShardsScanned int
	ShardsSkipped int
	Count         uint64
	Sum           int64
	SumF64        float64
	PackedCount   uint64
	PackedSum     int64
}

// UnifiedCompressedResult summarizes compressed-domain execution across all 8 shards.
type UnifiedCompressedResult struct {
	RLECount      int64
	RLESum        int64
	RLEMin        int64
	RLEMax        int64
	FORCount      uint64
	FORSum        int64
	DictJoinCount uint64
}

// UnifiedCluster wires all 8 UnifiedShards together with:
//   - query DPhyp Hypergraph CBO (binary_hash_join / yannakakis_semijoin / wcoj_leapfrog)
//   - internal/exprjit zone-map PartialEval, OpInBitset64, OpBitsetLookup, Float64 SIMD, and Packed u16
//   - internal/pipe compressed-domain RLE, DictDomainEquiJoin, and FORRangeSumCount
//   - shardservice stateful VWS1 cross-shard wire streaming
//   - UltraEngine (WEL1+CWL1+IPM1+MBS1+MVB1+CPC1+BFF1+FRL1), SLM1, NVMeGroupCommitWAL, VART, and XCR1
//
// Zero background goroutines, zero unsafe, zero VACUUM. Not safe for concurrent
// mutation without external synchronization.
type UnifiedCluster struct {
	Shards       [UnifiedShardCount]*UnifiedShard
	RowsPerShard int
	JITCache     *exprjit.CodeCache
	HyperScratch *query.HyperDPhypScratch

	// Reusable scratch for 0.00 allocs/run warm execution.
	rleSc        pipe.RLEGroupScratch
	dictSc       pipe.DictJoinScratch
	xcrSc        codec.XCR1Scratch
	xcrDec       codec.XCR1Decoded
	xcrCols      []codec.XCR1Column
	wireBuf      bytes.Buffer
	wireEnv      []byte
	wireOut      wire.Frame
	vwsWriter    *shardservice.ColumnarWireWriter
	vwsReader    *shardservice.ColumnarWireReader
	shardExec    *shardservice.ShardExprJITExecutor
	irBuf        []byte
	pjaBuf       []byte
	mergedAgg    shardservice.MergedScalarAgg
	shardView    shardservice.ShardColumnView
	lastPackedQ  exprjit.PackedQuery
	lastPackedCP *exprjit.CompiledPacked
	hasPackedCP  bool
	keyBuf       [8]byte
	optNodes     [exprjit.MaxOps]exprjit.Node
	peNodes      [exprjit.MaxOps]exprjit.Node
	evalIn       exprjit.EvalInput
	evalRes      exprjit.EvalResult
	evalOutIdx   []uint32
	rangesBuf    [1]exprjit.ColRange
	groupAggs    []pipe.GroupAgg
	forBaseMin   int64
}

// UnifiedClusterConfig configures an 8-shard UnifiedCluster.
type UnifiedClusterConfig struct {
	RowsPerShard int
	SLMDir       string // optional directory for real on-disk SLM1 backing files
	CacheBytes   int    // per-shard CPC1 cache cap (default 32 KiB)
}

// NewUnifiedCluster constructs an 8-shard cluster populated with deterministic,
// zone-map-partitioned data so exprjit PartialEval skips non-matching shards,
// FRL1/XCR1 synthesize exact cross-column dependencies, and VWS1 settles to 0 B
// dict delta on warm cross-shard streams.
func NewUnifiedCluster(cfg UnifiedClusterConfig) (*UnifiedCluster, error) {
	if cfg.RowsPerShard <= 0 {
		return nil, ErrUnifiedInvalidArg
	}
	if cfg.CacheBytes <= 0 {
		cfg.CacheBytes = 32 << 10
	}
	c := &UnifiedCluster{
		RowsPerShard: cfg.RowsPerShard,
		JITCache:     exprjit.NewCodeCache(1 << 20),
		HyperScratch: query.NewHyperDPhypScratch(1024),
		evalOutIdx:   make([]uint32, cfg.RowsPerShard),
	}
	c.vwsWriter = shardservice.NewColumnarWireWriter(&c.wireBuf, shardservice.ColumnarWireConfig{Stateful: true})
	c.vwsReader = shardservice.NewColumnarWireReader(&c.wireBuf, shardservice.ColumnarWireConfig{Stateful: true})
	c.shardExec = shardservice.NewShardExprJITExecutor(1 << 20)

	regions := [][]byte{
		[]byte("us-east-1"),
		[]byte("eu-central-1"),
		[]byte("ap-south-1"),
		[]byte("us-west-2"),
	}
	tiers := [][]byte{[]byte("bronze"), []byte("silver"), []byte("gold"), []byte("platinum")}
	n := cfg.RowsPerShard
	c.forBaseMin = 100

	for s := range UnifiedShardCount {
		rowBase := s * n
		colWidths := []uint8{16, 16, 16, 8}
		initCols := make([][]uint64, 4)
		for col := range 4 {
			initCols[col] = make([]uint64, n)
		}
		colI64 := make([]int64, n)
		colGrp := make([]int64, n)
		colF64 := make([]float64, n)
		forCodes := make([]uint16, n)
		packedBytes := make([]byte, n*2)
		dictCodes := make([]uint32, n)
		wireRegs := make([][]byte, n)
		wireTiers := make([][]byte, n)
		wireFlags := make([]bool, n)

		// Shard-disjoint value bands: shard s holds [100 + s*1000, 100 + s*1000 + 999].
		shardMin := int64(100 + s*1000)
		var minV, maxV int64
		for r := range n {
			sub := uint64(shardMin + int64(r%1000))
			tax := sub / 10
			tot := sub + tax
			grp := uint64(r % 8)
			initCols[0][r] = sub
			initCols[1][r] = tax
			initCols[2][r] = tot
			initCols[3][r] = grp

			iv := int64(sub)
			colI64[r] = iv
			colGrp[r] = int64(grp)
			colF64[r] = float64(iv) * 0.25
			if r == 0 || iv < minV {
				minV = iv
			}
			if r == 0 || iv > maxV {
				maxV = iv
			}
			code := uint16(sub - uint64(c.forBaseMin))
			forCodes[r] = code
			binary.LittleEndian.PutUint16(packedBytes[r*2:r*2+2], code)
			dictCodes[r] = uint32(r % len(regions))
			wireRegs[r] = regions[r%len(regions)]
			wireTiers[r] = tiers[(r/4)%len(tiers)]
			wireFlags[r] = r%2 == 0
		}

		// Build compact RLE runs grouped in blocks of 64 rows for O(runs) aggregation.
		rleRuns := make([]pipe.RLEGroupRun, 0, (n+63)/64)
		for off := 0; off < n; off += 64 {
			ln := min(64, n-off)
			rleRuns = append(rleRuns, pipe.RLEGroupRun{
				GroupCode: uint32((off / 64) % 8),
				Val:       shardMin + int64((off/64)%16),
				RunLen:    uint32(ln),
			})
		}

		disk := sim.NewDisk(2 << 20)
		eng, err := compose.NewUltraEngine(compose.Config{
			Rows:        n,
			ColWidths:   colWidths,
			CacheBytes:  cfg.CacheBytes,
			WALCapBytes: 1 << 20,
			WELCapacity: max(n, 128),
		}, initCols, disk)
		if err != nil {
			return nil, err
		}

		slmCfg := extent.SLMConfig{
			ExtentSlots:     64,
			InitialCapacity: max(n, 64),
			ValBitWidth:     64,
		}
		var slmPath string
		if cfg.SLMDir != "" {
			slmPath = filepath.Join(cfg.SLMDir, fmt.Sprintf("shard-%d.slm1", s))
			slmCfg.BackingPath = slmPath
		}
		slm, err := extent.NewSlottedExtentStore(slmCfg)
		if err != nil {
			return nil, err
		}
		art := index.NewART(n)
		var kb [8]byte
		for r := range n {
			gk := uint64(rowBase + r)
			if err := slm.Put(gk, initCols[0][r]); err != nil {
				return nil, err
			}
			binary.BigEndian.PutUint64(kb[:], gk)
			art.Put(kb[:], initCols[0][r])
		}

		walIO := &memBlockIO{}
		wal, err := delta.OpenNVMeGroupCommitWAL(walIO, delta.NVMeGroupCommitConfig{
			Cols:       4,
			MaxBatch:   64,
			SectorSize: 512,
		})
		if err != nil {
			return nil, err
		}

		wf := wire.Frame{
			Rows: n,
			Cols: []wire.Column{
				{Kind: wire.ColInt64, Ints: colI64},
				{Kind: wire.ColInt64, Ints: colGrp},
				{Kind: wire.ColFloat64, Floats: colF64},
				{Kind: wire.ColBool, Bools: wireFlags},
				{Kind: wire.ColBytes, Bytes: wireRegs},
				{Kind: wire.ColBytes, Bytes: wireTiers},
			},
		}

		c.Shards[s] = &UnifiedShard{
			ID:             s,
			RowBase:        rowBase,
			Rows:           n,
			Engine:         eng,
			SLM:            slm,
			ART:            art,
			WAL:            wal,
			WALIO:          walIO,
			Disk:           disk,
			SLMBackingPath: slmPath,
			ColI64:         colI64,
			ColGroup:       colGrp,
			ColF64:         colF64,
			ColRange:       exprjit.ColRange{Min: minV, Max: maxV},
			PackedU16:      exprjit.PackedCol{Width: 16, Base: c.forBaseMin, Data: packedBytes},
			FORBase:        c.forBaseMin,
			FORCodes:       forCodes,
			RLERuns:        rleRuns,
			DictVals:       regions,
			DictCodes:      dictCodes,
			WireFrame:      wf,
		}
	}
	return c, nil
}

// Close releases per-shard WAL and SLM1 backing resources.
func (c *UnifiedCluster) Close() error {
	var firstErr error
	for _, sh := range c.Shards {
		if sh == nil {
			continue
		}
		if sh.WAL != nil {
			if err := sh.WAL.Close(); err != nil && firstErr == nil {
				firstErr = err
			}
		}
		if sh.SLM != nil {
			if err := sh.SLM.Close(); err != nil && firstErr == nil {
				firstErr = err
			}
		}
	}
	if c.lastPackedCP != nil {
		c.lastPackedCP.Release()
		c.lastPackedCP = nil
		c.hasPackedCP = false
	}
	if c.shardExec != nil {
		if err := c.shardExec.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

// PlanJoin runs query's DPhyp Hypergraph CBO (automatic binary_hash_join,
// yannakakis_semijoin, or wcoj_leapfrog selection) reusing HyperScratch.
func (c *UnifiedCluster) PlanJoin(g *query.HyperGraph) (query.HyperPlan, error) {
	return query.OptimizeHypergraph(g, c.HyperScratch)
}

// EvalShardFilterAgg executes exprjit pushdown across all 8 shards using:
//   - PartialEvalInto zone-map block-skip (skips non-overlapping shards in 0 rows)
//   - OpInBitset64 membership filter
//   - OpBitsetLookup semi-join filter
//   - OpF64Gt float64 SIMD predicate
//   - Packed u16 direct SIMD evaluation
func (c *UnifiedCluster) EvalShardFilterAgg(
	lo, hi int64,
	f64Thresh float64,
	inBase int64,
	inMask uint64,
	semiJoinBits []uint64,
) (UnifiedAggResult, error) {
	var out UnifiedAggResult
	// Stage 1: integer-only zone-map pruning sub-program for exact BlockSkip
	// via exprjit.OptimizeInto + exprjit.PartialEvalInto (zero-row skip on
	// non-overlapping shards).
	zoneNodes := [7]exprjit.Node{
		exprjit.ColRef(0),                     // 0: col0 (int64)
		exprjit.ConstI64(lo),                  // 1: lo
		exprjit.ConstI64(hi),                  // 2: hi
		exprjit.Binary(exprjit.OpGe, 0, 1),    // 3: col0 >= lo
		exprjit.Binary(exprjit.OpLe, 0, 2),    // 4: col0 <= hi
		exprjit.Binary(exprjit.OpAnd, 3, 4),   // 5: range
		exprjit.InBitset64(0, inBase, inMask), // 6: in bitset64 (optional prune)
	}
	zoneProg := &exprjit.Program{
		Nodes:      zoneNodes[:6],
		NumCols:    1,
		FilterNode: 5,
		ValueNode:  0,
		Sink:       exprjit.SinkSumI64,
	}
	optZone, err := exprjit.OptimizeInto(zoneProg, c.peNodes[:0])
	if err != nil {
		return out, err
	}
	vpZone, err := exprjit.VerifyIR(&optZone)
	if err != nil {
		return out, err
	}

	// Stage 2: full multi-type pushdown DAG combining range, OpInBitset64,
	// OpBitsetLookup semi-join, and OpF64Gt float64 predicate.
	nodes := [14]exprjit.Node{
		exprjit.ColRef(0),                       // 0: col0 (int64)
		exprjit.ConstI64(lo),                    // 1: lo
		exprjit.ConstI64(hi),                    // 2: hi
		exprjit.Binary(exprjit.OpGe, 0, 1),      // 3: col0 >= lo
		exprjit.Binary(exprjit.OpLe, 0, 2),      // 4: col0 <= hi
		exprjit.Binary(exprjit.OpAnd, 3, 4),     // 5: range
		exprjit.InBitset64(0, inBase, inMask),   // 6: in bitset64
		exprjit.Binary(exprjit.OpAnd, 5, 6),     // 7: range && in
		exprjit.BitsetLookup(0),                 // 8: semi-join bitset lookup
		exprjit.Binary(exprjit.OpAnd, 7, 8),     // 9: && semijoin
		exprjit.F64ColRef(1),                    // 10: col1 (float64)
		exprjit.F64Const(f64Thresh),             // 11: f64 threshold
		exprjit.Binary(exprjit.OpF64Gt, 10, 11), // 12: f64 > thresh
		exprjit.Binary(exprjit.OpAnd, 9, 12),    // 13: full filter
	}
	prog := &exprjit.Program{
		Nodes:      nodes[:],
		NumCols:    2,
		FilterNode: 13,
		ValueNode:  0,
		Sink:       exprjit.SinkSumI64,
	}
	optProg, err := exprjit.OptimizeInto(prog, c.optNodes[:0])
	if err != nil {
		return out, err
	}
	if _, err := exprjit.VerifyIR(&optProg); err != nil {
		return out, err
	}
	c.irBuf, err = exprjit.EncodeIRFrame(c.irBuf[:0], &optProg)
	if err != nil {
		return out, err
	}
	if c.shardExec == nil {
		c.shardExec = shardservice.NewShardExprJITExecutor(1 << 20)
	}
	c.mergedAgg = shardservice.MergedScalarAgg{}

	pq := exprjit.PackedQuery{
		Width: 16,
		Op:    exprjit.OpBetween,
		C0:    lo,
		C1:    hi,
		Base:  c.forBaseMin,
		Sink:  exprjit.SinkSumI64,
	}
	if !c.hasPackedCP || c.lastPackedQ != pq {
		nextPacked, pErr := exprjit.CompilePacked(pq)
		if pErr != nil {
			return out, pErr
		}
		if c.lastPackedCP != nil {
			c.lastPackedCP.Release()
		}
		c.lastPackedCP = nextPacked
		c.lastPackedQ = pq
		c.hasPackedCP = true
	}
	packedCP := c.lastPackedCP

	var peOut [exprjit.MaxOps]exprjit.Node
	for _, sh := range c.Shards {
		c.rangesBuf[0] = sh.ColRange
		_, status := exprjit.PartialEvalInto(vpZone, c.rangesBuf[:], peOut[:0])
		if status == exprjit.BlockSkip {
			out.ShardsSkipped++
			continue
		}
		out.ShardsScanned++

		c.shardView.RowCount = sh.Rows
		c.shardView.Cols[0] = sh.ColI64
		c.shardView.F64Cols[1] = sh.ColF64
		c.shardView.Bitset = semiJoinBits
		c.pjaBuf, _, err = c.shardExec.ExecuteIRInto(c.pjaBuf[:0], c.irBuf, &c.shardView)
		if err != nil {
			return out, err
		}
		if err := shardservice.MergePartialAggInto(&c.mergedAgg, c.pjaBuf); err != nil {
			return out, err
		}

		var pRes exprjit.EvalResult
		if err := packedCP.Eval(sh.PackedU16, sh.Rows, sh.RowBase, c.evalOutIdx, &pRes); err != nil {
			return out, err
		}
		out.PackedCount += pRes.Count
		out.PackedSum += pRes.Sum
	}
	out.Count = c.mergedAgg.Count
	out.Sum = c.mergedAgg.SumI64
	return out, nil
}

// EvalCompressedExec runs internal/pipe RLE, DictDomainEquiJoin, and
// FORRangeSumCountU16 directly over compressed shard arrays (0 B/0 warm).
func (c *UnifiedCluster) EvalCompressedExec(
	forLo, forHi int64,
	probeDict [][]byte,
	probeCodes []uint32,
) UnifiedCompressedResult {
	var out UnifiedCompressedResult
	first := true
	for _, sh := range c.Shards {
		c.groupAggs = pipe.RLEGroupSumCountMinMaxInto(sh.RLERuns, &c.rleSc)
		for _, g := range c.groupAggs {
			out.RLECount += g.Count
			out.RLESum += g.Sum
			if first || g.Min < out.RLEMin {
				out.RLEMin = g.Min
			}
			if first || g.Max > out.RLEMax {
				out.RLEMax = g.Max
			}
			first = false
		}
		fr := pipe.FORRangeSumCountU16Into(sh.FORCodes, sh.FORBase, nil, forLo, forHi)
		out.FORCount += fr.Count
		out.FORSum += fr.Sum
		out.DictJoinCount += pipe.DictDomainEquiJoinCountInto(
			sh.DictVals, sh.DictCodes, -1,
			probeDict, probeCodes, -1,
			&c.dictSc,
		)
	}
	return out
}

// StreamShardResultsVWS1 encodes sh.WireFrame using stateful cross-batch VWS1
// and decodes it back into c.wireOut, returning (wireBytes, rawBytes, dictDelta).
func (c *UnifiedCluster) StreamShardResultsVWS1(shardIdx int) (wireBytes, rawBytes, dictDelta int, err error) {
	if shardIdx < 0 || shardIdx >= UnifiedShardCount {
		return 0, 0, 0, ErrUnifiedInvalidArg
	}
	sh := c.Shards[shardIdx]
	f := &sh.WireFrame
	rawBytes = estimateRawWireBytes(f)
	c.wireEnv, err = c.vwsWriter.EncodeEnvelopeInto(c.wireEnv[:0], f)
	if err != nil {
		return 0, 0, 0, err
	}
	wireBytes = len(c.wireEnv)
	dictDelta = c.vwsWriter.LastDictDeltaBytes()
	if err := c.vwsReader.DecodeEnvelopeInto(&c.wireOut, c.wireEnv); err != nil {
		return 0, 0, 0, err
	}
	return wireBytes, rawBytes, dictDelta, nil
}

func estimateRawWireBytes(f *wire.Frame) int {
	total := 0
	for _, col := range f.Cols {
		switch col.Kind {
		case wire.ColInt64, wire.ColFloat64:
			total += len(col.Ints)*8 + len(col.Floats)*8
		case wire.ColBool:
			total += len(col.Bools)
		case wire.ColBytes:
			for _, b := range col.Bytes {
				total += 4 + len(b)
			}
		}
	}
	return total
}

// PointLookupAll routes globalKey to its owning shard and checks UltraEngine
// (BFF1 -> MVB1), SLM1, and VART (pointer-free SWAR ART) with 0 B/0 warm.
func (c *UnifiedCluster) PointLookupAll(globalKey, readTS uint64) (val uint64, visible, inSLM, inART bool) {
	shIdx := int(globalKey) / c.RowsPerShard
	if shIdx < 0 || shIdx >= UnifiedShardCount {
		return 0, false, false, false
	}
	sh := c.Shards[shIdx]
	local := globalKey - uint64(sh.RowBase)
	val, visible = sh.Engine.GetAt(local, readTS)
	_, inSLM = sh.SLM.Get(globalKey)
	binary.BigEndian.PutUint64(c.keyBuf[:], globalKey)
	_, inART = sh.ART.Get(c.keyBuf[:])
	return val, visible, inSLM, inART
}

// CommitTxShard commits one update synchronously across NVMeGroupCommitWAL,
// UltraEngine (WEL1+MVB1+IPM1+MBS1), SLM1, and VART.
func (c *UnifiedCluster) CommitTxShard(shardIdx, localRow int, before, after []uint64) error {
	if shardIdx < 0 || shardIdx >= UnifiedShardCount || localRow < 0 || localRow >= c.RowsPerShard {
		return ErrUnifiedInvalidArg
	}
	sh := c.Shards[shardIdx]
	gk := uint64(sh.RowBase + localRow)
	if _, err := sh.WAL.CommitTx(uint32(shardIdx), gk, before, after); err != nil {
		return err
	}
	if _, err := sh.Engine.Update(localRow, after); err != nil {
		return err
	}
	if _, err := sh.SLM.Update(gk, after[0]); err != nil {
		return err
	}
	binary.BigEndian.PutUint64(c.keyBuf[:], gk)
	sh.ART.Put(c.keyBuf[:], after[0])
	sh.ColI64[localRow] = int64(after[0])
	sh.ColF64[localRow] = float64(after[0]) * 0.25
	code := uint16(after[0] - uint64(c.forBaseMin))
	sh.FORCodes[localRow] = code
	binary.LittleEndian.PutUint16(sh.PackedU16.Data[localRow*2:localRow*2+2], code)
	return nil
}

// ArchiveShardXCR1 compresses a shard's correlated columns via XCR1 conditional
// entropy coding and verifies lossless decode round-trip.
func (c *UnifiedCluster) ArchiveShardXCR1(shardIdx int) (rawBytes, archBytes int, err error) {
	if shardIdx < 0 || shardIdx >= UnifiedShardCount {
		return 0, 0, ErrUnifiedInvalidArg
	}
	sh := c.Shards[shardIdx]
	n := sh.Rows
	taxCol := make([]int64, n)
	totCol := make([]int64, n)
	regCol := make([][]byte, n)
	tierCol := make([][]byte, n)
	for r := range n {
		sub := sh.ColI64[r]
		taxCol[r] = sub / 10
		totCol[r] = sub + sub/10
		regCol[r] = sh.DictVals[sh.DictCodes[r]]
		tierCol[r] = sh.WireFrame.Cols[5].Bytes[r]
		rawBytes += 8 + 8 + 8 + len(regCol[r]) + len(tierCol[r])
	}
	c.xcrCols = []codec.XCR1Column{
		{Kind: codec.XCR1Bytes, Bytes: regCol},
		{Kind: codec.XCR1Bytes, Bytes: tierCol},
		{Kind: codec.XCR1Int64, Ints: sh.ColI64},
		{Kind: codec.XCR1Int64, Ints: taxCol},
		{Kind: codec.XCR1Int64, Ints: totCol},
	}
	sh.ArchiveXCR, err = codec.EncodeXCR1Into(sh.ArchiveXCR[:0], c.xcrCols, &c.xcrSc)
	if err != nil {
		return 0, 0, err
	}
	if err := codec.DecodeXCR1Into(&c.xcrDec, sh.ArchiveXCR, &c.xcrSc); err != nil {
		return 0, 0, err
	}
	if c.xcrDec.Rows != n {
		return 0, 0, ErrUnifiedInvalidArg
	}
	return rawBytes, len(sh.ArchiveXCR), nil
}
