package gateway

import (
	"fmt"
	"math"
	"slices"
	"strconv"

	"github.com/thesyncim/vibedb/internal/colwire"
	"github.com/thesyncim/vibedb/internal/exchange"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
)

// DistributedWindowMode selects whether a distributed WINDOW operator runs
// zero-shuffle on each shard or hash-repartitions rows through XCB2 blocks.
type DistributedWindowMode uint8

const (
	// WindowModeAligned executes shard-local WINDOW with zero network shuffle
	// because every distribution key column is included in PARTITION BY.
	WindowModeAligned DistributedWindowMode = iota + 1
	// WindowModeRepartition hash-repartitions rows in XCB2/CSB2 blocks by the
	// PARTITION BY keys (or to partition 0 when PARTITION BY is empty).
	WindowModeRepartition
)

// String returns a human-readable mode label.
func (m DistributedWindowMode) String() string {
	switch m {
	case WindowModeAligned:
		return "aligned_zero_shuffle"
	case WindowModeRepartition:
		return "xcb2_repartition"
	default:
		return "unknown"
	}
}

// DistWindowFunc identifies a supported distributed window function.
type DistWindowFunc uint8

const (
	WinRowNumber DistWindowFunc = iota + 1
	WinRank
	WinDenseRank
	WinSum
	WinCount
	WinMin
	WinMax
	WinAvg
	WinLag
	WinLead
	WinTotalSum
	WinTotalCount
)

// WindowFuncSpec describes one output window column appended after all input columns.
type WindowFuncSpec struct {
	Func   DistWindowFunc
	ArgCol int // ignored for ROW_NUMBER/RANK/DENSE_RANK; < 0 means COUNT(*)
	Offset int // LAG/LEAD distance (defaults to 1 when <= 0)
}

// DistributedWindowPlan specifies how to execute a multi-shard WINDOW operator.
type DistributedWindowPlan struct {
	Mode          DistributedWindowMode
	PartitionCols []int
	OrderKeys     []OrderKey
	Funcs         []WindowFuncSpec
	DistKeyCols   []int
}

// PlanDistributedWindow automatically chooses zero-shuffle shard-local WINDOW
// when the table's distribution key columns form a subset of PARTITION BY, and
// XCB2 hash-repartitioning otherwise.
func PlanDistributedWindow(
	partitionCols []int,
	distKeyCols []int,
	orderKeys []OrderKey,
	funcs []WindowFuncSpec,
) (DistributedWindowPlan, error) {
	if len(funcs) == 0 {
		return DistributedWindowPlan{}, fmt.Errorf("%w: distributed window plan has no functions", ErrMergeAggregate)
	}
	for _, c := range partitionCols {
		if c < 0 {
			return DistributedWindowPlan{}, fmt.Errorf("%w: negative PARTITION BY column %d", ErrMergeColumn, c)
		}
	}
	for _, k := range orderKeys {
		if k.Column < 0 {
			return DistributedWindowPlan{}, fmt.Errorf("%w: negative ORDER BY column %d", ErrMergeColumn, k.Column)
		}
	}
	aligned := false
	if len(distKeyCols) > 0 && len(partitionCols) > 0 {
		aligned = true
		for _, dc := range distKeyCols {
			if !slices.Contains(partitionCols, dc) {
				aligned = false
				break
			}
		}
	}
	mode := WindowModeRepartition
	if aligned {
		mode = WindowModeAligned
	}
	return DistributedWindowPlan{
		Mode:          mode,
		PartitionCols: slices.Clone(partitionCols),
		OrderKeys:     slices.Clone(orderKeys),
		Funcs:         slices.Clone(funcs),
		DistKeyCols:   slices.Clone(distKeyCols),
	}, nil
}

// WindowPartitionAligned reports whether PARTITION BY pointers cover every
// shard distribution-key pointer so zero-shuffle execution is exact.
func WindowPartitionAligned(partitionPointers, distKeyPointers []string) bool {
	if len(distKeyPointers) == 0 || len(partitionPointers) == 0 {
		return false
	}
	for _, dk := range distKeyPointers {
		if !slices.Contains(partitionPointers, dk) {
			return false
		}
	}
	return true
}

// PlanDistributedWindowModeFromSQL inspects every window specification in stmt
// against the table's shard distribution key pointers and returns
// WindowModeAligned iff every window's PARTITION BY contains the full
// distribution key.
func PlanDistributedWindowModeFromSQL(stmt *sqlast.SelectStmt, distKeyPointers []string) DistributedWindowMode {
	if stmt == nil || len(distKeyPointers) == 0 {
		return WindowModeRepartition
	}
	found := false
	var buf [64]byte
	var parts []string
	check := func(spec sqlast.WindowSpec) bool {
		parts = parts[:0]
		for _, p := range spec.PartitionBy {
			if p == nil {
				return false
			}
			parts = append(parts, string(p.AppendPointer(buf[:0])))
		}
		return WindowPartitionAligned(parts, distKeyPointers)
	}
	for i := range stmt.Columns {
		w := stmt.Columns[i].Window
		if w == nil {
			continue
		}
		found = true
		spec := w.Spec
		if spec.Name != "" {
			for j := range stmt.Windows {
				if stmt.Windows[j].Name == spec.Name {
					spec = stmt.Windows[j].Spec
					break
				}
			}
		}
		if !check(spec) {
			return WindowModeRepartition
		}
	}
	if !found {
		return WindowModeRepartition
	}
	return WindowModeAligned
}

// WindowExecScratch holds reusable, mostly pointer-free (noscan) buffers for
// zero-alloc warm distributed WINDOW execution (both aligned and XCB2
// repartitioned modes).
type WindowExecScratch struct {
	// Sorting & partition boundaries (100% noscan).
	orderIdx   []int32
	tmpIdx     []int32
	partBounds []int32
	keyI64     []int64
	keyNull    []uint8
	ordI64     []int64
	ordNull    []uint8

	// Reusable window computation buffers (per-shard/dest so outputs never alias).
	inCols       [][]query.Cell
	shardOutCols [][][]query.Cell // [destOrShard][col]
	arena        []byte

	// XCB2 hash-repartitioning buffers (100% noscan routing arrays).
	places      []uint32
	counts      []int32
	starts      []int32
	posBuf      []int32
	posInts     []int
	encTmp      colwire.Rows
	encBuf      []byte
	batches     [][]exchange.Batch // [dest][srcShard]
	partColBufs [][][]query.Cell   // [dest][col] gathered cell buffers
	partRows    []colwire.Rows     // [dest]
	dec         exchange.BlockDecoder
	decTmp      colwire.Rows
	ownArena    aggCellArena
	alignedRows []colwire.Rows
	keyHashes   []uint64
	keyTmp      []byte

	// Fast-path flags for single int64 partition + order keys.
	fastPartI64 bool
	fastOrdI64  bool
	ordDesc     bool
	ordNulls    sqlast.WindowNullOrder
}

// ExecuteDistributedWindow runs plan across shardRows using either:
//   - WindowModeAligned: zero-shuffle shard-local WINDOW execution
//   - WindowModeRepartition: XCB2/CSB2 hash-repartition by PARTITION BY keys
//     via internal/exchange followed by per-partition WINDOW execution.
//
// Results are returned in shard/partition slices in dstParts and total shuffle
// wire bytes are reported in shuffleWireBytes (always 0 for WindowModeAligned).
// Warm calls reusing dstParts and sc execute with 0 B/op, 0 allocs/op.
func ExecuteDistributedWindow(
	dstParts *[]colwire.Rows,
	shardRows []colwire.Rows,
	plan DistributedWindowPlan,
	numPartitions int,
	sc *WindowExecScratch,
) (shuffleWireBytes int64, err error) {
	if dstParts == nil {
		return 0, ErrMergeAggregate
	}
	if len(plan.Funcs) == 0 {
		return 0, fmt.Errorf("%w: distributed window plan has no functions", ErrMergeAggregate)
	}
	sc.arena = sc.arena[:0]
	sc.ownArena.reset()
	inWidth := 0
	for i := range shardRows {
		if shardRows[i].Len() > 0 {
			inWidth = shardRows[i].Columns()
			break
		}
	}
	if inWidth == 0 {
		*dstParts = (*dstParts)[:0]
		return 0, nil
	}
	if plan.Mode == WindowModeAligned {
		out := slices.Grow((*dstParts)[:0], len(shardRows))[:len(shardRows)]
		outWidth := inWidth + len(plan.Funcs)
		sc.shardOutCols = ensureColMatrix(sc.shardOutCols, len(shardRows), outWidth)
		for s := range shardRows {
			if shardRows[s].Len() == 0 {
				out[s].Reset(0)
				continue
			}
			if err := evalLocalPartitionedWindow(&out[s], &shardRows[s], plan, sc, sc.shardOutCols[s]); err != nil {
				return 0, err
			}
		}
		*dstParts = out
		return 0, nil
	}

	// WindowModeRepartition: hash-repartition all shards into numDests
	// destination partitions via XCB2/CSB2 blocks.
	numDests := numPartitions
	if len(plan.PartitionCols) == 0 {
		numDests = 1 // global unpartitioned window gathers to partition 0
	} else if numDests <= 0 {
		numDests = len(shardRows)
	}
	if numDests <= 0 {
		numDests = 1
	}

	nShards := len(shardRows)
	// Ensure reusable [numDests][nShards] batch matrix and per-dest buffers.
	sc.batches = ensureBatchMatrix(sc.batches, numDests, nShards)
	sc.partRows = slices.Grow(sc.partRows[:0], numDests)[:numDests]
	sc.partColBufs = ensureColMatrix(sc.partColBufs, numDests, inWidth)
	sc.encBuf = sc.encBuf[:0]

	// Phase 1: Partition each shard's rows by PARTITION BY keys and encode
	// each non-empty bucket into a compact XCB2/CSB2 exchange.Batch.
	for s := range nShards {
		sr := &shardRows[s]
		n := sr.Len()
		if n == 0 {
			for d := range numDests {
				sc.batches[d][s] = exchange.Batch{}
			}
			continue
		}
		if sr.Columns() != inWidth {
			return 0, ErrMergeSchema
		}
		sc.inCols = rowCols(sr, inWidth, sc.inCols)
		sc.places = slices.Grow(sc.places[:0], n)[:n]
		if numDests == 1 {
			clear(sc.places)
		} else {
			computePartitionPlaces(sc, sc.inCols, plan.PartitionCols, n, uint32(numDests))
		}

		// Counting-sort row indices by destination partition (0 allocs warm).
		sc.counts = slices.Grow(sc.counts[:0], numDests)[:numDests]
		sc.starts = slices.Grow(sc.starts[:0], numDests+1)[:numDests+1]
		sc.posInts = slices.Grow(sc.posInts[:0], n)[:n]
		clear(sc.counts)
		for r := range n {
			sc.counts[sc.places[r]]++
		}
		sc.starts[0] = 0
		for d := range numDests {
			sc.starts[d+1] = sc.starts[d] + sc.counts[d]
		}
		copy(sc.counts, sc.starts[:numDests])
		for r := range n {
			d := sc.places[r]
			idx := sc.counts[d]
			sc.counts[d] = idx + 1
			sc.posInts[idx] = r
		}

		for d := range numDests {
			lo, hi := int(sc.starts[d]), int(sc.starts[d+1])
			cnt := hi - lo
			if cnt == 0 {
				sc.batches[d][s] = exchange.Batch{}
				continue
			}
			sc.encTmp.SelectInto(sr, sc.posInts[lo:hi])
			encStart := len(sc.encBuf)
			var encErr error
			sc.encBuf, encErr = exchange.AppendBlock(sc.encBuf, &sc.encTmp, exchange.MaxBatchBytes)
			if encErr != nil {
				return shuffleWireBytes, encErr
			}
			chunk := sc.encBuf[encStart:]
			shuffleWireBytes += int64(len(chunk))
			sc.batches[d][s] = exchange.Batch{
				Producer: uint16(s),
				Rows:     uint32(cnt),
				Data:     chunk,
				Final:    true,
			}
		}
	}

	// Phase 2: On each destination partition, decode all incoming XCB2/CSB2
	// batches into a contiguous row buffer and run the local WINDOW operator.
	outWidth := inWidth + len(plan.Funcs)
	sc.shardOutCols = ensureColMatrix(sc.shardOutCols, numDests, outWidth)
	out := slices.Grow((*dstParts)[:0], numDests)[:numDests]
	for d := range numDests {
		totalRows := 0
		for s := range nShards {
			totalRows += int(sc.batches[d][s].Rows)
		}
		if totalRows == 0 {
			out[d].Reset(0)
			continue
		}
		if sc.partRows[d].Columns() != inWidth || sc.partRows[d].Len() != totalRows {
			sc.partRows[d].Reset(0)
		}
		for c := range inWidth {
			sc.partColBufs[d][c] = slices.Grow(sc.partColBufs[d][c][:0], totalRows)[:0]
		}
		for s := range nShards {
			b := &sc.batches[d][s]
			if b.Rows == 0 || len(b.Data) == 0 {
				continue
			}
			if err := sc.dec.Read(&sc.decTmp, b, inWidth); err != nil {
				return shuffleWireBytes, err
			}
			for c := range inWidth {
				srcCol := sc.decTmp.Column(c)
				dstCol := sc.partColBufs[d][c]
				for i := range srcCol {
					dstCol = append(dstCol, ownCellIfBorrowed(&sc.ownArena, srcCol[i]))
				}
				sc.partColBufs[d][c] = dstCol
			}
		}
		for c := range inWidth {
			sc.partRows[d].SetColumn(c, sc.partColBufs[d][c])
		}
		if err := evalLocalPartitionedWindow(&out[d], &sc.partRows[d], plan, sc, sc.shardOutCols[d]); err != nil {
			return shuffleWireBytes, err
		}
	}
	*dstParts = out
	return shuffleWireBytes, nil
}

func ensureBatchMatrix(m [][]exchange.Batch, rows, cols int) [][]exchange.Batch {
	m = slices.Grow(m[:0], rows)[:rows]
	for r := range rows {
		m[r] = slices.Grow(m[r][:0], cols)[:cols]
	}
	return m
}

func ensureColMatrix(m [][][]query.Cell, rows, cols int) [][][]query.Cell {
	m = slices.Grow(m[:0], rows)[:rows]
	for r := range rows {
		m[r] = slices.Grow(m[r][:0], cols)[:cols]
	}
	return m
}

// ownCellIfBorrowed copies variable-length payloads out of BlockDecoder's
// transient arena into the reusable chunked arena so subsequent decodes never
// alias earlier rows. Fast-path int64/bool/null cells pass through unchanged.
func ownCellIfBorrowed(arena *aggCellArena, c query.Cell) query.Cell {
	if c.Payload() == nil {
		return c
	}
	return arena.own(c)
}

// computePartitionPlaces computes deterministic exchange.PartitionFor buckets
// matching GROUP BY identity (1 == 1.0, NULL hashes to a single bucket) with
// 0 B/op, 0 allocs/op warm. Hashes are strictly identical across shards even
// when one shard holds only int64 and another mixes int64 and float 1.0.
func computePartitionPlaces(
	sc *WindowExecScratch,
	cols [][]query.Cell,
	partCols []int,
	n int,
	numParts uint32,
) {
	if len(partCols) == 1 {
		kc := cols[partCols[0]]
		var buf [9]byte
		allIntOrNull := true
		for r := range n {
			c := &kc[r]
			if v, ok := c.Int64(); ok {
				buf[0] = 2
				uv := uint64(v)
				buf[1] = byte(uv)
				buf[2] = byte(uv >> 8)
				buf[3] = byte(uv >> 16)
				buf[4] = byte(uv >> 24)
				buf[5] = byte(uv >> 32)
				buf[6] = byte(uv >> 40)
				buf[7] = byte(uv >> 48)
				buf[8] = byte(uv >> 56)
				h := hashBytesFNV1a(buf[:])
				p, _ := exchange.PartitionFor(h, numParts)
				sc.places[r] = p
			} else if c.IsNull() {
				buf[0] = 0
				h := hashBytesFNV1a(buf[:1])
				p, _ := exchange.PartitionFor(h, numParts)
				sc.places[r] = p
			} else {
				allIntOrNull = false
				break
			}
		}
		if allIntOrNull {
			return
		}
	}
	for r := range n {
		buf := sc.keyTmp[:0]
		for _, ci := range partCols {
			buf = encodeCanonicalKeyCell(buf, &cols[ci][r])
		}
		sc.keyTmp = buf
		h := hashBytesFNV1a(buf)
		p, _ := exchange.PartitionFor(h, numParts)
		sc.places[r] = p
	}
}

// evalLocalPartitionedWindow evaluates all window specs over src rows and
// writes input columns + window output columns into dst (0 B/op, 0 allocs/op warm).
func evalLocalPartitionedWindow(
	dst *colwire.Rows,
	src *colwire.Rows,
	plan DistributedWindowPlan,
	sc *WindowExecScratch,
	outCols [][]query.Cell,
) error {
	n := src.Len()
	inWidth := src.Columns()
	nFuncs := len(plan.Funcs)
	outWidth := inWidth + nFuncs
	if n == 0 {
		dst.Reset(0)
		return nil
	}
	sc.inCols = rowCols(src, inWidth, sc.inCols)
	for _, c := range plan.PartitionCols {
		if c >= inWidth {
			return ErrMergeColumn
		}
	}
	for _, k := range plan.OrderKeys {
		if k.Column >= inWidth {
			return ErrMergeColumn
		}
	}
	for _, f := range plan.Funcs {
		if f.Func != WinRowNumber && f.Func != WinRank && f.Func != WinDenseRank && f.ArgCol >= inWidth {
			return ErrMergeColumn
		}
	}

	sc.orderIdx = slices.Grow(sc.orderIdx[:0], n)[:n]
	sc.tmpIdx = slices.Grow(sc.tmpIdx[:0], n)[:n]
	for i := range n {
		sc.orderIdx[i] = int32(i)
	}

	// Detect register-level int64/nullable-int64 fast path for single-key partition + order.
	sc.fastPartI64 = false
	if len(plan.PartitionCols) == 1 {
		pc := sc.inCols[plan.PartitionCols[0]]
		sc.keyI64 = slices.Grow(sc.keyI64[:0], n)[:n]
		sc.keyNull = slices.Grow(sc.keyNull[:0], n)[:n]
		ok := true
		for i := range n {
			if v, isInt := pc[i].Int64(); isInt {
				sc.keyI64[i] = v
				sc.keyNull[i] = 0
			} else if pc[i].IsNull() {
				sc.keyI64[i] = 0
				sc.keyNull[i] = 1
			} else {
				ok = false
				break
			}
		}
		sc.fastPartI64 = ok
	}
	sc.fastOrdI64 = false
	if len(plan.OrderKeys) == 1 {
		k := plan.OrderKeys[0]
		oc := sc.inCols[k.Column]
		sc.ordI64 = slices.Grow(sc.ordI64[:0], n)[:n]
		sc.ordNull = slices.Grow(sc.ordNull[:0], n)[:n]
		ok := true
		for i := range n {
			if v, isInt := oc[i].Int64(); isInt {
				sc.ordI64[i] = v
				sc.ordNull[i] = 0
			} else if oc[i].IsNull() {
				sc.ordI64[i] = 0
				sc.ordNull[i] = 1
			} else {
				ok = false
				break
			}
		}
		sc.fastOrdI64 = ok
		sc.ordDesc = k.Desc
		sc.ordNulls = k.Nulls
	}

	// Zero-alloc iterative stable merge sort on (PARTITION BY..., ORDER BY...).
	if len(plan.PartitionCols) > 0 || len(plan.OrderKeys) > 0 {
		stableSortWindowIdx(sc, plan.PartitionCols, plan.OrderKeys)
	}

	// Identify contiguous partition spans inside sc.orderIdx.
	sc.partBounds = slices.Grow(sc.partBounds[:0], 2)[:0]
	if len(plan.PartitionCols) == 0 {
		sc.partBounds = append(sc.partBounds, 0, int32(n))
	} else {
		pStart := 0
		for i := 1; i < n; i++ {
			if cmpWindowPartition(sc, plan.PartitionCols, int(sc.orderIdx[i-1]), int(sc.orderIdx[i])) != 0 {
				sc.partBounds = append(sc.partBounds, int32(pStart), int32(i))
				pStart = i
			}
		}
		sc.partBounds = append(sc.partBounds, int32(pStart), int32(n))
	}

	// Write into caller-supplied per-destination output buffers (no cross-shard aliasing).
	if dst.Columns() != outWidth || dst.Len() != n {
		dst.Reset(0)
	}
	for c := range inWidth {
		col := slices.Grow(outCols[c][:0], n)[:n]
		copy(col, sc.inCols[c])
		outCols[c] = col
		dst.SetColumn(c, col)
	}
	for f := range nFuncs {
		wc := slices.Grow(outCols[inWidth+f][:0], n)[:n]
		outCols[inWidth+f] = wc
	}

	// Evaluate every window function partition-by-partition, writing directly to original row indices.
	ordIdx := sc.orderIdx
	for bi := 0; bi < len(sc.partBounds); bi += 2 {
		pLo := int(sc.partBounds[bi])
		pHi := int(sc.partBounds[bi+1])
		for fi, spec := range plan.Funcs {
			evalWindowFuncPartition(sc, spec, plan.OrderKeys, ordIdx[pLo:pHi], outCols[inWidth+fi])
		}
	}

	for fi := range nFuncs {
		dst.SetColumn(inWidth+fi, outCols[inWidth+fi])
	}
	return nil
}

func cmpWindowPartition(sc *WindowExecScratch, partCols []int, a, b int) int {
	if sc.fastPartI64 {
		na, nb := sc.keyNull[a], sc.keyNull[b]
		if na != nb {
			if na != 0 {
				return -1
			}
			return 1
		}
		if na != 0 {
			return 0
		}
		va, vb := sc.keyI64[a], sc.keyI64[b]
		if va < vb {
			return -1
		}
		if va > vb {
			return 1
		}
		return 0
	}
	for _, c := range partCols {
		if cmp := query.CompareCells(&sc.inCols[c][a], &sc.inCols[c][b]); cmp != 0 {
			return cmp
		}
	}
	return 0
}

func cmpWindowOrder(sc *WindowExecScratch, orderKeys []OrderKey, a, b int) int {
	if sc.fastOrdI64 {
		na, nb := sc.ordNull[a], sc.ordNull[b]
		if na != nb {
			nullsFirst := sc.ordNulls == sqlast.WindowNullsFirst ||
				(sc.ordNulls != sqlast.WindowNullsLast && sc.ordDesc)
			if na != 0 {
				if nullsFirst {
					return -1
				}
				return 1
			}
			if nullsFirst {
				return 1
			}
			return -1
		}
		if na != 0 {
			return 0
		}
		va, vb := sc.ordI64[a], sc.ordI64[b]
		if va != vb {
			if va < vb {
				if sc.ordDesc {
					return 1
				}
				return -1
			}
			if sc.ordDesc {
				return -1
			}
			return 1
		}
		return 0
	}
	for i := range orderKeys {
		k := orderKeys[i]
		if cmp := compareOrderedCells(&sc.inCols[k.Column][a], &sc.inCols[k.Column][b], k); cmp != 0 {
			return cmp
		}
	}
	return 0
}

// stableSortWindowIdx performs a zero-alloc iterative bottom-up stable merge
// sort over sc.orderIdx comparing (PARTITION BY..., ORDER BY...).
func stableSortWindowIdx(sc *WindowExecScratch, partCols []int, orderKeys []OrderKey) {
	n := len(sc.orderIdx)
	if n < 2 {
		return
	}
	less := func(a, b int) bool {
		if len(partCols) > 0 {
			if c := cmpWindowPartition(sc, partCols, a, b); c != 0 {
				return c < 0
			}
		}
		if len(orderKeys) > 0 {
			if c := cmpWindowOrder(sc, orderKeys, a, b); c != 0 {
				return c < 0
			}
		}
		return false
	}
	// Small runs sorted via insertion sort.
	const insThreshold = 24
	idx := sc.orderIdx
	for start := 0; start < n; start += insThreshold {
		end := min(start+insThreshold, n)
		for i := start + 1; i < end; i++ {
			v := idx[i]
			j := i - 1
			for j >= start && less(int(v), int(idx[j])) {
				idx[j+1] = idx[j]
				j--
			}
			idx[j+1] = v
		}
	}
	if n <= insThreshold {
		return
	}
	src := idx
	dst := sc.tmpIdx
	for width := insThreshold; width < n; width <<= 1 {
		for lo := 0; lo < n; lo += width << 1 {
			mid := min(lo+width, n)
			hi := min(lo+(width<<1), n)
			if mid >= hi {
				copy(dst[lo:hi], src[lo:hi])
				continue
			}
			// Already ordered fast check.
			if !less(int(src[mid]), int(src[mid-1])) {
				copy(dst[lo:hi], src[lo:hi])
				continue
			}
			i, j, k := lo, mid, lo
			for i < mid && j < hi {
				if less(int(src[j]), int(src[i])) {
					dst[k] = src[j]
					j++
				} else {
					dst[k] = src[i]
					i++
				}
				k++
			}
			if i < mid {
				copy(dst[k:hi], src[i:mid])
			} else {
				copy(dst[k:hi], src[j:hi])
			}
		}
		src, dst = dst, src
	}
	if &src[0] != &sc.orderIdx[0] {
		copy(sc.orderIdx, src)
	}
}

func evalWindowFuncPartition(
	sc *WindowExecScratch,
	spec WindowFuncSpec,
	orderKeys []OrderKey,
	part []int32,
	out []query.Cell,
) {
	pn := len(part)
	switch spec.Func {
	case WinRowNumber:
		for i, r := range part {
			out[r] = query.Int64Cell(int64(i + 1))
		}
	case WinRank:
		rank := int64(1)
		for i, r := range part {
			if i > 0 && len(orderKeys) > 0 && cmpWindowOrder(sc, orderKeys, int(part[i-1]), int(r)) != 0 {
				rank = int64(i + 1)
			}
			out[r] = query.Int64Cell(rank)
		}
	case WinDenseRank:
		rank := int64(1)
		for i, r := range part {
			if i > 0 && len(orderKeys) > 0 && cmpWindowOrder(sc, orderKeys, int(part[i-1]), int(r)) != 0 {
				rank++
			}
			out[r] = query.Int64Cell(rank)
		}
	case WinLag:
		off := spec.Offset
		if off <= 0 {
			off = 1
		}
		arg := sc.inCols[spec.ArgCol]
		for i, r := range part {
			if i-off < 0 {
				out[r] = query.NullCell()
			} else {
				out[r] = arg[part[i-off]]
			}
		}
	case WinLead:
		off := spec.Offset
		if off <= 0 {
			off = 1
		}
		arg := sc.inCols[spec.ArgCol]
		for i, r := range part {
			if i+off >= pn {
				out[r] = query.NullCell()
			} else {
				out[r] = arg[part[i+off]]
			}
		}
	case WinCount:
		var cnt int64
		for _, r := range part {
			if spec.ArgCol < 0 || !sc.inCols[spec.ArgCol][r].IsNull() {
				cnt++
			}
			out[r] = query.Int64Cell(cnt)
		}
	case WinTotalCount:
		var cnt int64
		for _, r := range part {
			if spec.ArgCol < 0 || !sc.inCols[spec.ArgCol][r].IsNull() {
				cnt++
			}
		}
		cell := query.Int64Cell(cnt)
		for _, r := range part {
			out[r] = cell
		}
	case WinSum:
		arg := sc.inCols[spec.ArgCol]
		var sumI int64
		var sumF float64
		hasVal := false
		isFloat := false
		for _, r := range part {
			c := &arg[r]
			if !c.IsNull() {
				if v, ok := c.Int64(); ok && !isFloat {
					if (v > 0 && sumI > math.MaxInt64-v) || (v < 0 && sumI < math.MinInt64-v) {
						sumF = float64(sumI) + float64(v)
						isFloat = true
					} else {
						sumI += v
					}
					hasVal = true
				} else if f, ok := cellAsFloat64(c); ok {
					if !isFloat {
						sumF = float64(sumI)
						isFloat = true
					}
					sumF += f
					hasVal = true
				}
			}
			if !hasVal {
				out[r] = query.NullCell()
			} else if isFloat {
				out[r] = spellWindowFloat(sc, sumF)
			} else {
				out[r] = query.Int64Cell(sumI)
			}
		}
	case WinTotalSum:
		arg := sc.inCols[spec.ArgCol]
		var sumI int64
		var sumF float64
		hasVal := false
		isFloat := false
		for _, r := range part {
			c := &arg[r]
			if c.IsNull() {
				continue
			}
			if v, ok := c.Int64(); ok && !isFloat {
				if (v > 0 && sumI > math.MaxInt64-v) || (v < 0 && sumI < math.MinInt64-v) {
					sumF = float64(sumI) + float64(v)
					isFloat = true
				} else {
					sumI += v
				}
				hasVal = true
			} else if f, ok := cellAsFloat64(c); ok {
				if !isFloat {
					sumF = float64(sumI)
					isFloat = true
				}
				sumF += f
				hasVal = true
			}
		}
		var cell query.Cell
		if !hasVal {
			cell = query.NullCell()
		} else if isFloat {
			cell = spellWindowFloat(sc, sumF)
		} else {
			cell = query.Int64Cell(sumI)
		}
		for _, r := range part {
			out[r] = cell
		}
	case WinAvg:
		arg := sc.inCols[spec.ArgCol]
		var sum float64
		var cnt int64
		for _, r := range part {
			c := &arg[r]
			if !c.IsNull() {
				if f, ok := cellAsFloat64(c); ok {
					sum += f
					cnt++
				}
			}
			if cnt == 0 {
				out[r] = query.NullCell()
			} else {
				out[r] = spellWindowFloat(sc, sum/float64(cnt))
			}
		}
	case WinMin, WinMax:
		isMax := spec.Func == WinMax
		arg := sc.inCols[spec.ArgCol]
		hasVal := false
		var curI int64
		var curC query.Cell
		isInt := true
		for _, r := range part {
			c := &arg[r]
			if !c.IsNull() {
				if v, ok := c.Int64(); ok && isInt {
					if !hasVal || (isMax && v > curI) || (!isMax && v < curI) {
						curI = v
						curC = query.Int64Cell(v)
						hasVal = true
					}
				} else {
					if !hasVal {
						curC = *c
						hasVal = true
						isInt = false
					} else {
						isInt = false
						cmp := query.CompareCells(c, &curC)
						if (isMax && cmp > 0) || (!isMax && cmp < 0) {
							curC = *c
						}
					}
				}
			}
			if !hasVal {
				out[r] = query.NullCell()
			} else {
				out[r] = curC
			}
		}
	}
}

func spellWindowFloat(sc *WindowExecScratch, v float64) query.Cell {
	if math.IsNaN(v) || math.IsInf(v, 0) {
		return query.NullCell()
	}
	if v == 0 {
		v = 0
	}
	start := len(sc.arena)
	sc.arena = strconv.AppendFloat(sc.arena, v, 'g', -1, 64)
	return query.FloatSpellingCell(v, sc.arena[start:])
}
