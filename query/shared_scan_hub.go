package query

import (
	"math"
	"math/bits"
	"sync"
)

// MaxSharedScanQueries is the maximum number of concurrent queries fused into
// a single vectorized column sweep (one bit per query inside a uint64 hit mask).
const MaxSharedScanQueries = 64

const sharedScanBlock = 1024

// SharedScanTable is an immutable columnar table snapshot scanned cooperatively
// by SharedScanHub. All slices must remain unmodified for the lifetime of any
// active scan.
type SharedScanTable struct {
	Key       []int64  // required predicate key column (len == N)
	Val       []int64  // required aggregate value column (len == N)
	ValValid  []uint64 // optional NULL bitset for Val (1 = non-NULL; nil = all valid)
	SortKey   []int64  // optional Top-K sort column (nil defaults to Val)
	SortValid []uint64 // optional NULL bitset for SortKey (nil = all valid or ValValid)
	RowID     []uint64 // optional primary key tie-breaker (nil defaults to row index)
}

// NumRows returns the effective row count shared across Key and Val.
func (t SharedScanTable) NumRows() int {
	return min(len(t.Key), len(t.Val))
}

// SharedScanQuery describes one query participating in a fused shared scan.
// Range predicate is inclusive: KeyLo <= key && key <= KeyHi.
// Point equality is KeyLo == KeyHi; full scan is MinInt64..MaxInt64.
// An empty range (KeyLo > KeyHi) matches zero rows.
type SharedScanQuery struct {
	KeyLo int64
	KeyHi int64
	TopK  int // 0 = aggregates only; >0 = also keep Top-K (SortKey DESC NULLS LAST, RowID ASC)
}

// SharedScanTopKItem is one ranked row emitted when SharedScanQuery.TopK > 0.
type SharedScanTopKItem struct {
	RowID     uint64
	SortKey   int64
	SortValid bool
	Val       int64
	ValValid  bool
}

// SharedScanResult holds the exact aggregate and optional Top-K output for one
// query executed through SharedScanHub.
type SharedScanResult struct {
	CountAll uint64
	CountVal uint64
	Sum      int64
	Min      int64
	Max      int64
	TopK     []SharedScanTopKItem
}

func sharedScanTopKBetter(a, b SharedScanTopKItem) bool {
	return DefaultRecencyOrder().Outranks(a.SortKey, a.SortValid, a.RowID, b.SortKey, b.SortValid, b.RowID)
}

// SharedScanScratch holds reusable caller-owned working memory so
// ExecuteBatchInto runs with 0 B/op, 0 allocs/op on warm calls.
type SharedScanScratch struct {
	masks [sharedScanBlock]uint64
	heaps [MaxSharedScanQueries][]SharedScanTopKItem
}

// ExecuteBatchInto coalesces up to MaxSharedScanQueries queries in queries
// into a single L1D-blocked vectorized sweep over tbl, writing results into
// results[:len(queries)]. If len(queries) > MaxSharedScanQueries, queries are
// processed in full chunks of 64.
//
// Warm calls reusing results (and their TopK slice capacities) and sc allocate
// 0 B/op, 0 allocs/op. Zero unsafe is used.
func ExecuteSharedScanBatchInto(
	tbl SharedScanTable,
	queries []SharedScanQuery,
	results []SharedScanResult,
	sc *SharedScanScratch,
) []SharedScanResult {
	totalQ := len(queries)
	if totalQ == 0 {
		return results[:0]
	}
	if cap(results) < totalQ {
		results = make([]SharedScanResult, totalQ)
	} else {
		results = results[:totalQ]
	}
	if sc == nil {
		var local SharedScanScratch
		sc = &local
	}
	for off := 0; off < totalQ; off += MaxSharedScanQueries {
		end := min(off+MaxSharedScanQueries, totalQ)
		executeSharedScanChunk(tbl, queries[off:end], results[off:end], sc)
	}
	return results
}

func executeSharedScanChunk(
	tbl SharedScanTable,
	queries []SharedScanQuery,
	results []SharedScanResult,
	sc *SharedScanScratch,
) {
	qCount := len(queries)
	nRows := tbl.NumRows()

	var qLo [MaxSharedScanQueries]int64
	var qSpan [MaxSharedScanQueries]uint64
	var qActive [MaxSharedScanQueries]bool
	var qTopK [MaxSharedScanQueries]int
	var hasAnyActive bool
	var topKMask uint64

	for q := range qCount {
		dstTopK := results[q].TopK[:0]
		results[q] = SharedScanResult{TopK: dstTopK}
		lo, hi := queries[q].KeyLo, queries[q].KeyHi
		if lo > hi {
			continue
		}
		qActive[q] = true
		hasAnyActive = true
		qLo[q] = lo
		qSpan[q] = uint64(hi) - uint64(lo)
		if k := queries[q].TopK; k > 0 {
			qTopK[q] = k
			topKMask |= uint64(1) << uint(q)
			if cap(sc.heaps[q]) < k {
				sc.heaps[q] = make([]SharedScanTopKItem, 0, k)
			} else {
				sc.heaps[q] = sc.heaps[q][:0]
			}
		}
	}
	if !hasAnyActive || nRows == 0 {
		return
	}

	keysAll := tbl.Key[:nRows]
	valsAll := tbl.Val[:nRows]
	valValid := tbl.ValValid
	sortKeys := tbl.SortKey
	sortValid := tbl.SortValid
	if sortKeys == nil {
		sortKeys = valsAll
		sortValid = valValid
	}
	rowIDs := tbl.RowID
	// Fast path for aggregate-only batches (Q=1..64): keep the 1,024-row block
	// (16 KiB Key+Val) resident in L1D while accumulating each query into scalar
	// CPU registers — zero hit-mask zeroing, zero TZCNT loop, zero random RMW
	// into results[q], and initialized min/max sentinels eliminate the count==0
	// branch inside the inner loop.
	if topKMask == 0 {
		var rMin [MaxSharedScanQueries]int64
		var rMax [MaxSharedScanQueries]int64
		var rSum [MaxSharedScanQueries]int64
		var rCntAll [MaxSharedScanQueries]uint64
		var rCntVal [MaxSharedScanQueries]uint64
		for q := range qCount {
			rMin[q] = math.MaxInt64
			rMax[q] = math.MinInt64
		}
		for start := 0; start < nRows; start += sharedScanBlock {
			end := min(start+sharedScanBlock, nRows)
			blkLen := end - start
			keys := keysAll[start:end]
			vals := valsAll[start:end]
			_ = keys[blkLen-1]
			_ = vals[blkLen-1]
			for q := range qCount {
				if !qActive[q] {
					continue
				}
				lo := uint64(qLo[q])
				span := qSpan[q]
				cVal := rCntVal[q]
				sum := rSum[q]
				mn := rMin[q]
				mx := rMax[q]
				if valValid == nil {
					for r := range blkLen {
						if uint64(keys[r])-lo <= span {
							v := vals[r]
							cVal++
							sum += v
							if v < mn {
								mn = v
							}
							if v > mx {
								mx = v
							}
						}
					}
					rCntVal[q] = cVal
					rCntAll[q] = cVal
				} else {
					cAll := rCntAll[q]
					for r := range blkLen {
						if uint64(keys[r])-lo <= span {
							cAll++
							row := start + r
							if (valValid[row>>6] & (uint64(1) << uint(row&63))) != 0 {
								v := vals[r]
								cVal++
								sum += v
								if v < mn {
									mn = v
								}
								if v > mx {
									mx = v
								}
							}
						}
					}
					rCntAll[q] = cAll
					rCntVal[q] = cVal
				}
				rSum[q] = sum
				rMin[q] = mn
				rMax[q] = mx
			}
		}
		for q := range qCount {
			if !qActive[q] {
				continue
			}
			res := &results[q]
			res.CountAll = rCntAll[q]
			res.CountVal = rCntVal[q]
			res.Sum = rSum[q]
			if rCntVal[q] > 0 {
				res.Min = rMin[q]
				res.Max = rMax[q]
			}
		}
		return
	}

	// Mixed aggregate + Top-K path: evaluate all Q predicates into a uint64
	// per-row hit mask and update matching accumulators/heaps in one pass.
	var rMin [MaxSharedScanQueries]int64
	var rMax [MaxSharedScanQueries]int64
	for q := range qCount {
		rMin[q] = math.MaxInt64
		rMax[q] = math.MinInt64
	}
	for start := 0; start < nRows; start += sharedScanBlock {
		end := min(start+sharedScanBlock, nRows)
		blkLen := end - start
		keys := keysAll[start:end]
		vals := valsAll[start:end]
		masks := sc.masks[:blkLen]
		clear(masks)

		for q := range qCount {
			if !qActive[q] {
				continue
			}
			bit := uint64(1) << uint(q)
			lo := uint64(qLo[q])
			span := qSpan[q]
			_ = keys[blkLen-1]
			_ = masks[blkLen-1]
			for r := range blkLen {
				if uint64(keys[r])-lo <= span {
					masks[r] |= bit
				}
			}
		}

		for r, m := range masks {
			if m == 0 {
				continue
			}
			row := start + r
			v := vals[r]
			vOk := valValid == nil || (valValid[row>>6]&(uint64(1)<<uint(row&63))) != 0
			var cand SharedScanTopKItem
			if m&topKMask != 0 {
				sk := sortKeys[row]
				skOk := sortValid == nil || (sortValid[row>>6]&(uint64(1)<<uint(row&63))) != 0
				rid := uint64(row)
				if rowIDs != nil {
					rid = rowIDs[row]
				}
				cand = SharedScanTopKItem{
					RowID:     rid,
					SortKey:   sk,
					SortValid: skOk,
					Val:       v,
					ValValid:  vOk,
				}
			}
			for m != 0 {
				q := bits.TrailingZeros64(m)
				m &= m - 1
				res := &results[q]
				res.CountAll++
				if vOk {
					res.CountVal++
					res.Sum += v
					if v < rMin[q] {
						rMin[q] = v
					}
					if v > rMax[q] {
						rMax[q] = v
					}
				}
				if k := qTopK[q]; k > 0 {
					sc.heaps[q], _ = TopKPush(sc.heaps[q], k, cand, sharedScanTopKBetter)
				}
			}
		}
	}

	for q := range qCount {
		if results[q].CountVal > 0 {
			results[q].Min = rMin[q]
			results[q].Max = rMax[q]
		}
		if qTopK[q] > 0 && len(sc.heaps[q]) > 0 {
			results[q].TopK = TopKDrainInto(results[q].TopK, sc.heaps[q], sharedScanTopKBetter)
		}
	}
}

// SharedScanTicket is a reusable caller-owned rendezvous slot for
// SharedScanHub.SubmitInto, keeping concurrent submissions at 0 B/op, 0 allocs/op.
// A ticket must be used by only one goroutine at a time.
type SharedScanTicket struct {
	query SharedScanQuery
	res   SharedScanResult
	done  chan struct{}
	next  *SharedScanTicket // intrusive FIFO link guarded by SharedScanHub.mu
}

func (t *SharedScanTicket) init() {
	if t.done == nil {
		t.done = make(chan struct{}, 1)
	}
}

// SharedScanStats tracks cooperative fusion telemetry on SharedScanHub.
type SharedScanStats struct {
	TotalQueries uint64
	TotalSweeps  uint64
	MaxBatchSize uint64
}

// SharedScanHub coordinates concurrent goroutines scanning an immutable
// SharedScanTable using a lock-free-on-data, leader-follower rendezvous queue.
// No background goroutines or timers are spawned. All callers arriving while a
// sweep is in flight automatically coalesce into the next fused sweep (up to
// MaxSharedScanQueries = 64 queries per pass).
//
// Thread-safe for concurrent SubmitInto and Stats calls.
type SharedScanHub struct {
	tbl SharedScanTable

	mu      sync.Mutex
	running bool
	head    *SharedScanTicket
	tail    *SharedScanTicket
	active  [MaxSharedScanQueries]*SharedScanTicket
	queries [MaxSharedScanQueries]SharedScanQuery
	results [MaxSharedScanQueries]SharedScanResult
	scratch SharedScanScratch
	stats   SharedScanStats
}

// NewSharedScanHub creates a cooperative shared-scan hub over immutable tbl.
func NewSharedScanHub(tbl SharedScanTable) *SharedScanHub {
	return &SharedScanHub{tbl: tbl}
}

// Stats returns a thread-safe snapshot of fusion counters.
func (h *SharedScanHub) Stats() SharedScanStats {
	h.mu.Lock()
	st := h.stats
	h.mu.Unlock()
	return st
}

// SubmitInto submits q to the cooperative hub and returns its exact result.
// When ticket is provided (recommended on hot paths), the call allocates
// 0 B/op, 0 allocs/op warm; topKDst provides reusable backing for q.TopK > 0.
func (h *SharedScanHub) SubmitInto(q SharedScanQuery, topKDst []SharedScanTopKItem, ticket *SharedScanTicket) SharedScanResult {
	if ticket == nil {
		ticket = &SharedScanTicket{}
	}
	ticket.init()
	ticket.query = q
	ticket.res = SharedScanResult{TopK: topKDst[:0]}
	ticket.next = nil

	h.mu.Lock()
	if h.tail == nil {
		h.head = ticket
		h.tail = ticket
	} else {
		h.tail.next = ticket
		h.tail = ticket
	}
	h.stats.TotalQueries++
	if h.running {
		h.mu.Unlock()
		<-ticket.done
		return ticket.res
	}
	h.running = true
	for h.head != nil {
		n := 0
		for h.head != nil && n < MaxSharedScanQueries {
			t := h.head
			h.head = t.next
			t.next = nil
			h.active[n] = t
			h.queries[n] = t.query
			h.results[n].TopK = t.res.TopK[:0]
			n++
		}
		if h.head == nil {
			h.tail = nil
		}
		h.stats.TotalSweeps++
		if uint64(n) > h.stats.MaxBatchSize {
			h.stats.MaxBatchSize = uint64(n)
		}
		h.mu.Unlock()

		executeSharedScanChunk(h.tbl, h.queries[:n], h.results[:n], &h.scratch)

		// Deliver results and wake waiting followers without holding h.mu.
		// Clear hub references so caller tickets and TopK backing slices are not retained.
		for i := range n {
			t := h.active[i]
			t.res = h.results[i]
			h.active[i] = nil
			h.results[i].TopK = nil
			// Preserve ticket's result without notifying self if t == ticket.
			if t != ticket {
				t.done <- struct{}{}
			}
		}

		h.mu.Lock()
	}
	h.running = false
	h.mu.Unlock()
	// Drain ticket.done defensively in case a future change wakes self.
	select {
	case <-ticket.done:
	default:
	}
	return ticket.res
}
