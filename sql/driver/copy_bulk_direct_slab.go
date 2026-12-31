package driver

import (
	"fmt"
	"math"
	"slices"
	"strconv"
	"time"

	"github.com/thesyncim/vibecodec/colview"
	"github.com/thesyncim/vibedb/pkg/storeio"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibekit/orderedkey"
	"github.com/thesyncim/vibemem/memlife"
)

const copySlabChunkRows = 4096

type copySlabColChunk struct {
	kind      CopyColumnKind
	ints      []int64
	floats    []float64
	bools     []bool
	data      []byte
	offsets   []uint32
	nulls     []uint64
	nullCount int
}

type copySlabChunk struct {
	rows int
	cols []copySlabColChunk // indexed by emitted hole [0..len(emitted))
}

// txCopyBulkSlab holds bulk COPY batches column-major in flat chunks without
// per-row JSON formatting, txMutation slices, or Go map insertion.
//
// When the transaction commits directly onto an empty durable table with no
// intervening statements, the slab feeds typed column windows straight into
// durable.Table.CopyBulkIngestTyped. If any subsequent statement reads or
// modifies the table (or commit falls back to the general path), materialize
// converts the slab into the standard overlay once.
type txCopyBulkSlab struct {
	emitted    []copyBulkColMeta
	quotedKeys []string
	pkHole     int
	limits     durable.Options
	now        time.Time

	rows       int
	chunks     []copySlabChunk
	pkInts     []int64
	prevPK     int64
	minPK      int64
	maxPK      int64
	hasMinMax  bool
	allAsc     bool
	sorted     bool
	order      []uint32
	radixTmp   []uint32
	batchOrder []uint32

	valBuf     []byte
	docBuf     []byte
	keyBuf     []byte
	numBuf     [64]byte
	bytesAdded uint64

	// Reusable window state for zero-alloc CopyTypedIngestSource callbacks.
	winScratch    []copySlabColChunk
	spareChunks   []copySlabChunk
	uniformChunks bool
}

func (s *txCopyBulkSlab) appendBatch(cols []CopyColumnBatch, rows int) error {
	if rows <= 0 {
		return nil
	}
	holes := len(s.emitted)
	savedRows := s.rows
	savedChunks := len(s.chunks)
	savedPKLen := len(s.pkInts)
	savedPrev, savedMin, savedMax := s.prevPK, s.minPK, s.maxPK
	savedHasMM, savedAllAsc, savedSorted := s.hasMinMax, s.allAsc, s.sorted
	savedBytes := s.bytesAdded

	rollback := func() {
		s.rows = savedRows
		s.chunks = s.chunks[:savedChunks]
		s.pkInts = s.pkInts[:savedPKLen]
		s.prevPK, s.minPK, s.maxPK = savedPrev, savedMin, savedMax
		s.hasMinMax, s.allAsc, s.sorted = savedHasMM, savedAllAsc, savedSorted
		s.order = s.order[:0]
		s.bytesAdded = savedBytes
	}

	// Copy PKs first and verify intra-batch / cross-batch ordering.
	pkCB := &cols[s.emitted[s.pkHole].inputIdx]
	if err := checkCopyColumnNotNull(pkCB, rows, s.emitted[s.pkHole].jsonKey, ""); err != nil {
		return err
	}
	pkSlice := pkCB.Ints[:rows]
	batchAsc := true
	bMin, bMax := pkSlice[0], pkSlice[0]
	for r := range rows {
		v := pkSlice[r]
		if v < bMin {
			bMin = v
		}
		if v > bMax {
			bMax = v
		}
		if r > 0 {
			if v == pkSlice[r-1] {
				return fmt.Errorf("%w: %d", ErrDuplicatePrimaryKey, v)
			}
			if v < pkSlice[r-1] {
				batchAsc = false
			}
		}
	}
	// Check key length limit on extremes (monotone magnitude covers all values).
	var num [24]byte
	for _, extremum := range [2]int64{bMin, bMax} {
		nb := strconv.AppendInt(num[:0], extremum, 10)
		if sz, ok := orderedkey.NumberEncodedSize(nb); !ok || sz > s.limits.MaxKeyBytes {
			return durable.ErrKeyTooLarge
		}
	}
	// Fast intra-batch duplicate detection for out-of-order batches via radix sort.
	if !batchAsc {
		if cap(s.batchOrder) < rows {
			s.batchOrder = make([]uint32, rows)
		}
		idx := s.batchOrder[:rows]
		for i := range rows {
			idx[i] = uint32(i)
		}
		s.radixSortInt64Slice(idx, pkSlice)
		for i := 1; i < rows; i++ {
			if pkSlice[idx[i]] == pkSlice[idx[i-1]] {
				return fmt.Errorf("%w: %d", ErrDuplicatePrimaryKey, pkSlice[idx[i]])
			}
		}
	}

	batchAllAbove := !s.hasMinMax || bMin > s.maxPK
	batchAllBelow := s.hasMinMax && bMax < s.minPK

	// When all batches arrive in strictly ascending order, PKs live directly
	// in each chunk's PK column and s.pkInts stays empty (zero duplicate copy
	// or doubling growth). Out-of-order batches materialize s.pkInts on demand.
	if !s.allAsc || !batchAllAbove || !batchAsc {
		if len(s.pkInts) == 0 && s.rows > 0 {
			s.ensurePKIntsLocked()
		}
		s.pkInts = append(s.pkInts, pkSlice...)
		s.allAsc = false
		s.sorted = false
		if !batchAllAbove && !batchAllBelow {
			// Possible cross-batch overlap: verify uniqueness immediately via radix sort.
			if err := s.ensureSorted(); err != nil {
				rollback()
				return err
			}
		}
		if !s.hasMinMax {
			s.minPK, s.maxPK = bMin, bMax
			s.hasMinMax = true
		} else {
			if bMin < s.minPK {
				s.minPK = bMin
			}
			if bMax > s.maxPK {
				s.maxPK = bMax
			}
		}
	} else {
		if !s.hasMinMax {
			s.minPK, s.maxPK = bMin, bMax
			s.hasMinMax = true
		} else {
			s.maxPK = bMax
		}
		s.prevPK = bMax
	}

	// Stage batch columns into chunked column-major slabs (reusing pooled chunk
	// backing arrays when available), canonicalizing typed text/bytes columns
	// immediately so invalid inputs fail in WriteBatch.
	chunk := s.borrowChunk(holes)
	chunk.rows = rows
	estDocFixed := 1
	for h := range holes {
		cm := &s.emitted[h]
		cb := &cols[cm.inputIdx]
		estDocFixed += 1 + len(cm.quotedKey)
		dst := &chunk.cols[h]
		dst.kind = cb.Kind
		if cb.NullCount > 0 {
			words := colview.NullBitmapWords(rows)
			dst.nulls = slices.Grow(dst.nulls[:0], words)[:words]
			copy(dst.nulls, cb.Nulls[:words])
			dst.nullCount = cb.NullCount
		} else {
			dst.nulls = dst.nulls[:0]
			dst.nullCount = 0
		}
		switch cb.Kind {
		case CopyColumnInt64:
			dst.ints = slices.Grow(dst.ints[:0], rows)[:rows]
			copy(dst.ints, cb.Ints[:rows])
			s.bytesAdded += uint64(rows * 8)
		case CopyColumnFloat64:
			dst.floats = slices.Grow(dst.floats[:0], rows)[:rows]
			for r := range rows {
				if dst.nullCount > 0 && isNullBit(dst.nulls, r) {
					continue
				}
				v := cb.Floats[r]
				if math.IsNaN(v) || math.IsInf(v, 0) {
					s.spareChunks = append(s.spareChunks, chunk)
					rollback()
					return fmt.Errorf("non-finite float value is not supported")
				}
				if v == 0 {
					v = 0
				}
				dst.floats[r] = v
			}
			s.bytesAdded += uint64(rows * 8)
		case CopyColumnBool:
			dst.bools = slices.Grow(dst.bools[:0], rows)[:rows]
			copy(dst.bools, cb.Bools[:rows])
			s.bytesAdded += uint64(rows)
		case CopyColumnBytes:
			offs := slices.Grow(dst.offsets[:0], rows+1)[:rows+1]
			offs[0] = 0
			data := slices.Grow(dst.data[:0], estimateCopyBytesJSONLen(len(cb.Data), rows, dst.nullCount, cm.typed.kind))[:0]
			for r := range rows {
				if dst.nullCount > 0 && isNullBit(dst.nulls, r) {
					offs[r+1] = uint32(len(data))
					continue
				}
				var err error
				data, s.valBuf, _, err = appendCopyBytesJSON(data, s.valBuf, cb.BytesAt(r), &cm.typed, s.now)
				if err != nil {
					s.spareChunks = append(s.spareChunks, chunk)
					rollback()
					return err
				}
				offs[r+1] = uint32(len(data))
			}
			dst.data = data
			dst.offsets = offs
			s.bytesAdded += uint64(len(data) + len(offs)*4)
		}
	}

	if err := s.checkBatchDocumentSizes(&chunk, rows, holes, estDocFixed); err != nil {
		s.spareChunks = append(s.spareChunks, chunk)
		rollback()
		return err
	}

	s.chunks = append(s.chunks, chunk)
	if len(s.chunks) == 1 {
		s.uniformChunks = rows <= copySlabChunkRows
	} else if rows > copySlabChunkRows || s.chunks[len(s.chunks)-2].rows != copySlabChunkRows {
		s.uniformChunks = false
	}
	s.rows += rows
	return nil
}

func (s *txCopyBulkSlab) borrowChunk(holes int) copySlabChunk {
	if nSpare := len(s.spareChunks); nSpare > 0 {
		chunk := s.spareChunks[nSpare-1]
		s.spareChunks = s.spareChunks[:nSpare-1]
		if cap(chunk.cols) < holes {
			chunk.cols = make([]copySlabColChunk, holes)
		} else {
			chunk.cols = chunk.cols[:holes]
		}
		return chunk
	}
	return copySlabChunk{cols: make([]copySlabColChunk, holes)}
}

// checkBatchDocumentSizes enforces MaxDocumentBytes using fast conservative
// upper bounds per column, computing exact lengths only near the limit.
func (s *txCopyBulkSlab) slabColValueLen(col *copySlabColChunk, r int, exact bool) int {
	if col.nullCount > 0 && isNullBit(col.nulls, r) {
		return 4
	}
	switch col.kind {
	case CopyColumnInt64:
		if !exact {
			return 20
		}
		return len(strconv.AppendInt(s.numBuf[:0], col.ints[r], 10))
	case CopyColumnFloat64:
		if !exact {
			return 24
		}
		s.valBuf, _ = appendStoredFloat(s.valBuf[:0], col.floats[r])
		return len(s.valBuf)
	case CopyColumnBool:
		if exact && col.bools[r] {
			return 4
		}
		return 5
	case CopyColumnBytes:
		return int(col.offsets[r+1] - col.offsets[r])
	default:
		return 0
	}
}

func (s *txCopyBulkSlab) checkBatchDocumentSizes(chunk *copySlabChunk, rows, holes, estDocFixed int) error {
	if s.limits.MaxDocumentBytes <= 0 {
		return nil
	}
	for r := range rows {
		docLen := estDocFixed
		for h := range holes {
			docLen += s.slabColValueLen(&chunk.cols[h], r, false)
		}
		if docLen <= s.limits.MaxDocumentBytes {
			continue
		}
		exactLen := estDocFixed
		for h := range holes {
			exactLen += s.slabColValueLen(&chunk.cols[h], r, true)
		}
		if exactLen > s.limits.MaxDocumentBytes {
			return durable.ErrDocumentTooLarge
		}
	}
	return nil
}

var copySlabPool = memlife.NewPool[txCopyBulkSlab](nil, (*txCopyBulkSlab).resetForPool)

func borrowCopySlab(cols []copyBulkColMeta, pkPos int, limits durable.Options, now time.Time) *txCopyBulkSlab {
	s := copySlabPool.Get()
	s.emitted = s.emitted[:0]
	s.quotedKeys = s.quotedKeys[:0]
	pkHole := -1
	for i := range cols {
		if cols[i].inputIdx < 0 {
			continue
		}
		if i == pkPos {
			pkHole = len(s.emitted)
		}
		s.emitted = append(s.emitted, cols[i])
		s.quotedKeys = append(s.quotedKeys, cols[i].quotedKey)
	}
	if pkHole < 0 || len(s.emitted) == 0 {
		copySlabPool.Put(s)
		return nil
	}
	s.pkHole = pkHole
	s.limits = limits
	s.now = now
	s.rows = 0
	s.chunks = s.chunks[:0]
	s.pkInts = s.pkInts[:0]
	s.prevPK, s.minPK, s.maxPK = 0, 0, 0
	s.hasMinMax = false
	s.allAsc = true
	s.sorted = true
	s.order = s.order[:0]
	s.bytesAdded = 0
	s.uniformChunks = true
	return s
}

func (s *txCopyBulkSlab) release() {
	copySlabPool.Put(s)
}

// estimateCopyBytesJSONLen estimates the formatted canonical JSON byte size
// for a CopyColumnBytes batch so fixed-format types (such as TIMESTAMPTZ, which
// expands from 22 to 29 bytes) avoid mid-chunk buffer reallocations.
func estimateCopyBytesJSONLen(rawLen, rows, nullCount int, kind typedColumnKind) int {
	est := rawLen + rows*2
	nonNull := rows - nullCount
	if nonNull <= 0 {
		return est
	}
	var perRow int
	switch kind {
	case typedTimestampTZ:
		perRow = 29 // "2026-01-15T00:00:01.000000Z"
	case typedTimestamp:
		perRow = 28 // "2026-01-15T00:00:01.000000"
	case typedUUID:
		perRow = 38 // "xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx"
	case typedDate:
		perRow = 12 // "2026-01-15"
	default:
		return est
	}
	return max(est, nonNull*perRow)
}

// Retain bulk COPY slabs up to 32 chunks / 16 MiB (covering 100k-row loads),
// including scratch for out-of-order windows. Count hidden columns too, since
// the next COPY may use a narrower schema.
func (s *txCopyBulkSlab) resetForPool() bool {
	const (
		maxChunks = 32
		maxRows   = maxChunks * copySlabChunkRows
		maxBytes  = 16 << 20
	)
	if cap(s.chunks) > maxChunks || cap(s.spareChunks) > maxChunks || len(s.chunks)+len(s.spareChunks) > maxChunks || cap(s.winScratch) > 256 {
		return false
	}
	s.limits = durable.Options{}
	s.now = time.Time{}
	s.emitted = memlife.ResetSlice(s.emitted, 256)
	s.quotedKeys = memlife.ResetSlice(s.quotedKeys, 256)
	s.pkInts = memlife.ReuseCap(s.pkInts, maxRows)
	s.order = memlife.ReuseCap(s.order, maxRows)
	s.radixTmp = memlife.ReuseCap(s.radixTmp, maxRows)
	s.batchOrder = memlife.ReuseCap(s.batchOrder, maxRows)
	s.valBuf = memlife.ReuseBytes(s.valBuf, 64<<10)
	s.docBuf = memlife.ReuseBytes(s.docBuf, 64<<10)
	s.keyBuf = memlife.ReuseBytes(s.keyBuf, 64<<10)
	budget := maxBytes - copySlabBytes(s.winScratch)
	for _, chunks := range [][]copySlabChunk{s.chunks, s.spareChunks} {
		for _, chunk := range chunks {
			if cap(chunk.cols) > 256 {
				return false
			}
			budget -= copySlabBytes(chunk.cols)
			if budget < 0 {
				return false
			}
		}
	}
	if budget < 0 {
		return false
	}
	s.spareChunks = append(s.spareChunks, s.chunks...)
	s.chunks = memlife.ResetSlice(s.chunks, maxChunks)
	clear(s.spareChunks[len(s.spareChunks):cap(s.spareChunks)])
	return true
}

func copySlabBytes(cols []copySlabColChunk) int {
	total := 0
	for _, c := range cols[:cap(cols)] {
		total += 8*(cap(c.ints)+cap(c.floats)+cap(c.nulls)) + cap(c.bools) + cap(c.data) + 4*cap(c.offsets)
	}
	return total
}

func isNullBit(words []uint64, row int) bool {
	return colview.IsNullBit(words, row)
}

func setNullBit(words []uint64, row int) {
	words[row>>6] |= uint64(1) << (uint(row) & 63)
}

// ensureSorted builds s.order via 8-bit LSD radix sort over int64 PKs (mapping
// signed order to unsigned via sign-bit flip) and verifies zero duplicates.
func (s *txCopyBulkSlab) ensureSorted() error {
	if s.allAsc || (s.sorted && len(s.order) == len(s.pkInts)) {
		return nil
	}
	n := len(s.pkInts)
	if cap(s.order) < n {
		s.order = make([]uint32, n)
	} else {
		s.order = s.order[:n]
	}
	for i := range n {
		s.order[i] = uint32(i)
	}
	s.radixSortInt64Slice(s.order, s.pkInts)
	for i := 1; i < n; i++ {
		if s.pkInts[s.order[i]] == s.pkInts[s.order[i-1]] {
			return fmt.Errorf("%w: %d", ErrDuplicatePrimaryKey, s.pkInts[s.order[i]])
		}
	}
	s.sorted = true
	return nil
}

// radixSortInt64Slice sorts idx by keys[idx[i]] ascending using a fused-histogram
// 8-bit LSD radix sort with sign-bit inversion (O(N), zero Go map, skips uniform bytes).
func (s *txCopyBulkSlab) radixSortInt64Slice(idx []uint32, keys []int64) {
	n := len(idx)
	if n <= 1 {
		return
	}
	if n <= 32 {
		for i := 1; i < n; i++ {
			cur := idx[i]
			ck := keys[cur]
			j := i - 1
			for j >= 0 && keys[idx[j]] > ck {
				idx[j+1] = idx[j]
				j--
			}
			idx[j+1] = cur
		}
		return
	}
	const signBit = uint64(1) << 63
	var counts [8][256]int
	for _, id := range idx {
		u := uint64(keys[id]) ^ signBit
		counts[0][byte(u)]++
		counts[1][byte(u>>8)]++
		counts[2][byte(u>>16)]++
		counts[3][byte(u>>24)]++
		counts[4][byte(u>>32)]++
		counts[5][byte(u>>40)]++
		counts[6][byte(u>>48)]++
		counts[7][byte(u>>56)]++
	}
	if cap(s.radixTmp) < n {
		s.radixTmp = make([]uint32, n)
	}
	tmp := s.radixTmp[:n]
	src, dst := idx, tmp
	for pass := range 8 {
		c := &counts[pass]
		uniform := false
		for _, v := range c {
			if v == n {
				uniform = true
				break
			}
			if v != 0 {
				break
			}
		}
		if uniform {
			continue
		}
		sum := 0
		for i := range 256 {
			v := c[i]
			c[i] = sum
			sum += v
		}
		shift := uint(pass * 8)
		for _, id := range src {
			b := byte((uint64(keys[id]) ^ signBit) >> shift)
			dst[c[b]] = id
			c[b]++
		}
		src, dst = dst, src
	}
	if &src[0] != &idx[0] {
		copy(idx, src)
	}
}

func (s *txCopyBulkSlab) locateRow(absRow int) (chunkIdx, rowInChunk int) {
	if s.uniformChunks {
		return absRow / copySlabChunkRows, absRow % copySlabChunkRows
	}
	rem := absRow
	for ci := range s.chunks {
		cr := s.chunks[ci].rows
		if rem < cr {
			return ci, rem
		}
		rem -= cr
	}
	return len(s.chunks) - 1, s.chunks[len(s.chunks)-1].rows - 1
}

func (s *txCopyBulkSlab) buildTypedIngestSource() (*durable.CopyTypedIngestSource, error) {
	if err := s.ensureSorted(); err != nil {
		return nil, err
	}
	holes := len(s.emitted)
	if len(s.winScratch) < holes {
		s.winScratch = make([]copySlabColChunk, holes)
	}
	return &durable.CopyTypedIngestSource{
		QuotedKeys: s.quotedKeys,
		RowCount:   s.rows,
		KeyAt:      s.keyAt,
		Window:     s.window,
	}, nil
}

func (s *txCopyBulkSlab) ensurePKIntsLocked() {
	if len(s.pkInts) >= s.rows {
		return
	}
	s.pkInts = slices.Grow(s.pkInts[:0], s.rows)
	for ci := range s.chunks {
		ch := &s.chunks[ci]
		s.pkInts = append(s.pkInts, ch.cols[s.pkHole].ints[:ch.rows]...)
	}
}

func (s *txCopyBulkSlab) pkAt(absRow int) int64 {
	if s.allAsc {
		ci, off := s.locateRow(absRow)
		return s.chunks[ci].cols[s.pkHole].ints[off]
	}
	return s.pkInts[absRow]
}

func (s *txCopyBulkSlab) keyAt(dst []byte, absRow int) []byte {
	idx := absRow
	if !s.allAsc {
		idx = int(s.order[absRow])
	}
	return orderedkey.AppendInt64Ascending(dst, s.pkAt(idx))
}

func (s *txCopyBulkSlab) window(rowStart, maxCount int, dst []storeio.TypedIngestColumn) []storeio.TypedIngestColumn {
	holes := len(s.emitted)
	dst = slices.Grow(dst[:0], holes)[:holes]
	if s.allAsc {
		ci, off := s.locateRow(rowStart)
		if off+maxCount <= s.chunks[ci].rows {
			ch := &s.chunks[ci]
			aligned := off&63 == 0
			if !aligned {
				aligned = true
				for h := range holes {
					if ch.cols[h].nullCount > 0 {
						aligned = false
						break
					}
				}
			}
			if aligned {
				for h := range holes {
					dst[h] = ch.cols[h].toStoreioColumn(off, maxCount)
				}
				return dst
			}
		}
	}
	s.resetWindowScratch(holes, maxCount)
	if s.allAsc {
		s.copyWindowAscending(rowStart, maxCount, holes)
	} else {
		s.copyWindowScattered(rowStart, maxCount, holes)
	}
	for h := range holes {
		dst[h] = s.winScratch[h].toStoreioColumn(0, maxCount)
	}
	return dst
}

func (s *txCopyBulkSlab) resetWindowScratch(holes, maxCount int) {
	words := colview.NullBitmapWords(maxCount)
	for h := range holes {
		w := &s.winScratch[h]
		w.kind = s.chunks[0].cols[h].kind
		if cap(w.nulls) < words {
			w.nulls = make([]uint64, words)
		} else {
			w.nulls = w.nulls[:words]
		}
		clear(w.nulls)
		w.nullCount = 0
		switch w.kind {
		case CopyColumnInt64:
			w.ints = slices.Grow(w.ints[:0], maxCount)[:maxCount]
		case CopyColumnFloat64:
			w.floats = slices.Grow(w.floats[:0], maxCount)[:maxCount]
		case CopyColumnBool:
			w.bools = slices.Grow(w.bools[:0], maxCount)[:maxCount]
		case CopyColumnBytes:
			w.data = w.data[:0]
			w.offsets = slices.Grow(w.offsets[:0], maxCount+1)[:1]
			w.offsets[0] = 0
		}
	}
}

func (s *txCopyBulkSlab) copyWindowAscending(rowStart, maxCount, holes int) {
	ci, off := s.locateRow(rowStart)
	copied := 0
	for copied < maxCount {
		ch := &s.chunks[ci]
		take := min(ch.rows-off, maxCount-copied)
		for h := range holes {
			src := &ch.cols[h]
			w := &s.winScratch[h]
			if src.nullCount > 0 {
				for j := range take {
					if isNullBit(src.nulls, off+j) {
						setNullBit(w.nulls, copied+j)
						w.nullCount++
					}
				}
			}
			switch w.kind {
			case CopyColumnInt64:
				copy(w.ints[copied:copied+take], src.ints[off:off+take])
			case CopyColumnFloat64:
				copy(w.floats[copied:copied+take], src.floats[off:off+take])
			case CopyColumnBool:
				copy(w.bools[copied:copied+take], src.bools[off:off+take])
			case CopyColumnBytes:
				baseOff := src.offsets[off]
				endOff := src.offsets[off+take]
				dstBase := uint32(len(w.data))
				w.data = append(w.data, src.data[baseOff:endOff]...)
				for j := range take {
					w.offsets = append(w.offsets, dstBase+(src.offsets[off+j+1]-baseOff))
				}
			}
		}
		copied += take
		ci++
		off = 0
	}
}

func (s *txCopyBulkSlab) copyWindowScattered(rowStart, maxCount, holes int) {
	for i := range maxCount {
		logical := int(s.order[rowStart+i])
		ci, off := s.locateRow(logical)
		ch := &s.chunks[ci]
		for h := range holes {
			src := &ch.cols[h]
			w := &s.winScratch[h]
			if src.nullCount > 0 && isNullBit(src.nulls, off) {
				setNullBit(w.nulls, i)
				w.nullCount++
				if w.kind == CopyColumnBytes {
					w.offsets = append(w.offsets, uint32(len(w.data)))
				}
				continue
			}
			switch w.kind {
			case CopyColumnInt64:
				w.ints[i] = src.ints[off]
			case CopyColumnFloat64:
				w.floats[i] = src.floats[off]
			case CopyColumnBool:
				w.bools[i] = src.bools[off]
			case CopyColumnBytes:
				w.data = append(w.data, src.data[src.offsets[off]:src.offsets[off+1]]...)
				w.offsets = append(w.offsets, uint32(len(w.data)))
			}
		}
	}
}

func (c *copySlabColChunk) toStoreioColumn(off, n int) storeio.TypedIngestColumn {
	out := storeio.TypedIngestColumn{
		NullCount: c.nullCount,
	}
	if c.nullCount > 0 {
		out.Nulls = c.nulls[off>>6:]
	}
	switch c.kind {
	case CopyColumnInt64:
		out.Kind = storeio.TypedIngestInt64
		out.Ints = c.ints[off : off+n]
	case CopyColumnFloat64:
		out.Kind = storeio.TypedIngestFloat64
		out.Floats = c.floats[off : off+n]
	case CopyColumnBool:
		out.Kind = storeio.TypedIngestBool
		out.Bools = c.bools[off : off+n]
	case CopyColumnBytes:
		out.Kind = storeio.TypedIngestBytes
		out.PreformattedJSON = true
		out.Data = c.data
		out.Offsets = c.offsets[off : off+n+1]
	}
	return out
}

// copySlabBinaryKeys adapts txCopyBulkSlab to txnclock.BinaryKeys so conflict
// history can be recorded without materializing JSON documents.
type copySlabBinaryKeys struct {
	slab *txCopyBulkSlab
	buf  []byte
}

func (k *copySlabBinaryKeys) Len() int { return k.slab.rows }

func (k *copySlabBinaryKeys) Key(index int) []byte {
	k.buf = storeio.AppendOrderedInt64Key(k.buf[:0], k.slab.pkAt(index))
	return k.buf
}

// materializeCopyBulkSlab converts state.copySlab into standard canonical JSON
// entries in state.writes so subsequent reads/writes or fallback commits see
// identical state.
func (state *txTable) materializeCopyBulkSlab() error {
	s := state.copySlab
	if s == nil {
		return nil
	}
	state.copySlab = nil
	defer s.release()
	if s.rows == 0 {
		return nil
	}
	if err := s.ensureSorted(); err != nil {
		return err
	}
	holes := len(s.emitted)
	if state.writes.Spill() == nil && state.writes.count() == 0 {
		state.writes.reserve(s.rows)
	}
	keyArena := make([]byte, 0, s.rows*12)
	docArena := make([]byte, 0, s.rows*88)
	keyOffs := make([]uint32, 1, s.rows+1)
	docOffs := make([]uint32, 1, s.rows+1)
	for i := range s.rows {
		logical := i
		if !s.allAsc {
			logical = int(s.order[i])
		}
		ci, off := s.locateRow(logical)
		ch := &s.chunks[ci]
		docArena = append(docArena, '{')
		for h := range holes {
			if h > 0 {
				docArena = append(docArena, ',')
			}
			docArena = append(docArena, s.quotedKeys[h]...)
			col := &ch.cols[h]
			if col.nullCount > 0 && isNullBit(col.nulls, off) {
				docArena = append(docArena, "null"...)
				continue
			}
			switch col.kind {
			case CopyColumnInt64:
				docArena = strconv.AppendInt(docArena, col.ints[off], 10)
			case CopyColumnFloat64:
				docArena, _ = appendStoredFloat(docArena, col.floats[off])
			case CopyColumnBool:
				docArena = appendJSONBool(docArena, col.bools[off])
			case CopyColumnBytes:
				docArena = append(docArena, col.data[col.offsets[off]:col.offsets[off+1]]...)
			}
		}
		docArena = append(docArena, '}')
		keyArena = orderedkey.AppendInt64Ascending(keyArena, ch.cols[s.pkHole].ints[off])
		keyOffs = append(keyOffs, uint32(len(keyArena)))
		docOffs = append(docOffs, uint32(len(docArena)))
	}
	rev := state.statementRevision
	if state.writes.Spill() == nil {
		state.writes.appendBulk(keyArena, keyOffs, docArena, docOffs, s.rows, rev)
		state.writes.AddDelta(int64(s.rows))
		state.stagedBytes += len(keyArena) + len(docArena)
		if state.writes.count() > state.highWaterKeys {
			state.highWaterKeys = state.writes.count()
		}
		if state.stagedBytes > state.highWaterBytes {
			state.highWaterBytes = state.stagedBytes
		}
		state.copyBytes = uint64(len(keyArena) + len(docArena))
		state.copySorted = true
		state.copyBulk = true
	} else {
		if err := state.stageCopySpill(keyArena, docArena, keyOffs, docOffs, s.rows, rev); err != nil {
			return err
		}
		state.copySorted = false
	}
	return nil
}
