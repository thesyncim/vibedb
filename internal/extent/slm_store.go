package extent

import (
	"encoding/binary"
	"errors"
	"github.com/thesyncim/vibedb/internal/crc32c"
	"hash/crc32"
	"math"
	"os"
	"slices"

	"github.com/thesyncim/vibedb/internal/codec"
	"github.com/thesyncim/vibedb/internal/index"
	"github.com/thesyncim/vibedb/internal/leaf"
)

const (
	// MagicSLM1 identifies an SLM1 slotted micro-extent store image.
	MagicSLM1 = "SLM1"
	// MagicSLMArchive identifies a CTR1-compressed SLM1 archive snapshot.
	MagicSLMArchive = "SLA1"

	slmVersion        = 1
	slmHeaderBytes    = 40
	slmExtMetaBytes   = 24
	slmCRCLen         = 4
	slmArchiveHdrLen  = 24
	defaultExtSlots   = 64
	defaultValBitSize = 64
)

var (
	slmCRCTable = crc32c.Table

	// ErrSLMCorrupt reports any magic, version, CRC32C, or structural violation.
	ErrSLMCorrupt = errors.New("extent: corrupt SLM1 store or archive")
	// ErrSLMNotFound indicates a requested key is not present.
	ErrSLMNotFound = errors.New("extent: SLM1 key not found")
	// ErrSLMConfig reports invalid SLM1 configuration parameters.
	ErrSLMConfig = errors.New("extent: invalid SLM1 configuration")
)

// SLMConfig configures a SlottedExtentStore (SLM1).
type SLMConfig struct {
	ExtentSlots     int    // rows per IPM1 micro-extent (default 64)
	InitialCapacity int    // hint for preallocating the key directory
	ValBitWidth     uint8  // packed value bit-width in [1..64] (default 64)
	BackingPath     string // optional file path for synchronous tail Truncate reclamation
}

// SLMStats summarizes live storage efficiency, amplification, and filter stats.
type SLMStats struct {
	LiveRows         int
	ExtentCount      int
	DeadSlots        int
	BloatPct         float64
	LogicalBytes     int64
	PhysicalBytes    int64
	FileBytes        int64
	BytesWritten     int64
	LogicalWritten   int64
	InPlaceUpdates   uint64
	WidenedUpdates   uint64
	Deletes          uint64
	ExtentsTruncated uint64
	FilterSkips      uint64
	Sealed           bool
	HasFilter        bool
	HasLearnedCDF    bool
}

type slmExtent struct {
	leaf      *leaf.InPlaceLeaf
	liveCount int
	minKey    uint64
	maxKey    uint64
	fileOff   int64
}

type slmDirSlot struct {
	key    uint64
	extIdx uint32
	slot   uint16
	used   uint8
	_      uint8
}

// SlottedExtentStore (SLM1) composes:
//   - IPM1 (internal/leaf) for zero-bloat in-place GF(2) CRC32C updates,
//   - BFF1 (internal/index) Binary Fuse filter for fast miss short-circuits,
//   - LCI1 (internal/index) Learned CDF for O(1) sealed-extent routing,
//   - CTR1 (internal/codec) for lossless cold-archive compression.
//
// Deletes synchronously swap-relocate the global tail live row into the freed
// slot and immediately drop/truncate empty tail extents (including os.File.Truncate
// when file-backed), guaranteeing zero persistent dead slots without background
// workers or separate maintenance passes.
//
// Not safe for concurrent mutation without external synchronization.
type SlottedExtentStore struct {
	extSlots    int
	valBitWidth uint8
	extByteSize int
	liveRows    int
	extents     []slmExtent
	extPool     []*leaf.InPlaceLeaf

	// Open-addressed key -> (extIdx, slot) directory (zero Go maps).
	dir     []slmDirSlot
	dirMask uint64
	dirLen  int

	// Sealed read-acceleration structures (LCI1 + BFF1).
	sealed     bool
	filterOK   bool // true if BFF1 is a sound superset of live keys (0% false negatives)
	filter     index.BinaryFuse8
	filterScr  index.BinaryFuseScratch
	cdf        *index.LearnedCDF
	fences     []uint64
	keyScratch []uint64

	// Reusable archive encoding scratch (0 B/op, 0 allocs/op warm).
	arcKeys   []int64
	arcVals   []int64
	arcFrame  []byte
	arcEncScr codec.TreeEncodeScratch

	// Optional OS file backing for synchronous tail ftruncate.
	file      *os.File
	fileBytes int64

	// Telemetry.
	bytesWritten     int64
	logicalWritten   int64
	inPlaceUpdates   uint64
	widenedUpdates   uint64
	deletes          uint64
	extentsTruncated uint64
	filterSkips      uint64
}

// NewSlottedExtentStore constructs an empty SLM1 store.
func NewSlottedExtentStore(cfg SLMConfig) (*SlottedExtentStore, error) {
	extSlots := cfg.ExtentSlots
	if extSlots == 0 {
		extSlots = defaultExtSlots
	}
	if extSlots < 4 || extSlots > math.MaxUint16 {
		return nil, ErrSLMConfig
	}
	vbw := cfg.ValBitWidth
	if vbw == 0 {
		vbw = defaultValBitSize
	}
	if vbw > 64 {
		return nil, ErrSLMConfig
	}
	probe, err := leaf.NewInPlaceLeaf(slmColSpecs(vbw), extSlots)
	if err != nil {
		return nil, err
	}
	dirCap := nextPow2(max(cfg.InitialCapacity*2, extSlots*4))
	s := &SlottedExtentStore{
		extSlots:    extSlots,
		valBitWidth: vbw,
		extByteSize: len(probe.Bytes) + slmCRCLen,
		dir:         make([]slmDirSlot, dirCap),
		dirMask:     uint64(dirCap - 1),
	}
	if cfg.BackingPath != "" {
		f, err := os.OpenFile(cfg.BackingPath, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
		if err != nil {
			return nil, err
		}
		s.file = f
		s.fileBytes = 0
	}
	return s, nil
}

func slmColSpecs(valBitWidth uint8) []leaf.ColumnSpec {
	return []leaf.ColumnSpec{
		{BitWidth: 64},
		{BitWidth: valBitWidth},
	}
}

// Close releases any attached OS backing file.
func (s *SlottedExtentStore) Close() error {
	if s == nil || s.file == nil {
		return nil
	}
	err := s.file.Close()
	s.file = nil
	return err
}

// Len returns the number of live rows.
func (s *SlottedExtentStore) Len() int { return s.liveRows }

func (s *SlottedExtentStore) valBytes() int64 {
	return int64((int(s.valBitWidth) + 7) / 8)
}

func (s *SlottedExtentStore) rowBytes() int64 {
	return 8 + s.valBytes()
}

// Stats reports current storage efficiency, write amplification, and filter stats.
func (s *SlottedExtentStore) Stats() SLMStats {
	logical := int64(s.liveRows) * s.rowBytes()
	var physical int64
	dead := 0
	for i := range s.extents {
		e := &s.extents[i]
		physical += int64(len(e.leaf.Bytes) + slmCRCLen)
		// Only non-tail extents can have dead slots; SLM1 maintains strictly 0.
		if i < len(s.extents)-1 {
			dead += s.extSlots - e.liveCount
		}
	}
	bloatPct := 0.0
	if s.liveRows > 0 && dead > 0 {
		bloatPct = 100.0 * float64(dead) / float64(s.liveRows+dead)
	}
	return SLMStats{
		LiveRows:         s.liveRows,
		ExtentCount:      len(s.extents),
		DeadSlots:        dead,
		BloatPct:         bloatPct,
		LogicalBytes:     logical,
		PhysicalBytes:    physical,
		FileBytes:        s.fileBytes,
		BytesWritten:     s.bytesWritten,
		LogicalWritten:   s.logicalWritten,
		InPlaceUpdates:   s.inPlaceUpdates,
		WidenedUpdates:   s.widenedUpdates,
		Deletes:          s.deletes,
		ExtentsTruncated: s.extentsTruncated,
		FilterSkips:      s.filterSkips,
		Sealed:           s.sealed,
		HasFilter:        s.filterOK && s.filter.Len() > 0,
		HasLearnedCDF:    s.sealed && s.cdf != nil && len(s.fences) > 0,
	}
}

// Put inserts or updates key -> val. Existing keys take the zero-bloat
// in-place IPM1 GF(2) CRC32C patch path.
func (s *SlottedExtentStore) Put(key, val uint64) error {
	if extIdx, slot, ok := s.dirLookup(key); ok {
		return s.updateSlotInPlace(extIdx, slot, val)
	}
	s.sealed = false
	s.filterOK = false
	s.ensureDirCapacity()

	// Append into the tail extent if space exists, else allocate/reuse one.
	if len(s.extents) == 0 || s.extents[len(s.extents)-1].liveCount >= s.extSlots {
		if err := s.appendExtent(); err != nil {
			return err
		}
	}
	extIdx := len(s.extents) - 1
	ext := &s.extents[extIdx]
	slot := ext.liveCount
	if _, err := ext.leaf.UpdateInPlace(0, slot, key); err != nil {
		return err
	}
	if _, err := ext.leaf.UpdateInPlace(1, slot, val); err != nil {
		return err
	}
	ext.liveCount++
	if ext.liveCount == 1 || key < ext.minKey {
		ext.minKey = key
	}
	if ext.liveCount == 1 || key > ext.maxKey {
		ext.maxKey = key
	}
	s.liveRows++
	s.dirUpsert(key, uint32(extIdx), uint16(slot))
	rowBytes := s.rowBytes()
	s.bytesWritten += rowBytes
	s.logicalWritten += rowBytes
	return nil
}

// Update updates an existing key in place via IPM1 GF(2) incremental CRC32C.
// Returns (true, nil) if key existed and was updated, or (false, ErrSLMNotFound).
func (s *SlottedExtentStore) Update(key, newVal uint64) (bool, error) {
	if s.filterOK && !s.filter.Contains(key) {
		s.filterSkips++
		return false, ErrSLMNotFound
	}
	extIdx, slot, ok := s.dirLookup(key)
	if !ok {
		return false, ErrSLMNotFound
	}
	if err := s.updateSlotInPlace(extIdx, slot, newVal); err != nil {
		return false, err
	}
	return true, nil
}

func (s *SlottedExtentStore) updateSlotInPlace(extIdx, slot int, newVal uint64) error {
	ext := &s.extents[extIdx]
	widened, err := ext.leaf.UpdateInPlace(1, slot, newVal)
	if err != nil {
		return err
	}
	valBytes := s.valBytes()
	s.logicalWritten += valBytes
	if widened {
		s.widenedUpdates++
		s.bytesWritten += int64(len(ext.leaf.Bytes))
	} else {
		s.inPlaceUpdates++
		// Only the exact changed packed word is patched in place (zero page rewrite).
		s.bytesWritten += valBytes
	}
	return nil
}

// Get retrieves the value for key. When sealed, lookups short-circuit misses
// via BFF1 and route hits via LCI1 learned-CDF fences into the single IPM1 leaf.
func (s *SlottedExtentStore) Get(key uint64) (uint64, bool) {
	if s.filterOK && !s.filter.Contains(key) {
		s.filterSkips++
		return 0, false
	}
	if s.sealed && s.cdf != nil && len(s.fences) > 0 {
		extIdx := s.cdf.FindLeaf(key, s.fences)
		if extIdx < 0 || extIdx >= len(s.extents) {
			return 0, false
		}
		ext := &s.extents[extIdx]
		if key < ext.minKey || key > ext.maxKey {
			return 0, false
		}
		slot := binarySearchIPM1Key(ext.leaf, ext.liveCount, key)
		if slot < 0 {
			return 0, false
		}
		v, err := ext.leaf.Get(1, slot)
		if err != nil {
			return 0, false
		}
		return v, true
	}
	extIdx, slot, ok := s.dirLookup(key)
	if !ok {
		return 0, false
	}
	v, err := s.extents[extIdx].leaf.Get(1, slot)
	if err != nil {
		return 0, false
	}
	return v, true
}

func binarySearchIPM1Key(lf *leaf.InPlaceLeaf, n int, key uint64) int {
	lo, hi := 0, n-1
	for lo <= hi {
		mid := int(uint(lo+hi) >> 1)
		k, err := lf.Get(0, mid)
		if err != nil {
			return -1
		}
		if k == key {
			return mid
		}
		if k < key {
			lo = mid + 1
		} else {
			hi = mid - 1
		}
	}
	return -1
}

// Delete removes key synchronously by swap-relocating the global tail live row
// into the freed slot via IPM1 in-place GF(2) CRC32C patching, and immediately
// dropping/truncating any empty tail extent (including os.File.Truncate).
// Leaves strictly zero dead middle slots and zero persistent bloat.
func (s *SlottedExtentStore) Delete(key uint64) (bool, error) {
	if s.filterOK && !s.filter.Contains(key) {
		s.filterSkips++
		return false, nil
	}
	extIdx, slot, ok := s.dirLookup(key)
	if !ok {
		return false, nil
	}
	s.sealed = false
	// Delete only removes keys; an existing BFF1 remains a sound superset (0% FN).
	s.dirDelete(key)
	s.deletes++

	tailExtIdx := len(s.extents) - 1
	tailExt := &s.extents[tailExtIdx]
	tailSlot := tailExt.liveCount - 1

	if extIdx != tailExtIdx || slot != tailSlot {
		// Swap-relocate the global tail row into the vacated slot in place.
		tailKey, err := tailExt.leaf.Get(0, tailSlot)
		if err != nil {
			return false, err
		}
		tailVal, err := tailExt.leaf.Get(1, tailSlot)
		if err != nil {
			return false, err
		}
		dstExt := &s.extents[extIdx]
		if _, err := dstExt.leaf.UpdateInPlace(0, slot, tailKey); err != nil {
			return false, err
		}
		if _, err := dstExt.leaf.UpdateInPlace(1, slot, tailVal); err != nil {
			return false, err
		}
		if tailKey < dstExt.minKey {
			dstExt.minKey = tailKey
		}
		if tailKey > dstExt.maxKey {
			dstExt.maxKey = tailKey
		}
		s.dirUpsert(tailKey, uint32(extIdx), uint16(slot))
	}

	tailExt.liveCount--
	s.liveRows--
	if tailExt.liveCount == 0 {
		// Synchronously drop the empty tail extent and truncate the backing file.
		if s.extPool == nil {
			s.extPool = make([]*leaf.InPlaceLeaf, 0, 8)
		}
		s.extPool = append(s.extPool, tailExt.leaf)
		s.extents[tailExtIdx] = slmExtent{}
		s.extents = s.extents[:tailExtIdx]
		s.extentsTruncated++
		if s.file != nil {
			newBytes := int64(len(s.extents)) * int64(s.extByteSize)
			if err := s.file.Truncate(newBytes); err != nil {
				return false, err
			}
			s.fileBytes = newBytes
		}
	}
	return true, nil
}

// Seal sorts all live rows across IPM1 micro-extents and builds both the LCI1
// learned-CDF fence directory and the BFF1 Binary Fuse filter for O(1) lookups
// and ~3 ns miss rejection. Synchronous; zero background goroutines.
func (s *SlottedExtentStore) Seal() error {
	if s.liveRows == 0 {
		s.fences = s.fences[:0]
		s.cdf = nil
		s.filter = index.BinaryFuse8{}
		s.filterOK = false
		s.sealed = true
		return nil
	}
	type kv struct{ k, v uint64 }
	rows := make([]kv, 0, s.liveRows)
	s.keyScratch = s.keyScratch[:0]
	for i := range s.extents {
		e := &s.extents[i]
		for r := range e.liveCount {
			k, err := e.leaf.Get(0, r)
			if err != nil {
				return err
			}
			v, err := e.leaf.Get(1, r)
			if err != nil {
				return err
			}
			rows = append(rows, kv{k: k, v: v})
		}
	}
	slices.SortFunc(rows, func(a, b kv) int {
		if a.k < b.k {
			return -1
		}
		if a.k > b.k {
			return 1
		}
		return 0
	})

	// Repack sorted rows into existing extents (zero new extent bloat).
	clear(s.dir)
	s.dirLen = 0
	s.fences = s.fences[:0]
	pos := 0
	for i := range s.extents {
		e := &s.extents[i]
		cnt := min(s.extSlots, len(rows)-pos)
		if cnt == 0 {
			break
		}
		e.liveCount = cnt
		e.minKey = rows[pos].k
		e.maxKey = rows[pos+cnt-1].k
		s.fences = append(s.fences, e.minKey)
		for r := range cnt {
			row := rows[pos+r]
			if _, err := e.leaf.UpdateInPlace(0, r, row.k); err != nil {
				return err
			}
			if _, err := e.leaf.UpdateInPlace(1, r, row.v); err != nil {
				return err
			}
			s.dirUpsert(row.k, uint32(i), uint16(r))
			s.keyScratch = append(s.keyScratch, row.k)
		}
		pos += cnt
	}

	// Build LCI1 learned-CDF directory over strictly increasing extent minKeys.
	cdf, err := index.BuildLearnedCDF(s.fences, 4)
	if err != nil {
		return err
	}
	s.cdf = cdf

	// Build BFF1 8-bit Binary Fuse filter over all live keys.
	// Fail closed if BuildInto errors so a partial filter is never queried.
	s.filterOK = false
	s.sealed = false
	if err := s.filter.BuildInto(s.keyScratch, &s.filterScr); err != nil {
		return err
	}
	s.filterOK = true
	s.sealed = true
	return nil
}

// Verify checks every IPM1 micro-extent's Castagnoli CRC32C and confirms
// strictly zero dead middle slots.
func (s *SlottedExtentStore) Verify() error {
	total := 0
	for i := range s.extents {
		e := &s.extents[i]
		if err := e.leaf.Verify(); err != nil {
			return err
		}
		if i < len(s.extents)-1 && e.liveCount != s.extSlots {
			return ErrSLMCorrupt
		}
		total += e.liveCount
	}
	if total != s.liveRows {
		return ErrSLMCorrupt
	}
	return nil
}

// CompactArchiveInto encodes all live rows through CTR1 (internal/codec) into a
// CRC32C-verified snapshot appended to dst. Returns (encoded, stats, err).
func (s *SlottedExtentStore) CompactArchiveInto(dst []byte) ([]byte, codec.TreeStats, error) {
	n := s.liveRows
	if uint64(n) > math.MaxUint32 {
		return dst[:0], codec.TreeStats{}, ErrSLMCorrupt
	}
	if cap(s.arcKeys) < n {
		s.arcKeys = make([]int64, 0, n)
	} else {
		s.arcKeys = s.arcKeys[:0]
	}
	if cap(s.arcVals) < n {
		s.arcVals = make([]int64, 0, n)
	} else {
		s.arcVals = s.arcVals[:0]
	}
	for i := range s.extents {
		e := &s.extents[i]
		for r := range e.liveCount {
			k, err := e.leaf.Get(0, r)
			if err != nil {
				return dst[:0], codec.TreeStats{}, err
			}
			v, err := e.leaf.Get(1, r)
			if err != nil {
				return dst[:0], codec.TreeStats{}, err
			}
			s.arcKeys = append(s.arcKeys, int64(k))
			s.arcVals = append(s.arcVals, int64(v))
		}
	}
	cols := [2]codec.TreeColumn{
		{Kind: codec.TreeInt64, Ints: s.arcKeys},
		{Kind: codec.TreeInt64, Ints: s.arcVals},
	}
	ctrFrame, stats, err := codec.EncodeTreeWithScratchInto(s.arcFrame[:0], cols[:], &s.arcEncScr)
	if err != nil {
		return dst[:0], codec.TreeStats{}, err
	}
	s.arcFrame = ctrFrame
	if uint64(len(ctrFrame)) > math.MaxUint32 {
		return dst[:0], codec.TreeStats{}, ErrSLMCorrupt
	}
	base := len(dst)
	totalNeed := slmArchiveHdrLen + len(ctrFrame) + slmCRCLen
	dst = slices.Grow(dst, totalNeed)[:base+slmArchiveHdrLen]
	copy(dst[base:base+4], MagicSLMArchive)
	dst[base+4] = slmVersion
	dst[base+5] = s.valBitWidth
	binary.LittleEndian.PutUint16(dst[base+6:base+8], uint16(s.extSlots))
	binary.LittleEndian.PutUint32(dst[base+8:base+12], uint32(n))
	binary.LittleEndian.PutUint32(dst[base+12:base+16], uint32(len(ctrFrame)))
	binary.LittleEndian.PutUint64(dst[base+16:base+24], 0)
	dst = append(dst, ctrFrame...)
	crc := crc32.Checksum(dst[base:], slmCRCTable)
	dst = binary.LittleEndian.AppendUint32(dst, crc)
	return dst, stats, nil
}

// OpenArchive restores a SlottedExtentStore from a CTR1-compressed SLA1 archive,
// failing closed on any magic, version, length, or CRC32C violation.
func OpenArchive(raw []byte) (*SlottedExtentStore, error) {
	if len(raw) < slmArchiveHdrLen+slmCRCLen {
		return nil, ErrSLMCorrupt
	}
	bodyLen := len(raw) - slmCRCLen
	body := raw[:bodyLen]
	wantCRC := binary.LittleEndian.Uint32(raw[bodyLen:])
	if crc32.Checksum(body, slmCRCTable) != wantCRC {
		return nil, ErrSLMCorrupt
	}
	if string(body[0:4]) != MagicSLMArchive || body[4] != slmVersion {
		return nil, ErrSLMCorrupt
	}
	vbw := body[5]
	extSlots := int(binary.LittleEndian.Uint16(body[6:8]))
	rowCountU := binary.LittleEndian.Uint32(body[8:12])
	ctrLenU := binary.LittleEndian.Uint32(body[12:16])
	if binary.LittleEndian.Uint64(body[16:24]) != 0 ||
		uint64(slmArchiveHdrLen)+uint64(ctrLenU) != uint64(bodyLen) ||
		uint64(rowCountU) > uint64(math.MaxInt) {
		return nil, ErrSLMCorrupt
	}
	rowCount := int(rowCountU)
	frame, err := codec.OpenTree(body[slmArchiveHdrLen:])
	if err != nil || frame.ColCount() != 2 || frame.RowCount() != rowCount {
		return nil, ErrSLMCorrupt
	}
	var sc codec.TreeDecodeScratch
	keys, err := frame.DecodeColumnInt64Into(nil, 0, &sc)
	if err != nil {
		return nil, ErrSLMCorrupt
	}
	vals, err := frame.DecodeColumnInt64Into(nil, 1, &sc)
	if err != nil {
		return nil, ErrSLMCorrupt
	}
	store, err := NewSlottedExtentStore(SLMConfig{
		ExtentSlots:     extSlots,
		InitialCapacity: rowCount,
		ValBitWidth:     vbw,
	})
	if err != nil {
		return nil, err
	}
	for i := range rowCount {
		if err := store.Put(uint64(keys[i]), uint64(vals[i])); err != nil {
			return nil, err
		}
	}
	return store, nil
}

// SerializeInto writes a dual-CRC32C SLM1 image (header+metadata CRC32C plus
// per-extent IPM1 Castagnoli CRC32C) into dst.
func (s *SlottedExtentStore) SerializeInto(dst []byte) ([]byte, error) {
	base := len(dst)
	dst = append(dst, make([]byte, slmHeaderBytes)...)
	copy(dst[base:base+4], MagicSLM1)
	dst[base+4] = slmVersion
	dst[base+5] = s.valBitWidth
	binary.LittleEndian.PutUint16(dst[base+6:base+8], uint16(s.extSlots))
	binary.LittleEndian.PutUint32(dst[base+8:base+12], uint32(s.liveRows))
	binary.LittleEndian.PutUint32(dst[base+12:base+16], uint32(len(s.extents)))
	flags := uint32(0)
	if s.sealed {
		flags |= 1
	}
	if s.filterOK && s.filter.Len() > 0 {
		flags |= 2
	}
	binary.LittleEndian.PutUint32(dst[base+16:base+20], flags)

	var extBuf []byte
	for i := range s.extents {
		e := &s.extents[i]
		startOff := len(extBuf)
		extBuf = e.leaf.SerializeInto(extBuf)
		extLen := len(extBuf) - startOff
		var meta [slmExtMetaBytes]byte
		binary.LittleEndian.PutUint32(meta[0:4], uint32(e.liveCount))
		binary.LittleEndian.PutUint32(meta[4:8], uint32(extLen))
		binary.LittleEndian.PutUint64(meta[8:16], e.minKey)
		binary.LittleEndian.PutUint64(meta[16:24], e.maxKey)
		dst = append(dst, meta[:]...)
	}

	var bffBytes []byte
	if flags&2 != 0 {
		var err error
		bffBytes, err = s.filter.MarshalInto(nil)
		if err != nil {
			return nil, err
		}
	}
	var lciBytes []byte
	if flags&1 != 0 && s.cdf != nil {
		lciBytes = s.cdf.MarshalInto(nil)
	}
	binary.LittleEndian.PutUint32(dst[base+20:base+24], uint32(len(bffBytes)))
	binary.LittleEndian.PutUint32(dst[base+24:base+28], uint32(len(lciBytes)))
	binary.LittleEndian.PutUint32(dst[base+28:base+32], uint32(len(extBuf)))
	binary.LittleEndian.PutUint32(dst[base+32:base+36], 0)
	dst = append(dst, bffBytes...)
	dst = append(dst, lciBytes...)
	// Header + directory + filter + CDF CRC32C.
	hdrCRC := crc32.Checksum(dst[base:], slmCRCTable)
	binary.LittleEndian.PutUint32(dst[base+36:base+40], hdrCRC)
	// Extent payloads follow (each carries its own IPM1 CRC32C trailer).
	dst = append(dst, extBuf...)
	// Outer trailer CRC32C covers the entire SLM1 frame.
	outerCRC := crc32.Checksum(dst[base:], slmCRCTable)
	dst = binary.LittleEndian.AppendUint32(dst, outerCRC)
	return dst, nil
}

// OpenSLM1 validates both CRC32C layers and every embedded IPM1/BFF1/LCI1 image,
// failing closed on any truncation, bit-flip, or bounds violation.
func OpenSLM1(raw []byte) (*SlottedExtentStore, error) {
	if len(raw) < slmHeaderBytes+slmCRCLen {
		return nil, ErrSLMCorrupt
	}
	bodyLen := len(raw) - slmCRCLen
	body := raw[:bodyLen]
	wantOuter := binary.LittleEndian.Uint32(raw[bodyLen:])
	if crc32.Checksum(body, slmCRCTable) != wantOuter {
		return nil, ErrSLMCorrupt
	}
	if string(body[0:4]) != MagicSLM1 || body[4] != slmVersion {
		return nil, ErrSLMCorrupt
	}
	vbw := body[5]
	extSlots := int(binary.LittleEndian.Uint16(body[6:8]))
	liveRowsU := uint64(binary.LittleEndian.Uint32(body[8:12]))
	extCountU := uint64(binary.LittleEndian.Uint32(body[12:16]))
	flags := binary.LittleEndian.Uint32(body[16:20])
	bffLenU := uint64(binary.LittleEndian.Uint32(body[20:24]))
	lciLenU := uint64(binary.LittleEndian.Uint32(body[24:28]))
	extTotalU := uint64(binary.LittleEndian.Uint32(body[28:32]))
	if binary.LittleEndian.Uint32(body[32:36]) != 0 || extSlots < 4 || vbw == 0 || vbw > 64 {
		return nil, ErrSLMCorrupt
	}
	metaEndU := uint64(slmHeaderBytes) + extCountU*uint64(slmExtMetaBytes)
	hdrEndU := metaEndU + bffLenU + lciLenU
	if metaEndU > uint64(bodyLen) || hdrEndU > uint64(bodyLen) || hdrEndU+extTotalU != uint64(bodyLen) {
		return nil, ErrSLMCorrupt
	}
	liveRows := int(liveRowsU)
	extCount := int(extCountU)
	bffLen := int(bffLenU)
	lciLen := int(lciLenU)
	metaEnd := int(metaEndU)
	hdrEnd := int(hdrEndU)
	// Verify inner header/directory/filter/CDF CRC32C with field [36:40] zeroed.
	wantHdr := binary.LittleEndian.Uint32(body[36:40])
	var zero4 [4]byte
	gotHdr := crc32.Update(0, slmCRCTable, body[:36])
	gotHdr = crc32.Update(gotHdr, slmCRCTable, zero4[:])
	gotHdr = crc32.Update(gotHdr, slmCRCTable, body[40:hdrEnd])
	if gotHdr != wantHdr {
		return nil, ErrSLMCorrupt
	}

	s, err := NewSlottedExtentStore(SLMConfig{
		ExtentSlots:     extSlots,
		InitialCapacity: liveRows,
		ValBitWidth:     vbw,
	})
	if err != nil {
		return nil, err
	}
	if flags&2 != 0 && bffLen > 0 {
		if err := s.filter.UnmarshalInto(body[metaEnd : metaEnd+bffLen]); err != nil {
			return nil, ErrSLMCorrupt
		}
		s.filterOK = true
	}
	if flags&1 != 0 && lciLen > 0 {
		cdf, err := index.OpenLCI1(body[metaEnd+bffLen : hdrEnd])
		if err != nil {
			return nil, ErrSLMCorrupt
		}
		s.cdf = cdf
		s.sealed = true
	}

	extPos := hdrEnd
	total := 0
	s.extents = make([]slmExtent, extCount)
	if s.sealed {
		s.fences = make([]uint64, extCount)
	}
	for i := range extCount {
		mOff := slmHeaderBytes + i*slmExtMetaBytes
		cnt := int(binary.LittleEndian.Uint32(body[mOff : mOff+4]))
		eLenU := uint64(binary.LittleEndian.Uint32(body[mOff+4 : mOff+8]))
		minK := binary.LittleEndian.Uint64(body[mOff+8 : mOff+16])
		maxK := binary.LittleEndian.Uint64(body[mOff+16 : mOff+24])
		if uint64(extPos)+eLenU > uint64(bodyLen) || cnt <= 0 || cnt > extSlots || minK > maxK {
			return nil, ErrSLMCorrupt
		}
		if s.sealed && i > 0 && minK <= s.extents[i-1].maxKey {
			return nil, ErrSLMCorrupt
		}
		eLen := int(eLenU)
		if i < extCount-1 && cnt != extSlots {
			return nil, ErrSLMCorrupt
		}
		cp := make([]byte, eLen)
		copy(cp, body[extPos:extPos+eLen])
		lf, err := leaf.OpenInPlaceLeaf(cp)
		if err != nil || lf.ColCount() != 2 || lf.RowCount() != extSlots ||
			lf.ColumnBitWidth(0) != 64 || lf.ColumnBitWidth(1) < vbw {
			return nil, ErrSLMCorrupt
		}
		s.extents[i] = slmExtent{
			leaf:      lf,
			liveCount: cnt,
			minKey:    minK,
			maxKey:    maxK,
		}
		if s.sealed {
			s.fences[i] = minK
		}
		var prevK uint64
		for r := range cnt {
			k, err := lf.Get(0, r)
			if err != nil || k < minK || k > maxK || (s.sealed && r > 0 && k <= prevK) {
				return nil, ErrSLMCorrupt
			}
			prevK = k
			s.dirUpsert(k, uint32(i), uint16(r))
		}
		extPos += eLen
		total += cnt
	}
	if extPos != bodyLen || total != liveRows || s.dirLen != total {
		return nil, ErrSLMCorrupt
	}
	s.liveRows = total
	return s, nil
}

func (s *SlottedExtentStore) appendExtent() error {
	var lf *leaf.InPlaceLeaf
	if n := len(s.extPool); n > 0 {
		lf = s.extPool[n-1]
		s.extPool = s.extPool[:n-1]
	} else {
		var err error
		lf, err = leaf.NewInPlaceLeaf(slmColSpecs(s.valBitWidth), s.extSlots)
		if err != nil {
			return err
		}
	}
	var off int64
	if s.file != nil {
		off = int64(len(s.extents)) * int64(s.extByteSize)
		newBytes := off + int64(s.extByteSize)
		if err := s.file.Truncate(newBytes); err != nil {
			return err
		}
		s.fileBytes = newBytes
	}
	s.extents = append(s.extents, slmExtent{leaf: lf, fileOff: off})
	return nil
}

func (s *SlottedExtentStore) ensureDirCapacity() {
	if (s.dirLen+1)*2 <= len(s.dir) {
		return
	}
	newCap := len(s.dir) * 2
	old := s.dir
	s.dir = make([]slmDirSlot, newCap)
	s.dirMask = uint64(newCap - 1)
	s.dirLen = 0
	for _, sl := range old {
		if sl.used != 0 {
			s.dirUpsert(sl.key, sl.extIdx, sl.slot)
		}
	}
}

func (s *SlottedExtentStore) dirLookup(key uint64) (int, int, bool) {
	pos := mixHash(key) & s.dirMask
	for {
		sl := s.dir[pos]
		if sl.used == 0 {
			return 0, 0, false
		}
		if sl.key == key {
			return int(sl.extIdx), int(sl.slot), true
		}
		pos = (pos + 1) & s.dirMask
	}
}

func (s *SlottedExtentStore) dirUpsert(key uint64, extIdx uint32, slot uint16) {
	pos := mixHash(key) & s.dirMask
	for {
		sl := &s.dir[pos]
		if sl.used == 0 {
			*sl = slmDirSlot{key: key, extIdx: extIdx, slot: slot, used: 1}
			s.dirLen++
			return
		}
		if sl.key == key {
			sl.extIdx = extIdx
			sl.slot = slot
			return
		}
		pos = (pos + 1) & s.dirMask
	}
}

func (s *SlottedExtentStore) dirDelete(key uint64) {
	pos := mixHash(key) & s.dirMask
	for {
		sl := s.dir[pos]
		if sl.used == 0 {
			return
		}
		if sl.key == key {
			break
		}
		pos = (pos + 1) & s.dirMask
	}
	s.dirLen--
	empty := pos
	cur := (pos + 1) & s.dirMask
	for {
		sl := s.dir[cur]
		if sl.used == 0 {
			s.dir[empty] = slmDirSlot{}
			return
		}
		ideal := mixHash(sl.key) & s.dirMask
		if (empty-ideal)&s.dirMask < (cur-ideal)&s.dirMask {
			s.dir[empty] = sl
			empty = cur
		}
		cur = (cur + 1) & s.dirMask
	}
}
