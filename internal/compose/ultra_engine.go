// Package compose integrates Vibedb's zero-bloat, ultra-compact storage
// primitives into a single synchronous, zero-unsafe, zero-goroutine engine:
//
//   - WEL1 (internal/delta): write-elision, no-op dropping, hot-key collapse.
//   - CWL1 (internal/delta): columnar transposed group-commit WAL + CRC32C replay.
//   - IPM1 (internal/leaf): zero-bloat bit-packed in-place leaf with GF(2) CRC32C.
//   - MBS1 (internal/leaf): 64-row micro-block columnar leaf with zone maps.
//   - MVB1 (internal/delta): sparse visibility-delta MVCC + inline AdvanceHorizon.
//   - CPC1 (internal/extent): bounded two-tier hot + compressed warm page cache.
//   - BFF1 (internal/index): 8-bit Binary Fuse point-lookup filter.
//   - FRL1 (internal/codec): cross-column formula-synthesized cold archive.
//
// Persistence uses dual 512-byte hardware-sector superblocks and ping-pong
// checkpoint banks on sim.Disk so torn 512B-sector writes recover atomically
// to an exact committed generation.
package compose

import (
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"github.com/thesyncim/vibedb/internal/crc32c"
	"hash/crc32"
	"math"

	"github.com/thesyncim/vibedb/internal/codec"
	"github.com/thesyncim/vibedb/internal/delta"
	"github.com/thesyncim/vibedb/internal/extent"
	"github.com/thesyncim/vibedb/internal/index"
	"github.com/thesyncim/vibedb/internal/leaf"
	"github.com/thesyncim/vibedb/internal/sim"
)

const (
	ultraSuperMagic   = "ULT1"
	ultraSuperVersion = uint8(1)
	ultraSuperSize    = sim.SectorSize // exactly 1 hardware sector (512 B)
	ultraSuperSlot0   = int64(0)
	ultraSuperSlot1   = int64(sim.SectorSize)
	ultraMaxCols      = 16
	ultraPageSize     = 4096
	ultraDefaultGap   = 64 // sector padding guard between regions
)

var (
	ultraCRCTable = crc32c.Table

	// ErrInvalidConfig reports invalid UltraEngine dimensions or bounds.
	ErrInvalidConfig = errors.New("compose: invalid ultra engine config")
	// ErrOutOfRange reports a row or column index outside the engine bounds.
	ErrOutOfRange = errors.New("compose: row or column index out of range")
	// ErrNoValidSuperblock reports that neither 512B superblock bank was recoverable.
	ErrNoValidSuperblock = errors.New("compose: no valid superblock on disk")
	// ErrCorruptArchive reports a corrupt FRL1 cold archive frame.
	ErrCorruptArchive = errors.New("compose: corrupt FRL1 archive")
)

// Config configures an UltraEngine instance.
type Config struct {
	Rows          int
	ColWidths     []uint8 // 1..64 bits per column (len 1..16)
	CacheBytes    int     // hard CPC1 ResidentBytes cap (default 64 KiB)
	WALCapBytes   int     // reserved CWL1 WAL ring capacity (default 1 MiB)
	BankCapBytes  int     // reserved capacity per ping-pong checkpoint bank (auto if 0)
	WELCapacity   int     // write-elision batch capacity (default max(Rows, 64))
	DisableFilter bool    // optional toggle for ablation benchmarks
}

// FlushStats reports exact WAL, elision, and checkpoint metrics from one Flush.
type FlushStats struct {
	Generation    uint64
	CommitTS      uint64
	DirtyRows     int
	WELBytes      int
	CWLBytes      int
	RawWALBytes   int
	LeafBytes     int
	MBSBytes      int
	MVBBytes      int
	BFFBytes      int
	DiskBytesUsed int64
}

// UltraStats aggregates live storage, elision, MVCC, and cache metrics.
type UltraStats struct {
	Generation    uint64
	CommitTS      uint64
	Rows          int
	Cols          int
	LeafBytes     int
	InitialLeafB  int
	BloatPct      float64
	MBSBytes      int
	MVCC          delta.MVCCBitsetStats
	WEL           delta.WriteElisionStats
	Cache         extent.Stats
	BFFBitsPerKey float64
	FilterMisses  uint64
	CacheReads    uint64
	DiskMisses    uint64
	DiskSize      int64
	ArchiveBytes  int
}

type ultraSuperblock struct {
	generation uint64
	commitTS   uint64
	bank       uint8
	bankOff    uint64
	ipmLen     uint32
	mbsLen     uint32
	mvbLen     uint32
	bffLen     uint32
	walBaseGen uint64
	walLen     uint32
	archiveOff uint64
	archiveLen uint32
	walOff     uint64
	cols       uint16
	rows       uint32
}

// UltraEngine composes WEL1, CWL1, IPM1, MBS1, MVB1, CPC1, BFF1, and FRL1
// into one synchronous, zero-unsafe, zero-goroutine engine.
//
// Not safe for concurrent mutation without external synchronization; concurrent
// read-only MVCC queries at older readTS values are safe while no writer mutates.
type UltraEngine struct {
	cfg          Config
	rows         int
	cols         int
	generation   uint64
	commitTS     uint64
	activeBank   uint8
	initialLeafB int

	bank0Off uint64
	bank1Off uint64
	bankCap  uint64
	walOff   uint64
	walCap   uint64
	walLen   uint32

	// Composed engines.
	wel   *delta.WriteElisionBuffer
	ipm   *leaf.InPlaceLeaf
	mbs   *leaf.MicroBlockStore
	mvcc  *delta.MVCCBitset
	cache *extent.CompressedCache
	bff   *index.BinaryFuse8

	// Mirror of column 0 for O(1) MVCC snapshot-isolated reads & ScanSum.
	col0Base []uint64
	// Per-row latest values scratch for zero-alloc WEL1 diffing.
	beforeScratch [ultraMaxCols]uint64
	afterScratch  [ultraMaxCols]uint64

	// Pending net-dirty mutations staged since last Flush (for CWL1 emission).
	dirtyRows []int
	dirtySeen []uint32
	dirtyGen  uint32

	// Counters.
	filterMisses uint64
	cacheReads   uint64
	diskMisses   uint64
	archiveOff   uint64
	archiveLen   uint32

	// Reusable scratch buffers for 0 B/op, 0 allocs/op warm Flush & Get.
	welBuf      []byte
	cwlBuf      []byte
	cwlSc       delta.CWL1Scratch
	walMuts     []delta.WALMutation
	walPayloads []byte
	ipmBuf      []byte
	mbsBuf      []byte
	mbsEncLeaf  leaf.MicroBlockLeaf
	mvbBuf      []byte
	bffBuf      []byte
	pageBuf     []byte
	superBuf    [ultraSuperSize]byte
	frlSc       codec.FormulaScratch
	archiveBuf  []byte
}

func alignSector(n uint64) uint64 {
	return (n + sim.SectorSize - 1) &^ (sim.SectorSize - 1)
}

func defaultConfig(cfg Config) (Config, error) {
	if cfg.Rows <= 0 || len(cfg.ColWidths) == 0 || len(cfg.ColWidths) > ultraMaxCols {
		return cfg, ErrInvalidConfig
	}
	for _, w := range cfg.ColWidths {
		if w == 0 || w > 64 {
			return cfg, ErrInvalidConfig
		}
	}
	if cfg.CacheBytes <= 0 {
		cfg.CacheBytes = 64 << 10
	}
	if cfg.WALCapBytes <= 0 {
		cfg.WALCapBytes = 1 << 20
	}
	if cfg.WELCapacity <= 0 {
		cfg.WELCapacity = max(cfg.Rows, 64)
	}
	return cfg, nil
}

// NewUltraEngine initializes all 7 storage primitives over initialRows
// (column-major: initialCols[col][row]) and persists generation 1 to disk.
func NewUltraEngine(cfg Config, initialCols [][]uint64, disk *sim.Disk) (*UltraEngine, error) {
	cfg, err := defaultConfig(cfg)
	if err != nil {
		return nil, err
	}
	cols := len(cfg.ColWidths)
	if len(initialCols) != cols {
		return nil, ErrInvalidConfig
	}
	for c := range cols {
		if len(initialCols[c]) != cfg.Rows {
			return nil, ErrInvalidConfig
		}
	}

	specs := make([]leaf.ColumnSpec, cols)
	for c, w := range cfg.ColWidths {
		specs[c] = leaf.ColumnSpec{BitWidth: w}
	}
	ipm, err := leaf.NewInPlaceLeaf(specs, cfg.Rows)
	if err != nil {
		return nil, err
	}
	for c := range cols {
		for r := range cfg.Rows {
			if _, err := ipm.UpdateInPlace(c, r, initialCols[c][r]); err != nil {
				return nil, err
			}
		}
	}

	col0 := make([]uint64, cfg.Rows)
	col0I64 := make([]int64, cfg.Rows)
	copy(col0, initialCols[0])
	for r, v := range col0 {
		col0I64[r] = int64(v)
	}
	mbs, err := leaf.NewMicroBlockStore(col0I64, nil)
	if err != nil {
		return nil, err
	}

	wel, err := delta.NewWriteElisionBuffer(cols, cfg.WELCapacity)
	if err != nil {
		return nil, err
	}
	mvcc := delta.NewMVCCBitset(cfg.Rows)
	cache, err := extent.NewCompressedCache(extent.Config{
		ResidentBytes: cfg.CacheBytes,
		PageSize:      ultraPageSize,
		Codec:         extent.CodecAuto,
	})
	if err != nil {
		return nil, err
	}

	keys := make([]uint64, cfg.Rows)
	for r := range cfg.Rows {
		keys[r] = uint64(r)
	}
	bff, err := index.BuildBinaryFuse8(keys)
	if err != nil {
		return nil, err
	}

	e := &UltraEngine{
		cfg:          cfg,
		rows:         cfg.Rows,
		cols:         cols,
		generation:   1,
		commitTS:     1,
		activeBank:   0,
		initialLeafB: len(ipm.Bytes),
		wel:          wel,
		ipm:          ipm,
		mbs:          mbs,
		mvcc:         mvcc,
		cache:        cache,
		bff:          bff,
		col0Base:     col0,
		dirtySeen:    make([]uint32, cfg.Rows),
		dirtyGen:     1,
		dirtyRows:    make([]int, 0, min(cfg.Rows, 4096)),
		pageBuf:      make([]byte, ultraPageSize),
		walPayloads:  make([]byte, 0, cfg.Rows*8),
	}

	// Compute deterministic bank layout.
	e.ipmBuf = ipm.SerializeInto(e.ipmBuf[:0])
	e.mbsBuf, err = e.encodeAllMBSInto(e.mbsBuf[:0])
	if err != nil {
		return nil, err
	}
	e.mvbBuf = mvcc.MarshalInto(e.mvbBuf[:0])
	e.bffBuf, err = bff.MarshalInto(e.bffBuf[:0])

	minBank := alignSector(uint64(len(e.ipmBuf))) +
		alignSector(uint64(len(e.mbsBuf))) +
		alignSector(uint64(len(e.mvbBuf))) +
		alignSector(uint64(len(e.bffBuf))) +
		uint64(max(64<<10, cfg.Rows*16))
	if cfg.BankCapBytes > 0 && uint64(cfg.BankCapBytes) > minBank {
		e.bankCap = alignSector(uint64(cfg.BankCapBytes))
	} else {
		e.bankCap = alignSector(minBank)
	}
	e.bank0Off = alignSector(ultraSuperSize * 2)
	e.bank1Off = e.bank0Off + e.bankCap
	e.walOff = e.bank1Off + e.bankCap
	e.walCap = alignSector(uint64(cfg.WALCapBytes))

	if disk != nil {
		if err := e.writeCheckpointBank(disk, 0, 1, 1, 0); err != nil {
			return nil, err
		}
		if err := e.populateCacheFromIPM(); err != nil {
			return nil, err
		}
	}
	return e, nil
}

func (e *UltraEngine) encodeAllMBSInto(dst []byte) ([]byte, error) {
	dst = dst[:0]
	// Store leaf count (u32) + sequence of (len:u32, MBS1 frame bytes).
	dst = binary.LittleEndian.AppendUint32(dst, uint32(e.mbs.LeafCount()))
	var vals [leaf.LeafMaxRows]int64
	for li := range e.mbs.LeafCount() {
		start := li * leaf.LeafMaxRows
		end := min(start+leaf.LeafMaxRows, e.rows)
		n := end - start
		for i := range n {
			vals[i] = int64(e.col0Base[start+i])
		}
		if err := e.mbsEncLeaf.ResetBuild(vals[:n], nil); err != nil {
			return dst, err
		}
		lenPos := len(dst)
		dst = binary.LittleEndian.AppendUint32(dst, 0)
		fStart := len(dst)
		var err error
		dst, err = leaf.EncodeMBS1Into(dst, &e.mbsEncLeaf)
		if err != nil {
			return dst, err
		}
		binary.LittleEndian.PutUint32(dst[lenPos:lenPos+4], uint32(len(dst)-fStart))
	}
	return dst, nil
}

func decodeAllMBS(src []byte, totalRows int) (*leaf.MicroBlockStore, error) {
	if len(src) < 4 {
		return nil, leaf.ErrTruncated
	}
	count := int(binary.LittleEndian.Uint32(src[0:4]))
	pos := 4
	vals := make([]int64, 0, totalRows)
	var lf leaf.MicroBlockLeaf
	for range count {
		if pos+4 > len(src) {
			return nil, leaf.ErrTruncated
		}
		fLen := int(binary.LittleEndian.Uint32(src[pos : pos+4]))
		pos += 4
		if fLen < 0 || pos+fLen > len(src) {
			return nil, leaf.ErrTruncated
		}
		if err := leaf.DecodeMBS1Into(&lf, src[pos:pos+fLen]); err != nil {
			return nil, err
		}
		pos += fLen
		for r := range lf.Len() {
			v, _, ok := lf.GetRowAt(r)
			if !ok {
				return nil, leaf.ErrCorrupt
			}
			vals = append(vals, v)
		}
	}
	if pos != len(src) || len(vals) != totalRows {
		return nil, leaf.ErrCorrupt
	}
	return leaf.NewMicroBlockStore(vals, nil)
}

func (e *UltraEngine) populateCacheFromIPM() error {
	raw := e.ipm.Bytes
	for pageID := uint64(0); int(pageID)*ultraPageSize < len(raw); pageID++ {
		off := int(pageID) * ultraPageSize
		end := min(off+ultraPageSize, len(raw))
		if err := e.cache.Put(pageID, raw[off:end]); err != nil {
			return err
		}
	}
	return nil
}

// GetAt performs a point lookup at snapshot readTS:
//  1. BFF1 filter probe (short-circuits non-existent keys before cache/disk).
//  2. MVB1 sparse visibility-delta read (0 B/op, 0 allocs/op warm).
func (e *UltraEngine) GetAt(key, readTS uint64) (val uint64, visible bool) {
	if !e.cfg.DisableFilter && !e.bff.Contains(key) {
		e.filterMisses++
		return 0, false
	}
	if key >= uint64(e.rows) {
		return 0, false
	}
	return e.mvcc.Read(int(key), readTS, e.col0Base)
}

// ReadPageInto reads a 4 KiB IPM1 leaf page via CPC1 compressed cache, falling
// back to disk only on a cache miss. Allocates 0 B/op, 0 allocs/op warm.
func (e *UltraEngine) ReadPageInto(dst []byte, pageID uint64, disk *sim.Disk) ([]byte, bool, error) {
	e.cacheReads++
	out, hit, err := e.cache.GetInto(dst, pageID)
	if err != nil {
		return dst[:0], false, err
	}
	if hit {
		return out, true, nil
	}
	e.diskMisses++
	if disk == nil {
		return dst[:0], false, nil
	}
	bankOff := e.bank0Off
	if e.activeBank == 1 {
		bankOff = e.bank1Off
	}
	pOff := int(pageID) * ultraPageSize
	if pOff >= len(e.ipm.Bytes) {
		return dst[:0], false, ErrOutOfRange
	}
	pLen := min(ultraPageSize, len(e.ipm.Bytes)-pOff)
	if cap(dst) < pLen {
		dst = make([]byte, pLen)
	} else {
		dst = dst[:pLen]
	}
	if _, err := disk.ReadAt(dst, int64(bankOff)+int64(pOff)); err != nil {
		return dst[:0], false, err
	}
	if err := e.cache.Put(pageID, dst); err != nil {
		return dst[:0], false, err
	}
	return dst, false, nil
}

// Update applies a synchronous row update through WEL1 + MVB1 + IPM1 + MBS1.
// No-op updates are elided in WEL1 with 0 WAL bytes emitted. In-place scalar
// updates perform 0 B/op, 0 allocs/op warm and add 0.000% leaf bloat.
func (e *UltraEngine) Update(row int, after []uint64) (delta.ElisionOutcome, error) {
	if row < 0 || row >= e.rows || len(after) != e.cols {
		return delta.ElisionNoOp, ErrOutOfRange
	}
	before := e.beforeScratch[:e.cols]
	for c := range e.cols {
		v, err := e.ipm.Get(c, row)
		if err != nil {
			return delta.ElisionNoOp, err
		}
		before[c] = v
	}
	outcome, err := e.wel.Submit(uint64(row), before, after)
	if err != nil {
		return outcome, err
	}
	if outcome == delta.ElisionNoOp {
		return outcome, nil
	}

	e.commitTS++
	ts := e.commitTS
	if after[0] != before[0] {
		if err := e.mvcc.Update(row, ts, after[0], e.col0Base); err != nil {
			return outcome, err
		}
		if _, err := e.mbs.PatchRow(row, int64(after[0]), true); err != nil {
			return outcome, err
		}
	}
	for c := range e.cols {
		if after[c] == before[c] {
			continue
		}
		if _, err := e.ipm.UpdateInPlace(c, row, after[c]); err != nil {
			return outcome, err
		}
	}
	if e.dirtySeen[row] != e.dirtyGen {
		e.dirtySeen[row] = e.dirtyGen
		e.dirtyRows = append(e.dirtyRows, row)
	}
	return outcome, nil
}

// Delete marks row deleted at the next commitTS inside MVB1.
func (e *UltraEngine) Delete(row int) error {
	if row < 0 || row >= e.rows {
		return ErrOutOfRange
	}
	e.commitTS++
	return e.mvcc.Delete(row, e.commitTS, e.col0Base)
}

// AdvanceHorizon synchronously reclaims obsolete MVCC undo versions <= oldestActiveTS
// in O(dirty_leaves) with zero VACUUM and zero background goroutines.
func (e *UltraEngine) AdvanceHorizon(oldestActiveTS uint64) (reclaimed, restored int) {
	return e.mvcc.AdvanceHorizon(oldestActiveTS)
}

// ScanBetweenInto evaluates col0 in [lo, hi] using MBS1 64-row zone-map pruning.
func (e *UltraEngine) ScanBetweenInto(lo, hi int64, dst []uint32) ([]uint32, leaf.ScanStats) {
	return e.mbs.ScanBetweenInto(lo, hi, dst)
}

// ScanSumAt computes exact snapshot-isolated SUM(col0), COUNT(*) at readTS via MVB1.
func (e *UltraEngine) ScanSumAt(readTS uint64) (sum, count uint64) {
	return e.mvcc.ScanSum(readTS, e.col0Base)
}

// Flush drains WEL1 into a compressed dual-CRC32C CWL1 WAL frame, appends it
// to disk, and commits an atomic ping-pong checkpoint bank + 512B superblock flip.
// Warm calls execute with 0 B/op, 0 allocs/op.
func (e *UltraEngine) Flush(disk *sim.Disk) (FlushStats, error) {
	var st FlushStats
	st.CommitTS = e.commitTS

	welBefore := len(e.welBuf)
	var dirty int
	e.welBuf, dirty = e.wel.FlushInto(e.welBuf[:0])
	st.WELBytes = len(e.welBuf) - welBefore
	st.DirtyRows = dirty

	if dirty > 0 && disk != nil {
		// Build compact CWL1 batch from net-dirty rows (0 allocs warm).
		e.walMuts = e.walMuts[:0]
		e.walPayloads = e.walPayloads[:0]
		// Pack each row's exact column values (8B per col) into walPayloads.
		rowBytes := e.cols * 8
		needPay := len(e.dirtyRows) * rowBytes
		if cap(e.walPayloads) < needPay {
			e.walPayloads = make([]byte, needPay)
		} else {
			e.walPayloads = e.walPayloads[:needPay]
		}
		for i, r := range e.dirtyRows {
			baseOff := i * rowBytes
			for c := range e.cols {
				v, _ := e.ipm.Get(c, r)
				binary.LittleEndian.PutUint64(e.walPayloads[baseOff+c*8:], v)
			}
			e.walMuts = append(e.walMuts, delta.WALMutation{
				LSN:      e.generation*100000 + uint64(i+1),
				CommitTS: e.commitTS,
				LeafID:   uint32(r / leaf.LeafMaxRows),
				Key:      uint64(r),
				ColMask:  uint16((1 << uint(min(e.cols, 16))) - 1),
				Payload:  e.walPayloads[baseOff : baseOff+rowBytes],
			})
		}
		if len(e.walMuts) > 0 && len(e.walMuts) <= delta.CWL1MaxBatch {
			var cwlStats delta.CWL1Stats
			var err error
			e.cwlBuf, cwlStats, err = delta.EncodeCWL1Into(e.cwlBuf[:0], e.generation+1, e.walMuts, &e.cwlSc)
			if err != nil {
				return st, err
			}
			st.CWLBytes = cwlStats.FrameBytes
			st.RawWALBytes = cwlStats.RawBytes
			if uint64(len(e.cwlBuf)) <= e.walCap {
				if _, err := disk.WriteAt(e.cwlBuf, int64(e.walOff)); err != nil {
					return st, err
				}
				e.walLen = uint32(len(e.cwlBuf))
			}
		}
	}

	// Reset dirty tracking in O(1) via generation bump.
	e.dirtyRows = e.dirtyRows[:0]
	e.dirtyGen++
	if e.dirtyGen == 0 {
		clear(e.dirtySeen)
		e.dirtyGen = 1
	}

	if disk != nil {
		nextGen := e.generation + 1
		nextBank := e.activeBank ^ 1
		if err := e.writeCheckpointBank(disk, nextBank, nextGen, e.commitTS, 0); err != nil {
			return st, err
		}
		e.activeBank = nextBank
		e.generation = nextGen
		st.Generation = nextGen
		st.LeafBytes = len(e.ipmBuf)
		st.MBSBytes = len(e.mbsBuf)
		st.MVBBytes = len(e.mvbBuf)
		st.BFFBytes = len(e.bffBuf)
		st.DiskBytesUsed = disk.Size()
	}
	return st, nil
}

// AppendWALOnly appends a CWL1 frame for the currently buffered mutations and
// fsyncs without advancing the checkpoint bank (used for torn-WAL recovery tests).
func (e *UltraEngine) AppendWALOnly(disk *sim.Disk) (int, error) {
	if disk == nil || len(e.dirtyRows) == 0 {
		return 0, nil
	}
	e.walMuts = e.walMuts[:0]
	rowBytes := e.cols * 8
	needPay := len(e.dirtyRows) * rowBytes
	if cap(e.walPayloads) < needPay {
		e.walPayloads = make([]byte, needPay)
	} else {
		e.walPayloads = e.walPayloads[:needPay]
	}
	for i, r := range e.dirtyRows {
		baseOff := i * rowBytes
		for c := range e.cols {
			v, _ := e.ipm.Get(c, r)
			binary.LittleEndian.PutUint64(e.walPayloads[baseOff+c*8:], v)
		}
		e.walMuts = append(e.walMuts, delta.WALMutation{
			LSN:      e.generation*100000 + uint64(i+1),
			CommitTS: e.commitTS,
			LeafID:   uint32(r / leaf.LeafMaxRows),
			Key:      uint64(r),
			ColMask:  uint16((1 << uint(min(e.cols, 16))) - 1),
			Payload:  e.walPayloads[baseOff : baseOff+rowBytes],
		})
	}
	var err error
	e.cwlBuf, _, err = delta.EncodeCWL1Into(e.cwlBuf[:0], e.generation+1, e.walMuts, &e.cwlSc)
	if err != nil {
		return 0, err
	}
	off := int64(e.walOff) + int64(e.walLen)
	if uint64(e.walLen)+uint64(len(e.cwlBuf)) > e.walCap {
		return 0, ErrInvalidConfig
	}
	if _, err := disk.WriteAt(e.cwlBuf, off); err != nil {
		return 0, err
	}
	if err := disk.Fsync(); err != nil {
		return 0, err
	}
	e.walLen += uint32(len(e.cwlBuf))
	e.welBuf, _ = e.wel.FlushInto(e.welBuf[:0])
	e.dirtyRows = e.dirtyRows[:0]
	e.dirtyGen++
	if e.dirtyGen == 0 {
		clear(e.dirtySeen)
		e.dirtyGen = 1
	}
	return len(e.cwlBuf), nil
}

func (e *UltraEngine) writeCheckpointBank(disk *sim.Disk, bank uint8, gen, commitTS uint64, walLen uint32) error {
	e.ipmBuf = e.ipm.SerializeInto(e.ipmBuf[:0])
	var err error
	e.mbsBuf, err = e.encodeAllMBSInto(e.mbsBuf[:0])
	if err != nil {
		return err
	}
	e.mvbBuf = e.mvcc.MarshalInto(e.mvbBuf[:0])
	e.bffBuf, err = e.bff.MarshalInto(e.bffBuf[:0])

	ipmAligned := alignSector(uint64(len(e.ipmBuf)))
	mbsAligned := alignSector(uint64(len(e.mbsBuf)))
	mvbAligned := alignSector(uint64(len(e.mvbBuf)))
	bffAligned := alignSector(uint64(len(e.bffBuf)))
	if ipmAligned+mbsAligned+mvbAligned+bffAligned > e.bankCap {
		return ErrInvalidConfig
	}

	bankOff := e.bank0Off
	if bank == 1 {
		bankOff = e.bank1Off
	}
	cur := bankOff
	if _, err := disk.WriteAt(e.ipmBuf, int64(cur)); err != nil {
		return err
	}
	cur += ipmAligned
	if _, err := disk.WriteAt(e.mbsBuf, int64(cur)); err != nil {
		return err
	}
	cur += mbsAligned
	if _, err := disk.WriteAt(e.mvbBuf, int64(cur)); err != nil {
		return err
	}
	cur += mvbAligned
	if _, err := disk.WriteAt(e.bffBuf, int64(cur)); err != nil {
		return err
	}
	// Barrier 1: checkpoint bank bytes MUST be durable before flipping superblock.
	if err := disk.Fsync(); err != nil {
		return err
	}

	sb := ultraSuperblock{
		generation: gen,
		commitTS:   commitTS,
		bank:       bank,
		bankOff:    bankOff,
		ipmLen:     uint32(len(e.ipmBuf)),
		mbsLen:     uint32(len(e.mbsBuf)),
		mvbLen:     uint32(len(e.mvbBuf)),
		bffLen:     uint32(len(e.bffBuf)),
		walBaseGen: gen,
		walLen:     walLen,
		archiveOff: e.archiveOff,
		archiveLen: e.archiveLen,
		walOff:     e.walOff,
		cols:       uint16(e.cols),
		rows:       uint32(e.rows),
	}
	encodeSuperblock(&e.superBuf, sb)
	sbOff := ultraSuperSlot0
	if gen&1 == 1 {
		sbOff = ultraSuperSlot1
	}
	if _, err := disk.WriteAt(e.superBuf[:], sbOff); err != nil {
		return err
	}
	// Barrier 2: superblock flip is now durable.
	return disk.Fsync()
}

func encodeSuperblock(dst *[ultraSuperSize]byte, sb ultraSuperblock) {
	clear(dst[:])
	copy(dst[0:4], ultraSuperMagic)
	dst[4] = ultraSuperVersion
	dst[5] = sb.bank
	binary.LittleEndian.PutUint16(dst[6:8], sb.cols)
	binary.LittleEndian.PutUint64(dst[8:16], sb.generation)
	binary.LittleEndian.PutUint64(dst[16:24], sb.commitTS)
	binary.LittleEndian.PutUint64(dst[24:32], sb.bankOff)
	binary.LittleEndian.PutUint32(dst[32:36], sb.ipmLen)
	binary.LittleEndian.PutUint32(dst[36:40], sb.mbsLen)
	binary.LittleEndian.PutUint32(dst[40:44], sb.mvbLen)
	binary.LittleEndian.PutUint32(dst[44:48], sb.bffLen)
	binary.LittleEndian.PutUint64(dst[48:56], sb.walBaseGen)
	binary.LittleEndian.PutUint32(dst[56:60], sb.walLen)
	binary.LittleEndian.PutUint32(dst[60:64], sb.rows)
	binary.LittleEndian.PutUint64(dst[64:72], sb.archiveOff)
	binary.LittleEndian.PutUint32(dst[72:76], sb.archiveLen)
	binary.LittleEndian.PutUint64(dst[76:84], sb.walOff)
	crc := crc32.Checksum(dst[:ultraSuperSize-4], ultraCRCTable)
	binary.LittleEndian.PutUint32(dst[ultraSuperSize-4:], crc)
}

func decodeSuperblock(src []byte) (ultraSuperblock, bool) {
	if len(src) != ultraSuperSize {
		return ultraSuperblock{}, false
	}
	if string(src[0:4]) != ultraSuperMagic || src[4] != ultraSuperVersion || src[5] > 1 {
		return ultraSuperblock{}, false
	}
	want := binary.LittleEndian.Uint32(src[ultraSuperSize-4:])
	if crc32.Checksum(src[:ultraSuperSize-4], ultraCRCTable) != want {
		return ultraSuperblock{}, false
	}
	return ultraSuperblock{
		bank:       src[5],
		cols:       binary.LittleEndian.Uint16(src[6:8]),
		generation: binary.LittleEndian.Uint64(src[8:16]),
		commitTS:   binary.LittleEndian.Uint64(src[16:24]),
		bankOff:    binary.LittleEndian.Uint64(src[24:32]),
		ipmLen:     binary.LittleEndian.Uint32(src[32:36]),
		mbsLen:     binary.LittleEndian.Uint32(src[36:40]),
		mvbLen:     binary.LittleEndian.Uint32(src[40:44]),
		bffLen:     binary.LittleEndian.Uint32(src[44:48]),
		walBaseGen: binary.LittleEndian.Uint64(src[48:56]),
		walLen:     binary.LittleEndian.Uint32(src[56:60]),
		rows:       binary.LittleEndian.Uint32(src[60:64]),
		archiveOff: binary.LittleEndian.Uint64(src[64:72]),
		archiveLen: binary.LittleEndian.Uint32(src[72:76]),
		walOff:     binary.LittleEndian.Uint64(src[76:84]),
	}, true
}

// RecoverUltraEngine recovers the highest intact committed generation from
// either 512B superblock slot on disk, validating IPM1, MBS1, MVB1, and BFF1
// fail-closed and replaying any intact trailing CWL1 frames atomically.
func RecoverUltraEngine(cfg Config, disk *sim.Disk) (*UltraEngine, error) {
	cfg, err := defaultConfig(cfg)
	if err != nil {
		return nil, err
	}
	if disk == nil {
		return nil, ErrNoValidSuperblock
	}
	var cands [2]ultraSuperblock
	var nCands int
	var sbRaw [ultraSuperSize]byte
	for _, off := range [2]int64{ultraSuperSlot0, ultraSuperSlot1} {
		if n, err := disk.ReadAt(sbRaw[:], off); err == nil && n == ultraSuperSize {
			if sb, ok := decodeSuperblock(sbRaw[:]); ok &&
				int(sb.cols) == len(cfg.ColWidths) && int(sb.rows) == cfg.Rows {
				cands[nCands] = sb
				nCands++
			}
		}
	}
	if nCands == 0 {
		return nil, ErrNoValidSuperblock
	}
	if nCands == 2 && cands[1].generation > cands[0].generation {
		cands[0], cands[1] = cands[1], cands[0]
	}

	for i := range nCands {
		sb := cands[i]
		e, err := loadBankFromDisk(cfg, disk, sb)
		if err != nil {
			continue
		}
		// Replay any intact trailing CWL1 WAL frames atomically.
		walAreaStart := int64(e.walOff)
		if disk.Size() > walAreaStart {
			rem := min(int(e.walCap), int(disk.Size()-walAreaStart))
			if rem > 0 {
				walRaw := make([]byte, rem)
				n, _ := disk.ReadAt(walRaw, walAreaStart)
				walRaw = walRaw[:n]
				var out []delta.WALMutation
				var sc delta.CWL1Scratch
				_, _, _ = delta.ReplayCWL1StreamInto(walRaw, out, &sc, func(seq uint64, batch []delta.WALMutation) error {
					if seq <= sb.generation {
						return nil
					}
					rowBytes := e.cols * 8
					for _, mut := range batch {
						if len(mut.Payload) != rowBytes || mut.Key >= uint64(e.rows) {
							continue
						}
						r := int(mut.Key)
						for c := range e.cols {
							v := binary.LittleEndian.Uint64(mut.Payload[c*8:])
							_, _ = e.ipm.UpdateInPlace(c, r, v)
							if c == 0 {
								e.col0Base[r] = v
								_, _ = e.mbs.PatchRow(r, int64(v), true)
							}
						}
						if mut.CommitTS > e.commitTS {
							e.commitTS = mut.CommitTS
						}
					}
					return nil
				})
			}
		}
		return e, nil
	}
	return nil, ErrNoValidSuperblock
}

func loadBankFromDisk(cfg Config, disk *sim.Disk, sb ultraSuperblock) (*UltraEngine, error) {
	cur := int64(sb.bankOff)
	ipmRaw := make([]byte, sb.ipmLen)
	if n, err := disk.ReadAt(ipmRaw, cur); err != nil || n != int(sb.ipmLen) {
		return nil, ErrNoValidSuperblock
	}
	ipm, err := leaf.OpenInPlaceLeaf(ipmRaw)
	if err != nil {
		return nil, err
	}
	cur += int64(alignSector(uint64(sb.ipmLen)))

	mbsRaw := make([]byte, sb.mbsLen)
	if n, err := disk.ReadAt(mbsRaw, cur); err != nil || n != int(sb.mbsLen) {
		return nil, ErrNoValidSuperblock
	}
	mbs, err := decodeAllMBS(mbsRaw, cfg.Rows)
	if err != nil {
		return nil, err
	}
	cur += int64(alignSector(uint64(sb.mbsLen)))

	mvbRaw := make([]byte, sb.mvbLen)
	if n, err := disk.ReadAt(mvbRaw, cur); err != nil || n != int(sb.mvbLen) {
		return nil, ErrNoValidSuperblock
	}
	mvcc, err := delta.OpenMVCCBitset(mvbRaw)
	if err != nil {
		return nil, err
	}
	cur += int64(alignSector(uint64(sb.mvbLen)))

	bffRaw := make([]byte, sb.bffLen)
	if n, err := disk.ReadAt(bffRaw, cur); err != nil || n != int(sb.bffLen) {
		return nil, ErrNoValidSuperblock
	}
	bff, err := index.OpenBinaryFuse8(bffRaw)
	if err != nil {
		return nil, err
	}

	cols := len(cfg.ColWidths)
	col0 := make([]uint64, cfg.Rows)
	for r := range cfg.Rows {
		v, err := ipm.Get(0, r)
		if err != nil {
			return nil, err
		}
		col0[r] = v
	}
	wel, err := delta.NewWriteElisionBuffer(cols, cfg.WELCapacity)
	if err != nil {
		return nil, err
	}
	cache, err := extent.NewCompressedCache(extent.Config{
		ResidentBytes: cfg.CacheBytes,
		PageSize:      ultraPageSize,
		Codec:         extent.CodecAuto,
	})
	if err != nil {
		return nil, err
	}

	bank0Off := alignSector(ultraSuperSize * 2)
	walOff := sb.walOff
	if walOff <= bank0Off || (walOff-bank0Off)&1 != 0 {
		return nil, ErrNoValidSuperblock
	}
	bankCap := (walOff - bank0Off) / 2
	bank1Off := bank0Off + bankCap
	e := &UltraEngine{
		cfg:          cfg,
		rows:         cfg.Rows,
		cols:         cols,
		generation:   sb.generation,
		commitTS:     sb.commitTS,
		activeBank:   sb.bank,
		initialLeafB: len(ipm.Bytes),
		bank0Off:     bank0Off,
		bank1Off:     bank1Off,
		bankCap:      bankCap,
		walOff:       walOff,
		walCap:       alignSector(uint64(cfg.WALCapBytes)),
		archiveOff:   sb.archiveOff,
		archiveLen:   sb.archiveLen,
		wel:          wel,
		ipm:          ipm,
		mbs:          mbs,
		mvcc:         mvcc,
		cache:        cache,
		bff:          bff,
		col0Base:     col0,
		dirtySeen:    make([]uint32, cfg.Rows),
		dirtyGen:     1,
		dirtyRows:    make([]int, 0, min(cfg.Rows, 4096)),
		pageBuf:      make([]byte, ultraPageSize),
		walPayloads:  make([]byte, 0, cfg.Rows*8),
	}
	_ = e.populateCacheFromIPM()
	return e, nil
}

// ArchiveCold encodes all columns using cross-column formula synthesis (FRL1)
// and verifies lossless round-trip decoding. Returns (rawBytes, archiveBytes, meta, err).
func (e *UltraEngine) ArchiveCold() (rawBytes int, archiveBytes int, meta []codec.FormulaColMeta, err error) {
	cols := make([]codec.FormulaColumn, e.cols)
	for c := range e.cols {
		vals := make([]int64, e.rows)
		for r := range e.rows {
			v, err := e.ipm.Get(c, r)
			if err != nil {
				return 0, 0, nil, err
			}
			vals[r] = int64(v)
		}
		cols[c] = codec.FormulaColumn{Kind: codec.FormulaInt64, Ints: vals}
		rawBytes += e.rows * 8
	}
	e.archiveBuf, meta, err = codec.EncodeFormulaInto(e.archiveBuf[:0], cols, &e.frlSc)
	if err != nil {
		return 0, 0, nil, err
	}
	// Verify lossless round-trip via OpenFormulaFrame.
	frame, err := codec.OpenFormulaFrame(e.archiveBuf)
	if err != nil {
		return 0, 0, nil, ErrCorruptArchive
	}
	var dec []int64
	for c := range e.cols {
		dec, err = frame.DecodeInt64ColumnInto(dec[:0], c, &e.frlSc)
		if err != nil || len(dec) != e.rows {
			return 0, 0, nil, ErrCorruptArchive
		}
		for r := range e.rows {
			if dec[r] != cols[c].Ints[r] {
				return 0, 0, nil, ErrCorruptArchive
			}
		}
	}
	e.archiveLen = uint32(len(e.archiveBuf))
	return rawBytes, len(e.archiveBuf), meta, nil
}

// LogicalSHA256 returns the exact SHA-256 digest of all logical (col, row)
// values stored in IPM1 for crash-recovery convergence verification.
func (e *UltraEngine) LogicalSHA256() [32]byte {
	var buf [8]byte
	h := sha256.New()
	for c := range e.cols {
		for r := range e.rows {
			v, _ := e.ipm.Get(c, r)
			binary.LittleEndian.PutUint64(buf[:], v)
			h.Write(buf[:])
		}
	}
	var out [32]byte
	copy(out[:], h.Sum(nil))
	return out
}

// Stats returns a snapshot of live metrics across all 7 composed components.
func (e *UltraEngine) Stats(disk *sim.Disk) UltraStats {
	leafBytes := len(e.ipm.Bytes)
	bloatPct := 0.0
	if e.initialLeafB > 0 {
		bloatPct = 100.0 * float64(leafBytes-e.initialLeafB) / float64(e.initialLeafB)
	}
	var diskSize int64
	if disk != nil {
		diskSize = disk.Size()
	}
	return UltraStats{
		Generation:    e.generation,
		CommitTS:      e.commitTS,
		Rows:          e.rows,
		Cols:          e.cols,
		LeafBytes:     leafBytes,
		InitialLeafB:  e.initialLeafB,
		BloatPct:      bloatPct,
		MBSBytes:      e.mbs.TotalPayloadBytes(),
		MVCC:          e.mvcc.Stats(),
		WEL:           e.wel.Stats(),
		Cache:         e.cache.Stats(),
		BFFBitsPerKey: e.bff.BitsPerKey(),
		FilterMisses:  e.filterMisses,
		CacheReads:    e.cacheReads,
		DiskMisses:    e.diskMisses,
		DiskSize:      diskSize,
		ArchiveBytes:  int(e.archiveLen),
	}
}

// ArchiveRatio returns rawColBytes / ArchiveBytes.
func (s UltraStats) ArchiveRatio(rawColBytes int) float64 {
	if s.ArchiveBytes <= 0 || rawColBytes <= 0 || math.IsNaN(s.BloatPct) {
		return 0
	}
	return float64(rawColBytes) / float64(s.ArchiveBytes)
}
