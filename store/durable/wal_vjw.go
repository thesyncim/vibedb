package durable

import (
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"

	"github.com/thesyncim/vibedb/internal/pageio"
	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/store"
)

const (
	sotaManifestName = "MANIFEST.sota"
	sotaWALName      = "wal.vjw2"
	sotaLeafPrefix   = "leaf-"
	sotaLeafSuffix   = ".vpk1"

	sotaManifestMagic0 = 'S'
	sotaManifestMagic1 = 'M'
	sotaManifestMagic2 = 'F'
	sotaManifestMagic3 = '1'
	sotaManifestVer    = 1
	sotaManifestHdrLen = 40
	sotaManifestEntLen = 40
	sotaManifestCRCLen = 4

	// SOTAMaxCols mirrors storeio's VPK1 maximum column count.
	SOTAMaxCols = 64

	// DefaultSOTAWALBufBytes is the buffered WAL batching ring capacity (4 MiB).
	DefaultSOTAWALBufBytes = 4 << 20
	// DefaultSOTAMaxLeafRows bounds each immutable VPK1 leaf file (64K rows).
	DefaultSOTAMaxLeafRows = 65536

	sotaDeltaEmpty uint32 = 0xFFFFFFFF
)

var (
	// ErrSOTAInvalidSchema is returned when a schema violates SOTAEngine rules
	// (empty, >64 columns, or column 0 not VPK1Int64).
	ErrSOTAInvalidSchema = errors.New("durable: invalid sota columnar schema")
	// ErrSOTAManifestCorrupt is returned when MANIFEST.sota fails magic,
	// version, bounds, CRC32C, or leaf ordering validation.
	ErrSOTAManifestCorrupt = errors.New("durable: corrupt sota checkpoint manifest")
	// ErrSOTASchemaMismatch is returned when reopening with a different schema.
	ErrSOTASchemaMismatch = errors.New("durable: sota schema hash mismatch")
	// ErrSOTAClosed is returned on operations after Close.
	ErrSOTAClosed = errors.New("durable: sota engine closed")
)

// SOTASyncMode selects WAL durability semantics.
type SOTASyncMode uint8

const (
	// SOTASyncBuffered buffers binary VJW frames in a 1 MiB sequential write
	// ring and flushes to the OS page cache without per-write fsync (>2-5M ops/s).
	// Call Flush or Checkpoint for durability barriers.
	SOTASyncBuffered SOTASyncMode = iota
	// SOTASyncStrict routes writes through VJWGroupWAL with filesystemSync
	// (fsync / fdatasync) group commit (>7.5k-60k+ 64-writer TPS).
	SOTASyncStrict
	// SOTASyncPowerSafe routes writes through VJWGroupWAL with dataSync
	// (F_FULLFSYNC on Darwin, fsync on Linux) group commit.
	SOTASyncPowerSafe
)

// SOTAEngineOptions configures OpenSOTAEngine.
type SOTAEngineOptions struct {
	Dir                    string
	Schema                 storeio.VPK1Schema
	SyncMode               SOTASyncMode
	WALBufBytes            int
	MaxLeafRows            int
	WALRingBytes           int
	WALMaxSlots            int
	KeepHotAfterCheckpoint bool // default true when unset via OpenSOTAEngine defaults
	disableDefaultKeepHot  bool
}

// SOTARow is a reusable, stack-allocatable typed row container for zero-JSON
// writes and 0 B/0 allocs warm point reads.
type SOTARow struct {
	Ints   [SOTAMaxCols]int64
	Floats [SOTAMaxCols]float64
	Bools  [SOTAMaxCols]bool
	Valid  [SOTAMaxCols]bool
	StrOff [SOTAMaxCols]uint32
	StrLen [SOTAMaxCols]uint32
	StrBuf []byte
}

// Reset clears row validity flags and reuses StrBuf capacity.
func (r *SOTARow) Reset() {
	clear(r.Valid[:])
	r.StrBuf = r.StrBuf[:0]
}

// SetInt64 sets an int64 column value on r.
func (r *SOTARow) SetInt64(col int, v int64) {
	r.Ints[col] = v
	r.Valid[col] = true
}

// SetFloat64 sets a float64 column value on r.
func (r *SOTARow) SetFloat64(col int, v float64) {
	r.Floats[col] = v
	r.Valid[col] = true
}

// SetBool sets a boolean column value on r.
func (r *SOTARow) SetBool(col int, v bool) {
	r.Bools[col] = v
	r.Valid[col] = true
}

// SetString sets a string/bytes column value on r without escaping or JSON.
func (r *SOTARow) SetString(col int, v []byte) {
	off := uint32(len(r.StrBuf))
	r.StrBuf = append(r.StrBuf, v...)
	r.StrOff[col] = off
	r.StrLen[col] = uint32(len(v))
	r.Valid[col] = true
}

// StringBytes returns the zero-copy byte slice stored in col (valid until next Reset/read).
func (r *SOTARow) StringBytes(col int) []byte {
	if !r.Valid[col] {
		return nil
	}
	s := r.StrOff[col]
	return r.StrBuf[s : s+r.StrLen[col]]
}

// SOTAEngineStats reports storage and durability telemetry.
type SOTAEngineStats struct {
	LiveRows      uint64
	HotRows       uint64
	DeltaRows     uint64
	ColdRows      uint64
	ColdLeaves    int
	LeafBytes     int64
	WALBytes      int64
	ManifestBytes int64
	TotalDisk     int64
	CheckpointLSN uint64
	NextLSN       uint64
	WALSyncs      uint64
}

// --- SOTAEngine --------------------------------------------------------------

// SOTAEngine unifies:
//   - Zero-JSON binary VJWGroupWAL (buffered 1 MiB sequential ring OR lock-free
//     dual-buffer fsync / F_FULLFSYNC group commit),
//   - Wait-free InMemColumnarTable hot tier (1024-row micro-stripes + SWAR
//     SwissTable PK index) with an O(1) flat pointer-free delta tier, and
//   - Immutable CRC32C-authenticated VPK1 binary leaf files with atomic
//     MANIFEST.sota checkpointing and fail-closed crash recovery.
type SOTAEngine struct {
	dir        string
	schema     storeio.VPK1Schema
	schemaHash uint64
	syncMode   SOTASyncMode
	maxLeaf    int
	keepHot    bool

	// walMu coordinates concurrent Strict/PowerSafe groupWAL appends (RLock,
	// fully parallel across 64+ writers) against Checkpoint/Close (Lock).
	// Strict lock ordering: walMu -> mu.
	walMu      sync.RWMutex
	mu         sync.RWMutex
	closed     bool
	closedFlag atomic.Bool

	// WAL state (only one of walBuf / groupWAL is active depending on syncMode).
	walFile   *os.File
	walBuf    []byte
	walBufPos int
	walBytes  int64
	groupWAL  *storeio.VJWGroupWAL

	_ [combinerCacheLineBytes]byte

	nextLSN atomic.Uint64

	_ [combinerCacheLineBytes]byte

	maxAppliedLSN uint64
	checkpointLSN uint64
	nextLeafSeq   uint64

	// Hot immutable snapshot (wait-free fast path when !deltaDirty).
	hot            atomic.Pointer[store.InMemColumnarTable]
	hotFast        atomic.Pointer[sotaHotFast]
	hotMergedDelta bool // true when hot already includes post-checkpoint delta rows
	hasHotRows     atomic.Bool
	deltaDirty     atomic.Bool

	// Hot mutable O(1) delta tier (protected by mu).
	delta sotaDelta

	// Cold immutable VPK1 leaves sorted strictly ascending by [minPK, maxPK].
	leaves []sotaVPK1Leaf

	// Reusable scratch buffers (protected by mu).
	encKey    [8]byte
	encVal    []byte
	vpkEncSc  storeio.VPK1EncodeScratch
	vpkOutBuf []byte
	readRow   SOTARow
	coldCount uint64
}

// OpenSOTAEngine opens or recovers a SOTAEngine inside opts.Dir.
// Crash recovery loads MANIFEST.sota, validates every referenced VPK1 leaf
// (CRC32C, schema hash, bounds, PK order), scans wal.vjw2 with fail-closed
// mid-log corruption detection, truncates any valid torn tail, and replays
// post-checkpoint records.
func OpenSOTAEngine(opts SOTAEngineOptions) (*SOTAEngine, error) {
	if err := validateSOTASchema(opts.Schema); err != nil {
		return nil, err
	}
	if opts.Dir == "" {
		return nil, errors.New("durable: sota engine requires non-empty Dir")
	}
	if err := os.MkdirAll(opts.Dir, 0o755); err != nil {
		return nil, err
	}
	walBufBytes := opts.WALBufBytes
	if walBufBytes <= 0 {
		walBufBytes = DefaultSOTAWALBufBytes
	}
	maxLeaf := opts.MaxLeafRows
	if maxLeaf <= 0 {
		maxLeaf = DefaultSOTAMaxLeafRows
	}
	keepHot := true
	if opts.disableDefaultKeepHot {
		keepHot = opts.KeepHotAfterCheckpoint
	}

	schemaCols := make([]storeio.VPK1ColSchema, len(opts.Schema.Cols))
	copy(schemaCols, opts.Schema.Cols)
	schema := storeio.VPK1Schema{Cols: schemaCols}
	schemaHash := schema.Hash()

	hot, err := store.NewInMemColumnarTable(toInMemSchema(schema))
	if err != nil {
		return nil, err
	}

	e := &SOTAEngine{
		dir:         opts.Dir,
		schema:      schema,
		schemaHash:  schemaHash,
		syncMode:    opts.SyncMode,
		maxLeaf:     maxLeaf,
		keepHot:     keepHot,
		delta:       newSotaDelta(schema),
		walBuf:      make([]byte, walBufBytes),
		encVal:      make([]byte, 0, 256),
		nextLeafSeq: 1,
	}
	e.hot.Store(hot)

	// 1. Load & validate MANIFEST.sota if present.
	manifestPath := filepath.Join(opts.Dir, sotaManifestName)
	var validLeafSeqs map[uint64]bool
	if rawM, err := os.ReadFile(manifestPath); err == nil {
		m, derr := decodeSOTAManifest(rawM, schemaHash)
		if derr != nil {
			return nil, derr
		}
		e.checkpointLSN = m.checkpointLSN
		e.nextLeafSeq = max(m.nextLeafSeq, 1)
		validLeafSeqs = make(map[uint64]bool, len(m.leaves))
		e.leaves = make([]sotaVPK1Leaf, 0, len(m.leaves))
		for _, lm := range m.leaves {
			lp := e.leafPath(lm.seq)
			lraw, lerr := os.ReadFile(lp)
			if lerr != nil {
				return nil, fmt.Errorf("durable: missing checkpointed VPK1 leaf %s: %w", lp, lerr)
			}
			if uint32(len(lraw)) != lm.fileSize || storeio.PageChecksum(lraw) != lm.fileCRC {
				return nil, storeio.ErrVPK1Corrupt
			}
			var view storeio.VPK1View
			if verr := storeio.OpenVPK1Into(lraw, schemaHash, &view); verr != nil {
				return nil, verr
			}
			if uint32(view.Rows()) != lm.rows {
				return nil, storeio.ErrVPK1Corrupt
			}
			e.leaves = append(e.leaves, sotaVPK1Leaf{meta: lm, raw: lraw, view: view})
			e.coldCount += uint64(lm.rows)
			validLeafSeqs[lm.seq] = true
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}

	// 2. Scan & recover wal.vjw2 (fail-closed on mid-log corruption, truncate torn tail).
	walPath := filepath.Join(opts.Dir, sotaWALName)
	maxLSN := e.checkpointLSN
	var walValidEnd int64
	if rawWAL, err := os.ReadFile(walPath); err == nil {
		var tmpRow SOTARow
		validEnd, _, serr := storeio.ScanVJWStream(rawWAL, func(rec storeio.VJWRecord) error {
			if rec.LSN > maxLSN {
				maxLSN = rec.LSN
			}
			if rec.LSN <= e.checkpointLSN {
				return nil
			}
			return e.replayRecordLocked(rec, &tmpRow)
		})
		if serr != nil {
			return nil, serr
		}
		walValidEnd = int64(validEnd)
		if validEnd < len(rawWAL) {
			f, oerr := os.OpenFile(walPath, os.O_RDWR, 0o644)
			if oerr != nil {
				return nil, oerr
			}
			if terr := f.Truncate(walValidEnd); terr != nil {
				_ = f.Close()
				return nil, terr
			}
			if serr := pageio.DataSync(f); serr != nil {
				_ = f.Close()
				return nil, serr
			}
			if cerr := f.Close(); cerr != nil {
				return nil, cerr
			}
			if derr := syncDir(opts.Dir); derr != nil {
				return nil, derr
			}
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	e.nextLSN.Store(maxLSN)
	e.maxAppliedLSN = maxLSN
	e.walBytes = walValidEnd

	// 3. Best-effort cleanup of orphan *.tmp or unreferenced leaf-*.vpk1 files.
	e.cleanupOrphans(validLeafSeqs)

	// 4. Open wal.vjw2 for append.
	wf, err := os.OpenFile(walPath, os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return nil, err
	}
	if _, err := wf.Seek(walValidEnd, 0); err != nil {
		_ = wf.Close()
		return nil, err
	}
	e.walFile = wf
	if err := e.startWAL(opts); err != nil {
		_ = wf.Close()
		return nil, err
	}

	// 5. Publish wait-free hot InMemColumnarTable snapshot if cold/delta rows exist.
	if e.keepHot && (e.coldCount > 0 || e.delta.rows > 0) {
		if err := e.publishHotSnapshotLocked(); err != nil {
			_ = e.Close()
			return nil, err
		}
	}
	return e, nil
}

func (e *SOTAEngine) startWAL(opts SOTAEngineOptions) error {
	if e.syncMode == SOTASyncBuffered {
		return nil
	}
	ringBytes := opts.WALRingBytes
	if ringBytes <= 0 {
		ringBytes = storeio.DefaultVJWRingBytes
	}
	maxSlots := opts.WALMaxSlots
	if maxSlots <= 0 {
		maxSlots = storeio.DefaultVJWMaxSlots
	}
	gw, err := storeio.NewVJWGroupWAL(e.walFile, storeio.VJWOptions{
		RingBytes: ringBytes,
		MaxSlots:  maxSlots,
		PowerSafe: e.syncMode == SOTASyncPowerSafe,
		OwnsFile:  false,
	})
	if err != nil {
		return err
	}
	e.groupWAL = gw
	return nil
}

// --- Write Path (Zero-JSON) --------------------------------------------------

// Put writes (inserts or updates) a typed row through the VJW WAL into the hot
// columnar tier with zero JSON encoding. In SOTASyncStrict / SOTASyncPowerSafe
// mode, concurrent callers execute VJWGroupWAL.Append lock-free outside e.mu
// so 64+ writers coalesce into one fsync/F_FULLFSYNC group commit.
func (e *SOTAEngine) Put(row *SOTARow) (uint64, error) {
	if row == nil || !row.Valid[0] {
		return 0, errors.New("durable: sota row requires non-null int64 primary key in col 0")
	}
	pk := row.Ints[0]
	if e.syncMode == SOTASyncBuffered {
		return e.putBuffered(pk, row)
	}
	// Strict/PowerSafe group commit: encode & fsync completely OUTSIDE e.mu.
	// Holding walMu.RLock keeps concurrent writers fully parallel while
	// preventing Checkpoint/Close from truncating or closing groupWAL before
	// this durable write is applied to e.delta and e.maxAppliedLSN.
	var keyBuf [8]byte
	binary.LittleEndian.PutUint64(keyBuf[:], uint64(pk))
	var valStack [256]byte
	valBuf := encodeSOTARowPayloadInto(valStack[:0], e.schema, row)
	e.walMu.RLock()
	if e.closedFlag.Load() || e.groupWAL == nil {
		e.walMu.RUnlock()
		return 0, ErrSOTAClosed
	}
	lsn := e.nextLSN.Add(1)
	if err := e.groupWAL.AppendWithLSN(storeio.VJWOpPut, lsn, keyBuf[:], valBuf); err != nil {
		e.walMu.RUnlock()
		return 0, err
	}
	e.mu.Lock()
	e.applyPutLocked(pk, row, lsn)
	e.mu.Unlock()
	e.walMu.RUnlock()
	return lsn, nil
}

func (e *SOTAEngine) putBuffered(pk int64, row *SOTARow) (uint64, error) {
	e.mu.Lock()
	if e.closed {
		e.mu.Unlock()
		return 0, ErrSOTAClosed
	}
	lsn := e.nextLSN.Add(1)
	binary.LittleEndian.PutUint64(e.encKey[:], uint64(pk))
	e.encVal = encodeSOTARowPayloadInto(e.encVal[:0], e.schema, row)
	need, err := storeio.VJWEncodedSize(8, len(e.encVal))
	if err != nil {
		e.mu.Unlock()
		return 0, err
	}
	if e.walBufPos+need > len(e.walBuf) {
		if err := e.flushWALBufLocked(); err != nil {
			e.mu.Unlock()
			return 0, err
		}
		if need > len(e.walBuf) {
			e.walBuf = make([]byte, need*2)
		}
	}
	out, err := storeio.EncodeVJWInto(e.walBuf[:e.walBufPos], storeio.VJWOpPut, lsn, e.encKey[:], e.encVal)
	if err != nil {
		e.mu.Unlock()
		return 0, err
	}
	e.walBufPos = len(out)
	e.applyPutLocked(pk, row, lsn)
	e.mu.Unlock()
	return lsn, nil
}

// Delete removes pk via a binary VJWOpDelete frame and marks a hot tombstone.
func (e *SOTAEngine) Delete(pk int64) (uint64, error) {
	if e.syncMode == SOTASyncBuffered {
		e.mu.Lock()
		if e.closed {
			e.mu.Unlock()
			return 0, ErrSOTAClosed
		}
		lsn := e.nextLSN.Add(1)
		binary.LittleEndian.PutUint64(e.encKey[:], uint64(pk))
		need, err := storeio.VJWEncodedSize(8, 0)
		if err != nil {
			e.mu.Unlock()
			return 0, err
		}
		if e.walBufPos+need > len(e.walBuf) {
			if err := e.flushWALBufLocked(); err != nil {
				e.mu.Unlock()
				return 0, err
			}
		}
		out, err := storeio.EncodeVJWInto(e.walBuf[:e.walBufPos], storeio.VJWOpDelete, lsn, e.encKey[:], nil)
		if err != nil {
			e.mu.Unlock()
			return 0, err
		}
		e.walBufPos = len(out)
		e.applyDeleteLocked(pk, lsn)
		e.mu.Unlock()
		return lsn, nil
	}
	var keyBuf [8]byte
	binary.LittleEndian.PutUint64(keyBuf[:], uint64(pk))
	e.walMu.RLock()
	if e.closedFlag.Load() || e.groupWAL == nil {
		e.walMu.RUnlock()
		return 0, ErrSOTAClosed
	}
	lsn := e.nextLSN.Add(1)
	if err := e.groupWAL.AppendWithLSN(storeio.VJWOpDelete, lsn, keyBuf[:], nil); err != nil {
		e.walMu.RUnlock()
		return 0, err
	}
	e.mu.Lock()
	e.applyDeleteLocked(pk, lsn)
	e.mu.Unlock()
	e.walMu.RUnlock()
	return lsn, nil
}

func (e *SOTAEngine) flushWALBufLocked() error {
	if e.walBufPos == 0 || e.walFile == nil {
		return nil
	}
	b := e.walBuf[:e.walBufPos]
	for len(b) > 0 {
		n, err := e.walFile.Write(b)
		if err != nil {
			return err
		}
		b = b[n:]
	}
	e.walBytes += int64(e.walBufPos)
	e.walBufPos = 0
	return nil
}

// Flush drains buffered WAL bytes to the OS file (and syncs in buffered mode).
func (e *SOTAEngine) Flush() error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.closed {
		return ErrSOTAClosed
	}
	if e.syncMode != SOTASyncBuffered {
		return nil
	}
	if err := e.flushWALBufLocked(); err != nil {
		return err
	}
	return pageio.DataSync(e.walFile)
}

// PublishHot compacts the mutable delta tier + cold leaves into a fresh
// wait-free InMemColumnarTable snapshot so point reads hit < 15 ns and scans
// hit >1.5B rows/s/core with 0 B/0 allocs (without rewriting VPK1 files).
func (e *SOTAEngine) PublishHot() error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.closed {
		return ErrSOTAClosed
	}
	return e.publishHotSnapshotLocked()
}
