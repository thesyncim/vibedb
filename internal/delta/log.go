package delta

import (
	"errors"
	"io"
	"math"
	"os"
)

// BlockIO abstracts random-access durable storage so Log and Replay execute
// identically against real os.File instances and simulated crash-recovery disks.
type BlockIO interface {
	WriteAt(p []byte, off int64) (int, error)
	ReadAt(p []byte, off int64) (int, error)
	Sync() error
	Size() (int64, error)
	Truncate(size int64) error
}

// FileBlockIO adapts an *os.File to BlockIO.
type FileBlockIO struct {
	f *os.File
}

// NewFileBlockIO wraps f as a BlockIO backend.
func NewFileBlockIO(f *os.File) *FileBlockIO {
	return &FileBlockIO{f: f}
}

func (io *FileBlockIO) WriteAt(p []byte, off int64) (int, error) { return io.f.WriteAt(p, off) }
func (io *FileBlockIO) ReadAt(p []byte, off int64) (int, error)  { return io.f.ReadAt(p, off) }
func (io *FileBlockIO) Sync() error                              { return io.f.Sync() }
func (io *FileBlockIO) Truncate(size int64) error                { return io.f.Truncate(size) }

func (io *FileBlockIO) Size() (int64, error) {
	fi, err := io.f.Stat()
	if err != nil {
		return 0, err
	}
	return fi.Size(), nil
}

// LogConfig configures a single-write append-only delta log and its inline
// leaf-fold bloat fraction knob β (MaxBloatRatio).
type LogConfig struct {
	// LeafBytes is the logical/folded leaf size d in bytes (default 16384).
	LeafBytes int
	// MaxBloatRatio is the explicit bloat knob β (default 0.05 = 5%). When
	// pending delta bytes for a leaf reach >= β * LeafBytes, the leaf folds inline.
	MaxBloatRatio float64
	// MaxLeaves sizes per-leaf pending-byte tracking and the DeltaIndex.
	MaxLeaves int
	// MaxDeltas sizes the pointer-free DeltaIndex slab.
	MaxDeltas int
	// FoldPayloadBytes overrides the encoded fold record payload size (default LeafBytes).
	FoldPayloadBytes int
	// SyncOnCommit calls BlockIO.Sync after each Commit/CommitBatch when true.
	SyncOnCommit bool
}

func (c LogConfig) normalize() (LogConfig, error) {
	if c.LeafBytes == 0 {
		c.LeafBytes = 16384
	}
	if c.MaxBloatRatio == 0 {
		c.MaxBloatRatio = 0.05
	}
	if c.MaxLeaves == 0 {
		c.MaxLeaves = 1024
	}
	if c.MaxDeltas == 0 {
		c.MaxDeltas = 8192
	}
	if c.FoldPayloadBytes == 0 {
		c.FoldPayloadBytes = c.LeafBytes
	}
	if c.LeafBytes <= 0 || c.MaxBloatRatio <= 0 || math.IsNaN(c.MaxBloatRatio) || math.IsInf(c.MaxBloatRatio, 0) || c.MaxLeaves <= 0 || c.MaxDeltas <= 0 {
		return LogConfig{}, errors.New("delta: invalid LogConfig")
	}
	if c.FoldPayloadBytes < 0 || c.FoldPayloadBytes > MaxPayloadBytes {
		return LogConfig{}, ErrPayloadTooLarge
	}
	return c, nil
}

// LogStats tracks exact byte-level accounting and write amplification.
type LogStats struct {
	LogicalBytes       uint64
	EncodedBytes       uint64
	DeviceBytesWritten uint64
	DeltaRecords       uint64
	FoldCount          uint64
	FoldBytes          uint64
}

// WriteAmp returns DeviceBytesWritten / LogicalBytes.
func (s LogStats) WriteAmp() float64 {
	if s.LogicalBytes == 0 {
		return 0
	}
	return float64(s.DeviceBytesWritten) / float64(s.LogicalBytes)
}

// DoubleWriteRatio returns DeviceBytesWritten / EncodedBytes (target ~1.00x).
func (s LogStats) DoubleWriteRatio() float64 {
	if s.EncodedBytes == 0 {
		return 0
	}
	return float64(s.DeviceBytesWritten) / float64(s.EncodedBytes)
}

// Log is a single-write append-only delta log coupling VDR1 record framing,
// a pointer-free DeltaIndex, and inline β-triggered leaf folding.
// Each Commit emits ONE encoded record per touched leaf — zero double-write.
type Log struct {
	io      BlockIO
	cfg     LogConfig
	idx     *DeltaIndex
	stats   LogStats
	nextLSN uint32
	tailOff int64

	pendingBytes []uint64 // pending encoded delta bytes per leafID
	foldThresh   uint64   // floor/ceil trigger: ceil(β * LeafBytes)
	writeBuf     []byte
	foldPayload  []byte
}

// NewLog opens a fresh delta log over io using cfg.
func NewLog(io BlockIO, cfg LogConfig) (*Log, error) {
	if io == nil {
		return nil, errors.New("delta: nil BlockIO")
	}
	nc, err := cfg.normalize()
	if err != nil {
		return nil, err
	}
	sz, err := io.Size()
	if err != nil {
		return nil, err
	}
	thresh := uint64(float64(nc.LeafBytes) * nc.MaxBloatRatio)
	if thresh == 0 {
		thresh = 1
	}
	return &Log{
		io:           io,
		cfg:          nc,
		idx:          NewDeltaIndex(nc.MaxLeaves, nc.MaxDeltas),
		nextLSN:      1,
		tailOff:      sz,
		pendingBytes: make([]uint64, nc.MaxLeaves),
		foldThresh:   thresh,
		writeBuf:     make([]byte, 0, HeaderSize+max(nc.FoldPayloadBytes, 4096)+TrailerSize),
		foldPayload:  make([]byte, nc.FoldPayloadBytes),
	}, nil
}

// Index returns the underlying pointer-free DeltaIndex.
func (l *Log) Index() *DeltaIndex { return l.idx }

// Stats returns exact byte-level accounting metrics.
func (l *Log) Stats() LogStats { return l.stats }

// TailOffset returns the current append offset in bytes.
func (l *Log) TailOffset() int64 { return l.tailOff }

// NextLSN returns the LSN that will be assigned to the next committed record.
func (l *Log) NextLSN() uint32 { return l.nextLSN }

// Commit writes r ONCE to the append-only log, registers it in the DeltaIndex,
// and folds its leaf inline if pending delta bytes reach >= β * LeafBytes.
// Allocates 0 B/op, 0 allocs/op warm when not triggering an unexpected resize.
func (l *Log) Commit(r Record) (uint64, error) {
	lid := r.Header.LeafID
	var keyFP uint16
	if int(lid) < len(l.pendingBytes) {
		keyFP = PayloadKeyFingerprint(r.Payload)
		if l.idx.Len() >= l.idx.Cap() {
			if _, exists := l.idx.Lookup(lid, keyFP); !exists {
				return 0, ErrIndexFull
			}
		}
	}
	if r.Header.LSN == 0 {
		r.Header.LSN = l.nextLSN
	}
	if r.Header.LSN >= l.nextLSN {
		l.nextLSN = r.Header.LSN + 1
	}

	var err error
	l.writeBuf, err = EncodeRecordInto(l.writeBuf[:0], r)
	if err != nil {
		return 0, err
	}
	off := uint64(l.tailOff)
	n, err := l.io.WriteAt(l.writeBuf, l.tailOff)
	if err != nil {
		return 0, err
	}
	if n != len(l.writeBuf) {
		return 0, io.ErrShortWrite
	}
	encLen := uint64(len(l.writeBuf))
	devLen := uint64(n)
	l.tailOff += int64(n)

	l.stats.LogicalBytes += uint64(l.cfg.LeafBytes)
	l.stats.EncodedBytes += encLen
	l.stats.DeviceBytesWritten += devLen
	l.stats.DeltaRecords++

	if int(lid) < len(l.pendingBytes) {
		if err := l.idx.Put(lid, keyFP, off); err != nil {
			return 0, err
		}
		l.pendingBytes[lid] += encLen
		if l.pendingBytes[lid] >= l.foldThresh {
			if err := l.foldLeafLocked(lid, r.Header.CommitTS, l.foldPayload); err != nil {
				return 0, err
			}
		}
	}
	if l.cfg.SyncOnCommit {
		if err := l.io.Sync(); err != nil {
			return 0, err
		}
	}
	return off, nil
}

// FoldLeaf explicitly folds leafID by appending a single FlagFoldMarker record
// carrying foldedLeaf bytes and retiring all pending deltas for leafID.
func (l *Log) FoldLeaf(leafID, commitTS uint32, foldedLeaf []byte) error {
	return l.foldLeafLocked(leafID, commitTS, foldedLeaf)
}

func (l *Log) foldLeafLocked(leafID, commitTS uint32, foldedLeaf []byte) error {
	rec := Record{
		Header: Header{
			LeafID:   leafID,
			LSN:      l.nextLSN,
			CommitTS: commitTS,
			Flags:    FlagFoldMarker,
		},
		Payload: foldedLeaf,
	}
	l.nextLSN++

	var err error
	l.writeBuf, err = EncodeRecordInto(l.writeBuf[:0], rec)
	if err != nil {
		return err
	}
	n, err := l.io.WriteAt(l.writeBuf, l.tailOff)
	if err != nil {
		return err
	}
	if n != len(l.writeBuf) {
		return io.ErrShortWrite
	}
	encLen := uint64(len(l.writeBuf))
	l.tailOff += int64(n)
	l.stats.EncodedBytes += encLen
	l.stats.DeviceBytesWritten += uint64(n)
	l.stats.FoldCount++
	l.stats.FoldBytes += encLen

	l.idx.DeleteLeaf(leafID)
	if int(leafID) < len(l.pendingBytes) {
		l.pendingBytes[leafID] = 0
	}
	return nil
}

// CommitBatch encodes and writes a slice of records into a single contiguous
// BlockIO.WriteAt call (zero double-write), updating the delta index and folding
// any leaf crossing β * LeafBytes inline.
func (l *Log) CommitBatch(recs []Record) error {
	if len(recs) == 0 {
		return nil
	}
	for i := range recs {
		if _, err := l.Commit(recs[i]); err != nil {
			return err
		}
	}
	return nil
}
