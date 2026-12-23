package sim

import (
	"crypto/sha256"
	"errors"
	"io"
)

// SectorSize is the simulated hardware sector granularity for torn writes.
const SectorSize = 512

// ErrInvalidOffset reports a negative offset or length passed to Disk.
var ErrInvalidOffset = errors.New("sim: invalid disk offset or length")

// TornMode selects which 512B sectors survive when simulating a torn write.
type TornMode uint8

const (
	// TornPrefix persists only the leading sectorCount sectors of a write.
	TornPrefix TornMode = iota
	// TornSuffix persists only the trailing sectorCount sectors of a write.
	TornSuffix
	// TornOddSectors persists only odd-indexed sectors of a multi-sector write.
	TornOddSectors
)

// DiskFaultConfig controls randomized crash-time anomalies over unsynced ops.
type DiskFaultConfig struct {
	DropProb         float64 // probability an unsynced write is dropped on crash
	TornProb         float64 // probability an unsynced write tears at 512B sectors
	ReorderProb      float64 // probability unsynced ops are reordered before replay
	DropTruncateProb float64 // probability an unsynced truncate is dropped on crash
}

// DiskOpKind identifies a buffered unsynced filesystem operation.
type DiskOpKind uint8

const (
	DiskOpWrite DiskOpKind = iota
	DiskOpTruncate
	DiskOpPunchHole
)

type diskPendingOp struct {
	kind    DiskOpKind
	offset  int64
	size    int64
	slabOff uint32
	slabLen uint32
}

// DiskStats tracks exact block-layer I/O counts for write-amplification audits.
type DiskStats struct {
	BytesWritten uint64
	BytesRead    uint64
	Fsyncs       uint64
	Truncates    uint64
	HolePunches  uint64
	UnsyncedOps  int
}

// WriteAmp returns BytesWritten / logicalBytes, or 0 when logicalBytes == 0.
func (s DiskStats) WriteAmp(logicalBytes uint64) float64 {
	if logicalBytes == 0 {
		return 0
	}
	return float64(s.BytesWritten) / float64(logicalBytes)
}

// Disk simulates a POSIX file with explicit durable vs unsynced write queues,
// torn 512B sector faults, exhaustive crash-point enumeration, and exact
// block-layer I/O counters. Zero goroutines, zero unsafe, and 0 B/op warm
// ReadAt/WriteAt via a reusable pointer-free pending slab.
//
// Not safe for concurrent use without external synchronization.
type Disk struct {
	durable     []byte
	live        []byte
	pending     []diskPendingOp
	pendingSlab []byte
	scratchImg  []byte
	stats       DiskStats
}

// NewDisk creates an empty simulated disk with optional pre-reserved capacity.
func NewDisk(initialCap int) *Disk {
	if initialCap < 0 {
		initialCap = 0
	}
	return &Disk{
		durable:     make([]byte, 0, initialCap),
		live:        make([]byte, 0, initialCap),
		pendingSlab: make([]byte, 0, initialCap),
	}
}

// Size returns the current live file length in bytes.
func (d *Disk) Size() int64 {
	return int64(len(d.live))
}

// DurableSize returns the last fsynced file length in bytes.
func (d *Disk) DurableSize() int64 {
	return int64(len(d.durable))
}

// Stats returns cumulative block-layer I/O counters.
func (d *Disk) Stats() DiskStats {
	st := d.stats
	st.UnsyncedOps = len(d.pending)
	return st
}

// PendingOps returns the number of unsynced operations buffered since Fsync.
func (d *Disk) PendingOps() int {
	return len(d.pending)
}

// ResetStats clears cumulative I/O counters without altering disk contents.
func (d *Disk) ResetStats() {
	d.stats = DiskStats{}
}

// LoadDurable replaces both durable and live contents with a copy of data and
// clears unsynced operations.
func (d *Disk) LoadDurable(data []byte) {
	d.durable = append(d.durable[:0], data...)
	d.live = append(d.live[:0], data...)
	d.pending = d.pending[:0]
	d.pendingSlab = d.pendingSlab[:0]
}

// WriteAt writes p at byte offset off into live storage and queues an unsynced
// write record. Warm calls within pre-reserved capacity allocate 0 B/op.
func (d *Disk) WriteAt(p []byte, off int64) (int, error) {
	if off < 0 {
		return 0, ErrInvalidOffset
	}
	if len(p) == 0 {
		return 0, nil
	}
	end := int(off) + len(p)
	d.live = growZero(d.live, end)
	copy(d.live[int(off):end], p)

	slabOff := uint32(len(d.pendingSlab))
	d.pendingSlab = append(d.pendingSlab, p...)
	d.pending = append(d.pending, diskPendingOp{
		kind:    DiskOpWrite,
		offset:  off,
		size:    int64(len(p)),
		slabOff: slabOff,
		slabLen: uint32(len(p)),
	})
	d.stats.BytesWritten += uint64(len(p))
	return len(p), nil
}

// ReadAt reads from live storage at byte offset off into p (0 B/op warm).
func (d *Disk) ReadAt(p []byte, off int64) (int, error) {
	if off < 0 {
		return 0, ErrInvalidOffset
	}
	if off >= int64(len(d.live)) {
		return 0, io.EOF
	}
	n := copy(p, d.live[int(off):])
	d.stats.BytesRead += uint64(n)
	if n < len(p) {
		return n, io.EOF
	}
	return n, nil
}

// Truncate resizes live storage to size bytes and records an unsynced truncate.
func (d *Disk) Truncate(size int64) error {
	if size < 0 {
		return ErrInvalidOffset
	}
	d.live = resizeZero(d.live, int(size))
	d.pending = append(d.pending, diskPendingOp{
		kind: DiskOpTruncate,
		size: size,
	})
	d.stats.Truncates++
	return nil
}

// PunchHole zeroes [off, off+length) in live storage and queues an unsynced op.
func (d *Disk) PunchHole(off, length int64) error {
	if off < 0 || length < 0 {
		return ErrInvalidOffset
	}
	if length == 0 || off >= int64(len(d.live)) {
		return nil
	}
	end := min(int(off+length), len(d.live))
	clear(d.live[int(off):end])
	d.pending = append(d.pending, diskPendingOp{
		kind:   DiskOpPunchHole,
		offset: off,
		size:   length,
	})
	d.stats.HolePunches++
	return nil
}

// Fsync commits all pending unsynced operations to durable storage.
func (d *Disk) Fsync() error {
	d.durable = append(d.durable[:0], d.live...)
	d.pending = d.pending[:0]
	d.pendingSlab = d.pendingSlab[:0]
	d.stats.Fsyncs++
	return nil
}

// Digest returns the SHA-256 checksum of live storage.
func (d *Disk) Digest() [32]byte {
	return sha256.Sum256(d.live)
}

// DurableDigest returns the SHA-256 checksum of durable (fsynced) storage.
func (d *Disk) DurableDigest() [32]byte {
	return sha256.Sum256(d.durable)
}

// CrashAndRecover discards volatile state and recovers a deterministic faulted
// image from durable plus a subset of pending ops (with drops, reordering, and
// 512B sector-aligned torn writes). Replaces live with the recovered image.
func (d *Disk) CrashAndRecover(seed uint64, cfg DiskFaultConfig) []byte {
	rng := NewRNG(seed)
	img := append(d.scratchImg[:0], d.durable...)

	n := len(d.pending)
	order := make([]int, n)
	for i := range n {
		order[i] = i
	}
	if n > 1 && rng.Bool(cfg.ReorderProb) {
		for i := n - 1; i > 0; i-- {
			j := rng.Intn(i + 1)
			order[i], order[j] = order[j], order[i]
		}
	}

	for _, idx := range order {
		op := d.pending[idx]
		switch op.kind {
		case DiskOpWrite:
			if rng.Bool(cfg.DropProb) {
				continue
			}
			data := d.pendingSlab[op.slabOff : op.slabOff+op.slabLen]
			if rng.Bool(cfg.TornProb) {
				img = applyTornWrite(img, op.offset, data, &rng)
			} else {
				img = applyFullWrite(img, op.offset, data)
			}
		case DiskOpTruncate:
			if rng.Bool(cfg.DropTruncateProb) {
				continue
			}
			img = resizeZero(img, int(op.size))
		case DiskOpPunchHole:
			if rng.Bool(cfg.DropProb) {
				continue
			}
			img = applyPunchHole(img, op.offset, op.size)
		}
	}

	d.scratchImg = img
	d.live = append(d.live[:0], img...)
	d.durable = append(d.durable[:0], img...)
	d.pending = d.pending[:0]
	d.pendingSlab = d.pendingSlab[:0]

	out := make([]byte, len(img))
	copy(out, img)
	return out
}

// CrashAtWrite returns a non-mutating recovered image equal to durable plus
// pending[:i] applied cleanly in order (0 <= i <= len(pending)).
func (d *Disk) CrashAtWrite(i int) []byte {
	if i < 0 {
		i = 0
	}
	if i > len(d.pending) {
		i = len(d.pending)
	}
	img := make([]byte, len(d.durable))
	copy(img, d.durable)
	for k := range i {
		img = d.applyOpFull(img, d.pending[k])
	}
	return img
}

// CrashAtWriteTorn returns a non-mutating recovered image equal to durable plus
// pending[:i] fully applied and pending[i] partially applied using mode.
func (d *Disk) CrashAtWriteTorn(i, sectorCount int, mode TornMode) []byte {
	img := d.CrashAtWrite(i)
	if i < 0 || i >= len(d.pending) || d.pending[i].kind != DiskOpWrite {
		return img
	}
	op := d.pending[i]
	data := d.pendingSlab[op.slabOff : op.slabOff+op.slabLen]
	return applyTornWriteMode(img, op.offset, data, sectorCount, mode)
}

// EnumerateCrashPoints invokes fn with every prefix crash point (0..len(pending))
// and, for every pending write, deterministic 512B sector-aligned prefix,
// suffix, and odd-sector torn cuts. The slice passed to fn is reused across
// calls and must not be retained.
func (d *Disk) EnumerateCrashPoints(fn func(label string, idx int, image []byte) error) error {
	for i := 0; i <= len(d.pending); i++ {
		d.scratchImg = append(d.scratchImg[:0], d.durable...)
		for k := range i {
			d.scratchImg = d.applyOpFull(d.scratchImg, d.pending[k])
		}
		if err := fn("prefix", i, d.scratchImg); err != nil {
			return err
		}
		if i < len(d.pending) && d.pending[i].kind == DiskOpWrite {
			op := d.pending[i]
			data := d.pendingSlab[op.slabOff : op.slabOff+op.slabLen]
			sectors := (len(data) + SectorSize - 1) / SectorSize
			if sectors > 1 {
				cut := max(1, sectors/2)
				img := d.buildPrefixInto(d.scratchImg, i)
				img = applyTornWriteMode(img, op.offset, data, cut, TornPrefix)
				d.scratchImg = img
				if err := fn("torn_prefix", i, d.scratchImg); err != nil {
					return err
				}

				img = d.buildPrefixInto(d.scratchImg, i)
				img = applyTornWriteMode(img, op.offset, data, cut, TornSuffix)
				d.scratchImg = img
				if err := fn("torn_suffix", i, d.scratchImg); err != nil {
					return err
				}

				img = d.buildPrefixInto(d.scratchImg, i)
				img = applyTornWriteMode(img, op.offset, data, 0, TornOddSectors)
				d.scratchImg = img
				if err := fn("torn_odd_sectors", i, d.scratchImg); err != nil {
					return err
				}
			}
		}
		// Unsynced write reordering: a later op j>i may persist before op i.
		for j := i + 1; j < len(d.pending); j++ {
			img := d.buildPrefixInto(d.scratchImg, i)
			img = d.applyOpFull(img, d.pending[j])
			d.scratchImg = img
			if err := fn("reorder_ahead", j, d.scratchImg); err != nil {
				return err
			}
		}
	}
	return nil
}

func (d *Disk) buildPrefixInto(dst []byte, i int) []byte {
	dst = append(dst[:0], d.durable...)
	for k := range i {
		dst = d.applyOpFull(dst, d.pending[k])
	}
	return dst
}

func (d *Disk) applyOpFull(img []byte, op diskPendingOp) []byte {
	switch op.kind {
	case DiskOpWrite:
		return applyFullWrite(img, op.offset, d.pendingSlab[op.slabOff:op.slabOff+op.slabLen])
	case DiskOpTruncate:
		return resizeZero(img, int(op.size))
	case DiskOpPunchHole:
		return applyPunchHole(img, op.offset, op.size)
	default:
		return img
	}
}

func applyFullWrite(img []byte, off int64, data []byte) []byte {
	if len(data) == 0 {
		return img
	}
	end := int(off) + len(data)
	img = growZero(img, end)
	copy(img[int(off):end], data)
	return img
}

func applyPunchHole(img []byte, off, length int64) []byte {
	if length <= 0 || off >= int64(len(img)) {
		return img
	}
	end := min(int(off+length), len(img))
	clear(img[int(off):end])
	return img
}

func applyTornWrite(img []byte, off int64, data []byte, rng *RNG) []byte {
	if len(data) == 0 {
		return img
	}
	sectors := (len(data) + SectorSize - 1) / SectorSize
	if sectors <= 1 {
		// Single-sector partial tear: keep a deterministic prefix byte cut.
		cut := max(1, rng.Intn(len(data)))
		return applyFullWrite(img, off, data[:cut])
	}
	switch rng.Intn(3) {
	case 0:
		return applyTornWriteMode(img, off, data, 1+rng.Intn(sectors-1), TornPrefix)
	case 1:
		return applyTornWriteMode(img, off, data, 1+rng.Intn(sectors-1), TornSuffix)
	default:
		// Random non-empty strict subset of 512B sectors.
		for s := range sectors {
			if rng.Bool(0.5) {
				start := s * SectorSize
				end := min(start+SectorSize, len(data))
				img = applyFullWrite(img, off+int64(start), data[start:end])
			}
		}
		return img
	}
}

func applyTornWriteMode(img []byte, off int64, data []byte, sectorCount int, mode TornMode) []byte {
	if len(data) == 0 {
		return img
	}
	sectors := (len(data) + SectorSize - 1) / SectorSize
	switch mode {
	case TornPrefix:
		n := min(max(1, sectorCount)*SectorSize, len(data))
		return applyFullWrite(img, off, data[:n])
	case TornSuffix:
		keep := min(max(1, sectorCount)*SectorSize, len(data))
		start := len(data) - keep
		return applyFullWrite(img, off+int64(start), data[start:])
	case TornOddSectors:
		for s := 1; s < sectors; s += 2 {
			start := s * SectorSize
			end := min(start+SectorSize, len(data))
			img = applyFullWrite(img, off+int64(start), data[start:end])
		}
		return img
	default:
		return img
	}
}

func growZero(buf []byte, n int) []byte {
	if n <= len(buf) {
		return buf
	}
	if cap(buf) < n {
		grown := make([]byte, n, max(n, cap(buf)*2))
		copy(grown, buf)
		return grown
	}
	old := len(buf)
	buf = buf[:n]
	clear(buf[old:])
	return buf
}

func resizeZero(buf []byte, n int) []byte {
	if n <= len(buf) {
		return buf[:n]
	}
	return growZero(buf, n)
}
