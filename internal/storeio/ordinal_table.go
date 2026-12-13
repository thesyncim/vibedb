package storeio

import (
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
)

var (
	// ErrInvalidOrdinalMeta reports invalid caller-supplied OrdinalMeta at seal
	// or construction time (for example TierACount > Count).
	ErrInvalidOrdinalMeta = errors.New("storeio: invalid ordinal metadata")
	// ErrOrdinalSpaceMismatch reports that a sealed sidecar does not match the
	// expected generation or dense ordinal fingerprint.
	ErrOrdinalSpaceMismatch = errors.New("storeio: sealed ordinal space mismatch")
)

// OrdinalMeta describes a generation-scoped dense uint32 ordinal space
// [0, Count) partitioned into a hot Tier-A prefix [0, TierACount) and the
// remaining suffix [TierACount, Count).
type OrdinalMeta struct {
	Generation uint64
	Count      uint32
	TierACount uint32
}

// Validate verifies the structural invariant TierACount <= Count.
func (m OrdinalMeta) Validate() error {
	if m.TierACount > m.Count {
		return fmt.Errorf("%w: TierACount %d exceeds Count %d", ErrInvalidOrdinalMeta, m.TierACount, m.Count)
	}
	return nil
}

// OrdinalFingerprint uniquely identifies a generation-scoped dense uint32
// ordinal table (Generation, Count, TierACount, plus CRC32C and SHA-256 over
// the canonical little-endian external IDs) for cross-sidecar verification.
type OrdinalFingerprint struct {
	Generation uint64
	Count      uint32
	TierACount uint32
	ExtIDsCRC  uint32
	ExtIDsSHA  [sha256.Size]byte
}

// OrdinalTable provides O(1) resolution from dense uint32 ordinals [0, Count)
// to external uint64 IDs backed by a flat read-only slice (with cap == len).
// Hot paths operate directly on dense uint32 ordinals and resolve external IDs
// only at the API boundary without any mmapped hash table.
type OrdinalTable struct {
	meta   OrdinalMeta
	extIDs []uint64
}

// NewOrdinalTable constructs an OrdinalTable from validated metadata and a
// dense external ID slice of exact length meta.Count. The stored slice is
// clamped with a 3-index expression so cap == len.
func NewOrdinalTable(meta OrdinalMeta, extIDs []uint64) (OrdinalTable, error) {
	if err := meta.Validate(); err != nil {
		return OrdinalTable{}, err
	}
	if uint64(len(extIDs)) != uint64(meta.Count) {
		return OrdinalTable{}, fmt.Errorf(
			"%w: external ID count %d != ordinal count %d",
			ErrSealedCorrupt, len(extIDs), meta.Count,
		)
	}
	var clamped []uint64
	if len(extIDs) > 0 {
		clamped = extIDs[:len(extIDs):len(extIDs)]
	}
	return OrdinalTable{
		meta:   meta,
		extIDs: clamped,
	}, nil
}

// NewOrdinalTableFromBytes constructs a zero-copy OrdinalTable directly over a
// little-endian read-only byte slice (typically an aligned mmap section).
func NewOrdinalTableFromBytes(meta OrdinalMeta, raw []byte) (OrdinalTable, error) {
	if err := meta.Validate(); err != nil {
		return OrdinalTable{}, fmt.Errorf("%w: %v", ErrSealedCorrupt, err)
	}
	if meta.Count == 0 {
		if len(raw) != 0 {
			return OrdinalTable{}, fmt.Errorf("%w: non-empty external IDs for zero ordinals", ErrSealedCorrupt)
		}
		return OrdinalTable{meta: meta}, nil
	}
	extIDs, err := ViewUint64(raw)
	if err != nil {
		return OrdinalTable{}, err
	}
	return NewOrdinalTable(meta, extIDs)
}

// Meta returns the generation and partition metadata for this ordinal space.
func (t OrdinalTable) Meta() OrdinalMeta { return t.meta }

// Generation returns the index generation owning these ordinals.
func (t OrdinalTable) Generation() uint64 { return t.meta.Generation }

// Count returns the total number of dense ordinals in [0, Count).
func (t OrdinalTable) Count() uint32 { return t.meta.Count }

// TierACount returns the length of the hot Tier-A prefix [0, TierACount).
func (t OrdinalTable) TierACount() uint32 { return t.meta.TierACount }

// Valid reports whether ord falls within [0, Count).
func (t OrdinalTable) Valid(ord uint32) bool { return ord < t.meta.Count }

// IsTierA reports whether ord falls within the Tier-A prefix [0, TierACount).
func (t OrdinalTable) IsTierA(ord uint32) bool { return ord < t.meta.TierACount }

// ExternalID resolves ord to its external uint64 ID in O(1), returning false
// when ord is out of range.
func (t OrdinalTable) ExternalID(ord uint32) (uint64, bool) {
	if ord >= t.meta.Count {
		return 0, false
	}
	return t.extIDs[ord], true
}

// MustExternalID resolves a validated dense ordinal to its external uint64 ID
// in O(1). Callers must ensure ord < t.Count().
func (t OrdinalTable) MustExternalID(ord uint32) uint64 {
	return t.extIDs[ord]
}

// ExternalIDs returns the read-only flat external ID slice (cap == len).
func (t OrdinalTable) ExternalIDs() []uint64 {
	return t.extIDs
}

// Fingerprint computes the canonical OrdinalFingerprint (Generation, Count,
// TierACount, CRC32C, and SHA-256 over the little-endian external IDs).
func (t OrdinalTable) Fingerprint() OrdinalFingerprint {
	fp := OrdinalFingerprint{
		Generation: t.meta.Generation,
		Count:      t.meta.Count,
		TierACount: t.meta.TierACount,
	}
	shaH := sha256.New()
	var crc uint32
	var buf [4096]byte
	for i := 0; i < len(t.extIDs); {
		n := 0
		for i < len(t.extIDs) && n+8 <= len(buf) {
			binary.LittleEndian.PutUint64(buf[n:n+8], t.extIDs[i])
			n += 8
			i++
		}
		chunk := buf[:n]
		crc = crc32.Update(crc, sealedCRC32CTable, chunk)
		_, _ = shaH.Write(chunk)
	}
	fp.ExtIDsCRC = crc
	shaH.Sum(fp.ExtIDsSHA[:0])
	return fp
}

// EqualFingerprint reports whether t matches want across generation, counts,
// CRC32C, and SHA-256 of the external ID table.
func (t OrdinalTable) EqualFingerprint(want OrdinalFingerprint) bool {
	if t.meta.Generation != want.Generation ||
		t.meta.Count != want.Count ||
		t.meta.TierACount != want.TierACount {
		return false
	}
	return t.Fingerprint() == want
}

// SameSpace reports whether t and other represent the exact same generation,
// counts, and dense ordinal-to-external-ID mapping.
func (t OrdinalTable) SameSpace(other OrdinalTable) bool {
	if t.meta != other.meta {
		return false
	}
	return t.Fingerprint() == other.Fingerprint()
}
