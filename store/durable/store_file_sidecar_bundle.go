package durable

import (
	"errors"
	"fmt"

	"github.com/thesyncim/vibedb/internal/storeio"
)

var (
	// ErrSidecarBundleStale is returned when a persisted VSB1 bundle does not
	// match the target durable Snapshot's StoreID, Generation, PrimaryRoot, or FileEnd.
	ErrSidecarBundleStale = errors.New("vibedb: sidecar bundle snapshot mismatch")
	// ErrSidecarBundleCorrupt is returned when a VSB1 bundle or any inner
	// VZM1/TBI1/TDI1/TVC1 section fails strict validation.
	ErrSidecarBundleCorrupt = errors.New("vibedb: corrupt sidecar bundle")
)

// SidecarBundleOptions selects which analytical sidecars to build into a VSB1 bundle.
type SidecarBundleOptions struct {
	ZoneCols   []storeio.LeafZoneColSpec
	IntCols    []string
	DictCols   []string
	DeltaPairs [][2]string
	FDPairs    [][2]string
	MaxCard    int
	MaxExcPct  int
}

// SidecarBundle unifies optional VZM1 zonemaps, TBI1 numeric BSI1, TDI1 sorted
// dict VBD1, and TVC1 cross-column delta/FD indexes pinned to one exact immutable
// durable Snapshot cut. When loaded via OpenSidecarBundleMmap, BSI1/VBD1/VCC1
// sections slice zero-copy directly into the read-only mmap mapping.
type SidecarBundle struct {
	Identity SnapshotIdentity
	RowCount uint64

	Zone *storeio.LeafZoneTable
	Int  *TableBSIIndex
	Dict *TableDictBSIIndex
	VCC  *TableVCC1Index

	rawBytes int
	mmapFile *storeio.VSB1MmapFile
}

// Bytes returns the encoded VSB1 byte size (or sum of sub-section sizes if not yet saved).
func (b *SidecarBundle) Bytes() int {
	if b == nil {
		return 0
	}
	if b.rawBytes > 0 {
		return b.rawBytes
	}
	total := 0
	if b.Zone != nil {
		total += b.Zone.VZM1EncodedSize()
	}
	if b.Int != nil {
		total += b.Int.Bytes()
	}
	if b.Dict != nil {
		total += b.Dict.Bytes()
	}
	if b.VCC != nil {
		total += b.VCC.Bytes()
	}
	return total
}

// MatchesSnapshot reports whether b was built from the exact immutable Snapshot cut s.
func (b *SidecarBundle) MatchesSnapshot(s *Snapshot) bool {
	if b == nil || s == nil || s.collection == nil || s.state == nil {
		return false
	}
	return b.Identity == snapshotIdentityOf(s)
}

// Close releases any underlying mmap mapping owned by b. Safe to call multiple times.
func (b *SidecarBundle) Close() error {
	if b == nil || b.mmapFile == nil {
		return nil
	}
	mf := b.mmapFile
	b.mmapFile = nil
	b.Int = nil
	b.Dict = nil
	b.VCC = nil
	b.Zone = nil
	return mf.Close()
}

// BuildSidecarBundle builds all requested analytical sidecars from s in one call.
func BuildSidecarBundle(s *Snapshot, opts SidecarBundleOptions) (*SidecarBundle, error) {
	if s == nil || s.collection == nil || s.state == nil {
		return nil, ErrClosed
	}
	if !s.HasDocumentLeaves() {
		return nil, fmt.Errorf("vibedb: snapshot has no document leaves for sidecar bundle build")
	}
	var cbSc ColumnBlockScratch
	sb := &SidecarBundle{
		Identity: snapshotIdentityOf(s),
		RowCount: s.Len(),
	}

	if len(opts.ZoneCols) > 0 {
		zIdx, err := BuildLeafZoneIndex(s, opts.ZoneCols, &cbSc)
		if err != nil {
			return nil, err
		}
		sb.Zone = zIdx.Table()
	}
	if len(opts.IntCols) > 0 {
		idx, err := BuildTableBSIIndex(s, opts.IntCols, &cbSc)
		if err != nil {
			return nil, err
		}
		sb.Int = idx
	}
	if len(opts.DictCols) > 0 {
		didx, err := BuildTableDictBSI(s, opts.DictCols, opts.MaxCard, &cbSc)
		if err != nil {
			return nil, err
		}
		sb.Dict = didx
	}
	if len(opts.DeltaPairs) > 0 || len(opts.FDPairs) > 0 {
		vidx, err := BuildTableVCC1(s, opts.DeltaPairs, opts.FDPairs, opts.MaxCard, opts.MaxExcPct, &cbSc)
		if err != nil {
			return nil, err
		}
		sb.VCC = vidx
	}
	return sb, nil
}

// AppendSidecarBundleInto encodes b into a single CRC32C-checked VSB1 byte slice.
func AppendSidecarBundleInto(dst []byte, b *SidecarBundle) ([]byte, error) {
	if b == nil {
		return dst, ErrSidecarBundleCorrupt
	}
	var sec storeio.VSB1Sections
	var err error
	if b.Zone != nil {
		sec.VZM1, err = b.Zone.AppendVZM1Into(nil)
		if err != nil {
			return dst, err
		}
	}
	if b.Int != nil {
		sec.TBI1 = AppendTableBSIInto(nil, b.Int)
	}
	if b.Dict != nil {
		sec.TDI1 = AppendTableDictBSIInto(nil, b.Dict)
	}
	if b.VCC != nil {
		sec.TVC1 = AppendTableVCC1Into(nil, b.VCC)
	}
	id := storeio.VSB1Identity{
		StoreID:     b.Identity.StoreID,
		Generation:  b.Identity.Generation,
		PrimaryRoot: b.Identity.PrimaryRoot,
		FileEnd:     b.Identity.FileEnd,
		RowCount:    b.RowCount,
	}
	out, err := storeio.AppendVSB1Into(dst, id, sec)
	if err == nil {
		b.rawBytes = len(out) - len(dst)
	}
	return out, err
}

// SaveSidecarBundle persists b atomically to path (temp file + fsync + rename).
func SaveSidecarBundle(path string, b *SidecarBundle) error {
	raw, err := AppendSidecarBundleInto(nil, b)
	if err != nil {
		return err
	}
	return storeio.WriteVSB1FileAtomic(path, raw)
}

// OpenSidecarBundleMmap mmaps and CRC32C-validates a persisted VSB1 bundle from
// path, rejecting any snapshot mismatch against s (when s != nil) or any corrupt
// sub-section fail-closed. Zero cold-start .vjc rebuild after process restart.
func OpenSidecarBundleMmap(path string, s *Snapshot) (*SidecarBundle, error) {
	mf, err := storeio.OpenVSB1Mmap(path)
	if err != nil {
		if errors.Is(err, storeio.ErrVSB1Corrupt) {
			return nil, ErrSidecarBundleCorrupt
		}
		return nil, err
	}
	sb, err := decodeSidecarBundleView(&mf.View, s)
	if err != nil {
		_ = mf.Close()
		return nil, err
	}
	sb.mmapFile = mf
	return sb, nil
}

// DecodeSidecarBundle validates an in-memory VSB1 slice into a SidecarBundle.
func DecodeSidecarBundle(raw []byte, s *Snapshot) (*SidecarBundle, error) {
	var v storeio.VSB1View
	if err := storeio.OpenVSB1Into(raw, &v); err != nil {
		return nil, ErrSidecarBundleCorrupt
	}
	return decodeSidecarBundleView(&v, s)
}

func decodeSidecarBundleView(v *storeio.VSB1View, s *Snapshot) (*SidecarBundle, error) {
	id := SnapshotIdentity{
		StoreID:     v.Identity.StoreID,
		Generation:  v.Identity.Generation,
		PrimaryRoot: v.Identity.PrimaryRoot,
		FileEnd:     v.Identity.FileEnd,
	}
	if s != nil {
		if s.collection == nil || s.state == nil {
			return nil, ErrClosed
		}
		if id != snapshotIdentityOf(s) {
			return nil, ErrSidecarBundleStale
		}
	}

	sb := &SidecarBundle{
		Identity: id,
		RowCount: v.Identity.RowCount,
		rawBytes: len(v.Raw),
	}

	if len(v.Sections.VZM1) > 0 {
		var zt storeio.LeafZoneTable
		if err := storeio.DecodeVZM1Into(v.Sections.VZM1, &zt); err != nil {
			return nil, ErrSidecarBundleCorrupt
		}
		sb.Zone = &zt
	}
	if len(v.Sections.TBI1) > 0 {
		var idx TableBSIIndex
		if err := DecodeTableBSIInto(v.Sections.TBI1, &idx); err != nil {
			return nil, ErrSidecarBundleCorrupt
		}
		if idx.Identity != id || idx.RowCount != sb.RowCount {
			return nil, ErrSidecarBundleCorrupt
		}
		sb.Int = &idx
	}
	if len(v.Sections.TDI1) > 0 {
		var didx TableDictBSIIndex
		if err := DecodeTableDictBSIInto(v.Sections.TDI1, &didx); err != nil {
			return nil, ErrSidecarBundleCorrupt
		}
		if didx.Identity != id || didx.RowCount != sb.RowCount {
			return nil, ErrSidecarBundleCorrupt
		}
		sb.Dict = &didx
	}
	if len(v.Sections.TVC1) > 0 {
		var vidx TableVCC1Index
		if err := DecodeTableVCC1Into(v.Sections.TVC1, &vidx); err != nil {
			return nil, ErrSidecarBundleCorrupt
		}
		if vidx.Identity != id || vidx.RowCount != sb.RowCount {
			return nil, ErrSidecarBundleCorrupt
		}
		sb.VCC = &vidx
	}
	return sb, nil
}
