package storeio

import (
	"github.com/thesyncim/vibecodec/vsb1"
)

// VSB1 delegates wire framing, CRC-32C validation, atomic persistence, and
// read-only mmap management to github.com/thesyncim/vibecodec/vsb1.
const (
	vsbBaseHdrLen = 88
	vsbHdrLen     = vsb1.HeaderLen
	vsbCRCLen     = vsb1.TrailerLen
)

// ErrVSB1Corrupt aliases vsb1.ErrCorrupt.
var ErrVSB1Corrupt = vsb1.ErrCorrupt

// VSB1Identity stamps a VSB1 bundle to an exact immutable durable snapshot cut.
type VSB1Identity struct {
	StoreID     [16]byte
	Generation  uint64
	PrimaryRoot PageRef
	FileEnd     uint64
	RowCount    uint64
}

// VSB1Sections aliases vsb1.Sections.
type VSB1Sections = vsb1.Sections

// VSB1View is a zero-copy validated view directly over VSB1 file/mmap bytes.
type VSB1View struct {
	Identity VSB1Identity
	Sections VSB1Sections
	Raw      []byte
	Verified bool
}

func vsb1IdentityToCodec(id VSB1Identity) vsb1.Identity {
	return vsb1.Identity{
		StoreID:    id.StoreID,
		Generation: id.Generation,
		PrimaryRoot: vsb1.PageRef{
			Offset:     id.PrimaryRoot.Offset,
			LogicalID:  id.PrimaryRoot.LogicalID,
			Generation: id.PrimaryRoot.Generation,
			Length:     id.PrimaryRoot.Length,
			Kind:       uint8(id.PrimaryRoot.Kind),
		},
		FileEnd:  id.FileEnd,
		RowCount: id.RowCount,
	}
}

func vsb1ViewFromCodec(v vsb1.View) VSB1View {
	return VSB1View{
		Identity: VSB1Identity{
			StoreID:    v.Identity.StoreID,
			Generation: v.Identity.Generation,
			PrimaryRoot: PageRef{
				Offset:     v.Identity.PrimaryRoot.Offset,
				LogicalID:  v.Identity.PrimaryRoot.LogicalID,
				Generation: v.Identity.PrimaryRoot.Generation,
				Length:     v.Identity.PrimaryRoot.Length,
				Kind:       PageKind(v.Identity.PrimaryRoot.Kind),
			},
			FileEnd:  v.Identity.FileEnd,
			RowCount: v.Identity.RowCount,
		},
		Sections: v.Sections,
		Raw:      v.Raw,
		Verified: v.Verified,
	}
}

// OpenVCS1Stats validates and opens the embedded VST1 stats section, if present.
// Returns (false, nil) when the bundle carries no VST1 section.
func (v *VSB1View) OpenVCS1Stats(dst *VCS1StatsView) (bool, error) {
	if v == nil || !v.Verified || len(v.Sections.VCS1) == 0 {
		return false, nil
	}
	if err := OpenVCS1Into(v.Sections.VCS1, dst); err != nil {
		return false, err
	}
	return true, nil
}

// AppendVSB1Into encodes id and sections into a single CRC32C-protected VSB1 block.
func AppendVSB1Into(dst []byte, id VSB1Identity, sec VSB1Sections) ([]byte, error) {
	return vsb1.AppendInto(dst, vsb1IdentityToCodec(id), sec)
}

// OpenVSB1Into validates raw fail-closed and populates zero-copy sub-slices into dst.
func OpenVSB1Into(raw []byte, dst *VSB1View) error {
	if dst == nil {
		return ErrVSB1Corrupt
	}
	var cv vsb1.View
	if err := vsb1.OpenInto(raw, &cv); err != nil {
		return err
	}
	*dst = vsb1ViewFromCodec(cv)
	return nil
}

// WriteFileAtomic writes data to a temporary file in path's parent directory,
// fsyncs it, and atomically renames it into place.
func WriteFileAtomic(path, pattern string, data []byte) error {
	return vsb1.WriteFileAtomic(path, pattern, data)
}

// WriteVSB1FileAtomic writes a validated VSB1 byte slice via temp file + fsync +
// atomic rename in path's parent directory.
func WriteVSB1FileAtomic(path string, data []byte) error {
	return vsb1.WriteFileAtomicVSB1(path, data)
}

// VSB1MmapFile owns a read-only mapping (or fallback slice) backing a VSB1View.
type VSB1MmapFile struct {
	inner *vsb1.MmapFile
	View  VSB1View
}

// OpenVSB1Mmap opens path read-only, maps it, validates the VSB1 CRC32C and
// section table, and returns a zero-copy VSB1MmapFile.
func OpenVSB1Mmap(path string) (*VSB1MmapFile, error) {
	mf, err := vsb1.OpenMmap(path)
	if err != nil {
		return nil, err
	}
	return &VSB1MmapFile{
		inner: mf,
		View:  vsb1ViewFromCodec(mf.View),
	}, nil
}

// Close releases the underlying mmap (if mapped). Safe to call multiple times.
func (m *VSB1MmapFile) Close() error {
	if m == nil || m.inner == nil {
		return nil
	}
	err := m.inner.Close()
	if err == nil {
		m.inner = nil
		m.View = VSB1View{}
	}
	return err
}
