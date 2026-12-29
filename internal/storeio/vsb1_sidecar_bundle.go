package storeio

import (
	"encoding/binary"
	"errors"
	"fmt"
	"github.com/thesyncim/vibekit/pageio"
	"github.com/thesyncim/vibemem/memlife"
	"os"
	"path/filepath"
	"sync"
)

// VSB1 is a single, snapshot-pinned, Castagnoli CRC32C-verified, mmap-loadable
// persistent sidecar bundle unifying:
//   - VZM1 (column-major leaf extent zonemaps)
//   - TBI1 (numeric BSI1 bit-sliced indexes)
//   - TDI1 (order-preserving VBD1 string dictionary BSI indexes)
//   - TVC1 (VCC1 cross-column delta & FD dictionary folding)
//   - VST1 (table/column cardinality, histogram, MCV, and correlation stats)
//
// Layout (little-endian):
//
//	Header (88 B):
//	  magic("VSB1", 4B) | ver(u8=2) | flags(u8=0) | reserved(u16=0) |
//	  storeID(16B) | generation(u64) |
//	  primaryRoot.Offset(u64) | primaryRoot.LogicalID(u64) | primaryRoot.Generation(u64) |
//	  primaryRoot.Length(u32) | primaryRoot.Kind(u8) | pad(3B) |
//	  fileEnd(u64) | rowCount(u64)
//	Section table (40 B = 5 * {offset u32, length u32}):
//	  [0] VZM1, [1] TBI1, [2] TDI1, [3] TVC1, [4] VST1
//	Payloads: contiguous sections matching table exactly (no gaps, no trailing bytes).
//	Trailer: 4-byte Castagnoli CRC32C over header + table + payloads.
const (
	vsbMagic0     = 'V'
	vsbMagic1     = 'S'
	vsbMagic2     = 'B'
	vsbMagic3     = '1'
	vsbVer        = 2
	vsbBaseHdrLen = 88
	vsbSecCount   = 5
	vsbSecTblLen  = vsbSecCount * 8
	vsbHdrLen     = vsbBaseHdrLen + vsbSecTblLen // 128 B
	vsbCRCLen     = 4

	vsbMaxFileBytes = (1 << 31) - 1 // fits in signed int32 on 32-bit targets
)

// ErrVSB1Corrupt is returned when a VSB1 bundle fails framing, CRC32C, section
// bounds, or trailing-byte checks.
var ErrVSB1Corrupt = errors.New("storeio: corrupt VSB1 sidecar bundle")

// VSB1Identity stamps a VSB1 bundle to an exact immutable durable snapshot cut.
type VSB1Identity struct {
	StoreID     [16]byte
	Generation  uint64
	PrimaryRoot PageRef
	FileEnd     uint64
	RowCount    uint64
}

// VSB1Sections holds the five optional encoded sub-sections of a VSB1 bundle.
type VSB1Sections struct {
	VZM1 []byte
	TBI1 []byte
	TDI1 []byte
	TVC1 []byte
	VCS1 []byte // VST1 statistics block
}

// VSB1View is a zero-copy validated view directly over VSB1 file/mmap bytes.
type VSB1View struct {
	Identity VSB1Identity
	Sections VSB1Sections
	Raw      []byte
	Verified bool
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
	parts := [vsbSecCount][]byte{sec.VZM1, sec.TBI1, sec.TDI1, sec.TVC1, sec.VCS1}
	total := uint64(vsbHdrLen) + uint64(vsbCRCLen)
	for _, p := range parts {
		total += uint64(len(p))
	}
	if total > uint64(vsbMaxFileBytes) {
		return dst, fmt.Errorf("storeio: VSB1 bundle size %d exceeds limit %d", total, uint64(vsbMaxFileBytes))
	}

	start := len(dst)
	var hdr [vsbHdrLen]byte
	hdr[0], hdr[1], hdr[2], hdr[3] = vsbMagic0, vsbMagic1, vsbMagic2, vsbMagic3
	hdr[4] = vsbVer
	copy(hdr[8:24], id.StoreID[:])
	binary.LittleEndian.PutUint64(hdr[24:32], id.Generation)
	binary.LittleEndian.PutUint64(hdr[32:40], id.PrimaryRoot.Offset)
	binary.LittleEndian.PutUint64(hdr[40:48], id.PrimaryRoot.LogicalID)
	binary.LittleEndian.PutUint64(hdr[48:56], id.PrimaryRoot.Generation)
	binary.LittleEndian.PutUint32(hdr[56:60], id.PrimaryRoot.Length)
	hdr[60] = byte(id.PrimaryRoot.Kind)
	binary.LittleEndian.PutUint64(hdr[64:72], id.FileEnd)
	binary.LittleEndian.PutUint64(hdr[72:80], id.RowCount)
	// Bytes 80..87 reserved zero.

	off := uint32(vsbHdrLen)
	for i, p := range parts {
		tbl := vsbBaseHdrLen + i*8
		binary.LittleEndian.PutUint32(hdr[tbl:tbl+4], off)
		binary.LittleEndian.PutUint32(hdr[tbl+4:tbl+8], uint32(len(p)))
		off += uint32(len(p))
	}
	dst = append(dst, hdr[:]...)
	for _, p := range parts {
		dst = append(dst, p...)
	}
	crc := PageChecksum(dst[start:])
	return binary.LittleEndian.AppendUint32(dst, crc), nil
}

// OpenVSB1Into validates raw fail-closed (magic, version, reserved bytes,
// Castagnoli CRC32C, exact contiguous section offsets, no trailing bytes) and
// populates zero-copy sub-slices into dst.
func OpenVSB1Into(raw []byte, dst *VSB1View) error {
	if dst == nil || len(raw) < vsbHdrLen+vsbCRCLen || int64(len(raw)) > int64(vsbMaxFileBytes) {
		return ErrVSB1Corrupt
	}
	if raw[0] != vsbMagic0 || raw[1] != vsbMagic1 || raw[2] != vsbMagic2 || raw[3] != vsbMagic3 || raw[4] != vsbVer {
		return ErrVSB1Corrupt
	}
	if raw[5] != 0 || raw[6] != 0 || raw[7] != 0 || raw[61] != 0 || raw[62] != 0 || raw[63] != 0 {
		return ErrVSB1Corrupt
	}
	for i := 80; i < 88; i++ {
		if raw[i] != 0 {
			return ErrVSB1Corrupt
		}
	}
	end := len(raw) - vsbCRCLen
	if PageChecksum(raw[:end]) != binary.LittleEndian.Uint32(raw[end:]) {
		return ErrVSB1Corrupt
	}

	var id VSB1Identity
	copy(id.StoreID[:], raw[8:24])
	id.Generation = binary.LittleEndian.Uint64(raw[24:32])
	id.PrimaryRoot = PageRef{
		Offset:     binary.LittleEndian.Uint64(raw[32:40]),
		LogicalID:  binary.LittleEndian.Uint64(raw[40:48]),
		Generation: binary.LittleEndian.Uint64(raw[48:56]),
		Length:     binary.LittleEndian.Uint32(raw[56:60]),
		Kind:       PageKind(raw[60]),
	}
	id.FileEnd = binary.LittleEndian.Uint64(raw[64:72])
	id.RowCount = binary.LittleEndian.Uint64(raw[72:80])

	var slices [vsbSecCount][]byte
	cur := uint64(vsbHdrLen)
	for i := range vsbSecCount {
		tbl := vsbBaseHdrLen + i*8
		sOff := uint64(binary.LittleEndian.Uint32(raw[tbl : tbl+4]))
		sLen := uint64(binary.LittleEndian.Uint32(raw[tbl+4 : tbl+8]))
		if sOff != cur || sOff+sLen > uint64(end) {
			return ErrVSB1Corrupt
		}
		if sLen > 0 {
			slices[i] = raw[sOff : sOff+sLen]
		}
		cur += sLen
	}
	if cur != uint64(end) {
		return ErrVSB1Corrupt
	}

	dst.Identity = id
	dst.Sections = VSB1Sections{
		VZM1: slices[0],
		TBI1: slices[1],
		TDI1: slices[2],
		TVC1: slices[3],
		VCS1: slices[4],
	}
	dst.Raw = raw
	dst.Verified = true
	return nil
}

// WriteFileAtomic writes data to a temporary file in path's parent directory,
// fsyncs it, and atomically renames it into place.
func WriteFileAtomic(path, pattern string, data []byte) error {
	dir := filepath.Dir(path)
	tmp, err := os.CreateTemp(dir, pattern)
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpName)
		}
	}()
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := pageio.DataSync(tmp); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpName, path); err != nil {
		return err
	}
	cleanup = false
	return nil
}

// WriteVSB1FileAtomic writes a validated VSB1 byte slice via temp file + fsync +
// atomic rename in path's parent directory.
func WriteVSB1FileAtomic(path string, data []byte) error {
	var check VSB1View
	if err := OpenVSB1Into(data, &check); err != nil {
		return err
	}
	return WriteFileAtomic(path, ".vsb1-*.tmp", data)
}

// VSB1MmapFile owns a read-only mapping (or fallback slice) backing a VSB1View.
type VSB1MmapFile struct {
	mu      sync.Mutex
	View    VSB1View
	mapped  []byte
	isMap   bool
	trackID uint64
}

// OpenVSB1Mmap opens path read-only, maps it (falling back to ReadFile on
// non-unix targets), validates the entire VSB1 CRC32C and section table, and
// returns a zero-copy VSB1MmapFile. Unmaps/cleans up on any error.
func OpenVSB1Mmap(path string) (*VSB1MmapFile, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()

	st, err := f.Stat()
	if err != nil {
		return nil, err
	}
	sz := st.Size()
	if sz < int64(vsbHdrLen+vsbCRCLen) || sz > vsbMaxFileBytes {
		return nil, ErrVSB1Corrupt
	}
	data, isMap, err := mmapReadOnlyFile(f, int(sz))
	if err != nil {
		return nil, err
	}
	var trackID uint64
	if isMap && cap(data) > 0 {
		trackID = memlife.RecordAlloc(memlife.TagStoreIOArena, uint64(cap(data)))
	}
	mf := &VSB1MmapFile{mapped: data, isMap: isMap, trackID: trackID}
	if err := OpenVSB1Into(data, &mf.View); err != nil {
		_ = mf.Close()
		return nil, err
	}
	return mf, nil
}

// Close releases the underlying mmap (if mapped). Safe to call multiple times.
// If munmap fails, the mapping remains tracked in memlife so a caller can retry.
func (m *VSB1MmapFile) Close() error {
	if m == nil {
		return nil
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.mapped == nil {
		return nil
	}
	data := m.mapped
	isMap := m.isMap
	trackID := m.trackID
	if isMap {
		if err := munmapReadOnly(data); err != nil {
			return err
		}
		if cap(data) > 0 {
			memlife.RecordFree(memlife.TagStoreIOArena, trackID, uint64(cap(data)))
		}
	}
	m.mapped = nil
	m.isMap = false
	m.trackID = 0
	m.View = VSB1View{}
	return nil
}
