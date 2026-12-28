package storeio

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"hash"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
)

type SealedSectionInput struct {
	ID       uint32
	Flags    uint32
	ElemSize uint32
	Length   uint64
	Write    func(w io.Writer) error
}

// SealedOpenOptions configures verification and OS page hints on container open.
type SealedOpenOptions struct {
	// VerifyFullSHA256 verifies the full-file SHA-256 digest in addition to the
	// header CRC32C and per-section CRC32C checksums.
	VerifyFullSHA256 bool
	// Prewarm issues an OS prefetch hint (MADV_WILLNEED) on the mapped file.
	Prewarm bool
	// Mlock attempts best-effort Mlock on the mapped file (failures are non-fatal).
	Mlock bool
	// HasExpectedGeneration enables fail-closed generation verification against
	// ExpectedGeneration in the container header.
	HasExpectedGeneration bool
	ExpectedGeneration    uint64
}

// SealedContainerV2 is a verified, 64 KiB-aligned sealed v2 sidecar container
// backed by a read-only MmapRegion.
type SealedContainerV2 struct {
	region      *MmapRegion
	header      SealedHeaderV2
	sections    []SealedSectionDesc
	sidecarMeta []byte
}

// sealedSectionSeen tracks unique section IDs without allocating a heap map
// for typical sealed files (<= 32 sections).
type sealedSectionSeen struct {
	inline [32]uint32
	n      int
	m      map[uint32]struct{}
}

func (s *sealedSectionSeen) add(id uint32) bool {
	if s.m != nil {
		if _, dup := s.m[id]; dup {
			return false
		}
		s.m[id] = struct{}{}
		return true
	}
	for i := range s.n {
		if s.inline[i] == id {
			return false
		}
	}
	if s.n < len(s.inline) {
		s.inline[s.n] = id
		s.n++
		return true
	}
	s.m = make(map[uint32]struct{}, len(s.inline)*2)
	for i := range s.n {
		s.m[s.inline[i]] = struct{}{}
	}
	s.m[id] = struct{}{}
	return true
}

// WriteSealedV2Atomic streams sections into a crash-safe, 64 KiB-aligned sealed
// v2 container at path using temp file -> chmod 0600 -> write -> fsync -> close
// -> rename -> dir fsync.
//
// Portability note (Windows): renaming over a target file that is currently
// memory-mapped by an open reader fails on Windows with a sharing violation.
// Callers must seal into generation-versioned filenames and retire old files
// only after all active readers release their leases (for example via
// GenerationLeases) and call Close().
func WriteSealedV2Atomic(
	path string,
	magic [8]byte,
	flags uint32,
	meta OrdinalMeta,
	sidecarMeta []byte,
	sections []SealedSectionInput,
) error {
	if err := meta.Validate(); err != nil {
		return err
	}
	var seenIDs sealedSectionSeen
	nonEmpty := make([]SealedSectionInput, 0, len(sections))
	for i, s := range sections {
		if s.ID == 0 {
			return fmt.Errorf("%w: section %d has zero ID", ErrSealedCorrupt, i)
		}
		if !seenIDs.add(s.ID) {
			return fmt.Errorf("%w: duplicate section ID %d", ErrSealedCorrupt, s.ID)
		}
		if s.Flags != 0 {
			return fmt.Errorf("%w: section %d has unsupported flags 0x%x", ErrSealedCorrupt, s.ID, s.Flags)
		}
		if s.ElemSize == 0 {
			return fmt.Errorf("%w: section %d has zero ElemSize", ErrSealedCorrupt, s.ID)
		}
		if s.Length%uint64(s.ElemSize) != 0 {
			return fmt.Errorf("%w: section %d length %d not divisible by ElemSize %d", ErrSealedCorrupt, s.ID, s.Length, s.ElemSize)
		}
		if s.Length == 0 {
			continue
		}
		if s.Write == nil {
			return fmt.Errorf("%w: section %d has nil Write callback", ErrSealedCorrupt, s.ID)
		}
		nonEmpty = append(nonEmpty, s)
	}
	if len(nonEmpty) > MaxSealedSections {
		return fmt.Errorf("%w: section count %d exceeds max %d", ErrSealedCorrupt, len(nonEmpty), MaxSealedSections)
	}
	headerUsed := uint64(SealedHeaderSize) + uint64(len(nonEmpty))*uint64(SealedSectionDescSize) + uint64(len(sidecarMeta))
	if headerUsed > SectionAlign {
		return fmt.Errorf("%w: header page payload %d exceeds %d", ErrSealedCorrupt, headerUsed, SectionAlign)
	}

	descs := make([]SealedSectionDesc, len(nonEmpty))
	curOffset := uint64(SectionAlign)
	for i, s := range nonEmpty {
		alignedLen, ok := AlignUpSection(s.Length)
		if !ok {
			return fmt.Errorf("%w: section %d aligned length overflow", ErrSealedCorrupt, s.ID)
		}
		nextOff, ok := checkedSizeAdd(curOffset, alignedLen, ^uint64(0))
		if !ok {
			return fmt.Errorf("%w: section %d offset overflow", ErrSealedCorrupt, s.ID)
		}
		descs[i] = SealedSectionDesc{
			ID:       s.ID,
			Flags:    0,
			Offset:   curOffset,
			Length:   s.Length,
			ElemSize: s.ElemSize,
		}
		curOffset = nextOff
	}
	totalFileSize := curOffset

	dir := filepath.Dir(path)
	tmp, err := os.CreateTemp(dir, ".vseal-*.tmp")
	if err != nil {
		return fmt.Errorf("storeio: create temp sealed file: %w", err)
	}
	tmpPath := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()

	if err := tmp.Chmod(0o600); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("storeio: chmod temp sealed file: %w", err)
	}

	bw := bufio.NewWriterSize(tmp, sealedIOBufSize)

	// Write a 64 KiB placeholder for page 0; finalized header with section CRCs
	// and full-file SHA-256 is written via WriteAt(0) after streaming all sections.
	var page0 [SectionAlign]byte
	if _, err := bw.Write(page0[:]); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("storeio: write header placeholder: %w", err)
	}

	shaH := sha256.New()
	var zeroPad [SectionAlign]byte
	for i, s := range nonEmpty {
		crcH := crc32.New(sealedCRC32CTable)
		sw := &sealedSectionWriter{w: bw, crc: crcH, sha: shaH}
		if err := s.Write(sw); err != nil {
			_ = tmp.Close()
			return fmt.Errorf("storeio: write section %d: %w", s.ID, err)
		}
		if sw.n != s.Length {
			_ = tmp.Close()
			return fmt.Errorf("%w: section %d wrote %d bytes, expected %d", ErrSealedCorrupt, s.ID, sw.n, s.Length)
		}
		descs[i].CRC32C = crcH.Sum32()

		alignedLen, _ := AlignUpSection(s.Length)
		padLen := alignedLen - s.Length
		if padLen > 0 {
			padSlice := zeroPad[:padLen]
			if _, err := bw.Write(padSlice); err != nil {
				_ = tmp.Close()
				return fmt.Errorf("storeio: write section %d padding: %w", s.ID, err)
			}
			_, _ = shaH.Write(padSlice)
		}
	}

	if err := bw.Flush(); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("storeio: flush sealed file: %w", err)
	}

	// Encode finalized header page (initially with HeaderCRC32C=0, FileSHA256=0).
	hdr := SealedHeaderV2{
		Magic:        magic,
		Version:      SealedContainerVersion,
		Flags:        flags,
		SectionAlign: SectionAlign,
		SectionCount: uint32(len(descs)),
		Generation:   meta.Generation,
		OrdinalCount: meta.Count,
		TierACount:   meta.TierACount,
		FileSize:     totalFileSize,
		MetaSize:     uint32(len(sidecarMeta)),
	}
	encodeSealedHeaderV2(page0[:SealedHeaderSize], hdr)
	off := SealedHeaderSize
	for i := range descs {
		encodeSealedSectionDesc(page0[off:off+SealedSectionDescSize], descs[i])
		off += SealedSectionDescSize
	}
	copy(page0[off:off+len(sidecarMeta)], sidecarMeta)

	// Full-file SHA-256 integrity-checks all aligned sections [SectionAlign:FileSize)
	// followed by the full 64 KiB header page with HeaderCRC32C and FileSHA256 zeroed.
	_, _ = shaH.Write(page0[:])
	shaH.Sum(page0[64:64])

	// HeaderCRC32C integrity-checks the entire 64 KiB header page INCLUDING FileSHA256
	// (with only the 4-byte HeaderCRC32C slot at [52:56) omitted).
	hdrCRC := computeHeaderPageCRC32C(page0[:])
	binary.LittleEndian.PutUint32(page0[52:56], hdrCRC)

	if _, err := tmp.WriteAt(page0[:], 0); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("storeio: write finalized header page: %w", err)
	}
	if err := dataSync(tmp); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("storeio: fsync sealed file: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("storeio: close temp sealed file: %w", err)
	}
	if err := os.Rename(tmpPath, path); err != nil {
		return fmt.Errorf("storeio: atomic rename sealed file: %w", err)
	}
	cleanup = false

	if err := syncDirPlatform(dir); err != nil {
		return fmt.Errorf("storeio: fsync directory: %w", err)
	}
	return nil
}

// OpenSealedV2 opens, memory-maps, and strictly verifies a sealed v2 container
// file at path. Fails closed on endianness/magic/version/alignment/bounds/CRC/SHA errors.
func OpenSealedV2(path string, wantMagic [8]byte, opts SealedOpenOptions) (*SealedContainerV2, error) {
	if err := checkSealedHostEndian(); err != nil {
		return nil, err
	}
	region, err := OpenMmapReadOnly(path)
	if err != nil {
		return nil, err
	}
	return OpenSealedV2Region(region, wantMagic, opts)
}

// OpenSealedV2Region validates a sealed v2 container backed by region. On error,
// region is closed automatically so mappings never leak.
func OpenSealedV2Region(region *MmapRegion, wantMagic [8]byte, opts SealedOpenOptions) (*SealedContainerV2, error) {
	if err := checkSealedHostEndian(); err != nil {
		if region != nil {
			_ = region.Close()
		}
		return nil, err
	}
	if region == nil || region.Closed() {
		return nil, ErrSealedClosed
	}
	var container *SealedContainerV2
	err := WithPanicOnFaultRegion(region, func() error {
		c, openErr := region.parseAndVerifySealedContainer(wantMagic, opts)
		if openErr != nil {
			return openErr
		}
		container = c
		return nil
	})
	if err != nil {
		_ = region.Close()
		return nil, err
	}
	if opts.Prewarm {
		_ = region.Prewarm()
	}
	if opts.Mlock {
		_ = region.Mlock()
	}
	return container, nil
}

func (region *MmapRegion) parseAndVerifySealedContainer(wantMagic [8]byte, opts SealedOpenOptions) (*SealedContainerV2, error) {
	// Caller (WithPanicOnFaultRegion) holds a pin on region.
	data := region.data
	totalLen := uint64(len(data))
	if totalLen < SectionAlign {
		return nil, fmt.Errorf("%w: file size %d smaller than header page %d", ErrSealedCorrupt, totalLen, SectionAlign)
	}
	if totalLen%SectionAlign != 0 {
		return nil, fmt.Errorf("%w: file size %d not aligned to %d", ErrSealedMisaligned, totalLen, SectionAlign)
	}

	hdr := decodeSealedHeaderV2(data[:SealedHeaderSize])
	if hdr.Magic != wantMagic {
		return nil, fmt.Errorf("%w: got %q, want %q", ErrSealedBadMagic, hdr.Magic, wantMagic)
	}
	if hdr.Version != SealedContainerVersion {
		return nil, fmt.Errorf("%w: got %d, want %d", ErrSealedBadVersion, hdr.Version, SealedContainerVersion)
	}
	gotHdrCRC := computeHeaderPageCRC32C(data[:SectionAlign])
	if gotHdrCRC != hdr.HeaderCRC32C {
		return nil, fmt.Errorf("%w: header CRC32C got 0x%08x, want 0x%08x", ErrSealedChecksum, gotHdrCRC, hdr.HeaderCRC32C)
	}
	if hdr.Reserved0 != 0 || hdr.Reserved1 != [32]byte{} {
		return nil, fmt.Errorf("%w: non-zero reserved header fields", ErrSealedCorrupt)
	}
	if hdr.SectionAlign != SectionAlign {
		return nil, fmt.Errorf("%w: header SectionAlign %d != %d", ErrSealedMisaligned, hdr.SectionAlign, SectionAlign)
	}
	if hdr.FileSize != totalLen {
		return nil, fmt.Errorf("%w: header FileSize %d != mapped size %d", ErrSealedCorrupt, hdr.FileSize, totalLen)
	}
	if hdr.SectionCount > MaxSealedSections {
		return nil, fmt.Errorf("%w: section count %d exceeds max %d", ErrSealedCorrupt, hdr.SectionCount, MaxSealedSections)
	}
	ordMeta := OrdinalMeta{
		Generation: hdr.Generation,
		Count:      hdr.OrdinalCount,
		TierACount: hdr.TierACount,
	}
	if err := ordMeta.Validate(); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrSealedCorrupt, err)
	}
	if opts.HasExpectedGeneration && hdr.Generation != opts.ExpectedGeneration {
		return nil, fmt.Errorf("%w: header generation %d != expected %d", ErrOrdinalSpaceMismatch, hdr.Generation, opts.ExpectedGeneration)
	}

	tableBytes := uint64(hdr.SectionCount) * uint64(SealedSectionDescSize)
	metaStart := uint64(SealedHeaderSize) + tableBytes
	metaEnd, ok := checkedSizeAdd(metaStart, uint64(hdr.MetaSize), SectionAlign)
	if !ok {
		return nil, fmt.Errorf("%w: header metadata exceeds 64 KiB header page", ErrSealedCorrupt)
	}
	if !isAllZero(data[metaEnd:SectionAlign]) {
		return nil, fmt.Errorf("%w: non-zero header page tail padding", ErrSealedCorrupt)
	}

	descs := make([]SealedSectionDesc, hdr.SectionCount)
	var seenIDs sealedSectionSeen
	expectedOff := uint64(SectionAlign)
	off := uint64(SealedHeaderSize)
	for i := uint32(0); i < hdr.SectionCount; i++ {
		d := decodeSealedSectionDesc(data[off : off+SealedSectionDescSize])
		off += SealedSectionDescSize
		if d.ID == 0 {
			return nil, fmt.Errorf("%w: section %d has zero ID", ErrSealedCorrupt, i)
		}
		if !seenIDs.add(d.ID) {
			return nil, fmt.Errorf("%w: duplicate section ID %d", ErrSealedCorrupt, d.ID)
		}
		if d.Flags != 0 {
			return nil, fmt.Errorf("%w: section %d has non-zero flags 0x%x", ErrSealedCorrupt, d.ID, d.Flags)
		}
		if d.ElemSize == 0 {
			return nil, fmt.Errorf("%w: section %d has zero ElemSize", ErrSealedCorrupt, d.ID)
		}
		if d.Length == 0 {
			return nil, fmt.Errorf("%w: section %d is present with zero length", ErrSealedCorrupt, d.ID)
		}
		if d.Length%uint64(d.ElemSize) != 0 {
			return nil, fmt.Errorf("%w: section %d length %d not divisible by ElemSize %d", ErrSealedCorrupt, d.ID, d.Length, d.ElemSize)
		}
		if d.Offset < SectionAlign || d.Offset%SectionAlign != 0 {
			return nil, fmt.Errorf("%w: section %d offset %d misaligned", ErrSealedMisaligned, d.ID, d.Offset)
		}
		if d.Offset != expectedOff {
			return nil, fmt.Errorf("%w: section %d offset %d != expected %d", ErrSealedCorrupt, d.ID, d.Offset, expectedOff)
		}
		end, ok := checkedSizeAdd(d.Offset, d.Length, totalLen)
		if !ok {
			return nil, fmt.Errorf("%w: section %d range [%d, +%d) exceeds file size %d", ErrSealedCorrupt, d.ID, d.Offset, d.Length, totalLen)
		}
		alignedLen, ok := AlignUpSection(d.Length)
		if !ok {
			return nil, fmt.Errorf("%w: section %d aligned length overflow", ErrSealedCorrupt, d.ID)
		}
		alignedEnd, ok := checkedSizeAdd(d.Offset, alignedLen, totalLen)
		if !ok {
			return nil, fmt.Errorf("%w: section %d aligned end exceeds file size %d", ErrSealedCorrupt, d.ID, totalLen)
		}
		secBytes := data[d.Offset:end:end]
		if gotCRC := CRC32C(secBytes); gotCRC != d.CRC32C {
			return nil, fmt.Errorf("%w: section %d CRC32C got 0x%08x, want 0x%08x", ErrSealedChecksum, d.ID, gotCRC, d.CRC32C)
		}
		if !isAllZero(data[end:alignedEnd]) {
			return nil, fmt.Errorf("%w: section %d has non-zero alignment padding", ErrSealedCorrupt, d.ID)
		}
		expectedOff = alignedEnd
		descs[i] = d
	}
	if expectedOff != totalLen {
		return nil, fmt.Errorf("%w: unexpected trailing bytes (expected file size %d, got %d)", ErrSealedCorrupt, expectedOff, totalLen)
	}

	if opts.VerifyFullSHA256 {
		gotSHA := computeFullFileSHA256(data)
		if !bytes.Equal(gotSHA[:], hdr.FileSHA256[:]) {
			return nil, fmt.Errorf("%w: full-file SHA-256 mismatch", ErrSealedChecksum)
		}
	}

	var sidecarMeta []byte
	if hdr.MetaSize > 0 {
		sidecarMeta = data[metaStart:metaEnd:metaEnd]
	}

	return &SealedContainerV2{
		region:      region,
		header:      hdr,
		sections:    descs,
		sidecarMeta: sidecarMeta,
	}, nil
}

// Header returns a copy of the validated SealedHeaderV2.
func (c *SealedContainerV2) Header() SealedHeaderV2 { return c.header }

// OrdinalMeta returns the generation and dense ordinal metadata from the header.
func (c *SealedContainerV2) OrdinalMeta() OrdinalMeta {
	return OrdinalMeta{
		Generation: c.header.Generation,
		Count:      c.header.OrdinalCount,
		TierACount: c.header.TierACount,
	}
}

// SidecarMeta returns the read-only 3-index slice (cap == len) holding the
// sidecar-specific metadata from page 0.
func (c *SealedContainerV2) SidecarMeta() []byte { return c.sidecarMeta }

// Region returns the underlying MmapRegion.
func (c *SealedContainerV2) Region() *MmapRegion { return c.region }

// Sections returns a copy of the validated section descriptors.
func (c *SealedContainerV2) Sections() []SealedSectionDesc {
	out := make([]SealedSectionDesc, len(c.sections))
	copy(out, c.sections)
	return out
}

// Section returns the descriptor and 3-index read-only byte slice (cap == len)
// for section id, or ok=false if absent.
func (c *SealedContainerV2) Section(id uint32) (SealedSectionDesc, []byte, bool) {
	if c == nil || c.region == nil || !c.region.Pin() {
		return SealedSectionDesc{}, nil, false
	}
	defer c.region.Unpin()
	data := c.region.data
	for _, d := range c.sections {
		if d.ID == id {
			end := d.Offset + d.Length
			return d, data[d.Offset:end:end], true
		}
	}
	return SealedSectionDesc{}, nil, false
}

// SectionAlignedExtent returns the 64 KiB-aligned [offset, alignedLen) extent
// of desc suitable for page-aligned Madvise/Prewarm/Mlock calls.
func SectionAlignedExtent(desc SealedSectionDesc) (offset, alignedLen uint64) {
	if desc.Length == 0 {
		return 0, 0
	}
	al, ok := AlignUpSection(desc.Length)
	if !ok {
		return desc.Offset, desc.Length
	}
	return desc.Offset, al
}

// Close unmaps the underlying MmapRegion after draining pinned readers. Idempotent.
func (c *SealedContainerV2) Close() error {
	if c == nil || c.region == nil {
		return nil
	}
	return c.region.Close()
}

func encodeSealedHeaderV2(dst []byte, h SealedHeaderV2) {
	copy(dst[0:8], h.Magic[:])
	binary.LittleEndian.PutUint32(dst[8:12], h.Version)
	binary.LittleEndian.PutUint32(dst[12:16], h.Flags)
	binary.LittleEndian.PutUint32(dst[16:20], h.SectionAlign)
	binary.LittleEndian.PutUint32(dst[20:24], h.SectionCount)
	binary.LittleEndian.PutUint64(dst[24:32], h.Generation)
	binary.LittleEndian.PutUint32(dst[32:36], h.OrdinalCount)
	binary.LittleEndian.PutUint32(dst[36:40], h.TierACount)
	binary.LittleEndian.PutUint64(dst[40:48], h.FileSize)
	binary.LittleEndian.PutUint32(dst[48:52], h.MetaSize)
	binary.LittleEndian.PutUint32(dst[52:56], h.HeaderCRC32C)
	binary.LittleEndian.PutUint64(dst[56:64], h.Reserved0)
	copy(dst[64:96], h.FileSHA256[:])
	copy(dst[96:128], h.Reserved1[:])
}

func decodeSealedHeaderV2(src []byte) SealedHeaderV2 {
	var h SealedHeaderV2
	copy(h.Magic[:], src[0:8])
	h.Version = binary.LittleEndian.Uint32(src[8:12])
	h.Flags = binary.LittleEndian.Uint32(src[12:16])
	h.SectionAlign = binary.LittleEndian.Uint32(src[16:20])
	h.SectionCount = binary.LittleEndian.Uint32(src[20:24])
	h.Generation = binary.LittleEndian.Uint64(src[24:32])
	h.OrdinalCount = binary.LittleEndian.Uint32(src[32:36])
	h.TierACount = binary.LittleEndian.Uint32(src[36:40])
	h.FileSize = binary.LittleEndian.Uint64(src[40:48])
	h.MetaSize = binary.LittleEndian.Uint32(src[48:52])
	h.HeaderCRC32C = binary.LittleEndian.Uint32(src[52:56])
	h.Reserved0 = binary.LittleEndian.Uint64(src[56:64])
	copy(h.FileSHA256[:], src[64:96])
	copy(h.Reserved1[:], src[96:128])
	return h
}

func encodeSealedSectionDesc(dst []byte, d SealedSectionDesc) {
	binary.LittleEndian.PutUint32(dst[0:4], d.ID)
	binary.LittleEndian.PutUint32(dst[4:8], d.Flags)
	binary.LittleEndian.PutUint64(dst[8:16], d.Offset)
	binary.LittleEndian.PutUint64(dst[16:24], d.Length)
	binary.LittleEndian.PutUint32(dst[24:28], d.CRC32C)
	binary.LittleEndian.PutUint32(dst[28:32], d.ElemSize)
}

func decodeSealedSectionDesc(src []byte) SealedSectionDesc {
	return SealedSectionDesc{
		ID:       binary.LittleEndian.Uint32(src[0:4]),
		Flags:    binary.LittleEndian.Uint32(src[4:8]),
		Offset:   binary.LittleEndian.Uint64(src[8:16]),
		Length:   binary.LittleEndian.Uint64(src[16:24]),
		CRC32C:   binary.LittleEndian.Uint32(src[24:28]),
		ElemSize: binary.LittleEndian.Uint32(src[28:32]),
	}
}

func computeHeaderPageCRC32C(page0 []byte) uint32 {
	var crc uint32
	crc = crc32.Update(crc, sealedCRC32CTable, page0[0:52])
	crc = crc32.Update(crc, sealedCRC32CTable, page0[56:SectionAlign])
	return crc
}

func computeFullFileSHA256(data []byte) [sha256.Size]byte {
	h := sha256.New()
	_, _ = h.Write(data[SectionAlign:])
	_, _ = h.Write(data[0:52])
	var zero4 [4]byte
	_, _ = h.Write(zero4[:])
	_, _ = h.Write(data[56:64])
	var zero32 [32]byte
	_, _ = h.Write(zero32[:])
	_, _ = h.Write(data[96:SectionAlign])
	var out [sha256.Size]byte
	h.Sum(out[:0])
	return out
}

func isAllZero(b []byte) bool {
	i := 0
	for ; i+8 <= len(b); i += 8 {
		if binary.LittleEndian.Uint64(b[i:i+8]) != 0 {
			return false
		}
	}
	for ; i < len(b); i++ {
		if b[i] != 0 {
			return false
		}
	}
	return true
}

type sealedSectionWriter struct {
	w   io.Writer
	crc hash.Hash32
	sha hash.Hash
	n   uint64
}

func (s *sealedSectionWriter) Write(p []byte) (int, error) {
	n, err := s.w.Write(p)
	if n > 0 {
		chunk := p[:n]
		_, _ = s.crc.Write(chunk)
		_, _ = s.sha.Write(chunk)
		s.n += uint64(n)
	}
	return n, err
}
