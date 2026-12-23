package storeio

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"math/bits"
	"slices"

	"github.com/thesyncim/vibedb/internal/bitmap"
)

const (
	vpkqMagic0 = 'V'
	vpkqMagic1 = 'P'
	vpkqMagic2 = 'K'
	vpkqMagic3 = 'Q'
	vpkqVer    = 1

	vpkqHeaderLen = 40
	vpkqBlockLen  = 12
	vpkqCRCLen    = 4

	vpkqDefaultRestart = 64
	vpkqMinRestart     = 4
	vpkqMaxRestart     = 255
	vpkqMaxFileBytes   = 256 << 20
)

var (
	// ErrPrefixQuotientCorrupt is returned when a VPKQ frame fails magic,
	// version, reserved-byte, directory, bounds, VBM1 tombstone, or CRC32C checks.
	ErrPrefixQuotientCorrupt = errors.New("storeio: corrupt VPKQ prefix-quotient index")
	// ErrPrefixQuotientOptions is returned for invalid PrefixQuotientOptions.
	ErrPrefixQuotientOptions = errors.New("storeio: invalid VPKQ options")
	// ErrPrefixQuotientUnsorted is returned when input entries are not sorted
	// in strictly ascending lexicographical key order.
	ErrPrefixQuotientUnsorted = errors.New("storeio: VPKQ input keys must be strictly ascending")
	// ErrPrefixQuotientKeyTooLarge is returned when a key exceeds math.MaxUint16 bytes.
	ErrPrefixQuotientKeyTooLarge = errors.New("storeio: VPKQ key exceeds 65535 bytes")
	// ErrPrefixQuotientTombstone is returned when a tombstone entry index is out of bounds.
	ErrPrefixQuotientTombstone = errors.New("storeio: VPKQ tombstone entry index out of range")
)

// PrefixQuotientEntry represents one (key, rowID) pair in a VPKQ index.
type PrefixQuotientEntry struct {
	Key   []byte
	RowID uint64
}

// PrefixQuotientOptions configures VPKQ block restart interval and optional
// initial tombstone indices.
type PrefixQuotientOptions struct {
	// RestartInterval sets entries per front-coded block [4, 255].
	// Zero selects vpkqDefaultRestart (64).
	RestartInterval int
	// DeletedEntryIDs optionally lists 0-based entry indices marked deleted
	// in the inline VBM1 tombstone bitmap.
	DeletedEntryIDs []uint32
}

// PrefixQuotientView is a zero-copy, validated read view over a canonical VPKQ
// secondary key store. After OpenPrefixQuotientIndexInto succeeds, concurrent
// reads are safe provided each caller supplies its own keyScratch slice. Warm
// lookups and scans execute with zero heap allocations.
type PrefixQuotientView struct {
	raw             []byte
	restartInterval uint8
	entryCount      uint32
	blockCount      uint32
	deletedCount    uint32
	maxKeyLen       uint32
	dirOff          int
	fpOff           int
	dataOff         int
	dataLen         int
	tombOff         int
	tombLen         int
	tombstones      bitmap.Bitmap
	verified        bool
}

// Count returns the total number of indexed entries (including tombstones).
func (v *PrefixQuotientView) Count() int {
	if v == nil || !v.verified {
		return 0
	}
	return int(v.entryCount)
}

// DeletedCount returns the number of tombstoned entries.
func (v *PrefixQuotientView) DeletedCount() int {
	if v == nil || !v.verified {
		return 0
	}
	return int(v.deletedCount)
}

// LiveCount returns the number of non-tombstoned entries.
func (v *PrefixQuotientView) LiveCount() int {
	if v == nil || !v.verified {
		return 0
	}
	return int(v.entryCount - v.deletedCount)
}

// SizeBytes returns the encoded byte length including header, tags, tombstones, and CRC32C.
func (v *PrefixQuotientView) SizeBytes() int {
	if v == nil || !v.verified {
		return 0
	}
	return len(v.raw)
}

// BytesPerEntry returns total encoded bytes per indexed entry.
func (v *PrefixQuotientView) BytesPerEntry() float64 {
	if v == nil || !v.verified || v.entryCount == 0 {
		return 0
	}
	return float64(len(v.raw)) / float64(v.entryCount)
}

// IsDeleted reports whether the 0-based entry index is tombstoned.
func (v *PrefixQuotientView) IsDeleted(entryIdx uint32) bool {
	if v == nil || !v.verified || v.deletedCount == 0 || entryIdx >= v.entryCount {
		return false
	}
	return v.tombstones.Contains(entryIdx)
}

func vpkqTag16(key []byte) uint16 {
	// Chunked 8-byte mix for fast quotient tags on long composite/URL keys.
	var h uint64 = 0x9e3779b97f4a7c15 ^ uint64(len(key))*0xbf58476d1ce4e5b9
	i := 0
	for i+8 <= len(key) {
		h ^= binary.LittleEndian.Uint64(key[i : i+8])
		h *= 0x94d049bb133111eb
		h ^= h >> 29
		i += 8
	}
	for i < len(key) {
		h ^= uint64(key[i])
		h *= 0x100000001b3
		i++
	}
	h ^= h >> 30
	h *= 0xbf58476d1ce4e5b9
	h ^= h >> 27
	h *= 0x94d049bb133111eb
	h ^= h >> 31
	return uint16(h ^ (h >> 16) ^ (h >> 32))
}

func vpkqCommonPrefix(a, b []byte) int {
	limit := len(a)
	if len(b) < limit {
		limit = len(b)
	}
	i := 0
	for i+8 <= limit {
		wa := binary.LittleEndian.Uint64(a[i : i+8])
		wb := binary.LittleEndian.Uint64(b[i : i+8])
		if wa != wb {
			return i + bits.TrailingZeros64(wa^wb)/8
		}
		i += 8
	}
	for i < limit && a[i] == b[i] {
		i++
	}
	return i
}

func normalizeVPKQOptions(opt PrefixQuotientOptions) (int, error) {
	ri := opt.RestartInterval
	if ri == 0 {
		return vpkqDefaultRestart, nil
	}
	if ri < vpkqMinRestart || ri > vpkqMaxRestart {
		return 0, fmt.Errorf("%w: RestartInterval=%d out of [%d,%d]", ErrPrefixQuotientOptions, ri, vpkqMinRestart, vpkqMaxRestart)
	}
	return ri, nil
}

func buildTombstoneVBM1(dst []byte, entryCount uint32, deleted []uint32) ([]byte, uint32, error) {
	if len(deleted) == 0 {
		return dst, 0, nil
	}
	ids := make([]uint32, len(deleted))
	copy(ids, deleted)
	slices.Sort(ids)
	uniq := ids[:1]
	if ids[0] >= entryCount {
		return nil, 0, fmt.Errorf("%w: %d >= %d", ErrPrefixQuotientTombstone, ids[0], entryCount)
	}
	for i := 1; i < len(ids); i++ {
		if ids[i] >= entryCount {
			return nil, 0, fmt.Errorf("%w: %d >= %d", ErrPrefixQuotientTombstone, ids[i], entryCount)
		}
		if ids[i] != uniq[len(uniq)-1] {
			uniq = append(uniq, ids[i])
		}
	}
	var bm bitmap.Bitmap
	bm.SetSorted(uniq, nil)
	out, err := bm.MarshalAppend(dst)
	if err != nil {
		return nil, 0, err
	}
	return out, bm.Card, nil
}

// BuildPrefixQuotientIndexInto encodes strictly sorted (key, rowID) entries into
// a canonical, CRC32C-verified VPKQ secondary key store appended to dst.
// Encoding is fully synchronous with zero background goroutines.
func BuildPrefixQuotientIndexInto(dst []byte, entries []PrefixQuotientEntry, opt PrefixQuotientOptions) ([]byte, error) {
	restart, err := normalizeVPKQOptions(opt)
	if err != nil {
		return dst, err
	}
	var maxKeyLen uint32
	for i, e := range entries {
		if len(e.Key) > math.MaxUint16 {
			return dst, ErrPrefixQuotientKeyTooLarge
		}
		if uint32(len(e.Key)) > maxKeyLen {
			maxKeyLen = uint32(len(e.Key))
		}
		if i > 0 && bytes.Compare(e.Key, entries[i-1].Key) <= 0 {
			return dst, ErrPrefixQuotientUnsorted
		}
	}

	entryCount := uint32(len(entries))
	tombBytes, deletedCount, err := buildTombstoneVBM1(nil, entryCount, opt.DeletedEntryIDs)
	if err != nil {
		return dst, err
	}

	blockCount := uint32(0)
	if entryCount > 0 {
		blockCount = (entryCount + uint32(restart) - 1) / uint32(restart)
	}

	dir := make([]byte, int(blockCount)*vpkqBlockLen)
	fps := make([]byte, int(entryCount)*2)
	var data []byte
	var varBuf [binary.MaxVarintLen64]byte

	for b := uint32(0); b < blockCount; b++ {
		first := b * uint32(restart)
		end := first + uint32(restart)
		if end > entryCount {
			end = entryCount
		}
		bDataOff := uint32(len(data))
		firstKey := entries[first].Key

		// Entry 0 of each block is stored uncompressed for zero-decode routing.
		data = append(data, firstKey...)
		vn := binary.PutUvarint(varBuf[:], entries[first].RowID)
		data = append(data, varBuf[:vn]...)
		binary.LittleEndian.PutUint16(fps[first*2:first*2+2], vpkqTag16(firstKey))

		prev := firstKey
		for i := first + 1; i < end; i++ {
			k := entries[i].Key
			shared := vpkqCommonPrefix(prev, k)
			suffix := k[shared:]
			vn = binary.PutUvarint(varBuf[:], uint64(shared))
			data = append(data, varBuf[:vn]...)
			vn = binary.PutUvarint(varBuf[:], uint64(len(suffix)))
			data = append(data, varBuf[:vn]...)
			data = append(data, suffix...)
			vn = binary.PutUvarint(varBuf[:], entries[i].RowID)
			data = append(data, varBuf[:vn]...)
			binary.LittleEndian.PutUint16(fps[i*2:i*2+2], vpkqTag16(k))
			prev = k
		}

		dOff := int(b) * vpkqBlockLen
		binary.LittleEndian.PutUint32(dir[dOff:dOff+4], bDataOff)
		binary.LittleEndian.PutUint32(dir[dOff+4:dOff+8], first)
		binary.LittleEndian.PutUint16(dir[dOff+8:dOff+10], uint16(end-first))
		binary.LittleEndian.PutUint16(dir[dOff+10:dOff+12], uint16(len(firstKey)))
	}

	total := uint64(vpkqHeaderLen) + uint64(len(dir)) + uint64(len(fps)) + uint64(len(data)) + uint64(len(tombBytes)) + uint64(vpkqCRCLen)
	if total > uint64(vpkqMaxFileBytes) {
		return dst, fmt.Errorf("%w: encoded size %d exceeds limit", ErrPrefixQuotientCorrupt, total)
	}

	start := len(dst)
	var hdr [vpkqHeaderLen]byte
	hdr[0], hdr[1], hdr[2], hdr[3] = vpkqMagic0, vpkqMagic1, vpkqMagic2, vpkqMagic3
	hdr[4] = vpkqVer
	hdr[5] = 0
	hdr[6] = uint8(restart)
	hdr[7] = 0
	binary.LittleEndian.PutUint32(hdr[8:12], entryCount)
	binary.LittleEndian.PutUint32(hdr[12:16], blockCount)
	binary.LittleEndian.PutUint32(hdr[16:20], uint32(len(data)))
	binary.LittleEndian.PutUint32(hdr[20:24], uint32(len(tombBytes)))
	binary.LittleEndian.PutUint32(hdr[24:28], maxKeyLen)
	binary.LittleEndian.PutUint32(hdr[32:36], deletedCount)
	dst = append(dst, hdr[:]...)
	dst = append(dst, dir...)
	dst = append(dst, fps...)
	dst = append(dst, data...)
	dst = append(dst, tombBytes...)
	crc := PageChecksum(dst[start:])
	return binary.LittleEndian.AppendUint32(dst, crc), nil
}

// OpenPrefixQuotientIndexInto validates raw fail-closed (magic, version,
// reserved bytes, block directory contiguity, bounds, embedded VBM1 tombstones,
// Castagnoli CRC32C) and populates dst without copying key data. Reusing dst
// keeps warm opens at 0.00 allocs/run.
func OpenPrefixQuotientIndexInto(raw []byte, dst *PrefixQuotientView) error {
	if dst == nil || len(raw) < vpkqHeaderLen+vpkqCRCLen || len(raw) > vpkqMaxFileBytes {
		return ErrPrefixQuotientCorrupt
	}
	if raw[0] != vpkqMagic0 || raw[1] != vpkqMagic1 || raw[2] != vpkqMagic2 || raw[3] != vpkqMagic3 {
		return ErrPrefixQuotientCorrupt
	}
	restart := int(raw[6])
	if raw[4] != vpkqVer || raw[5] != 0 || raw[7] != 0 || restart < vpkqMinRestart || restart > vpkqMaxRestart {
		return ErrPrefixQuotientCorrupt
	}
	if binary.LittleEndian.Uint32(raw[28:32]) != 0 || binary.LittleEndian.Uint32(raw[36:40]) != 0 {
		return ErrPrefixQuotientCorrupt
	}

	entryCount := binary.LittleEndian.Uint32(raw[8:12])
	blockCount := binary.LittleEndian.Uint32(raw[12:16])
	dataLen := uint64(binary.LittleEndian.Uint32(raw[16:20]))
	tombLen := uint64(binary.LittleEndian.Uint32(raw[20:24]))
	maxKeyLen := binary.LittleEndian.Uint32(raw[24:28])
	deletedCount := binary.LittleEndian.Uint32(raw[32:36])

	if maxKeyLen > math.MaxUint16 || deletedCount > entryCount {
		return ErrPrefixQuotientCorrupt
	}
	if entryCount == 0 {
		if blockCount != 0 || dataLen != 0 || tombLen != 0 || deletedCount != 0 || maxKeyLen != 0 {
			return ErrPrefixQuotientCorrupt
		}
	} else {
		wantBlocks := (uint64(entryCount) + uint64(restart) - 1) / uint64(restart)
		if uint64(blockCount) != wantBlocks {
			return ErrPrefixQuotientCorrupt
		}
	}

	dirLen := uint64(blockCount) * uint64(vpkqBlockLen)
	fpLen := uint64(entryCount) * 2
	need := uint64(vpkqHeaderLen) + dirLen + fpLen + dataLen + tombLen + uint64(vpkqCRCLen)
	if need != uint64(len(raw)) {
		return ErrPrefixQuotientCorrupt
	}
	crcOff := len(raw) - vpkqCRCLen
	if PageChecksum(raw[:crcOff]) != binary.LittleEndian.Uint32(raw[crcOff:]) {
		return ErrPrefixQuotientCorrupt
	}

	dirOff := vpkqHeaderLen
	fpOff := dirOff + int(dirLen)
	dataOff := fpOff + int(fpLen)
	tombOff := dataOff + int(dataLen)

	var expectedEntry uint32
	var prevDataOff uint32
	for b := uint32(0); b < blockCount; b++ {
		d := raw[dirOff+int(b)*vpkqBlockLen:]
		bDataOff := binary.LittleEndian.Uint32(d[0:4])
		first := binary.LittleEndian.Uint32(d[4:8])
		cnt := uint32(binary.LittleEndian.Uint16(d[8:10]))
		firstKeyLen := uint32(binary.LittleEndian.Uint16(d[10:12]))
		if first != expectedEntry || cnt == 0 || cnt > uint32(restart) || firstKeyLen > maxKeyLen {
			return ErrPrefixQuotientCorrupt
		}
		if b == 0 && bDataOff != 0 {
			return ErrPrefixQuotientCorrupt
		}
		if b > 0 && bDataOff <= prevDataOff {
			return ErrPrefixQuotientCorrupt
		}
		if uint64(bDataOff)+uint64(firstKeyLen) >= dataLen {
			// Every block also contains at least a 1-byte uvarint rowID after firstKey.
			return ErrPrefixQuotientCorrupt
		}
		expectedEntry += cnt
		prevDataOff = bDataOff
	}
	if expectedEntry != entryCount {
		return ErrPrefixQuotientCorrupt
	}

	if tombLen == 0 {
		if deletedCount != 0 {
			return ErrPrefixQuotientCorrupt
		}
		dst.tombstones.Card = 0
		dst.tombstones.Chunks = dst.tombstones.Chunks[:0]
		dst.tombstones.Arrays = dst.tombstones.Arrays[:0]
		dst.tombstones.Bitmaps = dst.tombstones.Bitmaps[:0]
		dst.tombstones.Runs = dst.tombstones.Runs[:0]
	} else {
		if err := bitmap.UnmarshalInto(raw[tombOff:tombOff+int(tombLen)], &dst.tombstones); err != nil {
			return fmt.Errorf("%w: %v", ErrPrefixQuotientCorrupt, err)
		}
		if dst.tombstones.Card != deletedCount {
			return ErrPrefixQuotientCorrupt
		}
		if nChunks := len(dst.tombstones.Chunks); nChunks > 0 {
			last := dst.tombstones.Chunks[nChunks-1]
			maxID := uint32(last.Key) << bitmap.ChunkBits
			switch last.Kind {
			case bitmap.ChunkArray:
				maxID += uint32(dst.tombstones.Arrays[last.ArrOff+uint32(last.ArrLen)-1])
			case bitmap.ChunkRun:
				packed := dst.tombstones.Runs[last.RunOff+uint32(last.RunLen)-1]
				maxID += uint32(uint16(packed)) + uint32(uint16(packed>>16))
			case bitmap.ChunkBitmap:
				words := dst.tombstones.Bitmaps[last.BmpOff : last.BmpOff+bitmap.ChunkWords]
				for wi := bitmap.ChunkWords - 1; wi >= 0; wi-- {
					if words[wi] != 0 {
						maxID += uint32(wi*64 + 63 - bits.LeadingZeros64(words[wi]))
						break
					}
				}
			}
			if maxID >= entryCount {
				return ErrPrefixQuotientCorrupt
			}
		}
	}

	dst.raw = raw
	dst.restartInterval = uint8(restart)
	dst.entryCount = entryCount
	dst.blockCount = blockCount
	dst.deletedCount = deletedCount
	dst.maxKeyLen = maxKeyLen
	dst.dirOff = dirOff
	dst.fpOff = fpOff
	dst.dataOff = dataOff
	dst.dataLen = int(dataLen)
	dst.tombOff = tombOff
	dst.tombLen = int(tombLen)
	dst.verified = true
	return nil
}

// ApplyTombstonesInto appends a new canonical VPKQ frame to dst that merges
// addDeleted into v's inline VBM1 tombstone bitmap without re-compressing or
// copying keys through a decode/encode cycle. Fully synchronous.
func (v *PrefixQuotientView) ApplyTombstonesInto(dst []byte, addDeleted []uint32) ([]byte, error) {
	if v == nil || !v.verified {
		return dst, ErrPrefixQuotientCorrupt
	}
	merged := make([]uint32, 0, int(v.deletedCount)+len(addDeleted))
	if v.deletedCount > 0 {
		for cIdx := range v.tombstones.Chunks {
			ch := v.tombstones.Chunks[cIdx]
			base := uint32(ch.Key) << bitmap.ChunkBits
			switch ch.Kind {
			case bitmap.ChunkArray:
				for _, lo := range v.tombstones.Arrays[ch.ArrOff : ch.ArrOff+uint32(ch.ArrLen)] {
					merged = append(merged, base|uint32(lo))
				}
			case bitmap.ChunkRun:
				for _, packed := range v.tombstones.Runs[ch.RunOff : ch.RunOff+uint32(ch.RunLen)] {
					s := uint32(uint16(packed))
					e := s + uint32(uint16(packed>>16))
					for lo := s; lo <= e; lo++ {
						merged = append(merged, base|lo)
					}
				}
			case bitmap.ChunkBitmap:
				words := v.tombstones.Bitmaps[ch.BmpOff : ch.BmpOff+bitmap.ChunkWords]
				for wi, w := range words {
					for w != 0 {
						tz := bits.TrailingZeros64(w)
						merged = append(merged, base|uint32(wi*64+tz))
						w &= w - 1
					}
				}
			}
		}
	}
	merged = append(merged, addDeleted...)
	tombBytes, deletedCount, err := buildTombstoneVBM1(nil, v.entryCount, merged)
	if err != nil {
		return dst, err
	}
	start := len(dst)
	dst = append(dst, v.raw[:v.tombOff]...)
	binary.LittleEndian.PutUint32(dst[start+20:start+24], uint32(len(tombBytes)))
	binary.LittleEndian.PutUint32(dst[start+32:start+36], deletedCount)
	dst = append(dst, tombBytes...)
	crc := PageChecksum(dst[start:])
	return binary.LittleEndian.AppendUint32(dst, crc), nil
}
