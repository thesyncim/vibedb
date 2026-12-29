package clusterbackup

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"hash/crc32"
	"math"
	"slices"
	"strconv"
	"strings"

	"github.com/pierrec/lz4/v4"
	"github.com/thesyncim/vibedb/internal/crc32c"
	"github.com/thesyncim/vibedb/internal/memlife"
)

const maxPooledChunkCodecBytes = 512 << 10

var (
	chunkCastagnoli = crc32c.Table
	chunkCodecPool  = memlife.NewPool(nil, (*chunkCodecScratch).resetForPool)
)

// chunkCodecScratch owns reusable LZ4 compression and chunk I/O buffers pooled
// across sequential chunk encode/decode operations to avoid steady-state GC churn.
type chunkCodecScratch struct {
	comp    lz4.Compressor
	compBuf []byte
	encBuf  []byte
	decBuf  []byte
	rawBuf  []byte
}

func (sc *chunkCodecScratch) resetForPool() bool {
	sc.compBuf = memlife.ReuseBytes(sc.compBuf, maxPooledChunkCodecBytes)
	sc.encBuf = memlife.ReuseBytes(sc.encBuf, maxPooledChunkCodecBytes)
	sc.decBuf = memlife.ReuseBytes(sc.decBuf, maxPooledChunkCodecBytes)
	sc.rawBuf = memlife.ReuseBytes(sc.rawBuf, maxPooledChunkCodecBytes)
	return true
}

func acquireChunkCodecScratch() *chunkCodecScratch {
	return chunkCodecPool.Get()
}

func releaseChunkCodecScratch(sc *chunkCodecScratch) {
	chunkCodecPool.Put(sc)
}

func computeChunkBlobCRC32C(encoded []byte) uint32 {
	// Header layout: [0:20] metadata, [20:24] crc32c, [24:56] rawSHA256, [56:] payload.
	c := crc32.Checksum(encoded[0:20], chunkCastagnoli)
	return crc32.Update(c, chunkCastagnoli, encoded[24:])
}

func growBytes(dst []byte, n int) []byte {
	start := len(dst)
	dst = slices.Grow(dst, n)
	return dst[:start+n]
}

const (
	// DefaultDedupChunkBytes is the default content-addressed chunk size for
	// chunked and incremental backups.
	DefaultDedupChunkBytes = 64 << 10
	// MinDedupChunkBytes prevents pathological chunk-manifest framing overhead.
	MinDedupChunkBytes = 4 << 10
	// MaxDedupChunkBytes caps single chunk memory for streaming verification
	// and LZ4 decompression-bomb protection.
	MaxDedupChunkBytes = 4 << 20

	chunkBlobVersion      = uint8(2)
	chunkBlobFlagLZ4      = uint8(1)
	chunkBlobHeaderBytes  = 56
	chunkBlobTrailerBytes = 0

	chunkRecipeVersion           = uint16(1)
	chunkRecipeFlagParentRef     = uint16(1)
	chunkRecipeHeaderBytes       = 96
	chunkRecipeEntryBytes        = 40
	chunkRecipeTrailerBytes      = sha256.Size
	AbsoluteMaxChunkRecipeBytes  = 32 << 20
	AbsoluteMaxChunksPerArtifact = (AbsoluteMaxChunkRecipeBytes - chunkRecipeHeaderBytes - chunkRecipeTrailerBytes) / chunkRecipeEntryBytes

	resumeCheckpointVersion          = uint16(1)
	resumeCheckpointHeaderSize       = 136
	resumeCheckpointGroupFixedBytes  = 4 + GroupCutBytes + 8 + 8 + 8 + 4
	resumeCheckpointTrailerBytes     = sha256.Size
	AbsoluteMaxResumeCheckpointBytes = 32 << 20
)

var (
	chunkBlobMagic        = [8]byte{'V', 'B', 'C', 'H', 'K', 'B', 'L', 'B'}
	chunkRecipeMagic      = [8]byte{'V', 'B', 'C', 'H', 'K', 'M', 'N', 'F'}
	resumeCheckpointMagic = [8]byte{'V', 'B', 'R', 'E', 'S', 'U', 'M', 'E'}

	ErrChunkCorrupt = errors.New("clusterbackup: corrupted content-addressed chunk")
)

type chunkBlobHeader struct {
	Version      uint8
	Flags        uint8
	RawBytes     uint32
	PayloadBytes uint32
	CRC32C       uint32
	RawSHA256    [sha256.Size]byte
}

func (h chunkBlobHeader) CompressedLZ4() bool {
	return h.Flags&chunkBlobFlagLZ4 != 0
}

// ChunkRecipeEntry names one immutable content-addressed chunk blob in an
// artifact's ordered chunk recipe.
type ChunkRecipeEntry struct {
	ChunkHash   [sha256.Size]byte
	RawBytes    uint32
	StoredBytes uint32
}

// ChunkRecipe describes how to reconstruct one certified shard artifact from
// content-addressed chunks (or from an unchanged flat parent artifact).
type ChunkRecipe struct {
	ArtifactBytes       uint64
	ArtifactHash        [sha256.Size]byte
	HasParentRef        bool
	ParentRefDigest     [sha256.Size]byte
	ParentRefGroupIndex uint32
	Chunks              []ChunkRecipeEntry
}

func encodeChunkBlob(
	dst []byte,
	raw []byte,
	rawHash [sha256.Size]byte,
	compressLZ4 bool,
	comp *lz4.Compressor,
	compBuf []byte,
) (encoded []byte, compressed bool, nextCompBuf []byte, err error) {
	if len(raw) == 0 || len(raw) > MaxDedupChunkBytes {
		return nil, false, compBuf, fmt.Errorf("%w: chunk size %d out of bounds", ErrChunkCorrupt, len(raw))
	}
	payload := raw
	flags := uint8(0)
	nextCompBuf = compBuf
	if compressLZ4 {
		bound := lz4.CompressBlockBound(len(raw))
		if bound > 0 {
			if cap(nextCompBuf) < bound {
				nextCompBuf = make([]byte, bound)
			} else {
				nextCompBuf = nextCompBuf[:bound]
			}
			var pooled *chunkCodecScratch
			if comp == nil {
				pooled = acquireChunkCodecScratch()
				comp = &pooled.comp
			}
			n, compErr := comp.CompressBlock(raw, nextCompBuf)
			if pooled != nil {
				releaseChunkCodecScratch(pooled)
			}
			if compErr == nil && n > 0 && n < len(raw) {
				payload = nextCompBuf[:n]
				flags = chunkBlobFlagLZ4
				compressed = true
			}
		}
	}
	totalLen := chunkBlobHeaderBytes + len(payload)
	if cap(dst) < totalLen {
		dst = make([]byte, totalLen)
	} else {
		dst = dst[:totalLen]
	}
	copy(dst[0:8], chunkBlobMagic[:])
	dst[8] = chunkBlobVersion
	dst[9] = flags
	dst[10], dst[11] = 0, 0
	binary.BigEndian.PutUint32(dst[12:16], uint32(len(raw)))
	binary.BigEndian.PutUint32(dst[16:20], uint32(len(payload)))
	clear(dst[20:24])
	copy(dst[24:56], rawHash[:])
	copy(dst[chunkBlobHeaderBytes:totalLen], payload)
	binary.BigEndian.PutUint32(dst[20:24], computeChunkBlobCRC32C(dst))
	return dst, compressed, nextCompBuf, nil
}

func decodeChunkBlob(encoded []byte, expectedRawHash [sha256.Size]byte, dstBuf []byte) ([]byte, chunkBlobHeader, error) {
	if len(encoded) < chunkBlobHeaderBytes {
		return nil, chunkBlobHeader{}, fmt.Errorf("%w: chunk blob truncated (%d bytes)", ErrChunkCorrupt, len(encoded))
	}
	if [8]byte(encoded[0:8]) != chunkBlobMagic {
		return nil, chunkBlobHeader{}, fmt.Errorf("%w: bad chunk blob magic", ErrChunkCorrupt)
	}
	hdr := chunkBlobHeader{
		Version:      encoded[8],
		Flags:        encoded[9],
		RawBytes:     binary.BigEndian.Uint32(encoded[12:16]),
		PayloadBytes: binary.BigEndian.Uint32(encoded[16:20]),
		CRC32C:       binary.BigEndian.Uint32(encoded[20:24]),
	}
	copy(hdr.RawSHA256[:], encoded[24:56])
	if hdr.Version != chunkBlobVersion ||
		hdr.Flags&^chunkBlobFlagLZ4 != 0 ||
		encoded[10] != 0 || encoded[11] != 0 {
		return nil, chunkBlobHeader{}, fmt.Errorf("%w: invalid chunk blob header flags/reserved", ErrChunkCorrupt)
	}
	if hdr.RawBytes == 0 || hdr.RawBytes > MaxDedupChunkBytes || hdr.PayloadBytes == 0 {
		return nil, chunkBlobHeader{}, fmt.Errorf("%w: invalid chunk blob lengths raw=%d payload=%d", ErrChunkCorrupt, hdr.RawBytes, hdr.PayloadBytes)
	}
	wantLen := uint64(chunkBlobHeaderBytes) + uint64(hdr.PayloadBytes)
	if uint64(len(encoded)) != wantLen {
		return nil, chunkBlobHeader{}, fmt.Errorf("%w: chunk blob length mismatch got=%d want=%d", ErrChunkCorrupt, len(encoded), wantLen)
	}
	if computeChunkBlobCRC32C(encoded) != hdr.CRC32C {
		return nil, chunkBlobHeader{}, fmt.Errorf("%w: chunk blob crc32c checksum mismatch", ErrChunkCorrupt)
	}
	if expectedRawHash != ([sha256.Size]byte{}) && hdr.RawSHA256 != expectedRawHash {
		return nil, chunkBlobHeader{}, fmt.Errorf("%w: chunk header raw sha256 mismatch", ErrChunkCorrupt)
	}

	payload := encoded[chunkBlobHeaderBytes:]
	var raw []byte
	if hdr.CompressedLZ4() {
		targetLen := int(hdr.RawBytes)
		if cap(dstBuf) < targetLen {
			dstBuf = make([]byte, targetLen)
		} else {
			dstBuf = dstBuf[:targetLen]
		}
		n, err := lz4.UncompressBlock(payload, dstBuf)
		if err != nil {
			return nil, hdr, fmt.Errorf("%w: lz4 decompress chunk: %v", ErrChunkCorrupt, err)
		}
		if n != targetLen {
			return nil, hdr, fmt.Errorf("%w: lz4 decompressed length %d != header %d", ErrChunkCorrupt, n, targetLen)
		}
		raw = dstBuf[:n]
	} else {
		if hdr.PayloadBytes != hdr.RawBytes {
			return nil, hdr, fmt.Errorf("%w: uncompressed chunk payload %d != raw %d", ErrChunkCorrupt, hdr.PayloadBytes, hdr.RawBytes)
		}
		raw = payload
	}
	actualRawHash := sha256.Sum256(raw)
	if actualRawHash != hdr.RawSHA256 {
		return nil, hdr, fmt.Errorf("%w: chunk raw payload sha256 mismatch", ErrChunkCorrupt)
	}
	return raw, hdr, nil
}

func validateChunkRecipe(recipe ChunkRecipe) (uint16, error) {
	if recipe.ArtifactBytes == 0 || recipe.ArtifactHash == ([sha256.Size]byte{}) {
		return 0, ErrArtifactEvidence
	}
	if recipe.HasParentRef {
		if recipe.ParentRefDigest == ([sha256.Size]byte{}) || len(recipe.Chunks) != 0 {
			return 0, ErrArtifactEvidence
		}
		return chunkRecipeFlagParentRef, nil
	}
	if recipe.ParentRefDigest != ([sha256.Size]byte{}) || recipe.ParentRefGroupIndex != 0 ||
		len(recipe.Chunks) == 0 || len(recipe.Chunks) > AbsoluteMaxChunksPerArtifact {
		return 0, ErrArtifactEvidence
	}
	var sum uint64
	for _, entry := range recipe.Chunks {
		if entry.ChunkHash == ([sha256.Size]byte{}) || entry.RawBytes == 0 ||
			entry.RawBytes > MaxDedupChunkBytes || entry.StoredBytes < chunkBlobHeaderBytes+chunkBlobTrailerBytes+1 {
			return 0, ErrArtifactEvidence
		}
		if uint64(entry.RawBytes) > recipe.ArtifactBytes-sum {
			return 0, ErrArtifactEvidence
		}
		sum += uint64(entry.RawBytes)
	}
	if sum != recipe.ArtifactBytes {
		return 0, ErrArtifactEvidence
	}
	return 0, nil
}

// AppendChunkRecipe encodes an authenticated ChunkRecipe with trailing SHA-256.
func AppendChunkRecipe(dst []byte, recipe ChunkRecipe) ([]byte, error) {
	flags, err := validateChunkRecipe(recipe)
	if err != nil {
		return dst, err
	}
	size := chunkRecipeHeaderBytes + len(recipe.Chunks)*chunkRecipeEntryBytes + chunkRecipeTrailerBytes
	if len(dst) > math.MaxInt-size {
		return dst, ErrBound
	}
	start := len(dst)
	dst = growBytes(dst, size)
	raw := dst[start:]
	copy(raw[0:8], chunkRecipeMagic[:])
	binary.BigEndian.PutUint16(raw[8:10], chunkRecipeVersion)
	binary.BigEndian.PutUint16(raw[10:12], flags)
	binary.BigEndian.PutUint32(raw[12:16], uint32(len(recipe.Chunks)))
	binary.BigEndian.PutUint64(raw[16:24], recipe.ArtifactBytes)
	copy(raw[24:56], recipe.ArtifactHash[:])
	copy(raw[56:88], recipe.ParentRefDigest[:])
	binary.BigEndian.PutUint32(raw[88:92], recipe.ParentRefGroupIndex)
	clear(raw[92:96])
	off := chunkRecipeHeaderBytes
	for _, entry := range recipe.Chunks {
		copy(raw[off:off+32], entry.ChunkHash[:])
		binary.BigEndian.PutUint32(raw[off+32:off+36], entry.RawBytes)
		binary.BigEndian.PutUint32(raw[off+36:off+40], entry.StoredBytes)
		off += chunkRecipeEntryBytes
	}
	sum := sha256.Sum256(raw[:off])
	copy(raw[off:], sum[:])
	return dst, nil
}

// OpenChunkRecipe authenticates and decodes a ChunkRecipe.
func OpenChunkRecipe(raw []byte) (ChunkRecipe, error) {
	if len(raw) < chunkRecipeHeaderBytes+chunkRecipeTrailerBytes || len(raw) > AbsoluteMaxChunkRecipeBytes {
		return ChunkRecipe{}, ErrArtifactEvidence
	}
	if [8]byte(raw[0:8]) != chunkRecipeMagic ||
		binary.BigEndian.Uint16(raw[8:10]) != chunkRecipeVersion ||
		binary.BigEndian.Uint32(raw[92:96]) != 0 {
		return ChunkRecipe{}, ErrArtifactEvidence
	}
	flags := binary.BigEndian.Uint16(raw[10:12])
	if flags&^chunkRecipeFlagParentRef != 0 {
		return ChunkRecipe{}, ErrArtifactEvidence
	}
	count := int(binary.BigEndian.Uint32(raw[12:16]))
	if count < 0 || count > AbsoluteMaxChunksPerArtifact {
		return ChunkRecipe{}, ErrArtifactEvidence
	}
	wantLen := chunkRecipeHeaderBytes + count*chunkRecipeEntryBytes + chunkRecipeTrailerBytes
	if len(raw) != wantLen {
		return ChunkRecipe{}, ErrArtifactEvidence
	}
	trailerOff := len(raw) - chunkRecipeTrailerBytes
	if sha256.Sum256(raw[:trailerOff]) != [sha256.Size]byte(raw[trailerOff:]) {
		return ChunkRecipe{}, ErrArtifactEvidence
	}
	recipe := ChunkRecipe{
		ArtifactBytes:       binary.BigEndian.Uint64(raw[16:24]),
		HasParentRef:        flags&chunkRecipeFlagParentRef != 0,
		ParentRefGroupIndex: binary.BigEndian.Uint32(raw[88:92]),
	}
	copy(recipe.ArtifactHash[:], raw[24:56])
	copy(recipe.ParentRefDigest[:], raw[56:88])
	if count > 0 {
		recipe.Chunks = make([]ChunkRecipeEntry, count)
		off := chunkRecipeHeaderBytes
		for i := range count {
			copy(recipe.Chunks[i].ChunkHash[:], raw[off:off+32])
			recipe.Chunks[i].RawBytes = binary.BigEndian.Uint32(raw[off+32 : off+36])
			recipe.Chunks[i].StoredBytes = binary.BigEndian.Uint32(raw[off+36 : off+40])
			off += chunkRecipeEntryBytes
		}
	}
	if _, err := validateChunkRecipe(recipe); err != nil {
		return ChunkRecipe{}, err
	}
	return recipe, nil
}

type resumableGroupState struct {
	GroupIndex   uint32
	Cut          GroupCut
	Recipe       ChunkRecipe
	ReusedChunks uint64
	NewChunks    uint64
	SavedBytes   uint64
}

type resumableCheckpoint struct {
	Operation         [sha256.Size]byte
	ParentBackupID    [sha256.Size]byte
	CatalogGeneration uint64
	CatalogDigest     [sha256.Size]byte
	PolicyGeneration  uint64
	GroupCount        uint32
	ChunkBytes        uint32
	CompressLZ4       bool
	Completed         []resumableGroupState
}

func appendResumableCheckpoint(dst []byte, cp resumableCheckpoint) ([]byte, error) {
	if cp.Operation == ([sha256.Size]byte{}) || cp.CatalogGeneration == 0 ||
		cp.CatalogDigest == ([sha256.Size]byte{}) || cp.PolicyGeneration == 0 ||
		cp.GroupCount == 0 || cp.GroupCount > AbsoluteMaxGroupCuts ||
		len(cp.Completed) > int(cp.GroupCount) {
		return dst, ErrRepository
	}
	var slab []byte
	spans := make([]struct{ start, end int }, len(cp.Completed))
	for i, item := range cp.Completed {
		if item.GroupIndex >= cp.GroupCount || !item.Cut.Valid() {
			return dst, ErrRepository
		}
		start := len(slab)
		var err error
		slab, err = AppendChunkRecipe(slab, item.Recipe)
		if err != nil {
			return dst, err
		}
		spans[i] = struct{ start, end int }{start: start, end: len(slab)}
	}
	encodedRecipes := make([][]byte, len(cp.Completed))
	for i, sp := range spans {
		encodedRecipes[i] = slab[sp.start:sp.end]
	}
	return appendResumableCheckpointPayload(dst, cp, encodedRecipes)
}

func appendResumableCheckpointPayload(dst []byte, cp resumableCheckpoint, encodedRecipes [][]byte) ([]byte, error) {
	bodySize := resumeCheckpointHeaderSize + resumeCheckpointTrailerBytes
	for _, rawRecipe := range encodedRecipes {
		if bodySize > AbsoluteMaxResumeCheckpointBytes-resumeCheckpointGroupFixedBytes-len(rawRecipe) {
			return dst, ErrBound
		}
		bodySize += resumeCheckpointGroupFixedBytes + len(rawRecipe)
	}
	start := len(dst)
	dst = growBytes(dst, bodySize)
	raw := dst[start:]
	copy(raw[0:8], resumeCheckpointMagic[:])
	binary.BigEndian.PutUint16(raw[8:10], resumeCheckpointVersion)
	var flags uint16
	if cp.CompressLZ4 {
		flags = 1
	}
	binary.BigEndian.PutUint16(raw[10:12], flags)
	binary.BigEndian.PutUint32(raw[12:16], cp.GroupCount)
	copy(raw[16:48], cp.Operation[:])
	copy(raw[48:80], cp.ParentBackupID[:])
	binary.BigEndian.PutUint64(raw[80:88], cp.CatalogGeneration)
	copy(raw[88:120], cp.CatalogDigest[:])
	binary.BigEndian.PutUint64(raw[120:128], cp.PolicyGeneration)
	binary.BigEndian.PutUint32(raw[128:132], cp.ChunkBytes)
	binary.BigEndian.PutUint32(raw[132:136], uint32(len(cp.Completed)))
	off := resumeCheckpointHeaderSize
	for i, item := range cp.Completed {
		binary.BigEndian.PutUint32(raw[off:off+4], item.GroupIndex)
		off += 4
		appendGroupCut(raw[off:off+GroupCutBytes], item.Cut)
		off += GroupCutBytes
		binary.BigEndian.PutUint64(raw[off:off+8], item.ReusedChunks)
		binary.BigEndian.PutUint64(raw[off+8:off+16], item.NewChunks)
		binary.BigEndian.PutUint64(raw[off+16:off+24], item.SavedBytes)
		binary.BigEndian.PutUint32(raw[off+24:off+28], uint32(len(encodedRecipes[i])))
		off += 28
		copy(raw[off:off+len(encodedRecipes[i])], encodedRecipes[i])
		off += len(encodedRecipes[i])
	}
	sum := sha256.Sum256(raw[:off])
	copy(raw[off:], sum[:])
	return dst, nil
}

func openResumableCheckpoint(raw []byte) (resumableCheckpoint, error) {
	if len(raw) < resumeCheckpointHeaderSize+resumeCheckpointTrailerBytes || len(raw) > AbsoluteMaxResumeCheckpointBytes {
		return resumableCheckpoint{}, ErrRepository
	}
	if [8]byte(raw[0:8]) != resumeCheckpointMagic ||
		binary.BigEndian.Uint16(raw[8:10]) != resumeCheckpointVersion {
		return resumableCheckpoint{}, ErrRepository
	}
	flags := binary.BigEndian.Uint16(raw[10:12])
	if flags&^uint16(1) != 0 {
		return resumableCheckpoint{}, ErrRepository
	}
	trailerOff := len(raw) - resumeCheckpointTrailerBytes
	if sha256.Sum256(raw[:trailerOff]) != [sha256.Size]byte(raw[trailerOff:]) {
		return resumableCheckpoint{}, ErrRepository
	}
	cp := resumableCheckpoint{
		GroupCount:        binary.BigEndian.Uint32(raw[12:16]),
		CatalogGeneration: binary.BigEndian.Uint64(raw[80:88]),
		PolicyGeneration:  binary.BigEndian.Uint64(raw[120:128]),
		ChunkBytes:        binary.BigEndian.Uint32(raw[128:132]),
		CompressLZ4:       flags&1 != 0,
	}
	copy(cp.Operation[:], raw[16:48])
	copy(cp.ParentBackupID[:], raw[48:80])
	copy(cp.CatalogDigest[:], raw[88:120])
	completedCount := int(binary.BigEndian.Uint32(raw[132:136]))
	if cp.Operation == ([sha256.Size]byte{}) || cp.CatalogGeneration == 0 ||
		cp.CatalogDigest == ([sha256.Size]byte{}) || cp.PolicyGeneration == 0 ||
		cp.GroupCount == 0 || cp.GroupCount > AbsoluteMaxGroupCuts ||
		completedCount < 0 || completedCount > int(cp.GroupCount) {
		return resumableCheckpoint{}, ErrRepository
	}
	cp.Completed = make([]resumableGroupState, completedCount)
	words := (int(cp.GroupCount) + 63) / 64
	var seenStack [8]uint64
	var seen []uint64
	if words <= len(seenStack) {
		seen = seenStack[:words]
	} else {
		seen = make([]uint64, words)
	}
	off := resumeCheckpointHeaderSize
	for i := range completedCount {
		if trailerOff-off < resumeCheckpointGroupFixedBytes {
			return resumableCheckpoint{}, ErrRepository
		}
		groupIdx := binary.BigEndian.Uint32(raw[off : off+4])
		off += 4
		if groupIdx >= cp.GroupCount {
			return resumableCheckpoint{}, ErrRepository
		}
		w, bit := groupIdx>>6, uint64(1)<<(groupIdx&63)
		if seen[w]&bit != 0 {
			return resumableCheckpoint{}, ErrRepository
		}
		seen[w] |= bit
		cut := openGroupCut(raw[off : off+GroupCutBytes])
		off += GroupCutBytes
		if !cut.Valid() {
			return resumableCheckpoint{}, ErrRepository
		}
		reused := binary.BigEndian.Uint64(raw[off : off+8])
		newChunks := binary.BigEndian.Uint64(raw[off+8 : off+16])
		saved := binary.BigEndian.Uint64(raw[off+16 : off+24])
		recipeLen := int(binary.BigEndian.Uint32(raw[off+24 : off+28]))
		off += 28
		if recipeLen <= 0 || recipeLen > trailerOff-off {
			return resumableCheckpoint{}, ErrRepository
		}
		recipe, err := OpenChunkRecipe(raw[off : off+recipeLen])
		if err != nil || recipe.ArtifactBytes != cut.ArtifactBytes || recipe.ArtifactHash != cut.ArtifactHash {
			return resumableCheckpoint{}, ErrRepository
		}
		off += recipeLen
		cp.Completed[i] = resumableGroupState{
			GroupIndex:   groupIdx,
			Cut:          cut,
			Recipe:       recipe,
			ReusedChunks: reused,
			NewChunks:    newChunks,
			SavedBytes:   saved,
		}
	}
	if off != trailerOff {
		return resumableCheckpoint{}, ErrRepository
	}
	return cp, nil
}

func formatPrefixDigest(prefix string, hash [sha256.Size]byte) string {
	return formatPrefixDigestSuffix(prefix, hash, "")
}

func formatPrefixDigestSuffix(prefix string, hash [sha256.Size]byte, suffix string) string {
	var buf [96]byte
	n := copy(buf[:], prefix)
	hex.Encode(buf[n:n+sha256.Size*2], hash[:])
	n += sha256.Size * 2
	n += copy(buf[n:], suffix)
	return string(buf[:n])
}

func formatPrefixDigestIndex(prefix string, hash [sha256.Size]byte, index uint64) string {
	var buf [96]byte
	n := copy(buf[:], prefix)
	hex.Encode(buf[n:n+sha256.Size*2], hash[:])
	n += sha256.Size * 2
	buf[n] = '-'
	out := strconv.AppendUint(buf[:n+1], index, 16)
	return string(out)
}

func chunkName(hash [sha256.Size]byte) string { return formatPrefixDigest("k-", hash) }
func chunkTempName(hash [sha256.Size]byte, nonce uint64) string {
	return formatPrefixDigestIndex("tk-", hash, nonce)
}
func recipeName(digest [sha256.Size]byte, index int) string {
	return formatPrefixDigestIndex("m-", digest, uint64(index))
}
func recipeTempName(digest [sha256.Size]byte, index int) string {
	return formatPrefixDigestIndex("tm-", digest, uint64(index))
}
func resumeName(operation [sha256.Size]byte) string {
	return formatPrefixDigestSuffix("resume-", operation, ".chk")
}
func resumeTempName(operation [sha256.Size]byte) string {
	return formatPrefixDigestSuffix("resume-", operation, ".chk.tmp")
}

func parseChunkTempName(name string) (digest [sha256.Size]byte, ok bool) {
	const prefix = "tk-"
	base := len(prefix) + sha256.Size*2
	if len(name) <= base+1 || !strings.HasPrefix(name, prefix) || name[base] != '-' {
		return digest, false
	}
	digest, ok = parseHexDigestLower(name[len(prefix):base])
	if !ok {
		return digest, false
	}
	if _, err := strconv.ParseUint(name[base+1:], 16, 64); err != nil {
		return [sha256.Size]byte{}, false
	}
	return digest, true
}

func parsePrefixDigestSuffix(name, prefix, suffix string) (digest [sha256.Size]byte, temp bool, ok bool) {
	if !strings.HasPrefix(name, prefix) {
		return digest, false, false
	}
	rest := name[len(prefix):]
	if strings.HasSuffix(rest, suffix+".tmp") {
		temp = true
		rest = rest[:len(rest)-len(suffix)-4]
	} else if strings.HasSuffix(rest, suffix) {
		rest = rest[:len(rest)-len(suffix)]
	} else {
		return digest, false, false
	}
	digest, ok = parseHexDigestLower(rest)
	return digest, temp, ok
}

type repoEntryKind uint8

const (
	repoEntryUnknown repoEntryKind = iota
	repoEntryCert
	repoEntryDeleting
	repoEntryArtifact
	repoEntryRecipe
	repoEntryChunk
	repoEntryConsistent
	repoEntryConsistentTemp
	repoEntryResume
	repoEntryResumeTemp
	repoEntryCertTemp
	repoEntryArtifactTemp
	repoEntryRecipeTemp
	repoEntryChunkTemp
	repoEntryLiveDraft
)

// classifyRepoEntry classifies one repository directory entry using pure
// string slicing with zero closures or allocations.
func classifyRepoEntry(name string) (kind repoEntryKind, digest [sha256.Size]byte, index int, ok bool) {
	if len(name) < 66 {
		return repoEntryUnknown, digest, 0, false
	}
	switch name[0] {
	case 'c':
		if d, matched := parseDigestName(name, "c-"); matched {
			return repoEntryCert, d, 0, true
		}
		if d, isTemp, matched := parsePrefixDigestSuffix(name, "consistent-", ".cert"); matched {
			if isTemp {
				return repoEntryConsistentTemp, d, 0, true
			}
			return repoEntryConsistent, d, 0, true
		}
	case 'd':
		if d, matched := parseDigestName(name, "d-"); matched {
			return repoEntryDeleting, d, 0, true
		}
	case 'a':
		if d, idx, matched := parseArtifactName(name, "a-"); matched {
			return repoEntryArtifact, d, idx, true
		}
	case 'm':
		if d, idx, matched := parseArtifactName(name, "m-"); matched {
			return repoEntryRecipe, d, idx, true
		}
	case 'k':
		if d, matched := parseDigestName(name, "k-"); matched {
			return repoEntryChunk, d, 0, true
		}
	case 'r':
		if d, isTemp, matched := parsePrefixDigestSuffix(name, "resume-", ".chk"); matched {
			if isTemp {
				return repoEntryResumeTemp, d, 0, true
			}
			return repoEntryResume, d, 0, true
		}
	case 'l':
		if d, idx, matched := parseArtifactName(name, "lb-"); matched {
			return repoEntryLiveDraft, d, idx, true
		}
	case 't':
		switch name[1] {
		case 'c':
			if d, matched := parseDigestName(name, "tc-"); matched {
				return repoEntryCertTemp, d, 0, true
			}
		case 'a':
			if d, idx, matched := parseArtifactName(name, "ta-"); matched {
				return repoEntryArtifactTemp, d, idx, true
			}
		case 'm':
			if d, idx, matched := parseArtifactName(name, "tm-"); matched {
				return repoEntryRecipeTemp, d, idx, true
			}
		case 'k':
			if d, matched := parseChunkTempName(name); matched {
				return repoEntryChunkTemp, d, 0, true
			}
		}
	}
	return repoEntryUnknown, digest, 0, false
}

func normalizeDedupChunkBytes(requested int) (int, error) {
	if requested == 0 {
		return DefaultDedupChunkBytes, nil
	}
	if requested < MinDedupChunkBytes || requested > MaxDedupChunkBytes {
		return 0, ErrBound
	}
	return requested, nil
}
