package durable

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"io"
	"math"
	"os"
	"path/filepath"
	"sort"

	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/internal/tin"
	vibejson "github.com/thesyncim/vibejson"
)

// Durable streaming sidecar persistence for Tin full-text builds ("vdbT" v2).
//
// Each durable collection with tin declarations persists its latest build to
// `<collection-primary-path>.tin` via atomic write-temp + fsync + rename.
// The sidecar stores:
//   - A compact metadata header keyed by StoreID, generation, declared
//     (name, path) specs, ordinal keys/slots, per-bucket primary leaf
//     PageRefs, and an offset/length table for each declared index's embedded
//     "tinF" v2 streaming section, protected by a hardware-accelerated CRC32C.
//   - Immediately following the metadata CRC32C, one "tinF" v2 streaming
//     section per declared index (each protected by its own CRC32C).
//
// On reopen, openTinSnapshotBuild opens the sidecar *os.File, reads ONLY the
// metadata header, verifies its CRC32C, and opens each embedded "tinF" v2
// section via tin.OpenSealedAt(io.NewSectionReader(f, off, len), len):
//   - Zero posting bytes are hydrated into Go heap!
//   - Read-only TinSearch queries stream directly from disk via SealedReader
//     using Block-Max WAND over io.ReaderAt.
//   - If mutations occurred since the sidecar was saved (or a caller requests
//     an in-memory *tin.Index), SealedReader.MaterializeIndex() hydrates the
//     sealed index lazily on demand.
//   - Any missing, corrupt, truncated, or schema-mismatched sidecar fails
//     closed cleanly to a full RangeRaw scan.
const (
	tinSidecarSuffix  = ".tin"
	tinSidecarMagic   = "vdbT"
	tinSidecarVersion = 2
	tinSidecarPrefix  = 4 + 1 + 4 // magic(4) + version(1) + metaLen(4)
	tinSidecarCRCSize = 4
)

var tinSidecarCRCTable = crc32.MakeTable(crc32.Castagnoli)

func tinSidecarPath(primaryPath string) string {
	if primaryPath == "" {
		return ""
	}
	return primaryPath + tinSidecarSuffix
}

func tinLeafRefsMatchRouter(snap *Snapshot, leafRefs map[storeio.BucketID]storeio.PageRef) bool {
	if snap == nil || len(leafRefs) == 0 {
		return false
	}
	router := snap.primaryRouter
	generation := snap.Generation()
	if router == nil || router.Generation() != generation {
		return false
	}
	if router.Len() != len(leafRefs) {
		return false
	}
	for rank := 0; rank < router.Len(); rank++ {
		route, ok := router.RouteAtRank(rank)
		if !ok {
			return false
		}
		want, exists := leafRefs[route.Bucket]
		if !exists || want != route.Ref {
			return false
		}
	}
	return router.Generation() == generation
}

func (c *Collection) setTinSidecarPath(path string) {
	c.tinMu.Lock()
	c.tinSidecarPath = path
	c.tinMu.Unlock()
}

// closeTinSidecars closes any open streaming .tin sidecar file handle owned by
// the collection. Called during Collection.Close() after active snapshots have
// drained.
func (c *Collection) closeTinSidecars() error {
	if c == nil {
		return nil
	}
	c.tinMu.Lock()
	f := c.tinSidecarFile
	c.tinSidecarFile = nil
	c.tinBuilds = nil
	c.tinMu.Unlock()
	if f != nil {
		return f.Close()
	}
	return nil
}

func saveTinSnapshotBuild(path string, storeID [16]byte, build *tinSnapshotBuild) error {
	if path == "" || build == nil || build.leafRefs == nil || build.slots == nil || len(build.paths) == 0 {
		return nil
	}
	streamBufs := make([][]byte, len(build.paths))
	for i, p := range build.paths {
		ix, err := build.ensureIndex(p.name)
		if err != nil {
			return fmt.Errorf("vibedb: tin sidecar missing index %q: %w", p.name, err)
		}
		var buf bytes.Buffer
		if _, err := tin.WriteSealedStream(ix, &buf); err != nil {
			return fmt.Errorf("vibedb: tin sidecar write stream %q: %w", p.name, err)
		}
		streamBufs[i] = buf.Bytes()
	}

	meta, err := marshalTinSidecarMeta(storeID, build, streamBufs)
	if err != nil {
		return err
	}

	dir := filepath.Dir(path)
	tmp, err := os.CreateTemp(dir, ".tin-persist-*.tmp")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	cleanup := func() {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
	}
	if _, err := tmp.Write(meta); err != nil {
		cleanup()
		return err
	}
	for _, sb := range streamBufs {
		if _, err := tmp.Write(sb); err != nil {
			cleanup()
			return err
		}
	}
	if err := tmp.Sync(); err != nil {
		cleanup()
		return err
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpName)
		return err
	}
	if err := os.Rename(tmpName, path); err != nil {
		_ = os.Remove(tmpName)
		return err
	}
	return syncDir(dir)
}

func marshalTinSidecarMeta(storeID [16]byte, build *tinSnapshotBuild, streamBufs [][]byte) ([]byte, error) {
	out := make([]byte, 0, 256+len(build.keys)*32)
	out = append(out, tinSidecarMagic...)
	out = append(out, tinSidecarVersion)
	// Placeholder for metaLen (4 bytes at [5:9]), filled once metadata is complete.
	out = binary.LittleEndian.AppendUint32(out, 0)
	out = append(out, storeID[:]...)
	out = binary.LittleEndian.AppendUint64(out, build.generation)
	out = binary.LittleEndian.AppendUint32(out, uint32(build.liveRows))

	// Declared tin paths.
	out = binary.LittleEndian.AppendUint32(out, uint32(len(build.paths)))
	for _, p := range build.paths {
		out = binary.LittleEndian.AppendUint32(out, uint32(len(p.name)))
		out = append(out, p.name...)
		out = binary.LittleEndian.AppendUint32(out, uint32(len(p.path)))
		out = append(out, p.path...)
	}

	// Ordinal keys & slots (nil keys encode presence byte 0).
	out = binary.LittleEndian.AppendUint32(out, uint32(len(build.keys)))
	for i, k := range build.keys {
		if k == nil {
			out = append(out, 0)
			continue
		}
		out = append(out, 1)
		out = binary.LittleEndian.AppendUint32(out, uint32(len(k)))
		out = append(out, k...)
		slot := build.slots.slots[i]
		out = binary.LittleEndian.AppendUint32(out, slot.Chunk)
		out = append(out, slot.Bit)
	}

	// Leaf PageRefs + per-bucket key ordinals in deterministic BucketID order.
	buckets := make([]storeio.BucketID, 0, len(build.leafRefs))
	for b := range build.leafRefs {
		buckets = append(buckets, b)
	}
	sort.Slice(buckets, func(i, j int) bool { return buckets[i] < buckets[j] })
	out = binary.LittleEndian.AppendUint32(out, uint32(len(buckets)))
	for _, b := range buckets {
		ref := build.leafRefs[b]
		out = binary.LittleEndian.AppendUint32(out, uint32(b))
		out = binary.LittleEndian.AppendUint64(out, ref.Offset)
		out = binary.LittleEndian.AppendUint64(out, ref.LogicalID)
		out = binary.LittleEndian.AppendUint64(out, ref.Generation)
		out = binary.LittleEndian.AppendUint32(out, ref.Length)
		out = append(out, byte(ref.Kind))

		bKeys := build.bucketKeys[b]
		out = binary.LittleEndian.AppendUint32(out, uint32(len(bKeys)))
		for _, k := range bKeys {
			ord, ok := build.keyToOrdinal[string(k)]
			if !ok {
				return nil, fmt.Errorf("vibedb: tin sidecar missing ordinal for bucket key")
			}
			out = binary.LittleEndian.AppendUint64(out, ord)
		}
	}

	// Per-index embedded "tinF" stream offset + length table.
	// Streams start immediately after metaLen + 4-byte metaCRC.
	metaLen := uint64(len(out)) + uint64(len(streamBufs))*16
	if metaLen > math.MaxUint32 {
		return nil, fmt.Errorf("vibedb: tin sidecar metadata exceeds 4GiB")
	}
	streamOff := metaLen + tinSidecarCRCSize
	for _, sb := range streamBufs {
		out = binary.LittleEndian.AppendUint64(out, streamOff)
		out = binary.LittleEndian.AppendUint64(out, uint64(len(sb)))
		streamOff += uint64(len(sb))
	}

	binary.LittleEndian.PutUint32(out[5:9], uint32(len(out)))
	crc := crc32.Checksum(out, tinSidecarCRCTable)
	out = binary.LittleEndian.AppendUint32(out, crc)
	return out, nil
}

// openTinSnapshotBuild opens a streaming "vdbT" v2 sidecar file without
// hydrating any posting lists into Go heap. The caller owns the returned
// *os.File and must close it when no longer referenced (e.g. Collection.Close).
func openTinSnapshotBuild(
	path string,
	expectedStoreID [16]byte,
	expectedPaths []tinDefSpec,
) (*tinSnapshotBuild, *os.File, error) {
	if path == "" || len(expectedPaths) == 0 {
		return nil, nil, fmt.Errorf("vibedb: tin sidecar unavailable")
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, nil, err
	}
	closeOnErr := func(e error) (*tinSnapshotBuild, *os.File, error) {
		_ = f.Close()
		return nil, nil, e
	}
	fi, err := f.Stat()
	if err != nil {
		return closeOnErr(err)
	}
	fileSize := fi.Size()
	if fileSize < tinSidecarPrefix+16+8+4+tinSidecarCRCSize {
		return closeOnErr(fmt.Errorf("vibedb: tin sidecar truncated"))
	}

	var prefix [tinSidecarPrefix]byte
	if _, err := f.ReadAt(prefix[:], 0); err != nil {
		return closeOnErr(err)
	}
	if string(prefix[0:4]) != tinSidecarMagic {
		return closeOnErr(fmt.Errorf("vibedb: tin sidecar bad magic"))
	}
	if prefix[4] != tinSidecarVersion {
		return closeOnErr(fmt.Errorf("vibedb: tin sidecar unsupported version %d", prefix[4]))
	}
	metaLen := uint64(binary.LittleEndian.Uint32(prefix[5:9]))
	if metaLen < tinSidecarPrefix+16+8+4 || metaLen+tinSidecarCRCSize > uint64(fileSize) || metaLen+tinSidecarCRCSize > uint64(math.MaxInt) {
		return closeOnErr(fmt.Errorf("vibedb: tin sidecar bad metadata length %d", metaLen))
	}

	metaBuf := make([]byte, metaLen+tinSidecarCRCSize)
	if _, err := f.ReadAt(metaBuf, 0); err != nil {
		return closeOnErr(err)
	}
	payload := metaBuf[:metaLen]
	wantCRC := binary.LittleEndian.Uint32(metaBuf[metaLen:])
	if gotCRC := crc32.Checksum(payload, tinSidecarCRCTable); gotCRC != wantCRC {
		return closeOnErr(fmt.Errorf("vibedb: tin sidecar crc32c mismatch"))
	}

	r := &tinSidecarReader{b: payload[tinSidecarPrefix:]}
	storeIDBytes := r.bytes(16)
	if r.err != nil || string(storeIDBytes) != string(expectedStoreID[:]) {
		return closeOnErr(fmt.Errorf("vibedb: tin sidecar storeID mismatch"))
	}
	generation := r.u64()
	liveRowsU32 := r.u32()

	nPaths := int(r.u32())
	if r.err != nil || nPaths != len(expectedPaths) {
		return closeOnErr(fmt.Errorf("vibedb: tin sidecar path count mismatch"))
	}
	paths := make([]tinDefSpec, nPaths)
	for i := 0; i < nPaths; i++ {
		nLen := int(r.u32())
		if r.err != nil || nLen < 0 || nLen > len(r.b) {
			return closeOnErr(fmt.Errorf("vibedb: tin sidecar bad name len"))
		}
		name := string(r.bytes(nLen))
		pLen := int(r.u32())
		if r.err != nil || pLen < 0 || pLen > len(r.b) {
			return closeOnErr(fmt.Errorf("vibedb: tin sidecar bad path len"))
		}
		pStr := string(r.bytes(pLen))
		if name != expectedPaths[i].name || pStr != expectedPaths[i].path {
			return closeOnErr(fmt.Errorf("vibedb: tin sidecar declaration mismatch"))
		}
		ptr, err := vibejson.CompilePointer(pStr)
		if err != nil {
			return closeOnErr(err)
		}
		paths[i] = tinDefSpec{name: name, path: pStr, pointer: ptr}
	}

	nKeys := int(r.u32())
	if r.err != nil || nKeys < 0 || nKeys > len(r.b) {
		return closeOnErr(fmt.Errorf("vibedb: tin sidecar bad key count %d", nKeys))
	}
	if uint64(liveRowsU32) > uint64(nKeys) {
		return closeOnErr(fmt.Errorf("vibedb: tin sidecar bad liveRows %d > nKeys %d", liveRowsU32, nKeys))
	}
	liveRows := int(liveRowsU32)
	keys := make([][]byte, nKeys)
	slots := make([]TinSlotHit, nKeys)
	keyToOrdinal := make(map[string]uint64, liveRows)
	liveCount := 0
	for i := 0; i < nKeys; i++ {
		present := r.byte()
		if r.err != nil {
			return closeOnErr(r.err)
		}
		if present == 0 {
			continue
		}
		if present != 1 {
			return closeOnErr(fmt.Errorf("vibedb: tin sidecar bad presence flag %d", present))
		}
		kLen := int(r.u32())
		if r.err != nil || kLen < 0 || kLen > len(r.b) {
			return closeOnErr(fmt.Errorf("vibedb: tin sidecar bad key len"))
		}
		k := append([]byte(nil), r.bytes(kLen)...)
		chunk := r.u32()
		bit := r.byte()
		if r.err != nil {
			return closeOnErr(r.err)
		}
		keys[i] = k
		slots[i] = TinSlotHit{Chunk: chunk, Bit: bit}
		keyToOrdinal[string(k)] = uint64(i)
		liveCount++
	}
	if liveCount != liveRows {
		return closeOnErr(fmt.Errorf("vibedb: tin sidecar liveRows mismatch %d != %d", liveCount, liveRows))
	}

	nBuckets := int(r.u32())
	if r.err != nil || nBuckets < 0 || nBuckets > len(r.b)/37 {
		return closeOnErr(fmt.Errorf("vibedb: tin sidecar bad bucket count %d", nBuckets))
	}
	leafRefs := make(map[storeio.BucketID]storeio.PageRef, nBuckets)
	bucketKeys := make(map[storeio.BucketID][][]byte, nBuckets)
	for i := 0; i < nBuckets; i++ {
		b := storeio.BucketID(r.u32())
		ref := storeio.PageRef{
			Offset:     r.u64(),
			LogicalID:  r.u64(),
			Generation: r.u64(),
			Length:     r.u32(),
			Kind:       storeio.PageKind(r.byte()),
		}
		nBKeys := int(r.u32())
		if r.err != nil || nBKeys < 0 || nBKeys > len(r.b)/8 {
			return closeOnErr(fmt.Errorf("vibedb: tin sidecar bad bucket key count %d", nBKeys))
		}
		bKeys := make([][]byte, nBKeys)
		for j := 0; j < nBKeys; j++ {
			ord := r.u64()
			if r.err != nil || ord >= uint64(len(keys)) || keys[ord] == nil {
				return closeOnErr(fmt.Errorf("vibedb: tin sidecar bad bucket key ordinal %d", ord))
			}
			bKeys[j] = keys[ord]
		}
		leafRefs[b] = ref
		bucketKeys[b] = bKeys
	}

	minStreamOff := metaLen + tinSidecarCRCSize
	readers := make(map[string]*tin.SealedReader, len(paths))
	for _, p := range paths {
		sOff := r.u64()
		sLen := r.u64()
		if r.err != nil {
			return closeOnErr(r.err)
		}
		if sOff < minStreamOff || sOff > uint64(fileSize) || sLen > uint64(fileSize)-sOff || sLen > uint64(math.MaxInt64) {
			return closeOnErr(fmt.Errorf("vibedb: tin sidecar bad stream bounds for %q", p.name))
		}
		sec := io.NewSectionReader(f, int64(sOff), int64(sLen))
		sr, err := tin.OpenSealedAt(sec, int64(sLen))
		if err != nil {
			return closeOnErr(fmt.Errorf("vibedb: tin sidecar open stream %q: %w", p.name, err))
		}
		readers[p.name] = sr
	}
	if r.err != nil || len(r.b) != 0 {
		return closeOnErr(fmt.Errorf("vibedb: tin sidecar trailing metadata bytes"))
	}

	return &tinSnapshotBuild{
		generation:   generation,
		indexes:      make(map[string]*tin.Index, len(paths)),
		readers:      readers,
		keys:         keys,
		slots:        &tinSlotMap{slots: slots, rows: liveRows},
		paths:        paths,
		keyToOrdinal: keyToOrdinal,
		leafRefs:     leafRefs,
		bucketKeys:   bucketKeys,
		liveRows:     liveRows,
	}, f, nil
}

type tinSidecarReader struct {
	b   []byte
	err error
}

func (r *tinSidecarReader) bytes(n int) []byte {
	if r.err != nil {
		return nil
	}
	if len(r.b) < n {
		r.err = fmt.Errorf("vibedb: tin sidecar truncated")
		return nil
	}
	v := r.b[:n]
	r.b = r.b[n:]
	return v
}

func (r *tinSidecarReader) byte() byte {
	if v := r.bytes(1); v != nil {
		return v[0]
	}
	return 0
}

func (r *tinSidecarReader) u32() uint32 {
	if v := r.bytes(4); v != nil {
		return binary.LittleEndian.Uint32(v)
	}
	return 0
}

func (r *tinSidecarReader) u64() uint64 {
	if v := r.bytes(8); v != nil {
		return binary.LittleEndian.Uint64(v)
	}
	return 0
}
