package durable

import (
	"bufio"
	"encoding/binary"
	"fmt"
	"github.com/thesyncim/vibekit/crc32c"
	"github.com/thesyncim/vibekit/pageio"
	"hash/crc32"
	"io"
	"math"
	"os"
	"path/filepath"
	"slices"

	"github.com/thesyncim/vibedb/pkg/storeio"
	vibejson "github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibekit/bytemap"
	"github.com/thesyncim/vibetin/tin"
)

// Durable streaming sidecar persistence for Tin full-text builds ("vdbT").
//
// Each durable table with tin declarations persists its newest
// committer-durable build to `<table-primary-path>.tin` via atomic
// write-temp + fsync + rename, off the query path.
// The sidecar stores:
//   - A compact metadata header keyed by StoreID, generation, declared
//     (name, path) specs, ordinal keys/slots, per-bucket primary leaf
//     PageRefs, and an offset/length table for each declared index's embedded
//     "tinF" streaming section, protected by a hardware-accelerated CRC32C.
//   - Immediately following the metadata CRC32C, one "tinF" streaming
//     section per declared index (each protected by its own CRC32C).
//
// On reopen, openTinSnapshotBuild opens the sidecar *os.File, reads ONLY the
// metadata header, verifies its CRC32C, and opens each embedded "tinF"
// section via tin.OpenSealedAt(io.NewSectionReader(f, off, len), len):
//   - Zero posting bytes are hydrated into Go heap!
//   - Read-only TinSearch queries stream directly from disk via SealedReader
//     using Block-Max WAND over io.ReaderAt.
//   - If mutations occurred since the sidecar was saved (or a caller requests
//     an in-memory *tin.Index), SealedReader.MaterializeIndex() hydrates the
//     sealed index lazily on demand.
//   - Any missing, corrupt, truncated, or schema-mismatched sidecar fails
//     closed cleanly to a full RangeRaw scan.
//
// A sidecar is written only for committer-durable generations (see
// store_file_tin_saver.go): a generation a crash can lose is reissued on
// reopen, possibly with identical leaf PageRefs over different documents, and
// no load-time check could then tell its sidecar from a current one.
const (
	tinSidecarSuffix     = ".tin"
	tinSidecarTempSuffix = ".tmp"
	tinSidecarMagic      = "vdbT"
	tinSidecarVersion    = 1
	tinSidecarPrefix     = 4 + 1 + 4 // magic(4) + version(1) + metaLen(4)
	tinSidecarCRCSize    = 4
)

var tinSidecarCRCTable = crc32c.Table

func tinSidecarPath(primaryPath string) string {
	if primaryPath == "" {
		return ""
	}
	return primaryPath + tinSidecarSuffix
}

func (s *Snapshot) tinLeafRefsMatchRouter(leafRefs map[storeio.BucketID]storeio.PageRef) bool {
	if s == nil || len(leafRefs) == 0 {
		return false
	}
	router := s.primaryRouter
	generation := s.Generation()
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

// setTinSidecarPath names the table's sidecar and removes any scratch
// compaction base a crash left beside it: scratch bases are never trusted
// across a restart.
func (c *Table) setTinSidecarPath(path string) {
	removeTinCompactLeftovers(path)
	c.tinMu.Lock()
	c.tinSidecarPath = path
	c.tinMu.Unlock()
}

// closeTinSidecars drains the compactor and the saver, then releases the
// cache's build references, which closes every base file no snapshot still
// holds. Called during Table.Close() after active snapshots have
// drained and after the committer's final durable mark, so the drain can
// write the newest build that mark covers. A base file still open after that
// is a leaked reference: it is closed here and counted (tinBases.forced).
func (c *Table) closeTinSidecars() error {
	if c == nil {
		return nil
	}
	c.drainTinCompactor()
	c.drainTinSidecarSaver()
	c.tinMu.Lock()
	c.releaseTinCacheLocked()
	c.tinMu.Unlock()
	c.tinBases.closeLeaked()
	return nil
}

// tinSidecarSaveStage names the crash points of one sidecar save.
type tinSidecarSaveStage uint8

const (
	tinSidecarSaveWrite   tinSidecarSaveStage = iota // temp created, nothing written
	tinSidecarSaveSync                               // temp written, not synced
	tinSidecarSaveRename                             // temp synced, not renamed
	tinSidecarSaveRenamed                            // renamed, directory not synced
)

// tinSidecarSaveHook observes each save stage for crash and blocking tests.
// Production leaves it nil.
var tinSidecarSaveHook func(stage tinSidecarSaveStage)

// tinSidecarWriteBuffer bounds the save's write staging; sections stream
// through it, so peak heap is the metadata, one term's encoded blocks, and the
// stream's term directory, never the postings.
const tinSidecarWriteBuffer = 64 << 10

// tinOrdinalRemap wraps a dense-rank ordinal remap table with bounds checking
// so a corrupt tinF docID outside [0, len(remap)) latches a corruption error
// instead of panicking with index-out-of-range.
func tinOrdinalRemap(remap []uint64) (remapID func(tin.DocID) tin.DocID, errFn func() error) {
	var firstErr error
	remapID = func(id tin.DocID) tin.DocID {
		if uint64(id) >= uint64(len(remap)) {
			if firstErr == nil {
				firstErr = fmt.Errorf("vibedb: corrupt tin docID %d out of ordinal remap bounds %d", id, len(remap))
			}
			return 0
		}
		return tin.DocID(remap[id])
	}
	return remapID, func() error { return firstErr }
}

// saveTinSnapshotBuild writes build to path via a fixed temp name, fsync, and
// rename. The temp name is fixed so a crash leaves at most one stray temp per
// table, which the next save truncates. The metadata is written first
// with a zeroed stream table, the "tinF" sections stream behind it, and the
// table and metadata CRC are back-patched before the fsync; a crash at any
// point leaves either the previous sidecar or this complete one.
//
// A heap build writes its indexes. A layered build compacts: each index's
// stream is the streaming merge of its base minus dead plus its delta
// (tin.WriteLayeredStream, never a hydration), under a dense-rank ordinal
// remap that reclaims every dead or vacated ordinal, and the metadata's
// key table is written densely under the same remap. A reader build (a
// compaction's scratch base the saver adopted for its generation) streams
// each base unchanged through the same merge with nothing dead and no
// delta.
func saveTinSnapshotBuild(path string, storeID [16]byte, build *tinSnapshotBuild) error {
	if path == "" || build == nil || build.leafRefs == nil || build.slots == nil || len(build.paths) == 0 {
		return nil
	}
	var (
		remap   []uint64
		streams = make([]func(io.Writer) (int64, error), len(build.paths))
	)
	if build.layerCount == 0 && build.readerCount > 0 {
		rawCopyOK := build.base != nil && build.base.f != nil && build.sectionCount == len(build.paths)
		if rawCopyOK {
			for _, p := range build.paths {
				sec, ok := build.readerSectionAt(p.name)
				if !ok || sec.off < 0 || sec.length < 0 {
					rawCopyOK = false
					break
				}
			}
		}
		if rawCopyOK {
			baseFile := build.base.f
			for i, p := range build.paths {
				sec, _ := build.readerSectionAt(p.name)
				streams[i] = func(w io.Writer) (int64, error) {
					n, err := io.Copy(w, io.NewSectionReader(baseFile, sec.off, sec.length))
					if err != nil {
						return n, err
					}
					if n != sec.length {
						return n, io.ErrUnexpectedEOF
					}
					return n, nil
				}
			}
		} else {
			pathSlots := make([]tinPathSlot, len(build.pathSlots))
			layerCount := 0
			for i := range build.pathSlots {
				if sr := build.pathSlots[i].reader; sr != nil {
					pathSlots[i].layer = tin.NewLayered(sr)
					layerCount++
				}
			}
			build = build.cloneForGeneration(build.generation, build.paths, pathSlots, 0, false)
			build.readerCount = 0
			build.sectionCount = 0
			build.layerCount = layerCount
			build.dead = nil
		}
	}
	if build.layerCount > 0 {
		nOrds := build.numOrdinals()
		if nOrds != build.liveRows {
			remap = make([]uint64, nOrds)
			rank := uint64(0)
			for ord := 0; ord < nOrds; ord++ {
				if build.keyAt(uint64(ord)) != nil {
					remap[ord] = rank
					rank++
				}
			}
		}
		for i, p := range build.paths {
			l := build.layerAt(p.name)
			if l == nil {
				return fmt.Errorf("vibedb: tin sidecar index %q has no layered view", p.name)
			}
			streams[i] = func(w io.Writer) (int64, error) {
				var (
					remapID  func(tin.DocID) tin.DocID
					remapErr func() error
				)
				if remap != nil {
					remapID, remapErr = tinOrdinalRemap(remap)
				}
				n, err := tin.WriteLayeredStream(l, remapID, w)
				if remapErr != nil {
					if rerr := remapErr(); rerr != nil {
						return n, rerr
					}
				}
				return n, err
			}
		}
	} else if build.readerCount == 0 {
		build.materializeMu.Lock()
		for i, p := range build.paths {
			if ix := build.indexAt(p.name); ix != nil {
				streams[i] = func(w io.Writer) (int64, error) { return tin.WriteSealedStream(ix, w) }
			}
		}
		build.materializeMu.Unlock()
		for i, s := range streams {
			if s == nil {
				return fmt.Errorf("vibedb: tin sidecar index %q is not heap-resident", build.paths[i].name)
			}
		}
	}

	meta, err := marshalTinSidecarMeta(storeID, build, remap)
	if err != nil {
		return err
	}

	dir := filepath.Dir(path)
	tmpName := path + tinSidecarTempSuffix
	tmp, err := os.OpenFile(tmpName, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	cleanup := func(err error) error {
		_ = tmp.Close()
		_ = os.Remove(tmpName)
		return err
	}
	if tinSidecarSaveHook != nil {
		tinSidecarSaveHook(tinSidecarSaveWrite)
	}
	w := bufio.NewWriterSize(tmp, tinSidecarWriteBuffer)
	if _, err := w.Write(meta); err != nil {
		return cleanup(err)
	}
	// The stream table is the last len(streams)*16 bytes before the CRC.
	tableOff := len(meta) - tinSidecarCRCSize - len(streams)*16
	streamOff := uint64(len(meta))
	for i, write := range streams {
		n, err := write(w)
		if err != nil {
			return cleanup(fmt.Errorf("vibedb: tin sidecar write stream %q: %w", build.paths[i].name, err))
		}
		at := tableOff + i*16
		binary.LittleEndian.PutUint64(meta[at:], streamOff)
		binary.LittleEndian.PutUint64(meta[at+8:], uint64(n))
		streamOff += uint64(n)
	}
	if err := w.Flush(); err != nil {
		return cleanup(err)
	}
	crcAt := len(meta) - tinSidecarCRCSize
	binary.LittleEndian.PutUint32(meta[crcAt:], crc32.Checksum(meta[:crcAt], tinSidecarCRCTable))
	if _, err := tmp.WriteAt(meta[tableOff:], int64(tableOff)); err != nil {
		return cleanup(err)
	}
	if tinSidecarSaveHook != nil {
		tinSidecarSaveHook(tinSidecarSaveSync)
	}
	if err := pageio.DataSync(tmp); err != nil {
		return cleanup(err)
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpName)
		return err
	}
	if tinSidecarSaveHook != nil {
		tinSidecarSaveHook(tinSidecarSaveRename)
	}
	if err := replaceTinSidecar(tmpName, path); err != nil {
		_ = os.Remove(tmpName)
		return err
	}
	if tinSidecarSaveHook != nil {
		tinSidecarSaveHook(tinSidecarSaveRenamed)
	}
	return syncDir(dir)
}

// marshalTinSidecarMeta encodes the metadata header with a zeroed stream
// table and CRC; the save back-patches both once the sections are written.
// remap, when non-nil, is the dense rank of every live ordinal: the key
// table is written without holes and bucket ordinals through it, matching
// the remapped streams.
func marshalTinSidecarMeta(storeID [16]byte, build *tinSnapshotBuild, remap []uint64) ([]byte, error) {
	out := make([]byte, 0, 256+build.numOrdinals()*32)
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

	// Ordinal keys & slots (nil keys encode presence byte 0; a remapped
	// table has none).
	nOrds := build.numOrdinals()
	nKeys := nOrds
	if remap != nil {
		nKeys = build.liveRows
	}
	out = binary.LittleEndian.AppendUint32(out, uint32(nKeys))
	for i := 0; i < nOrds; i++ {
		k := build.keyAt(uint64(i))
		if k == nil {
			if remap == nil {
				out = append(out, 0)
			}
			continue
		}
		out = append(out, 1)
		out = binary.LittleEndian.AppendUint32(out, uint32(len(k)))
		out = append(out, k...)
		slot, _ := build.slots.slotAt(uint64(i))
		out = binary.LittleEndian.AppendUint32(out, slot.Chunk)
		out = append(out, slot.Bit)
	}

	// Leaf PageRefs + per-bucket key ordinals in deterministic BucketID order.
	buckets := make([]storeio.BucketID, 0, build.numLeafRefs())
	build.forEachLeafRef(func(b storeio.BucketID, _ storeio.PageRef) {
		buckets = append(buckets, b)
	})
	slices.Sort(buckets)
	out = binary.LittleEndian.AppendUint32(out, uint32(len(buckets)))
	for _, b := range buckets {
		ref, _ := build.leafRefAt(b)
		out = binary.LittleEndian.AppendUint32(out, uint32(b))
		out = binary.LittleEndian.AppendUint64(out, ref.Offset)
		out = binary.LittleEndian.AppendUint64(out, ref.LogicalID)
		out = binary.LittleEndian.AppendUint64(out, ref.Generation)
		out = binary.LittleEndian.AppendUint32(out, ref.Length)
		out = append(out, byte(ref.Kind))

		bKeys := build.bucketKeysAt(b)
		out = binary.LittleEndian.AppendUint32(out, uint32(len(bKeys)))
		for _, k := range bKeys {
			ord, ok := build.ordinalOf(k)
			if !ok {
				return nil, fmt.Errorf("vibedb: tin sidecar missing ordinal for bucket key")
			}
			if remap != nil {
				if ord >= uint64(len(remap)) {
					return nil, fmt.Errorf("vibedb: corrupt tin bucket ordinal %d out of remap bounds %d", ord, len(remap))
				}
				ord = remap[ord]
			}
			out = binary.LittleEndian.AppendUint64(out, ord)
		}
	}

	// Per-index embedded "tinF" stream offset + length table, zeroed here.
	// Streams start immediately after metaLen + 4-byte metaCRC.
	metaLen := uint64(len(out)) + uint64(len(build.paths))*16
	if metaLen > math.MaxUint32 {
		return nil, fmt.Errorf("vibedb: tin sidecar metadata exceeds 4GiB")
	}
	tail := len(build.paths)*16 + tinSidecarCRCSize
	baseLen := len(out)
	out = slices.Grow(out, tail)[:baseLen+tail]
	clear(out[baseLen:])
	binary.LittleEndian.PutUint32(out[5:9], uint32(metaLen))
	return out, nil
}

// openTinBase opens the sidecar at path as a reader build that owns its
// file: the build's last release closes it. All embedded "tinF" streams are
// verified with a full-file CRC32C scan (cold-start / untrusted on-disk open).
func (c *Table) openTinBase(
	path string,
	expectedStoreID [16]byte,
	expectedPaths []tinDefSpec,
) (*tinSnapshotBuild, error) {
	return c.openTinBaseWithOptions(path, expectedStoreID, expectedPaths, tin.OpenSealedOptions{})
}

// openTinBaseWithOptions opens the sidecar at path as a reader build with
// explicit SealedReader open options. Callers must only set SkipFileCRC when
// reopening a sidecar freshly streamed and fsynced in-process; sidecar
// metadata CRC32C, StoreID, generation, and declared path validation always
// remain active.
func (c *Table) openTinBaseWithOptions(
	path string,
	expectedStoreID [16]byte,
	expectedPaths []tinDefSpec,
	opts tin.OpenSealedOptions,
) (*tinSnapshotBuild, error) {
	build, f, err := openTinSnapshotBuildWithOptions(path, expectedStoreID, expectedPaths, opts)
	if err != nil {
		return nil, err
	}
	return build.seal(c.tinBases.adopt(f, "")), nil
}

// openTinSnapshotBuildWithOptions opens a streaming "vdbT" sidecar file with
// explicit SealedReader open options. Sidecar metadata CRC32C, StoreID,
// generation, path specs, ordinal tables, and stream bounds are always
// verified regardless of opts.
func openTinSnapshotBuildWithOptions(
	path string,
	expectedStoreID [16]byte,
	expectedPaths []tinDefSpec,
	opts tin.OpenSealedOptions,
) (*tinSnapshotBuild, *os.File, error) {
	if path == "" || len(expectedPaths) == 0 {
		return nil, nil, fmt.Errorf("vibedb: tin sidecar unavailable")
	}
	f, err := openTinBaseFile(path)
	if err != nil {
		return nil, nil, err
	}
	var keyToOrdinal *bytemap.Table[uint64]
	closeOnErr := func(e error) (*tinSnapshotBuild, *os.File, error) {
		if keyToOrdinal != nil {
			_ = keyToOrdinal.Close()
			keyToOrdinal = nil
		}
		_ = f.Close()
		return nil, nil, e
	}
	fi, err := f.Stat()
	if err != nil {
		return closeOnErr(err)
	}
	fileSize := fi.Size()
	payload, metaLen, err := readTinSidecarMetadata(f, fileSize)
	if err != nil {
		return closeOnErr(err)
	}
	r := &tinSidecarReader{b: payload[tinSidecarPrefix:]}
	storeIDBytes := r.bytes(16)
	if r.err != nil || string(storeIDBytes) != string(expectedStoreID[:]) {
		return closeOnErr(fmt.Errorf("vibedb: tin sidecar storeID mismatch"))
	}
	generation := r.u64()
	liveRowsU32 := r.u32()

	paths, err := decodeTinSidecarPaths(r, expectedPaths)
	if err != nil {
		return closeOnErr(err)
	}
	keys, slots, keyToOrdinal, liveRows, err := decodeTinSidecarKeys(r, liveRowsU32)
	if err != nil {
		return closeOnErr(err)
	}
	leafRefs, bucketKeys, err := decodeTinSidecarBuckets(r, keys, liveRows)
	if err != nil {
		return closeOnErr(err)
	}
	pathSlots, err := openTinSidecarStreams(f, r, paths, metaLen+tinSidecarCRCSize, fileSize, opts)
	if err != nil {
		return closeOnErr(err)
	}
	if r.err != nil || len(r.b) != 0 {
		return closeOnErr(fmt.Errorf("vibedb: tin sidecar trailing metadata bytes"))
	}

	return &tinSnapshotBuild{
		generation:       generation,
		pathIndex:        buildTinPathIndex(paths),
		pathSlots:        pathSlots,
		readerCount:      len(paths),
		sectionCount:     len(paths),
		keys:             keys,
		slots:            &tinSlotMap{slots: slots, rows: liveRows},
		paths:            paths,
		baseKeyToOrdinal: keyToOrdinal,
		leafRefs:         leafRefs,
		leafRefCount:     len(leafRefs),
		baseBucketKeys:   bucketKeys,
		liveRows:         liveRows,
	}, f, nil
}

func readTinSidecarMetadata(f *os.File, fileSize int64) ([]byte, uint64, error) {
	if fileSize < tinSidecarPrefix+16+8+4+tinSidecarCRCSize {
		return nil, 0, fmt.Errorf("vibedb: tin sidecar truncated")
	}
	var prefix [tinSidecarPrefix]byte
	if _, err := f.ReadAt(prefix[:], 0); err != nil {
		return nil, 0, err
	}
	if string(prefix[0:4]) != tinSidecarMagic {
		return nil, 0, fmt.Errorf("vibedb: tin sidecar bad magic")
	}
	if prefix[4] != tinSidecarVersion {
		return nil, 0, fmt.Errorf("vibedb: tin sidecar unsupported version %d", prefix[4])
	}
	metaLen := uint64(binary.LittleEndian.Uint32(prefix[5:9]))
	if metaLen < tinSidecarPrefix+16+8+4 || metaLen+tinSidecarCRCSize > uint64(fileSize) || metaLen+tinSidecarCRCSize > uint64(math.MaxInt) {
		return nil, 0, fmt.Errorf("vibedb: tin sidecar bad metadata length %d", metaLen)
	}
	metaBuf := make([]byte, metaLen+tinSidecarCRCSize)
	if _, err := f.ReadAt(metaBuf, 0); err != nil {
		return nil, 0, err
	}
	payload := metaBuf[:metaLen]
	wantCRC := binary.LittleEndian.Uint32(metaBuf[metaLen:])
	if gotCRC := crc32.Checksum(payload, tinSidecarCRCTable); gotCRC != wantCRC {
		return nil, 0, fmt.Errorf("vibedb: tin sidecar crc32c mismatch")
	}
	return payload, metaLen, nil
}

func decodeTinSidecarPaths(r *tinSidecarReader, expectedPaths []tinDefSpec) ([]tinDefSpec, error) {
	nPaths := int(r.u32())
	if r.err != nil || nPaths != len(expectedPaths) {
		return nil, fmt.Errorf("vibedb: tin sidecar path count mismatch")
	}
	paths := make([]tinDefSpec, nPaths)
	for i := 0; i < nPaths; i++ {
		nLen := int(r.u32())
		if r.err != nil || nLen < 0 || nLen > len(r.b) {
			return nil, fmt.Errorf("vibedb: tin sidecar bad name len")
		}
		name := string(r.bytes(nLen))
		pLen := int(r.u32())
		if r.err != nil || pLen < 0 || pLen > len(r.b) {
			return nil, fmt.Errorf("vibedb: tin sidecar bad path len")
		}
		pStr := string(r.bytes(pLen))
		if name != expectedPaths[i].name || pStr != expectedPaths[i].path {
			return nil, fmt.Errorf("vibedb: tin sidecar declaration mismatch")
		}
		ptr, err := vibejson.CompilePointer(pStr)
		if err != nil {
			return nil, err
		}
		paths[i] = tinDefSpec{name: name, path: pStr, pointer: ptr}
	}
	return paths, nil
}

func decodeTinSidecarKeys(
	r *tinSidecarReader,
	liveRowsU32 uint32,
) (tinKeySlab, []TinSlotHit, *bytemap.Table[uint64], int, error) {
	nKeys := int(r.u32())
	if r.err != nil || nKeys < 0 || nKeys > len(r.b) {
		return tinKeySlab{}, nil, nil, 0, fmt.Errorf("vibedb: tin sidecar bad key count %d", nKeys)
	}
	if uint64(liveRowsU32) > uint64(nKeys) {
		return tinKeySlab{}, nil, nil, 0, fmt.Errorf("vibedb: tin sidecar bad liveRows %d > nKeys %d", liveRowsU32, nKeys)
	}
	liveRows := int(liveRowsU32)
	// Pre-scan the key table to size one contiguous arena so opening a sidecar
	// performs O(1) key-byte allocations instead of one heap slice per row.
	scan := *r
	totalKeyBytes := 0
	for i := 0; i < nKeys; i++ {
		present := scan.byte()
		if scan.err != nil {
			return tinKeySlab{}, nil, nil, 0, scan.err
		}
		if present == 0 {
			continue
		}
		if present != 1 {
			return tinKeySlab{}, nil, nil, 0, fmt.Errorf("vibedb: tin sidecar bad presence flag %d", present)
		}
		kLen := int(scan.u32())
		if scan.err != nil || kLen < 0 || kLen > len(scan.b) {
			return tinKeySlab{}, nil, nil, 0, fmt.Errorf("vibedb: tin sidecar bad key len")
		}
		scan.bytes(kLen)
		scan.bytes(5) // chunk(4) + bit(1)
		if scan.err != nil {
			return tinKeySlab{}, nil, nil, 0, scan.err
		}
		totalKeyBytes += kLen
	}
	keys := makeTinKeySlab(nKeys, totalKeyBytes)
	slots := make([]TinSlotHit, nKeys)
	keyToOrdinal := bytemap.NewTable[uint64](liveRows)
	liveCount := 0
	for i := 0; i < nKeys; i++ {
		present := r.byte()
		if r.err != nil {
			_ = keyToOrdinal.Close()
			return tinKeySlab{}, nil, nil, 0, r.err
		}
		if present == 0 {
			keys.appendNil()
			continue
		}
		kLen := int(r.u32())
		rawKey := r.bytes(kLen)
		chunk := r.u32()
		bit := r.byte()
		if r.err != nil {
			_ = keyToOrdinal.Close()
			return tinKeySlab{}, nil, nil, 0, r.err
		}
		keys.appendKey(rawKey)
		slots[i] = TinSlotHit{Chunk: chunk, Bit: bit}
		keyToOrdinal.Put(keys.at(i), uint64(i))
		liveCount++
	}
	if liveCount != liveRows {
		_ = keyToOrdinal.Close()
		return tinKeySlab{}, nil, nil, 0, fmt.Errorf("vibedb: tin sidecar liveRows mismatch %d != %d", liveCount, liveRows)
	}
	return keys, slots, keyToOrdinal, liveRows, nil
}

func decodeTinSidecarBuckets(
	r *tinSidecarReader,
	keys tinKeySlab,
	liveRows int,
) (map[storeio.BucketID]storeio.PageRef, map[storeio.BucketID][][]byte, error) {
	nBuckets := int(r.u32())
	if r.err != nil || nBuckets < 0 || nBuckets > len(r.b)/37 {
		return nil, nil, fmt.Errorf("vibedb: tin sidecar bad bucket count %d", nBuckets)
	}
	leafRefs := make(map[storeio.BucketID]storeio.PageRef, nBuckets)
	bucketKeys := make(map[storeio.BucketID][][]byte, nBuckets)
	bucketKeyBacking := make([][]byte, 0, liveRows)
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
			return nil, nil, fmt.Errorf("vibedb: tin sidecar bad bucket key count %d", nBKeys)
		}
		var bKeys [][]byte
		if nBKeys > 0 {
			if cap(bucketKeyBacking)-len(bucketKeyBacking) >= nBKeys {
				start := len(bucketKeyBacking)
				bucketKeyBacking = bucketKeyBacking[:start+nBKeys]
				bKeys = bucketKeyBacking[start : start+nBKeys : start+nBKeys]
			} else {
				bKeys = make([][]byte, nBKeys)
			}
		}
		for j := 0; j < nBKeys; j++ {
			ord := r.u64()
			if r.err != nil || ord >= uint64(keys.len()) {
				return nil, nil, fmt.Errorf("vibedb: tin sidecar bad bucket key ordinal %d", ord)
			}
			k := keys.at(int(ord))
			if k == nil {
				return nil, nil, fmt.Errorf("vibedb: tin sidecar bad bucket key ordinal %d", ord)
			}
			bKeys[j] = k
		}
		leafRefs[b] = ref
		bucketKeys[b] = bKeys
	}
	return leafRefs, bucketKeys, nil
}

func openTinSidecarStreams(
	f *os.File,
	r *tinSidecarReader,
	paths []tinDefSpec,
	minStreamOff uint64,
	fileSize int64,
	opts tin.OpenSealedOptions,
) ([]tinPathSlot, error) {
	pathSlots := make([]tinPathSlot, len(paths))
	for i, p := range paths {
		sOff := r.u64()
		sLen := r.u64()
		if r.err != nil {
			return nil, r.err
		}
		if sOff < minStreamOff || sOff > uint64(fileSize) || sLen > uint64(fileSize)-sOff || sLen > uint64(math.MaxInt64) {
			return nil, fmt.Errorf("vibedb: tin sidecar bad stream bounds for %q", p.name)
		}
		sec := io.NewSectionReader(f, int64(sOff), int64(sLen))
		sr, err := tin.OpenSealedAtWithOptions(sec, int64(sLen), opts)
		if err != nil {
			return nil, fmt.Errorf("vibedb: tin sidecar open stream %q: %w", p.name, err)
		}
		pathSlots[i] = tinPathSlot{
			reader:  sr,
			section: tinStreamSection{off: int64(sOff), length: int64(sLen)},
			hasSec:  true,
		}
	}
	return pathSlots, nil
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
