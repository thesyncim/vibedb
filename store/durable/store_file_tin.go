package durable

import (
	"bytes"
	"sync"
	"sync/atomic"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/internal/tin"
	"github.com/thesyncim/vibedb/store"
	vibejson "github.com/thesyncim/vibejson"
)

// Generation-pinned full-text builds for durable tables.
//
// A tin build scans one snapshot generation once and indexes every declared
// tin path, so one scan serves every definition and every execution against
// that generation. Pinning the build to the generation makes reads
// unconditionally sound — the index and the documents it describes can never
// skew — at the price of a rebuild scan when the table changes between
// queries. Writes need no hooks at all: a write publishes a new generation,
// and the next query builds for it.
//
// DocIDs are dense per-build ordinals; the build carries the ordinal-to-key
// table beside the indexes so hits resolve without touching the snapshot.
// Builds are immutable after publication. A snapshot exposes exactly one
// build, pinned from its first full-text resolution until it closes
// (store_file_tin_ref.go); a TinBuild handle refuses every call after that.

// maxDurableTinCacheGenerations bounds generation-pinned tin builds retained
// by a table. A snapshot holds its own build reference, so eviction
// never invalidates a live reader.
const maxDurableTinCacheGenerations = 4

// tinDefSpec is one compiled tin declaration pinned to a snapshot build.
type tinDefSpec struct {
	name    string
	path    string
	pointer vibejson.CompiledPointer
}

// tinSnapshotBuild is one generation's full-text content: per-name indexes,
// the shared ordinal-to-key table, and the ordinal-to-stable-slot map that
// prunes file scans to candidate masks. slots is nil when the build cannot
// prune; probes then decline to the full scan.
//
// When leafRefs is non-nil, the build also records the immutable per-bucket
// leaf PageRefs and key sets at its generation so later generations can
// maintain postings incrementally by diffing only changed leaves.
//
// A build is backed one of three ways: heap indexes (a full scan or a heap
// derivation), sidecar readers (opened from disk), or layered views (a
// derivation over a sidecar base: postings on disk, a small delta, and one
// tombstone set dead shared by every index of the build). Disk-backed
// builds never hydrate on the query or derivation path.
// tinStreamSection locates one embedded "tinF" section inside a build's base
// file so saving a clean reader-only build can copy its raw bytes directly
// without decoding and re-encoding every term's postings.
type tinStreamSection struct {
	off    int64
	length int64
}

// tinOrdinalDeleted marks a key in deltaKeyToOrdinal that existed in
// baseKeyToOrdinal and was deleted in a derived generation.
const tinOrdinalDeleted = ^uint64(0)

// tinLeafRefDelta records one bucket's leaf PageRef override (or deletion)
// in a derived generation's deltaLeafRefs overlay.
type tinLeafRefDelta struct {
	ref     storeio.PageRef
	deleted bool
}

type tinIndexEntry struct {
	name  string
	index *tin.Index
}

type tinPathSlot struct {
	index   *tin.Index
	reader  *tin.SealedReader
	section tinStreamSection
	hasSec  bool
	layer   *tin.Layered
}

func buildTinPathIndex(paths []tinDefSpec) *bytemap.Table[uint32] {
	if len(paths) == 0 {
		return nil
	}
	idx := bytemap.NewTable[uint32](len(paths))
	for i, p := range paths {
		idx.PutString(p.name, uint32(i))
	}
	return idx
}

type tinSnapshotBuild struct {
	generation   uint64
	pathIndex    *bytemap.Table[uint32]
	pathSlots    []tinPathSlot
	indexCount   int
	readerCount  int
	sectionCount int
	layerCount   int
	indexesRCU   atomic.Pointer[[]tinIndexEntry]
	dead         *tin.Tombstones
	// baseEpoch orders the on-disk base the build reads by the generation
	// that base represents (tinBaseEpoch; 0 for heap builds), whatever
	// order sidecar loads, save installs, and compaction installs finish
	// in: derivations prefer the newest base.
	baseEpoch     uint64
	materializeMu sync.Mutex
	// keys is the immutable base ordinal-to-key slab (shared COW across
	// derived generations); keyOverrides holds tombstoned base ordinals
	// and keyAppended holds newly appended ordinals >= keys.len().
	keys         tinKeySlab
	keyOverrides map[uint64]struct{}
	keyAppended  tinKeySlab
	slots        *tinSlotMap
	paths        []tinDefSpec
	// baseKeyToOrdinal, leafRefs, and baseBucketKeys are immutable base maps
	// shared read-only (COW) across derived generations; their delta* overlays
	// hold sparse O(delta) per-derivation modifications and tombstones.
	baseKeyToOrdinal  *bytemap.Table[uint64]
	deltaKeyToOrdinal *bytemap.Table[uint64]
	leafRefs          map[storeio.BucketID]storeio.PageRef
	deltaLeafRefs     map[storeio.BucketID]tinLeafRefDelta
	leafRefCount      int
	baseBucketKeys    map[storeio.BucketID][][]byte
	deltaBucketKeys   map[storeio.BucketID][][]byte
	liveRows          int
	// sharesBase marks a no-leaf-change build: every field is its base's
	// content under a new generation stamp.
	sharesBase bool
	// lastUse is the table's use clock at the build's latest cache
	// hit, derivation, or insertion; eviction drops the smallest. Guarded
	// by the table's tinMu.
	lastUse uint64
	// refs counts the build's holders and base is the file its readers
	// read (nil for a heap build); the last holder releases the file
	// (store_file_tin_ref.go).
	refs tinRefs
	base *tinBaseFile
}

func tinTableLen(tbl *bytemap.Table[uint64]) int {
	if tbl == nil {
		return 0
	}
	return tbl.Len()
}

func (b *tinSnapshotBuild) ordinalOf(key []byte) (uint64, bool) {
	if b == nil {
		return 0, false
	}
	if b.deltaKeyToOrdinal != nil {
		if ord, ok := b.deltaKeyToOrdinal.Get(key); ok {
			if ord == tinOrdinalDeleted {
				return 0, false
			}
			return ord, true
		}
	}
	if b.baseKeyToOrdinal == nil {
		return 0, false
	}
	return b.baseKeyToOrdinal.Get(key)
}

func (b *tinSnapshotBuild) bucketKeysAt(bucket storeio.BucketID) [][]byte {
	if b == nil {
		return nil
	}
	if b.deltaBucketKeys != nil {
		if ks, ok := b.deltaBucketKeys[bucket]; ok {
			return ks
		}
	}
	return b.baseBucketKeys[bucket]
}

func (b *tinSnapshotBuild) numLeafRefs() int {
	if b == nil {
		return 0
	}
	if b.deltaLeafRefs != nil {
		return b.leafRefCount
	}
	return len(b.leafRefs)
}

func (b *tinSnapshotBuild) leafRefAt(bucket storeio.BucketID) (storeio.PageRef, bool) {
	if b == nil {
		return storeio.PageRef{}, false
	}
	if b.deltaLeafRefs != nil {
		if d, ok := b.deltaLeafRefs[bucket]; ok {
			if d.deleted {
				return storeio.PageRef{}, false
			}
			return d.ref, true
		}
	}
	ref, ok := b.leafRefs[bucket]
	return ref, ok
}

func (b *tinSnapshotBuild) forEachLeafRef(fn func(storeio.BucketID, storeio.PageRef)) {
	if b == nil || b.leafRefs == nil {
		return
	}
	for bucket, ref := range b.leafRefs {
		if b.deltaLeafRefs != nil {
			if d, ok := b.deltaLeafRefs[bucket]; ok {
				if !d.deleted {
					fn(bucket, d.ref)
				}
				continue
			}
		}
		fn(bucket, ref)
	}
	for bucket, d := range b.deltaLeafRefs {
		if d.deleted {
			continue
		}
		if _, inBase := b.leafRefs[bucket]; !inBase {
			fn(bucket, d.ref)
		}
	}
}

func (b *tinSnapshotBuild) numOrdinals() int {
	if b == nil {
		return 0
	}
	return b.keys.len() + b.keyAppended.len()
}

func (b *tinSnapshotBuild) keyAt(ord uint64) []byte {
	if b == nil {
		return nil
	}
	baseLen := uint64(b.keys.len())
	if ord < baseLen {
		if b.keyOverrides != nil {
			if _, tomb := b.keyOverrides[ord]; tomb {
				return nil
			}
		}
		return b.keys.at(int(ord))
	}
	idx := ord - baseLen
	if idx >= uint64(b.keyAppended.len()) {
		return nil
	}
	return b.keyAppended.at(int(idx))
}

func (b *tinSnapshotBuild) flattenKeys() tinKeySlab {
	if b == nil {
		return tinKeySlab{}
	}
	if len(b.keyOverrides) == 0 && b.keyAppended.len() == 0 {
		return b.keys
	}
	n := b.numOrdinals()
	out := makeTinKeySlab(n, len(b.keys.arena)+len(b.keyAppended.arena))
	for i := 0; i < n; i++ {
		out.appendKey(b.keyAt(uint64(i)))
	}
	out.seal()
	return out
}

func (b *tinSnapshotBuild) pathSlotIndex(name string) (int, bool) {
	if b == nil || b.pathIndex == nil {
		return 0, false
	}
	idx, ok := b.pathIndex.GetString(name)
	if !ok || int(idx) >= len(b.pathSlots) {
		return 0, false
	}
	return int(idx), true
}

func (b *tinSnapshotBuild) indexAt(name string) *tin.Index {
	if idx, ok := b.pathSlotIndex(name); ok {
		return b.pathSlots[idx].index
	}
	return nil
}

func (b *tinSnapshotBuild) readerSectionAt(name string) (tinStreamSection, bool) {
	if idx, ok := b.pathSlotIndex(name); ok && b.pathSlots[idx].hasSec {
		return b.pathSlots[idx].section, true
	}
	return tinStreamSection{}, false
}

func (b *tinSnapshotBuild) layerAt(name string) *tin.Layered {
	if idx, ok := b.pathSlotIndex(name); ok {
		return b.pathSlots[idx].layer
	}
	return nil
}

// diskBacked reports a build whose postings live on disk: derivations from
// it stay layered and never hydrate.
func (b *tinSnapshotBuild) diskBacked() bool {
	return b.readerCount > 0 || b.layerCount > 0
}

// ensureIndex returns the in-memory *tin.Index for name, lazily materializing
// it from the on-disk postings if the build is disk-backed and has not yet
// hydrated them into Go heap. Only the explicit *tin.Index API
// (TinIndex, TinIndexForPath) asks for it; queries and derivations read the
// disk-backed views directly.
func (b *tinSnapshotBuild) publishIndexesRCULocked() {
	if b.indexCount == 0 {
		return
	}
	entries := make([]tinIndexEntry, 0, b.indexCount)
	for i := range b.pathSlots {
		if ix := b.pathSlots[i].index; ix != nil && i < len(b.paths) {
			entries = append(entries, tinIndexEntry{name: b.paths[i].name, index: ix})
		}
	}
	b.indexesRCU.Store(&entries)
}

func (b *tinSnapshotBuild) ensureIndex(name string) (*tin.Index, error) {
	if b == nil {
		return nil, store.ErrIndexNotFound
	}
	if entries := b.indexesRCU.Load(); entries != nil {
		for _, e := range *entries {
			if e.name == name {
				return e.index, nil
			}
		}
	}
	idx, ok := b.pathSlotIndex(name)
	if !ok {
		return nil, store.ErrIndexNotFound
	}
	b.materializeMu.Lock()
	defer b.materializeMu.Unlock()
	slot := &b.pathSlots[idx]
	if slot.index != nil {
		b.publishIndexesRCULocked()
		return slot.index, nil
	}
	sr := slot.reader
	if l := slot.layer; l != nil {
		// A layered view hydrates through its merged stream: the same
		// documents under the same ordinals, materialized once. Skip the
		// full-buffer CRC scan since WriteLayeredStream just produced buf
		// in-process and MaterializeIndex verifies every block's payloadCRC.
		var buf bytes.Buffer
		if _, err := tin.WriteLayeredStream(l, nil, &buf); err != nil {
			return nil, err
		}
		merged, err := tin.OpenSealedAtWithOptions(
			bytes.NewReader(buf.Bytes()),
			int64(buf.Len()),
			tin.OpenSealedOptions{SkipFileCRC: true},
		)
		if err != nil {
			return nil, err
		}
		sr = merged
	}
	if sr == nil {
		return nil, store.ErrIndexNotFound
	}
	ix, err := sr.MaterializeIndex()
	if err != nil {
		return nil, err
	}
	slot.index = ix
	b.indexCount++
	b.publishIndexesRCULocked()
	return ix, nil
}
