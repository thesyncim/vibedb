package compact

import (
	"encoding/binary"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"

	"github.com/thesyncim/vibedb/corpus/recfile"
)

const (
	// RemapSchemaTag is the VREC0001 schema tag of an ordinal remap file
	// ("ORDRMAP1" as a little-endian uint64).
	RemapSchemaTag uint64 = 0x3150414d5244524f

	// RemapRecordSize is the fixed record width of an ordinal remap file:
	// old ordinal (uint32), new ordinal (uint32), ExternalID (uint64), flags
	// (uint32), reserved (uint32, zero). Records are keyed and sorted by the
	// old ordinal. The last record is a trailer carrying the source ordinal
	// end in the old ordinal field and the entry count in the new ordinal
	// field.
	RemapRecordSize = 24

	remapFlagOldInBase uint32 = 1 << 0
	remapFlagTrailer   uint32 = 1 << 1

	// GraveyardSchemaTag is the VREC0001 schema tag of a graveyard file
	// ("GRAVEYD1" as a little-endian uint64): ascending 8-byte ExternalIDs.
	GraveyardSchemaTag uint64 = 0x3144594556415247

	remapSidecarPrefix = "VREC0001:ordinal-remap:v1"
)

// RemapEntry maps one live document across a base compaction.
type RemapEntry struct {
	// Old is the document's global ordinal before compaction.
	Old uint32
	// New is the document's ordinal in the compacted base.
	New uint32
	// ExternalID is the document's ExternalID (unchanged by compaction).
	ExternalID uint64
	// OldInBase reports whether Old addressed a base document (true) or a
	// delta document (false) of the source generation.
	OldInBase bool
}

// OrdinalRemap is the bijection between the live global ordinals of a source
// generation and the dense ordinals of the base compacted from it.
//
// The forward direction maps source (old) ordinals to compacted (new)
// ordinals. Inverse returns the same mapping viewed from the compacted side,
// so a delta built after the compaction can be moved back onto the source
// generation when that compaction is rolled back.
//
// An OrdinalRemap is immutable and safe for concurrent use.
type OrdinalRemap struct {
	fromGen, toGen uint64
	entries        []RemapEntry // ascending Old
	byNew          []uint32     // byNew[new] = index into entries
	oldEnd         uint32       // first source ordinal never assigned before compaction
	inverse        bool
}

// newOrdinalRemap validates entries (in any order) and builds the remap.
// oldEnd is the first ordinal above every ordinal the source generation ever
// assigned, to live or dead documents alike: the base range and every delta
// document of the compacted stack lie below it.
func newOrdinalRemap(fromGen, toGen uint64, entries []RemapEntry, oldEnd uint32) (*OrdinalRemap, error) {
	return newOrdinalRemapOwned(fromGen, toGen, slices.Clone(entries), oldEnd)
}

// newOrdinalRemapOwned validates sorted (in any order) and builds the remap,
// taking ownership of sorted to avoid duplicating the entry slice.
func newOrdinalRemapOwned(fromGen, toGen uint64, sorted []RemapEntry, oldEnd uint32) (*OrdinalRemap, error) {
	if uint64(len(sorted)) >= math.MaxUint32 {
		return nil, fmt.Errorf("%w: %d entries exceed the ordinal range", ErrCorruptRemap, len(sorted))
	}
	// Skip sorting when entries are already strictly ordered (the common ReadRemapFile path).
	alreadySorted := true
	for i := 1; i < len(sorted); i++ {
		if sorted[i-1].Old >= sorted[i].Old {
			alreadySorted = false
			break
		}
	}
	if !alreadySorted {
		slices.SortFunc(sorted, func(a, b RemapEntry) int {
			switch {
			case a.Old < b.Old:
				return -1
			case a.Old > b.Old:
				return 1
			}
			return 0
		})
	}
	n := len(sorted)
	byNew := make([]uint32, n)
	seenNew := make([]uint64, (n+63)>>6)
	for i, e := range sorted {
		if i > 0 && sorted[i-1].Old == e.Old {
			return nil, fmt.Errorf("%w: old ordinal %d appears twice", ErrCorruptRemap, e.Old)
		}
		if uint64(e.New) >= uint64(n) {
			return nil, fmt.Errorf("%w: new ordinal %d is out of range or repeated", ErrCorruptRemap, e.New)
		}
		wIdx := e.New >> 6
		bit := uint64(1) << (e.New & 63)
		if seenNew[wIdx]&bit != 0 {
			return nil, fmt.Errorf("%w: new ordinal %d is out of range or repeated", ErrCorruptRemap, e.New)
		}
		seenNew[wIdx] |= bit
		byNew[e.New] = uint32(i)
	}
	for newOrd := 1; newOrd < n; newOrd++ {
		if sorted[byNew[newOrd-1]].ExternalID >= sorted[byNew[newOrd]].ExternalID {
			return nil, fmt.Errorf("%w: new ordinals are not in strictly ascending external ID order at %d",
				ErrCorruptRemap, newOrd)
		}
	}
	if n > 0 && sorted[n-1].Old >= oldEnd {
		return nil, fmt.Errorf("%w: old ordinal %d is not below the source ordinal end %d",
			ErrCorruptRemap, sorted[n-1].Old, oldEnd)
	}
	return &OrdinalRemap{fromGen: fromGen, toGen: toGen, entries: sorted, byNew: byNew, oldEnd: oldEnd}, nil
}

// SourceOrdinalEnd returns the first ordinal above every ordinal the source
// generation assigned before the compaction.
func (r *OrdinalRemap) SourceOrdinalEnd() uint32 { return r.oldEnd }

// Len returns the number of live documents covered by the remap.
func (r *OrdinalRemap) Len() int {
	if r == nil {
		return 0
	}
	return len(r.entries)
}

// FromGeneration returns the generation whose ordinals Map and Shift accept.
func (r *OrdinalRemap) FromGeneration() uint64 {
	if r.inverse {
		return r.toGen
	}
	return r.fromGen
}

// ToGeneration returns the generation whose ordinals Map and Shift produce.
func (r *OrdinalRemap) ToGeneration() uint64 {
	if r.inverse {
		return r.fromGen
	}
	return r.toGen
}

// IsInverse reports whether r maps compacted ordinals back to source ordinals.
func (r *OrdinalRemap) IsInverse() bool { return r.inverse }

// Inverse returns the same bijection in the opposite direction. The receiver
// and the result share storage.
func (r *OrdinalRemap) Inverse() *OrdinalRemap {
	cp := *r
	cp.inverse = !r.inverse
	return &cp
}

// Entries returns a copy of the mapping in ascending source (old) ordinal
// order, always expressed in the forward direction.
func (r *OrdinalRemap) Entries() []RemapEntry { return slices.Clone(r.entries) }

func (r *OrdinalRemap) findOld(old uint32) (RemapEntry, bool) {
	i, ok := slices.BinarySearchFunc(r.entries, old, func(e RemapEntry, target uint32) int {
		switch {
		case e.Old < target:
			return -1
		case e.Old > target:
			return 1
		}
		return 0
	})
	if !ok {
		return RemapEntry{}, false
	}
	return r.entries[i], true
}

// Map translates the ordinal of a document that was live at compaction time.
// It returns the ordinal on the target side, the document's ExternalID, and
// whether the target ordinal addresses a base document there (always true in
// the forward direction; in the inverse direction it is false for a document
// that lived in a delta segment of the source generation).
func (r *OrdinalRemap) Map(ord uint32) (target uint32, extID uint64, targetInBase bool, ok bool) {
	if r == nil {
		return 0, 0, false, false
	}
	if r.inverse {
		if uint64(ord) >= uint64(len(r.byNew)) {
			return 0, 0, false, false
		}
		e := r.entries[r.byNew[ord]]
		return e.Old, e.ExternalID, e.OldInBase, true
	}
	e, found := r.findOld(ord)
	if !found {
		return 0, 0, false, false
	}
	return e.New, e.ExternalID, true, true
}

// LookupExternalID returns the entry for extID.
func (r *OrdinalRemap) LookupExternalID(extID uint64) (RemapEntry, bool) {
	if r == nil {
		return RemapEntry{}, false
	}
	i, ok := slices.BinarySearchFunc(r.byNew, extID, func(idx uint32, target uint64) int {
		switch e := r.entries[idx].ExternalID; {
		case e < target:
			return -1
		case e > target:
			return 1
		}
		return 0
	})
	if !ok {
		return RemapEntry{}, false
	}
	return r.entries[r.byNew[i]], true
}

// ends returns the first ordinal above every ordinal assigned before the
// compaction on the source side and on the target side of the current
// direction: the source ordinal end and the compacted base's document count.
func (r *OrdinalRemap) ends() (from, to uint32) {
	newEnd := uint32(len(r.entries))
	if r.inverse {
		return newEnd, r.oldEnd
	}
	return r.oldEnd, newEnd
}

// Shift translates the ordinal of a document that was created after the
// compaction input was pinned. Such ordinals lie at or above every ordinal
// assigned before the compaction on their own side, and keep their relative
// order and spacing above every such ordinal on the target side, so they can
// never collide with a base ordinal or with a document the compaction saw.
// It reports false for an ordinal below that range or when the result would
// overflow.
func (r *OrdinalRemap) Shift(ord uint32) (uint32, bool) {
	if r == nil {
		return 0, false
	}
	from, to := r.ends()
	if ord < from {
		return 0, false
	}
	shifted := uint64(to) + uint64(ord-from)
	if shifted > math.MaxUint32 {
		return 0, false
	}
	return uint32(shifted), true
}

// RemapSidecarSchemaTag returns the manifest sidecar schema tag describing a
// remap file between two generations.
func RemapSidecarSchemaTag(fromGen, toGen uint64) string {
	return remapSidecarPrefix + ":from=" + strconv.FormatUint(fromGen, 10) + ":to=" + strconv.FormatUint(toGen, 10)
}

// ParseRemapSidecarSchemaTag recovers the generations recorded by
// RemapSidecarSchemaTag.
func ParseRemapSidecarSchemaTag(tag string) (fromGen, toGen uint64, ok bool) {
	rest, found := strings.CutPrefix(tag, remapSidecarPrefix+":from=")
	if !found {
		return 0, 0, false
	}
	fromStr, toStr, found := strings.Cut(rest, ":to=")
	if !found {
		return 0, 0, false
	}
	fromGen, errFrom := strconv.ParseUint(fromStr, 10, 64)
	toGen, errTo := strconv.ParseUint(toStr, 10, 64)
	if errFrom != nil || errTo != nil || RemapSidecarSchemaTag(fromGen, toGen) != tag {
		return 0, 0, false
	}
	return fromGen, toGen, true
}

// WriteFile writes the remap as a VREC0001 record file keyed by old ordinal.
// The file content depends only on the mapping, never on its direction.
func (r *OrdinalRemap) WriteFile(path string) error {
	cfg := recfile.Config{
		RecordSize: RemapRecordSize,
		KeyOffset:  0,
		KeyLen:     4,
		SchemaTag:  RemapSchemaTag,
		Flags:      recfile.KeyOrderUint32LE,
	}
	return recfile.WriteFile(path, cfg, func(w *recfile.Writer) error {
		var rec [RemapRecordSize]byte
		for _, e := range r.entries {
			binary.LittleEndian.PutUint32(rec[0:4], e.Old)
			binary.LittleEndian.PutUint32(rec[4:8], e.New)
			binary.LittleEndian.PutUint64(rec[8:16], e.ExternalID)
			var flags uint32
			if e.OldInBase {
				flags |= remapFlagOldInBase
			}
			binary.LittleEndian.PutUint32(rec[16:20], flags)
			binary.LittleEndian.PutUint32(rec[20:24], 0)
			if err := w.Append(rec[:]); err != nil {
				return err
			}
		}
		// Trailer: its key (the source ordinal end) is above every entry key.
		rec = [RemapRecordSize]byte{}
		binary.LittleEndian.PutUint32(rec[0:4], r.oldEnd)
		binary.LittleEndian.PutUint32(rec[4:8], uint32(len(r.entries)))
		binary.LittleEndian.PutUint32(rec[16:20], remapFlagTrailer)
		return w.Append(rec[:])
	})
}

// ReadRemapFile opens a remap file written by WriteFile, verifies its checksum
// and that it is a bijection, and returns it in the forward direction from
// fromGen to toGen.
func ReadRemapFile(path string, fromGen, toGen uint64) (*OrdinalRemap, error) {
	rd, err := recfile.Open(path, recfile.WithExpectedSchemaTag(RemapSchemaTag))
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrCorruptRemap, err)
	}
	defer func() { _ = rd.Close() }()
	if rd.RecordSize() != RemapRecordSize {
		return nil, fmt.Errorf("%w: record size %d, want %d", ErrCorruptRemap, rd.RecordSize(), RemapRecordSize)
	}
	count := rd.Count()
	if count == 0 || count > math.MaxUint32 {
		return nil, fmt.Errorf("%w: %d records (a trailer record is required)", ErrCorruptRemap, count)
	}
	entries := make([]RemapEntry, 0, count-1)
	var (
		oldEnd  uint32
		stepErr error
		idx     uint64
	)
	if err := rd.WithFaultGuard(func() error {
		rd.ForEach(func(rec []byte) bool {
			i := idx
			idx++
			flags := binary.LittleEndian.Uint32(rec[16:20])
			if binary.LittleEndian.Uint32(rec[20:24]) != 0 {
				stepErr = fmt.Errorf("%w: record %d has non-zero reserved bytes", ErrCorruptRemap, i)
				return false
			}
			if i == count-1 {
				if flags != remapFlagTrailer || uint64(binary.LittleEndian.Uint32(rec[4:8])) != count-1 ||
					binary.LittleEndian.Uint64(rec[8:16]) != 0 {
					stepErr = fmt.Errorf("%w: missing or malformed trailer record", ErrCorruptRemap)
					return false
				}
				oldEnd = binary.LittleEndian.Uint32(rec[0:4])
				return false
			}
			if flags&^remapFlagOldInBase != 0 {
				stepErr = fmt.Errorf("%w: record %d has unknown flags", ErrCorruptRemap, i)
				return false
			}
			entries = append(entries, RemapEntry{
				Old:        binary.LittleEndian.Uint32(rec[0:4]),
				New:        binary.LittleEndian.Uint32(rec[4:8]),
				ExternalID: binary.LittleEndian.Uint64(rec[8:16]),
				OldInBase:  flags&remapFlagOldInBase != 0,
			})
			return true
		})
		if stepErr != nil {
			return stepErr
		}
		if idx != count {
			return fmt.Errorf("%w: record %d unreadable", ErrCorruptRemap, idx)
		}
		return nil
	}); err != nil {
		return nil, err
	}
	return newOrdinalRemapOwned(fromGen, toGen, entries, oldEnd)
}

// WriteGraveyardFile writes ascending, distinct ExternalIDs as a VREC0001
// record file keyed by the ID.
func WriteGraveyardFile(path string, ids []uint64) error {
	cfg := recfile.Config{
		RecordSize: 8,
		KeyOffset:  0,
		KeyLen:     8,
		SchemaTag:  GraveyardSchemaTag,
		Flags:      recfile.KeyOrderUint64LE,
	}
	return recfile.WriteFile(path, cfg, func(w *recfile.Writer) error {
		var rec [8]byte
		for _, id := range ids {
			binary.LittleEndian.PutUint64(rec[:], id)
			if err := w.Append(rec[:]); err != nil {
				return err
			}
		}
		return nil
	})
}

// ReadGraveyardFile reads a graveyard file written by WriteGraveyardFile.
func ReadGraveyardFile(path string) ([]uint64, error) {
	rd, err := recfile.Open(path, recfile.WithExpectedSchemaTag(GraveyardSchemaTag))
	if err != nil {
		return nil, err
	}
	defer func() { _ = rd.Close() }()
	if rd.RecordSize() != 8 {
		return nil, fmt.Errorf("%w: graveyard record size %d, want 8", recfile.ErrCorrupt, rd.RecordSize())
	}
	hdr := rd.Header()
	allowDup := hdr.AllowDuplicateKeys()
	keyOrder := hdr.KeyOrder()
	checkOrder := hdr.KeyLen == 8 && keyOrder == recfile.KeyOrderUint64LE
	ids := make([]uint64, 0, rd.Count())
	var (
		prev    uint64
		idx     uint64
		stepErr error
	)
	if err := rd.WithFaultGuard(func() error {
		rd.ForEach(func(rec []byte) bool {
			id := binary.LittleEndian.Uint64(rec)
			if checkOrder && idx > 0 {
				if allowDup {
					if id < prev {
						stepErr = fmt.Errorf("%w: record %d uint64 key %d < %d", recfile.ErrUnsortedKey, idx, id, prev)
						return false
					}
				} else if id <= prev {
					stepErr = fmt.Errorf("%w: record %d uint64 key %d <= %d", recfile.ErrUnsortedKey, idx, id, prev)
					return false
				}
			}
			prev = id
			idx++
			ids = append(ids, id)
			return true
		})
		if stepErr != nil {
			return stepErr
		}
		if idx != rd.Count() {
			return fmt.Errorf("%w: graveyard record %d unreadable", recfile.ErrCorrupt, idx)
		}
		return nil
	}); err != nil {
		return nil, err
	}
	if !checkOrder && rd.Count() >= 2 {
		if err := rd.VerifyOrder(); err != nil {
			return nil, err
		}
	}
	return ids, nil
}
