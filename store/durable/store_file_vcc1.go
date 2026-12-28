package durable

import (
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/storeio"
)

const (
	tableVCCMagic0 = 'T'
	tableVCCMagic1 = 'V'
	tableVCCMagic2 = 'C'
	tableVCCMagic3 = '1'
	tableVCCVer    = 1
	tableVCCHdrLen = 84
	tableVCCCRCLen = 4
)

var (
	// ErrTableVCCCorrupt is returned when a persisted TVC1 block fails framing,
	// CRC32C, trailing-byte, or inner VCD1/VFD1/VBD1 validation.
	ErrTableVCCCorrupt = errors.New("vibedb: corrupt table VCC1 correlation index")
	// ErrTableVCCUnsupported is returned when querying a pair that was declined
	// (wrong type, >5% exceptions, high cardinality, or no byte savings).
	ErrTableVCCUnsupported = errors.New("vibedb: column pair unsupported by VCC1")
	// ErrTableVCCNotFound is returned when a requested pair is not indexed.
	ErrTableVCCNotFound = errors.New("vibedb: column pair not found in VCC1 index")
)

// TableVCCDeltaEntry stores one correlated integer/timestamp pair (colB = colA + delta).
type TableVCCDeltaEntry struct {
	ColA      string
	ColB      string
	Supported bool
	raw       []byte
	view      storeio.CrossDeltaView
}

// TableVCCFDEntry stores one functional-dependency pair (colB = f(colA) + exc).
type TableVCCFDEntry struct {
	ColA      string
	ColB      string
	Supported bool
	rawDictA  []byte
	rawFD     []byte
	dictA     storeio.DictBSIView
	fd        storeio.FuncDepView
}

// TableVCC1Index is a snapshot-pinned, CRC32C-protected collection of VCD1
// cross-column delta columns and VFD1 functional-dependency folded categoricals.
type TableVCC1Index struct {
	Identity SnapshotIdentity
	RowCount uint64
	Deltas   []TableVCCDeltaEntry
	FDs      []TableVCCFDEntry
}

// MatchesSnapshot reports whether idx matches s exactly (StoreID, Generation, PrimaryRoot, FileEnd).
func (idx *TableVCC1Index) MatchesSnapshot(s *Snapshot) bool {
	if idx == nil || s == nil || s.collection == nil || s.state == nil {
		return false
	}
	return idx.Identity == s.identity()
}

// Bytes returns total compressed VCC1 bytes across all supported pairs.
func (idx *TableVCC1Index) Bytes() int {
	if idx == nil {
		return 0
	}
	total := 0
	for i := range idx.Deltas {
		total += len(idx.Deltas[i].raw)
	}
	for i := range idx.FDs {
		total += len(idx.FDs[i].rawFD)
	}
	return total
}

// DeltaEntry returns the validated CrossDeltaView for (colA, colB).
func (idx *TableVCC1Index) DeltaEntry(colA, colB string) (*storeio.CrossDeltaView, bool) {
	if idx == nil {
		return nil, false
	}
	for i := range idx.Deltas {
		d := &idx.Deltas[i]
		if d.ColA == colA && d.ColB == colB && d.Supported {
			return &d.view, true
		}
	}
	return nil, false
}

// FDEntry returns the validated determinant DictBSIView and FuncDepView for (colA, colB).
func (idx *TableVCC1Index) FDEntry(colA, colB string) (*storeio.DictBSIView, *storeio.FuncDepView, bool) {
	if idx == nil {
		return nil, nil, false
	}
	for i := range idx.FDs {
		f := &idx.FDs[i]
		if f.ColA == colA && f.ColB == colB && f.Supported {
			return &f.dictA, &f.fd, true
		}
	}
	return nil, nil, false
}

// FilterFDEqInto evaluates WHERE colB = val directly on colA's VBD1 dictionary +
// VFD1 sparse exception list without decoding colB rows (0 B/op, 0 allocs/op warm).
func (idx *TableVCC1Index) FilterFDEqInto(dst []byte, colA, colB string, val []byte, mask *storeio.RoaringView, sc *storeio.VCC1Scratch) ([]byte, error) {
	if idx == nil {
		return dst, ErrTableVCCNotFound
	}
	for i := range idx.FDs {
		f := &idx.FDs[i]
		if f.ColA == colA && f.ColB == colB {
			if !f.Supported {
				return dst, ErrTableVCCUnsupported
			}
			return f.fd.FilterEqViaDictAInto(dst, &f.dictA, val, mask, sc)
		}
	}
	return dst, ErrTableVCCNotFound
}

// BuildVCC1 scans s once per pair group via VisitColumnBlocks and builds
// VCD1 cross-column deltas and VFD1 functional-dependency folded categoricals.
// Any pair that is wrong type, high-card, >maxExcPct, or fails to save bytes
// is cleanly marked unsupported.
func (s *Snapshot) BuildVCC1(
	deltaPairs [][2]string,
	fdPairs [][2]string,
	maxCard int,
	maxExcPct int,
	scratch *ColumnBlockScratch,
) (*TableVCC1Index, error) {
	if s == nil || s.collection == nil || s.state == nil {
		return nil, ErrClosed
	}
	if !s.HasDocumentLeaves() {
		return nil, fmt.Errorf("vibedb: snapshot has no document leaves for VCC1 build")
	}
	if maxCard <= 0 {
		maxCard = storeio.DefaultDictBSIMaxCard
	}
	if maxExcPct <= 0 {
		maxExcPct = storeio.DefaultVFDMaxExcPct
	}
	if scratch == nil {
		scratch = &ColumnBlockScratch{}
	}

	var vccSc storeio.VCC1Scratch
	var dictSc storeio.DictBSIScratch
	idx := &TableVCC1Index{
		Identity: s.identity(),
		RowCount: s.Len(),
		Deltas:   make([]TableVCCDeltaEntry, len(deltaPairs)),
		FDs:      make([]TableVCCFDEntry, len(fdPairs)),
	}

	for i, pair := range deltaPairs {
		entry := &idx.Deltas[i]
		entry.ColA, entry.ColB = pair[0], pair[1]
		colA, validA, okA, err := s.readVCCIntCol(pair[0], scratch)
		if err != nil {
			return nil, err
		}
		colB, validB, okB, err := s.readVCCIntCol(pair[1], scratch)
		if err != nil {
			return nil, err
		}
		if !okA || !okB {
			continue
		}
		// Require colA non-null wherever colB is non-null (otherwise fail closed).
		okAlign := true
		for r := range colB {
			if validB[r] && !validA[r] {
				okAlign = false
				break
			}
		}
		if !okAlign {
			continue
		}
		raw, err := storeio.BuildCrossDeltaInto(nil, colA, colB, validB, 0, &vccSc)
		if errors.Is(err, storeio.ErrVCC1NoBenefit) {
			continue
		}
		if err != nil {
			return nil, err
		}
		if err := storeio.OpenVCD1Into(raw, &entry.view); err != nil {
			return nil, err
		}
		entry.raw = raw
		entry.Supported = true
	}

	for i, pair := range fdPairs {
		entry := &idx.FDs[i]
		entry.ColA, entry.ColB = pair[0], pair[1]
		valsA, validA, okA, err := s.readVCCStringCol(pair[0], maxCard, scratch)
		if err != nil {
			return nil, err
		}
		valsB, validB, okB, err := s.readVCCStringCol(pair[1], maxCard, scratch)
		if err != nil {
			return nil, err
		}
		if !okA || !okB {
			continue
		}
		rawDictA, err := storeio.BuildDictBSIInto(nil, valsA, validA, maxCard, &dictSc)
		if errors.Is(err, storeio.ErrVBD1HighCard) {
			continue
		}
		if err != nil {
			return nil, err
		}
		if err := storeio.OpenVBD1Into(rawDictA, &entry.dictA); err != nil {
			return nil, err
		}
		// Map colA rows to dictA codes (VFDNullCode for NULL).
		codesA := make([]uint32, len(valsA))
		for r := range valsA {
			if !validA[r] {
				codesA[r] = storeio.VFDNullCode
				continue
			}
			id, ok := entry.dictA.Lookup(valsA[r])
			if !ok {
				codesA = nil
				break
			}
			codesA[r] = uint32(id)
		}
		if codesA == nil {
			continue
		}
		rawFD, err := storeio.BuildFuncDepInto(nil, codesA, entry.dictA.Cardinality(), valsB, validB, maxExcPct)
		if errors.Is(err, storeio.ErrVCC1NoBenefit) {
			continue
		}
		if err != nil {
			return nil, err
		}
		if err := storeio.OpenVFD1Into(rawFD, &entry.fd); err != nil {
			return nil, err
		}
		entry.rawDictA = rawDictA
		entry.rawFD = rawFD
		entry.Supported = true
	}
	return idx, nil
}

func (s *Snapshot) readVCCIntCol(path string, sc *ColumnBlockScratch) (vals []int64, valid []bool, supported bool, err error) {
	f, err := NewProjectionFilter([]string{path})
	if err != nil {
		return nil, nil, false, err
	}
	supported = true
	_, err = s.VisitColumnBlocks(f, nil, nil, false, -1, 0, nil, sc,
		func(rows int, cols []storeio.ColumnBlock) error {
			if !supported {
				return nil
			}
			vals, valid, supported = appendSidecarIntBlock(vals, valid, &cols[0], rows)
			return nil
		},
		func([]byte) error {
			supported = false
			return nil
		},
	)
	if err != nil {
		return nil, nil, false, err
	}
	if !supported {
		return nil, nil, false, nil
	}
	return vals, valid, true, nil
}

func (s *Snapshot) readVCCStringCol(path string, maxCard int, sc *ColumnBlockScratch) (vals [][]byte, valid []bool, supported bool, err error) {
	f, err := NewProjectionFilter([]string{path})
	if err != nil {
		return nil, nil, false, err
	}
	seen := bytemap.NewTable[uint32](0)
	var seenVals [][]byte
	supported = true
	record := func(raw []byte, isNull bool) {
		if isNull {
			vals = append(vals, nil)
			valid = append(valid, false)
			return
		}
		if id, ok := seen.Get(raw); ok {
			vals = append(vals, seenVals[id])
			valid = append(valid, true)
			return
		}
		if len(seenVals) >= maxCard {
			supported = false
			return
		}
		cp := make([]byte, len(raw))
		copy(cp, raw)
		id := uint32(len(seenVals))
		seenVals = append(seenVals, cp)
		seen.Put(cp, id)
		vals = append(vals, cp)
		valid = append(valid, true)
	}
	_, err = s.VisitColumnBlocks(f, nil, nil, false, -1, 0, nil, sc,
		func(rows int, cols []storeio.ColumnBlock) error {
			if !supported {
				return nil
			}
			cb := &cols[0]
			switch cb.Kind {
			case storeio.ColumnBlockMissing:
				for range rows {
					record(nil, true)
				}
			case storeio.ColumnBlockDict:
				vi := 0
				for r := range rows {
					if !supported {
						return nil
					}
					if cb.Nulls != nil && (cb.Nulls[r>>6]>>(uint(r)&63))&1 != 0 {
						record(nil, true)
						continue
					}
					sv, ok, isNull := parseStrictJSONString(cb.Entries[cb.Codes[vi]])
					vi++
					if !ok {
						supported = false
						return nil
					}
					record(sv, isNull)
				}
			case storeio.ColumnBlockJSON:
				vi := 0
				for r := range rows {
					if !supported {
						return nil
					}
					if cb.Nulls != nil && (cb.Nulls[r>>6]>>(uint(r)&63))&1 != 0 {
						record(nil, true)
						continue
					}
					sp := cb.Spans[vi]
					vi++
					sv, ok, isNull := parseStrictJSONString(cb.Data[sp.Start:sp.End])
					if !ok {
						supported = false
						return nil
					}
					record(sv, isNull)
				}
			default:
				supported = false
			}
			return nil
		},
		func([]byte) error {
			supported = false
			return nil
		},
	)
	if err != nil {
		return nil, nil, false, err
	}
	if !supported {
		return nil, nil, false, nil
	}
	return vals, valid, true, nil
}

// AppendTableVCC1Into serializes idx as a self-describing, CRC32C-checked TVC1 block.
func AppendTableVCC1Into(dst []byte, idx *TableVCC1Index) []byte {
	if idx == nil {
		return dst
	}
	start := len(dst)
	dst = appendSidecarIdentityHeader(
		dst, [4]byte{tableVCCMagic0, tableVCCMagic1, tableVCCMagic2, tableVCCMagic3},
		tableVCCVer, uint16(len(idx.Deltas)), true, uint16(len(idx.FDs)), idx.Identity, idx.RowCount,
	)
	for i := range idx.Deltas {
		d := &idx.Deltas[i]
		dst = appendSidecarStr(appendSidecarStr(dst, d.ColA), d.ColB)
		dst = appendSidecarOptionalBlob(dst, d.Supported, d.raw)
	}
	for i := range idx.FDs {
		f := &idx.FDs[i]
		dst = appendSidecarStr(appendSidecarStr(dst, f.ColA), f.ColB)
		if f.Supported {
			dst = append(dst, 1)
			dst = binary.LittleEndian.AppendUint32(dst, uint32(len(f.rawDictA)))
			dst = append(dst, f.rawDictA...)
			dst = binary.LittleEndian.AppendUint32(dst, uint32(len(f.rawFD)))
			dst = append(dst, f.rawFD...)
		} else {
			dst = append(dst, 0)
			dst = binary.LittleEndian.AppendUint32(dst, 0)
			dst = binary.LittleEndian.AppendUint32(dst, 0)
		}
	}
	return binary.LittleEndian.AppendUint32(dst, storeio.PageChecksum(dst[start:]))
}

// DecodeTableVCC1Into validates a TVC1 block fail-closed into dst.
func DecodeTableVCC1Into(raw []byte, dst *TableVCC1Index) error {
	if dst == nil {
		return ErrTableVCCCorrupt
	}
	nDeltas16, nFDs16, id, rowCount, pos, end, err := decodeSidecarIdentityHeader(
		raw, [4]byte{tableVCCMagic0, tableVCCMagic1, tableVCCMagic2, tableVCCMagic3},
		tableVCCVer, true, ErrTableVCCCorrupt,
	)
	if err != nil {
		return err
	}
	deltas := make([]TableVCCDeltaEntry, int(nDeltas16))
	for i := range deltas {
		ca, p, ok := decodeSidecarStr(raw, pos, end)
		if !ok {
			return ErrTableVCCCorrupt
		}
		cb, p, ok := decodeSidecarStr(raw, p, end)
		if !ok || end-p < 1 {
			return ErrTableVCCCorrupt
		}
		sup := raw[p]
		cRaw, p, ok := decodeSidecarBlob(raw, p+1, end)
		if !ok || sup > 1 {
			return ErrTableVCCCorrupt
		}
		pos = p
		d := &deltas[i]
		d.ColA, d.ColB = ca, cb
		if sup == 0 {
			if len(cRaw) != 0 {
				return ErrTableVCCCorrupt
			}
			continue
		}
		if err := storeio.OpenVCD1Into(cRaw, &d.view); err != nil || uint64(d.view.Rows()) != rowCount {
			return ErrTableVCCCorrupt
		}
		d.raw = cRaw
		d.Supported = true
	}

	fds := make([]TableVCCFDEntry, int(nFDs16))
	for i := range fds {
		ca, p, ok := decodeSidecarStr(raw, pos, end)
		if !ok {
			return ErrTableVCCCorrupt
		}
		cb, p, ok := decodeSidecarStr(raw, p, end)
		if !ok || end-p < 1 {
			return ErrTableVCCCorrupt
		}
		sup := raw[p]
		aRaw, p, ok := decodeSidecarBlob(raw, p+1, end)
		if !ok {
			return ErrTableVCCCorrupt
		}
		fRaw, p, ok := decodeSidecarBlob(raw, p, end)
		if !ok || sup > 1 {
			return ErrTableVCCCorrupt
		}
		pos = p
		f := &fds[i]
		f.ColA, f.ColB = ca, cb
		if sup == 0 {
			if len(aRaw) != 0 || len(fRaw) != 0 {
				return ErrTableVCCCorrupt
			}
			continue
		}
		if err := storeio.OpenVBD1Into(aRaw, &f.dictA); err != nil || uint64(f.dictA.Rows()) != rowCount {
			return ErrTableVCCCorrupt
		}
		if err := storeio.OpenVFD1Into(fRaw, &f.fd); err != nil || uint64(f.fd.Rows()) != rowCount || f.fd.CardA() != f.dictA.Cardinality() {
			return ErrTableVCCCorrupt
		}
		f.rawDictA = aRaw
		f.rawFD = fRaw
		f.Supported = true
	}
	if pos != end {
		return ErrTableVCCCorrupt
	}
	dst.Identity = id
	dst.RowCount = rowCount
	dst.Deltas = deltas
	dst.FDs = fds
	return nil
}
