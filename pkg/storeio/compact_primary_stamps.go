package storeio

import (
	"encoding/binary"
	"errors"
	"fmt"
	"slices"

	"github.com/thesyncim/vibecodec/compactprimary"
)

const (
	compactPrimaryStampHeader     = compactprimary.StampHeaderBytes
	compactPrimaryStampDirect     = compactprimary.StampModeDirect
	compactPrimaryStampDictionary = compactprimary.StampModeDictionary
	compactPrimaryStampCountBytes = 2
)

type compactPrimaryStampScratch struct {
	stamps  []RowStamp
	entries []RowStamp
	section []byte
	ranks   []int32
}

type compactPrimaryStampView struct {
	base         RowStamp
	entries      int32
	wallWidth    uint8
	logicalWidth uint8
	indexWidth   uint8
	walls        []byte
	logicals     []byte
	indexes      []byte
}

func packedBytes(count, width int) int { return (count*width + 7) / 8 }

func compareRowStamps(a, b RowStamp) int {
	return compactprimary.CompareRowStamps(
		compactprimary.RowStamp{Wall: a.Wall, Logical: a.Logical},
		compactprimary.RowStamp{Wall: b.Wall, Logical: b.Logical},
	)
}

func compactPrimaryStampSectionCeiling(rows int) int {
	return compactprimary.StampSectionCeiling(rows)
}

func fromCPStamps(dst []RowStamp, src []compactprimary.RowStamp) []RowStamp {
	dst = slices.Grow(dst[:0], len(src))[:len(src)]
	for i, s := range src {
		dst[i] = RowStamp{Wall: s.Wall, Logical: s.Logical}
	}
	return dst
}

func appendCompactPrimaryStampSection(
	dst []byte,
	stamps []RowStamp,
	entries []RowStamp,
) ([]byte, []RowStamp, error) {
	var stampStack, entryStack [256]compactprimary.RowStamp
	cpStamps := stampStack[:0]
	if len(stamps) <= len(stampStack) {
		cpStamps = stampStack[:len(stamps)]
	} else {
		cpStamps = make([]compactprimary.RowStamp, len(stamps))
	}
	for i, s := range stamps {
		cpStamps[i] = compactprimary.RowStamp{Wall: s.Wall, Logical: s.Logical}
	}
	cpEntries := entryStack[:0]
	if len(entries) > len(entryStack) {
		cpEntries = make([]compactprimary.RowStamp, 0, len(entries))
	}
	out, nextEntries, err := compactprimary.AppendStampSection(dst, cpStamps, cpEntries)
	if err != nil {
		if errors.Is(err, compactprimary.ErrInvalidWrite) {
			err = errors.Join(ErrInvalidWrite, err)
		}
		return out, entries, err
	}
	return out, fromCPStamps(entries, nextEntries), nil
}

func compactPrimaryStampLayout(raw []byte, rows int) (view compactPrimaryStampView, size int, ok bool) {
	if len(raw) < compactPrimaryStampHeader || rows <= 0 {
		return compactPrimaryStampView{}, 0, false
	}
	view = compactPrimaryStampView{
		base: RowStamp{
			Wall:    int64(binary.LittleEndian.Uint64(raw[0:])),
			Logical: int32(binary.LittleEndian.Uint32(raw[8:])),
		},
		wallWidth: raw[12], logicalWidth: raw[13], indexWidth: raw[15],
	}
	mode := raw[14]
	if view.base.Wall < 0 || view.base.Logical < 0 || view.wallWidth > 63 || view.logicalWidth > 31 {
		return compactPrimaryStampView{}, 0, false
	}
	body, count := compactPrimaryStampHeader, rows
	switch mode {
	case compactPrimaryStampDirect:
		if view.indexWidth != 0 {
			return compactPrimaryStampView{}, 0, false
		}
	case compactPrimaryStampDictionary:
		if len(raw) < body+compactPrimaryStampCountBytes || view.indexWidth < 1 || view.indexWidth > 16 {
			return compactPrimaryStampView{}, 0, false
		}
		count = int(binary.LittleEndian.Uint16(raw[body:]))
		body += compactPrimaryStampCountBytes
		if count < 2 || count >= rows || count > 1<<view.indexWidth {
			return compactPrimaryStampView{}, 0, false
		}
		view.entries = int32(count)
	default:
		return compactPrimaryStampView{}, 0, false
	}
	wallBytes, logicalBytes := packedBytes(count, int(view.wallWidth)), packedBytes(count, int(view.logicalWidth))
	var indexBytes int
	if view.entries != 0 {
		indexBytes = packedBytes(rows, int(view.indexWidth))
	}
	size = body + wallBytes + logicalBytes + indexBytes
	if len(raw) < size {
		return compactPrimaryStampView{}, 0, false
	}
	view.walls = raw[body : body+wallBytes]
	view.logicals = raw[body+wallBytes : body+wallBytes+logicalBytes]
	view.indexes = raw[body+wallBytes+logicalBytes : size]
	return view, size, true
}

func openCompactPrimaryStamps(raw []byte, rows int) (compactPrimaryStampView, bool) {
	view, size, ok := compactPrimaryStampLayout(raw, rows)
	if !ok || size != len(raw) {
		return compactPrimaryStampView{}, false
	}
	return view, true
}

func compactPrimaryStampSectionBytes(payload []byte, rows int, stamped bool, end uint64) (int, bool) {
	return compactprimary.StampSectionBytes(payload, rows, stamped, end)
}

func (s *compactPrimaryStampView) at(row int) RowStamp {
	index := row
	if s.entries != 0 {
		index = int(compactReadBits(s.indexes, row*int(s.indexWidth), int(s.indexWidth)))
		if index >= int(s.entries) {
			return RowStamp{}
		}
	}
	return s.entry(index)
}

func (s *compactPrimaryStampView) entry(i int) RowStamp {
	return RowStamp{
		Wall:    s.base.Wall + int64(compactReadBits(s.walls, i*int(s.wallWidth), int(s.wallWidth))),
		Logical: s.base.Logical + int32(compactReadBits(s.logicals, i*int(s.logicalWidth), int(s.logicalWidth))),
	}
}

func (s *compactPrimaryStampView) validateEntries() bool {
	if s.entries == 0 {
		return true
	}
	prev := s.entry(0)
	for i := 1; i < int(s.entries); i++ {
		cur := s.entry(i)
		if compareRowStamps(prev, cur) >= 0 {
			return false
		}
		prev = cur
	}
	return true
}

func appendCompactPrimaryStamps(
	payload []byte,
	builder *UnifiedPrimaryLeafBuilder,
	rowCount int,
) ([]byte, bool, error) {
	if builder.ensurePlanner().GraphRecords != nil || rowCount == 0 {
		return payload, false, nil
	}
	records := builder.records[:rowCount]
	if !stampedPrimaryRecords(records) {
		return payload, false, nil
	}
	scratch := &builder.compact.stamp
	scratch.stamps = slices.Grow(scratch.stamps[:0], rowCount)
	for row := range records {
		stamp := records[row].Stamp()
		if stamp.IsZero() {
			return nil, false, fmt.Errorf("%w: compact stripe mixes stamped and unstamped rows", ErrInvalidWrite)
		}
		scratch.stamps = append(scratch.stamps, stamp)
	}
	var err error
	payload, scratch.entries, err = appendCompactPrimaryStampSection(payload, scratch.stamps, scratch.entries)
	if err != nil {
		return nil, false, err
	}
	return payload, true, nil
}
