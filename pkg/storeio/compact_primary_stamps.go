package storeio

import (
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

func appendCompactPrimaryStamps(
	payload []byte,
	builder *UnifiedPrimaryLeafBuilder,
	rowCount int,
) ([]byte, bool, error) {
	// Only a directly supplied record slice can carry stamps. Graph
	// descriptors and unversioned column merges both bypass this section.
	if builder.records == nil || rowCount == 0 {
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
