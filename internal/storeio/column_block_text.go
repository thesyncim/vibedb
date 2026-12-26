package storeio

import (
	"encoding/binary"
	"unsafe"
)

// structuralSpans expands consecutive rows of a structural column, whose header
// it reads once for all of them.
func (w *ColumnBlockWorkspace) structuralSpans(scratch *columnBlockScratch, v *compactStreamView, first int, spans []ColumnSpan) bool {
	src := v.data
	if len(src) < structuralHdrLen || src[0] != structuralMagic0 || src[1] != structuralMagic1 || src[2] != structuralVersion {
		return false
	}
	if StructuralKind(src[3]) == StructuralFSST {
		rows := int(binary.LittleEndian.Uint32(src[4:8]))
		if rows > structuralMaxRows || first+len(spans) > rows {
			return false
		}
		decoder, offsets, data, handled, err := lookupOrCacheFSSTDecoderInto(src[structuralHdrLen:], rows, &w.symbols)
		if err != nil {
			return false
		}
		if handled {
			return symbolSpans(scratch, &decoder.syms, &decoder.lens, offsets, data, first, spans)
		}
	}
	var column StructuralColumn
	if openStructuralColumnInto(&column, src, false) != nil {
		return false
	}
	quoted := column.kind != StructuralALP && column.kind != StructuralVRT1
	text := scratch.data
	for i := range spans {
		begin := len(text)
		if quoted {
			text = append(text, '"')
		}
		var err error
		if text, err = column.DecodeRow(text, first+i); err != nil {
			return false
		}
		if quoted {
			text = append(text, '"')
		}
		spans[i] = ColumnSpan{uint32(begin), uint32(len(text))}
	}
	scratch.data = text
	return true
}

// tableDictSpans is structuralSpans for a column coded with the table's symbols.
func tableDictSpans(scratch *columnBlockScratch, v *compactStreamView, first int, spans []ColumnSpan) bool {
	var column TableDictFSSTColumn
	if v.dict == nil || !v.dict.openFSSTColumnAdmitted(v.data, &column) || first+len(spans) > column.rows {
		return false
	}
	return symbolSpans(scratch, &column.dec.syms, &column.dec.lens, column.idx, column.data, first, spans)
}

// symbolSpans expands consecutive rows of FSST codes as JSON strings.
func symbolSpans(
	scratch *columnBlockScratch, symbols *[256]uint64, lengths *[256]uint8,
	offsets rawOffsetIndex, data []byte, first int, spans []ColumnSpan,
) bool {
	if len(spans) == 0 {
		return true
	}
	at, _, err := offsets.rowSpan(first, len(data))
	if err != nil {
		return false
	}
	text, pos := scratch.data[:cap(scratch.data)], len(scratch.data)
	for i := range spans {
		var size int
		switch row := first + i; offsets.lenWidth {
		case 1:
			size = int(offsets.lens[row])
		case 2:
			size = int(binary.LittleEndian.Uint16(offsets.lens[2*row:]))
		default:
			size = int(binary.LittleEndian.Uint32(offsets.lens[4*row:]))
		}
		if size > len(data)-at {
			return false
		}
		codes := data[at : at+size]
		at += size
		if need := pos + fsstMaxSymLen*size + 16; need > len(text) {
			grown := make([]byte, max(need, 2*len(text)))
			copy(grown, text[:pos])
			text = grown
		}
		begin := pos
		text[pos] = '"'
		pos++
		out := unsafe.Pointer(unsafe.SliceData(text)) // has room for the row
		for len(codes) != 0 {
			for len(codes) >= 4 {
				four := binary.LittleEndian.Uint32(codes)
				if (^four-0x01010101)&four&0x80808080 != 0 {
					break // One of them may be an escape.
				}
				a, b, c, d := four&0xff, four>>8&0xff, four>>16&0xff, four>>24
				*(*uint64)(unsafe.Add(out, pos)) = symbols[a]
				pos += int(lengths[a])
				*(*uint64)(unsafe.Add(out, pos)) = symbols[b]
				pos += int(lengths[b])
				*(*uint64)(unsafe.Add(out, pos)) = symbols[c]
				pos += int(lengths[c])
				*(*uint64)(unsafe.Add(out, pos)) = symbols[d]
				pos += int(lengths[d])
				codes = codes[4:]
			}
			if len(codes) == 0 {
				break
			}
			code := codes[0]
			codes = codes[1:]
			if code == fsstEscapeCode {
				if len(codes) == 0 {
					return false
				}
				text[pos] = codes[0]
				pos++
				codes = codes[1:]
				continue
			}
			*(*uint64)(unsafe.Add(out, pos)) = symbols[code]
			pos += int(lengths[code])
		}
		text[pos] = '"'
		pos++
		spans[i] = ColumnSpan{uint32(begin), uint32(pos)}
	}
	scratch.data = text[:pos]
	return true
}
