package colwire

import (
	"encoding/binary"
	"hash/crc32"
)

// IsPlainBatch reports whether the first batch in src uses the compact plain
// (fewRows) row encoding rather than typed columnar vectors.
func IsPlainBatch(src []byte) bool {
	return len(src) > batchHeader && src[batchHeader]&1 != 0
}

// ScanStream validates every batch header and CRC32C checksum in src under
// limits and returns the total row count and the trailing bytes after the
// final batch. It allocates no query.Cell values and no heap memory.
func ScanStream(src []byte, limits DecodeLimits) (rows int, rest []byte, err error) {
	total := 0
	for {
		body, last, ok := openBatch(src)
		if !ok {
			return 0, nil, ErrCorrupt
		}
		r := reader{b: body}
		n, columns := r.uvarint()>>1, r.uvarint()
		if r.bad || columns != uint64(limits.Columns) || n > uint64(limits.Rows-total) ||
			n != 0 && (columns == 0 || n > uint64(limits.Cells)/columns-uint64(total)) {
			return 0, nil, ErrCorrupt
		}
		total += int(n)
		src = src[batchHeader+len(body):]
		if last {
			return total, src, nil
		}
	}
}

// ScanPassthroughStream validates every consecutive CWPT frame header, bounds,
// column count, and Castagnoli CRC32C checksum in src under limits without
// unpacking rows or allocating heap memory. Returns total rows and trailing
// bytes after the final CWPT frame.
func ScanPassthroughStream(src []byte, limits DecodeLimits) (rows int, rest []byte, err error) {
	if !IsPassthrough(src) {
		return 0, nil, ErrCorrupt
	}
	total := 0
	totalBytes := 0
	for IsPassthrough(src) {
		if len(src) < passthroughHdrLen || src[4] != passthroughVersion {
			return 0, nil, ErrCorrupt
		}
		flags := src[5]
		hasRowMask := flags&passthroughFlagRowMask != 0
		hasLimit := flags&passthroughFlagLimit != 0
		hasSlice := flags&passthroughFlagSlice != 0
		baseFlags := flags &^ (passthroughFlagRowMask | passthroughFlagLimit | passthroughFlagSlice)
		if (hasLimit && hasSlice) || (hasRowMask && (hasLimit || hasSlice)) ||
			(baseFlags != 0 && baseFlags != passthroughFlagMasked && baseFlags != passthroughFlagMultiShape) {
			return 0, nil, ErrCorrupt
		}
		ncols := int(binary.LittleEndian.Uint16(src[6:8]))
		nrows := binary.LittleEndian.Uint32(src[8:12])
		bodyLen := binary.LittleEndian.Uint32(src[12:16])
		wantSum := binary.LittleEndian.Uint32(src[16:20])
		if ncols != limits.Columns ||
			uint64(bodyLen) > uint64(len(src)-passthroughHdrLen) ||
			(limits.Bytes > 0 && uint64(bodyLen) > uint64(limits.Bytes-totalBytes)) {
			return 0, nil, ErrCorrupt
		}
		body := src[passthroughHdrLen : passthroughHdrLen+int(bodyLen)]
		if crc32.Checksum(body, castagnoli) != wantSum {
			return 0, nil, ErrCorrupt
		}
		emitRows := nrows
		if hasRowMask {
			maskBytes := (int(nrows) + 7) / 8
			if nrows == 0 || uint64(len(body)) < uint64(4+maskBytes) {
				return 0, nil, ErrCorrupt
			}
			kr := binary.LittleEndian.Uint32(body[0:4])
			pop, ok := popcountValidMask(body[4:4+maskBytes], int(nrows))
			if !ok || kr == 0 || uint64(pop) != uint64(kr) {
				return 0, nil, ErrCorrupt
			}
			emitRows = kr
		} else if hasSlice {
			if len(body) < 8 {
				return 0, nil, ErrCorrupt
			}
			sk := binary.LittleEndian.Uint32(body[0:4])
			tk := binary.LittleEndian.Uint32(body[4:8])
			if tk == 0 || uint64(sk)+uint64(tk) > uint64(nrows) {
				return 0, nil, ErrCorrupt
			}
			emitRows = tk
		} else if hasLimit {
			if len(body) < 4 {
				return 0, nil, ErrCorrupt
			}
			tk := binary.LittleEndian.Uint32(body[0:4])
			if tk == 0 || tk > nrows {
				return 0, nil, ErrCorrupt
			}
			emitRows = tk
		}
		if (limits.Rows > 0 && uint64(emitRows) > uint64(limits.Rows-total)) ||
			(emitRows != 0 && ncols > 0 && uint64(emitRows) > uint64(limits.Cells)/uint64(ncols)-uint64(total)) {
			return 0, nil, ErrCorrupt
		}
		total += int(emitRows)
		totalBytes += int(bodyLen)
		src = src[passthroughHdrLen+int(bodyLen):]
	}
	return total, src, nil
}
