package colwire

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
