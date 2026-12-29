package durable

import (
	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibekit/orderedkey"
)

// checkOrderedTermKey validates that key has at least minArity components, no
// NULL component in [prefixLen, minArity), and uniform orderedkey.Kind across
// all checked keys for each order column. Uses direct ascending wire-tag skips
// (zero decimal-to-ASCII conversion) with fallback to orderedkey.DecodeComponent.
func checkOrderedTermKey(
	key []byte,
	prefixLen, minArity int,
	orderKinds *[store.MaxIndexColumns]orderedkey.Kind,
	orderKindsSet *[store.MaxIndexColumns]bool,
) bool {
	ok, _ := checkOrderedTermKeyPrefix(key, prefixLen, minArity, orderKinds, orderKindsSet)
	return ok
}

func checkOrderedTermKeyPrefix(
	key []byte,
	prefixLen, minArity int,
	orderKinds *[store.MaxIndexColumns]orderedkey.Kind,
	orderKindsSet *[store.MaxIndexColumns]bool,
) (bool, int) {
	if len(key) < 3 || len(key) > storeio.IndexTermMaxKeyBytes || key[len(key)-1] != 0 {
		return false, 0
	}
	return checkOrderedTermKeyAtTracked(key, 0, 0, prefixLen, minArity, orderKinds, orderKindsSet)
}

func skipOrderedAscNumber(body []byte, offset int) (int, bool) {
	n := len(body)
	if offset+3 < n && body[offset+1] == 0x30 {
		hdr := body[offset+2]
		i := -1
		if hdr == 0x80 {
			i = offset + 3
		} else if hdr == 0x81 {
			if offset+4 >= n || body[offset+3] == 0 {
				return 0, false
			}
			i = offset + 4
		}
		if i >= 0 {
			digitsStart := i
			for i < n {
				b := body[i]
				if b-1 >= 100 {
					if b != 0 || i <= digitsStart || body[digitsStart] < 11 || body[i-1] < 2 {
						return 0, false
					}
					return i + 1, true
				}
				i++
			}
			return 0, false
		}
	}
	return orderedkey.AscendingNumberEnd(body, offset)
}

func skipOrderedAscString(body []byte, offset int, asciiOnly bool) (next int, fallback, ok bool) {
	n := len(body)
	for i := offset + 1; i < n; i++ {
		b := body[i]
		if asciiOnly && b-1 >= 0x7f && b != 0 {
			return 0, true, false
		}
		if b != 0 {
			continue
		}
		if i+1 >= n {
			return 0, false, false
		}
		esc := body[i+1]
		if esc == 0 {
			return i + 2, false, true
		}
		if esc == 0xff {
			i++
			continue
		}
		return 0, false, false
	}
	return 0, false, false
}

func recordOrderedKind(
	idx int,
	kind orderedkey.Kind,
	orderKinds *[store.MaxIndexColumns]orderedkey.Kind,
	orderKindsSet *[store.MaxIndexColumns]bool,
) bool {
	if !orderKindsSet[idx] {
		orderKinds[idx] = kind
		orderKindsSet[idx] = true
		return true
	}
	return orderKinds[idx] == kind
}

func stepOrderedAscComponent(body []byte, offset int) (kind orderedkey.Kind, next int, fallback, ok bool) {
	switch body[offset] {
	case 0x10: // NULL
		return orderedkey.KindNull, offset + 1, false, true
	case 0x20, 0x21: // bool
		return orderedkey.KindBool, offset + 1, false, true
	case 0x30: // ascending number
		end, numOK := skipOrderedAscNumber(body, offset)
		return orderedkey.KindNumber, end, false, numOK
	case 0x40: // ascending string
		end, fb, strOK := skipOrderedAscString(body, offset, true)
		return orderedkey.KindString, end, fb, strOK
	default:
		return 0, 0, true, false
	}
}

// checkOrderedAscSuffix validates the non-prefix suffix of an index key whose
// leading prefixLen components already matched validPrefix. Returns
// (ok, fallback); fallback=true delegates uncommon tags or non-ASCII strings to
// checkOrderedTermKeyFallback.
func checkOrderedAscSuffix(
	body []byte,
	prefixLen, orderCols int,
	orderKinds *[store.MaxIndexColumns]orderedkey.Kind,
	orderKindsSet *[store.MaxIndexColumns]bool,
) (ok, fallback bool) {
	offset, count, n := 0, 0, len(body)
	for offset < n {
		kind, next, fb, stepOK := stepOrderedAscComponent(body, offset)
		if fb {
			return false, true
		}
		if !stepOK || next <= offset || next > n {
			return false, false
		}
		if count < orderCols && (kind == orderedkey.KindNull || !recordOrderedKind(prefixLen+count, kind, orderKinds, orderKindsSet)) {
			return false, false
		}
		offset = next
		count++
	}
	return count >= orderCols, false
}

// decodeOrderSuffixString extracts component targetCol (0-based within the
// post-prefix order suffix) as a plain unescaped JSON string, appending
// '"'+text+'"' to *dst. Returns ok=false for non-string, escaped, quoted, or
// control-byte strings so the caller falls back cleanly.
func decodeOrderSuffixString(suffix []byte, targetCol int, dst *[]byte) (storeio.CompactPointValue, bool) {
	offset, n := 0, len(suffix)
	for col := 0; col <= targetCol; col++ {
		if offset >= n {
			return storeio.CompactPointValue{}, false
		}
		tag := suffix[offset]
		if col == targetCol {
			if tag != 0x40 {
				return storeio.CompactPointValue{}, false
			}
			strStart := offset + 1
			for i := strStart; i < n; i++ {
				b := suffix[i]
				if b == 0 {
					if i+1 >= n || suffix[i+1] != 0 {
						return storeio.CompactPointValue{}, false
					}
					buf := *dst
					start := len(buf)
					buf = append(buf, '"')
					buf = append(buf, suffix[strStart:i]...)
					buf = append(buf, '"')
					*dst = buf
					raw := buf[start:]
					return storeio.CompactPointValue{
						Kind: storeio.CompactPointString,
						Text: raw[1 : len(raw)-1],
						Raw:  raw,
					}, true
				}
				if b < 0x20 || b == '"' || b == '\\' || b >= 0x80 {
					return storeio.CompactPointValue{}, false
				}
			}
			return storeio.CompactPointValue{}, false
		}
		switch tag {
		case 0x20, 0x21:
			offset++
		case 0x30:
			end, ok := skipOrderedAscNumber(suffix, offset)
			if !ok {
				return storeio.CompactPointValue{}, false
			}
			offset = end
		case 0x40:
			end, _, ok := skipOrderedAscString(suffix, offset, false)
			if !ok {
				return storeio.CompactPointValue{}, false
			}
			offset = end
		default:
			return storeio.CompactPointValue{}, false
		}
	}
	return storeio.CompactPointValue{}, false
}

func checkOrderedTermKeyAtTracked(
	key []byte,
	offset, count int,
	prefixLen, minArity int,
	orderKinds *[store.MaxIndexColumns]orderedkey.Kind,
	orderKindsSet *[store.MaxIndexColumns]bool,
) (bool, int) {
	body := key[1 : len(key)-1]
	prefixEnd := 0
	for offset < len(body) {
		if count == storeio.IndexTermMaxComponents {
			return false, 0
		}
		kind, next, fb, ok := stepOrderedAscComponent(body, offset)
		if fb {
			return checkOrderedTermKeyFallback(key, prefixLen, minArity, orderKinds, orderKindsSet), 0
		}
		if !ok || next <= offset || next > len(body) {
			return false, 0
		}
		if count >= prefixLen && count < minArity &&
			(kind == orderedkey.KindNull || !recordOrderedKind(count, kind, orderKinds, orderKindsSet)) {
			return false, 0
		}
		offset = next
		count++
		if count == prefixLen {
			prefixEnd = offset
		}
	}
	return count >= minArity, prefixEnd
}

func checkOrderedTermKeyFallback(
	key []byte,
	prefixLen, minArity int,
	orderKinds *[store.MaxIndexColumns]orderedkey.Kind,
	orderKindsSet *[store.MaxIndexColumns]bool,
) bool {
	body := key[1 : len(key)-1]
	var decodedStorage [storeio.IndexTermMaxKeyBytes + 32]byte
	offset := 0
	count := 0
	for offset < len(body) {
		if body[offset]&0x80 != 0 || count == storeio.IndexTermMaxComponents {
			return false
		}
		comp, _, next, err := orderedkey.DecodeComponent(decodedStorage[:0], body, offset)
		if err != nil || comp.Descending || next <= offset {
			return false
		}
		if count >= prefixLen && count < minArity &&
			(comp.Kind == orderedkey.KindNull || !recordOrderedKind(count, comp.Kind, orderKinds, orderKindsSet)) {
			return false
		}
		offset = next
		count++
	}
	return count >= minArity
}
