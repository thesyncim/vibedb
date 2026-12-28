package durable

import (
	"github.com/thesyncim/vibedb/internal/orderedkey"
	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/store"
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
	offset := 0
	count := 0
	n := len(body)
	for offset < n {
		var kind orderedkey.Kind
		var next int
		tag := body[offset]
		switch tag {
		case 0x10: // NULL
			if count < orderCols {
				return false, false
			}
			next = offset + 1
		case 0x20, 0x21: // bool
			kind = orderedkey.KindBool
			next = offset + 1
		case 0x30: // ascending number
			kind = orderedkey.KindNumber
			if offset+3 < n && body[offset+1] == 0x30 {
				hdr := body[offset+2]
				i := -1
				if hdr == 0x80 {
					i = offset + 3
				} else if hdr == 0x81 {
					if offset+4 >= n || body[offset+3] == 0 {
						return false, false
					}
					i = offset + 4
				}
				if i >= 0 {
					digitsStart := i
					for i < n {
						b := body[i]
						if b-1 >= 100 {
							if b != 0 || i <= digitsStart || body[digitsStart] < 11 || body[i-1] < 2 {
								return false, false
							}
							next = i + 1
							goto suffixHaveNext
						}
						i++
					}
					return false, false
				}
			}
			end, numOK := orderedkey.AscendingNumberEnd(body, offset)
			if !numOK {
				return false, false
			}
			next = end
		case 0x40: // ascending string
			kind = orderedkey.KindString
			i := offset + 1
			for i < n {
				b := body[i]
				if b-1 >= 0x7f {
					if b != 0 {
						return false, true
					}
					if i+1 >= n {
						return false, false
					}
					esc := body[i+1]
					if esc == 0 {
						next = i + 2
						goto suffixHaveNext
					}
					if esc == 0xff {
						i += 2
						continue
					}
					return false, false
				}
				i++
			}
			return false, false
		default:
			return false, true
		}
	suffixHaveNext:
		if next <= offset || next > n {
			return false, false
		}
		if count < orderCols {
			idx := prefixLen + count
			if !orderKindsSet[idx] {
				orderKinds[idx] = kind
				orderKindsSet[idx] = true
			} else if orderKinds[idx] != kind {
				return false, false
			}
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
	offset := 0
	n := len(suffix)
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
			i := strStart
			for i < n {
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
				i++
			}
			return storeio.CompactPointValue{}, false
		}
		// Skip earlier component.
		switch tag {
		case 0x20, 0x21:
			offset++
		case 0x30:
			if offset+3 < n && suffix[offset+1] == 0x30 {
				hdr := suffix[offset+2]
				i := -1
				if hdr == 0x80 {
					i = offset + 3
				} else if hdr == 0x81 {
					if offset+4 >= n || suffix[offset+3] == 0 {
						return storeio.CompactPointValue{}, false
					}
					i = offset + 4
				}
				if i >= 0 {
					digitsStart := i
					found := false
					for i < n {
						b := suffix[i]
						if b-1 >= 100 {
							if b != 0 || i <= digitsStart || suffix[digitsStart] < 11 || suffix[i-1] < 2 {
								return storeio.CompactPointValue{}, false
							}
							offset = i + 1
							found = true
							break
						}
						i++
					}
					if !found {
						return storeio.CompactPointValue{}, false
					}
					continue
				}
			}
			end, ok := orderedkey.AscendingNumberEnd(suffix, offset)
			if !ok {
				return storeio.CompactPointValue{}, false
			}
			offset = end
		case 0x40:
			i := offset + 1
			found := false
			for i < n {
				b := suffix[i]
				if b == 0 {
					if i+1 >= n {
						return storeio.CompactPointValue{}, false
					}
					if suffix[i+1] == 0 {
						offset = i + 2
						found = true
						break
					}
					if suffix[i+1] == 0xff {
						i += 2
						continue
					}
					return storeio.CompactPointValue{}, false
				}
				i++
			}
			if !found {
				return storeio.CompactPointValue{}, false
			}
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
		var kind orderedkey.Kind
		var next int
		tag := body[offset]
		switch tag {
		case 0x10: // tagNull
			kind = orderedkey.KindNull
			next = offset + 1
		case 0x20, 0x21: // tagFalse, tagTrue
			kind = orderedkey.KindBool
			next = offset + 1
		case 0x30: // tagNumber (ascending)
			kind = orderedkey.KindNumber
			if offset+3 < len(body) && body[offset+1] == 0x30 {
				hdr := body[offset+2]
				i := -1
				if hdr == 0x80 {
					i = offset + 3
				} else if hdr == 0x81 {
					if offset+4 >= len(body) || body[offset+3] == 0 {
						return false, 0
					}
					i = offset + 4
				}
				if i >= 0 {
					digitsStart := i
					foundEnd := false
					for i < len(body) {
						b := body[i]
						if b-1 >= 100 {
							if b != 0 || i <= digitsStart || body[digitsStart] < 11 || body[i-1] < 2 {
								return false, 0
							}
							next = i + 1
							foundEnd = true
							break
						}
						i++
					}
					if !foundEnd {
						return false, 0
					}
					break
				}
			}
			end, ok := orderedkey.AscendingNumberEnd(body, offset)
			if !ok {
				return false, 0
			}
			next = end
		case 0x40: // tagString (ascending): 0x00 0x00 terminates, 0x00 0xff escapes NUL
			kind = orderedkey.KindString
			i := offset + 1
			for i < len(body) {
				b := body[i]
				if b-1 >= 0x7f {
					if b != 0 {
						return checkOrderedTermKeyFallback(key, prefixLen, minArity, orderKinds, orderKindsSet), 0
					}
					if i+1 >= len(body) {
						return false, 0
					}
					esc := body[i+1]
					if esc == 0 {
						i += 2
						goto strDone
					}
					if esc == 0xff {
						i += 2
						continue
					}
					return false, 0
				}
				i++
			}
			return false, 0
		strDone:
			next = i
		default:
			return checkOrderedTermKeyFallback(key, prefixLen, minArity, orderKinds, orderKindsSet), 0
		}
		if next <= offset || next > len(body) {
			return false, 0
		}
		if count >= prefixLen && count < minArity {
			if kind == orderedkey.KindNull {
				return false, 0
			}
			if !orderKindsSet[count] {
				orderKinds[count] = kind
				orderKindsSet[count] = true
			} else if orderKinds[count] != kind {
				return false, 0
			}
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
		if count >= prefixLen && count < minArity {
			if comp.Kind == orderedkey.KindNull {
				return false
			}
			if !orderKindsSet[count] {
				orderKinds[count] = comp.Kind
				orderKindsSet[count] = true
			} else if orderKinds[count] != comp.Kind {
				return false
			}
		}
		offset = next
		count++
	}
	return count >= minArity
}
