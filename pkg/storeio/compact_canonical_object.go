package storeio

import "github.com/thesyncim/vibecodec/compactprimary"

// UnescapeJSONStringInto decodes a JSON string body (without quotes) onto dst.
func UnescapeJSONStringInto(inner, dst []byte, rejectControl bool) ([]byte, bool) {
	return compactprimary.UnescapeJSONStringInto(inner, dst, rejectControl)
}

func unquoteUnionKey(quoted, dst []byte) ([]byte, bool) {
	return compactprimary.UnquoteUnionKey(quoted, dst)
}

// SkipJSONWS advances pos past ASCII JSON whitespace bytes.
func SkipJSONWS(src []byte, pos int) int { return compactprimary.SkipJSONWS(src, pos) }

// ScanJSONString scans a JSON string literal starting at src[pos] == '"'.
func ScanJSONString(src []byte, pos, end int, rejectControl bool) (next int, hasEsc, ok bool) {
	return compactprimary.ScanJSONString(src, pos, end, rejectControl)
}

// SkipJSONValue advances past one JSON value within src[:end].
func SkipJSONValue(src []byte, pos, end int, allowWS bool) int {
	return compactprimary.SkipJSONValue(src, pos, end, allowWS)
}

func scanCanonicalObjectMembers(src []byte, out []unionMember) ([]unionMember, bool) {
	var tmp [32]compactprimary.UnionMember
	ms, ok := compactprimary.ScanCanonicalObjectMembers(src, tmp[:0])
	if !ok {
		return out, false
	}
	for _, m := range ms {
		out = append(out, unionMember{keyStart: m.KeyStart, keyEnd: m.KeyEnd, valStart: m.ValStart, valEnd: m.ValEnd})
	}
	return out, true
}
