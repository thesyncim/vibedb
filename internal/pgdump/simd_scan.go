package pgdump

import "github.com/thesyncim/vibedb/internal/textscan"

func findTabOrSlash(b []byte) (int, bool) {
	pos := textscan.FindEither(b, '\t', '\\')
	return pos, pos >= 0 && b[pos] == '\\'
}

func isSQLNormalSpecial(c byte) bool {
	return c <= ' ' || c == ';' || c == '-' || c == '/' || c == '\'' || c == '"' || c == '$' || (c|0x20) == 'e'
}

func findSQLNormalSpecialScalar(b []byte) int {
	for i, c := range b {
		if isSQLNormalSpecial(c) {
			return i
		}
	}
	return -1
}
