package sqlfunc

import (
	"errors"
	"fmt"

	"github.com/thesyncim/vibeexpr/sqltext"
)

func mapSQLTextErr(err error) error {
	switch {
	case errors.Is(err, sqltext.ErrOutputLimit):
		return ErrOutputLimit
	case errors.Is(err, sqltext.ErrRuntime):
		return fmt.Errorf("%w: %v", ErrRuntime, err)
	default:
		return err
	}
}

func appendLowerUTF8(dst, src []byte) []byte { return sqltext.AppendLowerUTF8(dst, src) }
func appendUpperUTF8(dst, src []byte) []byte { return sqltext.AppendUpperUTF8(dst, src) }

func trimSpaceBytes(src []byte, left, right bool) []byte {
	return sqltext.TrimSpaceBytes(src, left, right)
}

func trimCutsetBytes(src, cutset []byte, left, right bool) []byte {
	return sqltext.TrimCutsetBytes(src, cutset, left, right)
}

func runeCountFast(src []byte) int { return sqltext.RuneCount(src) }
func isASCII(src []byte) bool      { return sqltext.IsASCII(src) }

func appendReplaceBytes(dst, src, oldB, newB []byte, idx int) ([]byte, error) {
	out, err := sqltext.AppendReplaceBytes(dst, src, oldB, newB, idx)
	if err != nil {
		return out, mapSQLTextErr(err)
	}
	return out, nil
}

func evalSplitPart(src, delim []byte, field int64) ([]byte, error) {
	out, err := sqltext.SplitPartBytes(src, delim, field)
	if err != nil {
		return nil, mapSQLTextErr(err)
	}
	return out, nil
}

func evalSubstring(src []byte, start int64, hasLen bool, count int64) ([]byte, error) {
	out, err := sqltext.SubstringBytes(src, start, hasLen, count)
	if err != nil {
		return nil, mapSQLTextErr(err)
	}
	return out, nil
}

func evalLeft(src []byte, n int64) []byte  { return sqltext.LeftBytes(src, n) }
func evalRight(src []byte, n int64) []byte { return sqltext.RightBytes(src, n) }
func evalStrpos(src, sub []byte) int64     { return sqltext.StrposBytes(src, sub) }

func appendPadBytes(dst, src []byte, targetLen int64, fill []byte, padLeft bool) ([]byte, error) {
	out, err := sqltext.AppendPadBytes(dst, src, targetLen, fill, padLeft)
	if err != nil {
		return out, mapSQLTextErr(err)
	}
	return out, nil
}

func matchLike(text, pattern []byte, escape byte, foldCase bool) bool {
	return sqltext.MatchLike(text, pattern, escape, foldCase)
}
