package query

import (
	ext "github.com/thesyncim/vibedb-ext"
)

func appendPGToCharNumber(dst []byte, num statementScalarValue, fmtStr string) ([]byte, error) {
	v := num.value
	in := ext.PGNumberValue{
		IsInt:  v.isInt,
		IntVal: v.ival,
		Num:    v.num,
		Str:    v.sval,
	}
	switch v.kind {
	case kindNumber:
		in.Kind = ext.PGNumberKindDecimal
	case kindString:
		in.Kind = ext.PGNumberKindString
	default:
		in.Kind = ext.PGNumberKindInt
	}
	return ext.AppendPGToCharNumber(dst, in, fmtStr)
}
