package query

import (
	ext "github.com/thesyncim/vibedb-ext"
)

func appendPGToCharNumber(dst []byte, num statementScalarValue, fmtStr string) ([]byte, error) {
	v := num.Value
	in := ext.PGNumberValue{
		IsInt:  v.IsInt,
		IntVal: v.IVal,
		Num:    v.Num,
		Str:    v.SVal,
	}
	switch v.Kind {
	case kindNumber:
		in.Kind = ext.PGNumberKindDecimal
	case kindString:
		in.Kind = ext.PGNumberKindString
	default:
		in.Kind = ext.PGNumberKindInt
	}
	return ext.AppendPGToCharNumber(dst, in, fmtStr)
}
