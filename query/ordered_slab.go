package query

import "github.com/thesyncim/vibedb-ext/slab"

func toSlabScalar(s scalar) slab.Scalar {
	switch s.kind {
	case kindNull:
		if s.raw != nil {
			return slab.NewNullScalar()
		}
		return slab.NewAbsentNullScalar()
	case kindBool:
		return slab.NewBoolScalar(s.bval)
	case kindNumber:
		if s.isInt {
			return slab.NewIntRawScalar(s.ival, s.num, s.raw)
		}
		return slab.NewNumberRawScalar(s.num, s.raw)
	case kindString:
		return slab.NewStringRawScalar(s.sval, s.raw)
	case kindContainer:
		return slab.NewContainerRawScalar(s.sval, s.raw)
	default:
		return slab.NewAbsentNullScalar()
	}
}

func fromSlabScalar(s slab.Scalar) scalar {
	switch s.Kind() {
	case slab.KindNull:
		return scalar{kind: kindNull, raw: s.Raw()}
	case slab.KindBool:
		return scalar{kind: kindBool, bval: s.BoolValue(), raw: s.Raw()}
	case slab.KindNumber:
		iv, isInt := s.IntValue()
		return scalar{kind: kindNumber, isInt: isInt, ival: iv, num: s.Num(), raw: s.Raw()}
	case slab.KindString:
		return scalar{kind: kindString, sval: s.StringValue(), raw: s.Raw()}
	case slab.KindContainer:
		return scalar{kind: kindContainer, sval: s.StringValue(), raw: s.Raw()}
	default:
		return scalar{kind: kindNull}
	}
}

func appendSlabScalar(dst []byte, s scalar) []byte {
	return slab.AppendSlabScalar(dst, toSlabScalar(s))
}

func decodeSlabScalar(b []byte, pos int) (scalar, int) {
	s, next := slab.DecodeSlabScalar(b, pos)
	return fromSlabScalar(s), next
}

func skipSlabScalar(b []byte, pos int) int {
	return slab.SkipSlabScalar(b, pos)
}

func compareSlabScalar(ab []byte, ap int, bb []byte, bp int, dir Direction) (int, int, int) {
	return slab.CompareSlabScalar(ab, ap, bb, bp, slab.Direction(dir))
}
