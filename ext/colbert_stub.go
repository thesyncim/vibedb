//go:build nocolbert

package ext

import "math"

// defaultRRFK matches internal/hybrid.DefaultRRFK without importing
// internal/hybrid or internal/colbert when built with -tags nocolbert.
const defaultRRFK = 60.0

func evalColBERTMaxSim(dst []byte, _ []Arg) ([]byte, Kind, bool, error) {
	return dst, KindNull, false, errInvalidArg("colbert_maxsim is disabled in builds with -tags nocolbert")
}

// evalRRFScore evaluates rrf_score(rank [, k]) = 1.0 / (k + rank), defaulting
// k to defaultRRFK (60.0), at 0 B/op, 0 allocs/op.
func evalRRFScore(dst []byte, args []Arg) ([]byte, Kind, bool, error) {
	if len(args) < 1 || len(args) > 2 {
		return dst, KindNull, false, errInvalidArg("rrf_score expects 1 or 2 arguments")
	}
	rank, ok := argAsFloat64(args[0])
	if !ok {
		return dst, KindNull, false, errInvalidArg("rrf_score rank must be numeric")
	}
	k := defaultRRFK
	if len(args) == 2 {
		kv, ok := argAsFloat64(args[1])
		if !ok || kv < 0 {
			return dst, KindNull, false, errInvalidArg("rrf_score k must be a non-negative number")
		}
		k = kv
	}
	if rank <= 0 || k+rank <= 0 {
		return AppendFloat64(dst, 0), KindFloat64, false, nil
	}
	return AppendFloat64(dst, 1.0/(k+rank)), KindFloat64, false, nil
}

func argAsFloat64(a Arg) (float64, bool) {
	switch a.Kind {
	case KindInt64:
		return float64(a.Int64), true
	case KindFloat64:
		if math.IsNaN(a.Float) || math.IsInf(a.Float, 0) {
			return 0, false
		}
		return a.Float, true
	case KindText, KindBytes:
		v, err := parseFloat64Bytes(a.Bytes)
		if err != nil || math.IsNaN(v) || math.IsInf(v, 0) {
			return 0, false
		}
		return v, true
	default:
		return 0, false
	}
}
