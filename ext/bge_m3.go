//go:build !nocolbert

package ext

import (
	"fmt"
	"math"

	"github.com/thesyncim/vibedb/internal/colbert"
	"github.com/thesyncim/vibedb/internal/hybrid"
)

// parseTokenMatrixF32 parses a JSON 2D array of float32 token vectors
// (`[[0.1,0.2],[0.3,0.4]]`) into dst with zero heap allocations once dst has
// capacity. Returns the flat token slice and the uniform per-token dimension.
func parseTokenMatrixF32(dst []float32, b []byte) ([]float32, int, error) {
	out := dst[:0]
	i := skipWS(b, 0)
	if i >= len(b) || b[i] != '[' {
		return out, 0, errInvalidText("colbert_maxsim expects a JSON array of token vectors")
	}
	i = skipWS(b, i+1)
	if i < len(b) && b[i] == ']' {
		i = skipWS(b, i+1)
		if i != len(b) {
			return out, 0, errInvalidText("trailing characters after token matrix")
		}
		return out, 0, nil
	}

	dim := -1
	for {
		if i >= len(b) || b[i] != '[' {
			return out, 0, errInvalidText("expected '[' for token vector in colbert_maxsim")
		}
		i = skipWS(b, i+1)
		tokStart := len(out)
		if i < len(b) && b[i] == ']' {
			i++
		} else {
			for {
				numStart := i
				for i < len(b) && b[i] != ',' && b[i] != ']' && !isWS(b[i]) {
					i++
				}
				if i == numStart {
					return out, 0, errInvalidText("empty number in token vector")
				}
				v, err := parseFloat64Bytes(b[numStart:i])
				if err != nil {
					return out, 0, err
				}
				if math.IsNaN(v) || math.IsInf(v, 0) {
					return out, 0, errInvalidText("non-finite float in token vector")
				}
				out = append(out, float32(v))
				i = skipWS(b, i)
				if i >= len(b) {
					return out, 0, errInvalidText("unterminated token vector")
				}
				if b[i] == ',' {
					i = skipWS(b, i+1)
					continue
				}
				if b[i] == ']' {
					i++
					break
				}
				return out, 0, errInvalidText("unexpected character in token vector")
			}
		}
		tokDim := len(out) - tokStart
		if tokDim == 0 {
			return out, 0, errInvalidText("token vector cannot be empty")
		}
		if dim < 0 {
			dim = tokDim
		} else if tokDim != dim {
			return out, 0, errInvalidText(fmt.Sprintf("inconsistent token vector dimensions: %d vs %d", dim, tokDim))
		}
		i = skipWS(b, i)
		if i >= len(b) {
			return out, 0, errInvalidText("unterminated token matrix")
		}
		if b[i] == ',' {
			i = skipWS(b, i+1)
			continue
		}
		if b[i] == ']' {
			i = skipWS(b, i+1)
			if i != len(b) {
				return out, 0, errInvalidText("trailing characters after token matrix")
			}
			return out, dim, nil
		}
		return out, 0, errInvalidText("unexpected character in token matrix")
	}
}

func skipWS(b []byte, i int) int {
	for i < len(b) && isWS(b[i]) {
		i++
	}
	return i
}

func isWS(c byte) bool {
	return c == ' ' || c == '\t' || c == '\n' || c == '\r'
}

// evalColBERTMaxSim evaluates colbert_maxsim(query_tokens, doc_tokens [, dim])
// using internal/colbert.MaxSimF32 with pooled scratch buffers (0 allocs/op warm).
func evalColBERTMaxSim(dst []byte, args []Arg) ([]byte, Kind, bool, error) {
	if len(args) < 2 || len(args) > 3 {
		return dst, KindNull, false, errInvalidArg("colbert_maxsim expects 2 or 3 arguments")
	}
	a, b := args[0], args[1]
	if (a.Kind != KindText && a.Kind != KindBytes) || (b.Kind != KindText && b.Kind != KindBytes) {
		return dst, KindNull, false, errInvalidArg("colbert_maxsim expects JSON/text token matrix arguments")
	}

	sc := vectorScratchPool.Get().(*vectorScratch)
	var qa, db []float32
	var dim int
	var err error
	if len(args) == 3 {
		d64, ok := argAsFloat64(args[2])
		if !ok || d64 <= 0 || d64 != math.Trunc(d64) {
			vectorScratchPool.Put(sc)
			return dst, KindNull, false, errInvalidArg("colbert_maxsim dimension must be a positive integer")
		}
		dim = int(d64)
		qa, err = ParseVectorTextF32(sc.f32a[:0], a.Bytes)
		if err != nil {
			vectorScratchPool.Put(sc)
			return dst, KindNull, false, err
		}
		sc.f32a = qa
		db, err = ParseVectorTextF32(sc.f32b[:0], b.Bytes)
		if err != nil {
			vectorScratchPool.Put(sc)
			return dst, KindNull, false, err
		}
		sc.f32b = db
		if len(qa)%dim != 0 || len(db)%dim != 0 {
			vectorScratchPool.Put(sc)
			return dst, KindNull, false, errInvalidArg("colbert_maxsim flat vector length must be a multiple of dim")
		}
	} else {
		var dimA, dimB int
		qa, dimA, err = parseTokenMatrixF32(sc.f32a[:0], a.Bytes)
		if err != nil {
			vectorScratchPool.Put(sc)
			return dst, KindNull, false, err
		}
		sc.f32a = qa
		db, dimB, err = parseTokenMatrixF32(sc.f32b[:0], b.Bytes)
		if err != nil {
			vectorScratchPool.Put(sc)
			return dst, KindNull, false, err
		}
		sc.f32b = db
		if dimA == 0 || dimB == 0 {
			vectorScratchPool.Put(sc)
			return AppendFloat64(dst, 0), KindFloat64, false, nil
		}
		if dimA != dimB {
			vectorScratchPool.Put(sc)
			return dst, KindNull, false, errDimMismatch(dimA, dimB)
		}
		dim = dimA
	}

	var score float64
	if len(qa) > 0 && len(db) > 0 && dim > 0 {
		score = float64(colbert.MaxSimF32(qa, db, dim))
	}
	vectorScratchPool.Put(sc)
	return AppendFloat64(dst, score), KindFloat64, false, nil
}

// evalRRFScore evaluates rrf_score(rank [, k]) = 1.0 / (k + rank), defaulting
// k to hybrid.DefaultRRFK (60.0), at 0 B/op, 0 allocs/op.
func evalRRFScore(dst []byte, args []Arg) ([]byte, Kind, bool, error) {
	if len(args) < 1 || len(args) > 2 {
		return dst, KindNull, false, errInvalidArg("rrf_score expects 1 or 2 arguments")
	}
	rank, ok := argAsFloat64(args[0])
	if !ok {
		return dst, KindNull, false, errInvalidArg("rrf_score rank must be numeric")
	}
	k := float64(hybrid.DefaultRRFK)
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
