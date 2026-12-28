package ext

import (
	"encoding/binary"
	"math"
	"strconv"

	"github.com/thesyncim/vibedb/internal/memlife"
)

const vectorStackMaxDims = 1536

const vectorMaxPooledDims = 8192

type vectorScratch struct {
	f32a []float32
	f32b []float32
	f64a []float64
	f64b []float64
}

var vectorScratchPool = memlife.NewPool(func() *vectorScratch {
	return &vectorScratch{
		f32a: make([]float32, 0, 64),
		f32b: make([]float32, 0, 64),
		f64a: make([]float64, 0, 64),
		f64b: make([]float64, 0, 64),
	}
}, (*vectorScratch).resetForPool)

func (sc *vectorScratch) resetForPool() bool {
	sc.f32a = memlife.ReuseCap(sc.f32a, vectorMaxPooledDims)
	sc.f32b = memlife.ReuseCap(sc.f32b, vectorMaxPooledDims)
	sc.f64a = memlife.ReuseCap(sc.f64a, vectorMaxPooledDims)
	sc.f64b = memlife.ReuseCap(sc.f64b, vectorMaxPooledDims)
	return true
}

// --- Zero-alloc pgvector text / packed-byte decoders -------------------------

var pow10Table = [...]float64{
	1e0, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9,
	1e10, 1e11, 1e12, 1e13, 1e14, 1e15, 1e16, 1e17, 1e18, 1e19,
	1e20, 1e21, 1e22,
}

// parseFloat64Bytes only returns finite values on success. The fast path
// bounds both mantissa and exponent. The fallback rejects NaN and infinity.
func parseFloat64Bytes(b []byte) (float64, error) {
	if len(b) == 0 {
		return 0, errInvalidText("empty number in vector literal")
	}
	i := 0
	neg := false
	if b[i] == '-' {
		neg = true
		i++
	} else if b[i] == '+' {
		i++
	}
	if i >= len(b) {
		return 0, errInvalidText("invalid number in vector literal")
	}

	var mant uint64
	digits := 0
	fracDigits := 0
	seenDot := false
	overflow := false

	for i < len(b) {
		c := b[i]
		if c >= '0' && c <= '9' {
			if digits < 18 {
				mant = mant*10 + uint64(c-'0')
				digits++
				if seenDot {
					fracDigits++
				}
			} else {
				overflow = true
				break
			}
			i++
		} else if c == '.' && !seenDot {
			seenDot = true
			i++
		} else {
			break
		}
	}
	if digits == 0 && !overflow {
		return 0, errInvalidText("invalid number in vector literal")
	}

	exp := -fracDigits
	if !overflow && i < len(b) && (b[i] == 'e' || b[i] == 'E') {
		i++
		expNeg := false
		if i < len(b) && (b[i] == '-' || b[i] == '+') {
			expNeg = b[i] == '-'
			i++
		}
		expStart := i
		expVal := 0
		for i < len(b) && b[i] >= '0' && b[i] <= '9' {
			if expVal < 1000 {
				expVal = expVal*10 + int(b[i]-'0')
			}
			i++
		}
		if i == expStart {
			return 0, errInvalidText("invalid exponent in vector literal")
		}
		if expNeg {
			exp -= expVal
		} else {
			exp += expVal
		}
	}

	if !overflow && i == len(b) && exp >= -22 && exp <= 22 {
		v := float64(mant)
		if exp > 0 {
			v *= pow10Table[exp]
		} else if exp < 0 {
			v /= pow10Table[-exp]
		}
		if neg {
			v = -v
		}
		return v, nil
	}

	// Fallback for >18 digits or extreme exponents.
	v, err := strconv.ParseFloat(string(b), 64)
	if err != nil || math.IsNaN(v) || math.IsInf(v, 0) {
		return 0, errInvalidText("invalid number in vector literal")
	}
	return v, nil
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

func trimASCIIWhitespace(b []byte) []byte {
	start := skipWS(b, 0)
	end := len(b)
	for end > start && isWS(b[end-1]) {
		end--
	}
	return b[start:end]
}

// ParseVectorTextF32 parses pgvector text syntax "[1.0, 2.5, -3]" into dst.
func ParseVectorTextF32(dst []float32, text []byte) ([]float32, error) {
	s := trimASCIIWhitespace(text)
	if len(s) < 2 || s[0] != '[' || s[len(s)-1] != ']' {
		return dst, errInvalidText("vector literal must start with '[' and end with ']'")
	}
	inner := trimASCIIWhitespace(s[1 : len(s)-1])
	if len(inner) == 0 {
		return dst, nil
	}
	i := 0
	for i < len(inner) {
		start := i
		for i < len(inner) && inner[i] != ',' {
			i++
		}
		tok := trimASCIIWhitespace(inner[start:i])
		v, err := parseFloat64Bytes(tok)
		if err != nil {
			return dst, err
		}
		dst = append(dst, float32(v))
		if i < len(inner) {
			i++ // skip ','
			if i == len(inner) {
				return dst, errInvalidText("trailing comma in vector literal")
			}
		}
	}
	return dst, nil
}

// decodePackedF32 appends little-endian float32s from packed bytes into dst.
func decodePackedF32(dst []float32, b []byte) ([]float32, error) {
	if len(b)%4 != 0 {
		return dst, errInvalidText("invalid packed float32 vector byte length")
	}
	n := len(b) / 4
	for i := 0; i < n; i++ {
		dst = append(dst, math.Float32frombits(binary.LittleEndian.Uint32(b[i*4:])))
	}
	return dst, nil
}

// decodePackedF64 appends little-endian float64s from packed bytes into dst.
func decodePackedF64(dst []float64, b []byte) ([]float64, error) {
	if len(b)%8 != 0 {
		return dst, errInvalidText("invalid packed float64 vector byte length")
	}
	n := len(b) / 8
	for i := 0; i < n; i++ {
		dst = append(dst, math.Float64frombits(binary.LittleEndian.Uint64(b[i*8:])))
	}
	return dst, nil
}

// --- ScalarFunc implementations (0 B/op, 0 allocs/op) ------------------------

type vectorOp uint8

const (
	vecOpL2 vectorOp = iota
	vecOpCosine
	vecOpInner
	vecOpL1
)

func evalVectorBinary(op vectorOp) ScalarFuncFunc {
	return func(dst []byte, args []Arg) ([]byte, Kind, bool, error) {
		if len(args) != 2 {
			return dst, KindNull, false, errInvalidArg("vector distance function expects 2 arguments")
		}
		a, b := args[0], args[1]

		// Zero-copy fast path: direct []float32 slices.
		if a.Kind == KindVector32 && b.Kind == KindVector32 && a.F32 != nil && b.F32 != nil {
			if len(a.F32) != len(b.F32) {
				return dst, KindNull, false, errDimMismatch(len(a.F32), len(b.F32))
			}
			return AppendFloat64(dst, applyVecOpF32(op, a.F32, b.F32)), KindFloat64, false, nil
		}

		// Zero-copy fast path: direct []float64 slices.
		if a.Kind == KindVector64 && b.Kind == KindVector64 && a.F64 != nil && b.F64 != nil {
			if len(a.F64) != len(b.F64) {
				return dst, KindNull, false, errDimMismatch(len(a.F64), len(b.F64))
			}
			return AppendFloat64(dst, applyVecOpF64(op, a.F64, b.F64)), KindFloat64, false, nil
		}

		// A mixed pair can borrow one caller vector. Only retain decoded
		// storage in the pool, or the next call could overwrite that input.
		if a.Kind == KindVector64 || b.Kind == KindVector64 {
			sc := vectorScratchPool.Get()
			va, err := argToF64(sc.f64a[:0], a)
			if err != nil {
				vectorScratchPool.Put(sc)
				return dst, KindNull, false, err
			}
			if a.Kind != KindVector64 || a.F64 == nil {
				sc.f64a = va
			}
			vb, err := argToF64(sc.f64b[:0], b)
			if err != nil {
				vectorScratchPool.Put(sc)
				return dst, KindNull, false, err
			}
			if b.Kind != KindVector64 || b.F64 == nil {
				sc.f64b = vb
			}
			if len(va) != len(vb) {
				la, lb := len(va), len(vb)
				vectorScratchPool.Put(sc)
				return dst, KindNull, false, errDimMismatch(la, lb)
			}
			res := applyVecOpF64(op, va, vb)
			vectorScratchPool.Put(sc)
			return AppendFloat64(dst, res), KindFloat64, false, nil
		}

		// Text or packed float32 path: use pooled scratch (0 allocs/op once warm,
		// supports arbitrary dimensions without stack escape).
		sc := vectorScratchPool.Get()
		va, err := argToF32(sc.f32a[:0], a)
		if err != nil {
			vectorScratchPool.Put(sc)
			return dst, KindNull, false, err
		}
		if a.Kind != KindVector32 || a.F32 == nil {
			sc.f32a = va
		}
		vb, err := argToF32(sc.f32b[:0], b)
		if err != nil {
			vectorScratchPool.Put(sc)
			return dst, KindNull, false, err
		}
		if b.Kind != KindVector32 || b.F32 == nil {
			sc.f32b = vb
		}
		if len(va) != len(vb) {
			la, lb := len(va), len(vb)
			vectorScratchPool.Put(sc)
			return dst, KindNull, false, errDimMismatch(la, lb)
		}
		res := applyVecOpF32(op, va, vb)
		vectorScratchPool.Put(sc)
		return AppendFloat64(dst, res), KindFloat64, false, nil
	}
}

func argToF32(dst []float32, arg Arg) ([]float32, error) {
	switch arg.Kind {
	case KindVector32:
		if arg.F32 != nil {
			return arg.F32, nil
		}
		return decodePackedF32(dst, arg.Bytes)
	case KindText, KindBytes:
		return ParseVectorTextF32(dst, arg.Bytes)
	default:
		return dst, errInvalidArg("expected vector or vector text literal")
	}
}

func argToF64(dst []float64, arg Arg) ([]float64, error) {
	switch arg.Kind {
	case KindVector64:
		if arg.F64 != nil {
			return arg.F64, nil
		}
		return decodePackedF64(dst, arg.Bytes)
	case KindVector32:
		if arg.F32 != nil {
			for _, v := range arg.F32 {
				dst = append(dst, float64(v))
			}
			return dst, nil
		}
		if len(arg.Bytes)%4 != 0 {
			return dst, errInvalidText("invalid packed float32 vector byte length")
		}
		n := len(arg.Bytes) / 4
		for i := 0; i < n; i++ {
			dst = append(dst, float64(math.Float32frombits(binary.LittleEndian.Uint32(arg.Bytes[i*4:]))))
		}
		return dst, nil
	case KindText, KindBytes:
		var tmp [vectorStackMaxDims]float32
		f32s, err := ParseVectorTextF32(tmp[:0], arg.Bytes)
		if err != nil {
			return dst, err
		}
		for _, v := range f32s {
			dst = append(dst, float64(v))
		}
		return dst, nil
	default:
		return dst, errInvalidArg("expected vector or vector text literal")
	}
}

func applyVecOpF32(op vectorOp, a, b []float32) float64 {
	switch op {
	case vecOpL2:
		return L2DistanceF32(a, b)
	case vecOpCosine:
		return CosineDistanceF32(a, b)
	case vecOpInner:
		return InnerProductF32(a, b)
	case vecOpL1:
		return L1DistanceF32(a, b)
	default:
		return 0
	}
}

func applyVecOpF64(op vectorOp, a, b []float64) float64 {
	switch op {
	case vecOpL2:
		return L2DistanceF64(a, b)
	case vecOpCosine:
		return CosineDistanceF64(a, b)
	case vecOpInner:
		return InnerProductF64(a, b)
	case vecOpL1:
		return L1DistanceF64(a, b)
	default:
		return 0
	}
}

func evalVectorDims(dst []byte, args []Arg) ([]byte, Kind, bool, error) {
	if len(args) != 1 {
		return dst, KindNull, false, errInvalidArg("vector_dims expects 1 argument")
	}
	a := args[0]
	switch a.Kind {
	case KindVector32:
		if a.F32 != nil {
			return AppendInt64(dst, int64(len(a.F32))), KindInt64, false, nil
		}
		if len(a.Bytes)%4 != 0 {
			return dst, KindNull, false, errInvalidText("invalid packed float32 vector")
		}
		return AppendInt64(dst, int64(len(a.Bytes)/4)), KindInt64, false, nil
	case KindVector64:
		if a.F64 != nil {
			return AppendInt64(dst, int64(len(a.F64))), KindInt64, false, nil
		}
		if len(a.Bytes)%8 != 0 {
			return dst, KindNull, false, errInvalidText("invalid packed float64 vector")
		}
		return AppendInt64(dst, int64(len(a.Bytes)/8)), KindInt64, false, nil
	case KindText, KindBytes:
		sc := vectorScratchPool.Get()
		v, err := ParseVectorTextF32(sc.f32a[:0], a.Bytes)
		if err != nil {
			vectorScratchPool.Put(sc)
			return dst, KindNull, false, err
		}
		sc.f32a = v
		dims := int64(len(v))
		vectorScratchPool.Put(sc)
		return AppendInt64(dst, dims), KindInt64, false, nil
	default:
		return dst, KindNull, false, errInvalidArg("vector_dims expects a vector argument")
	}
}

func evalVectorNorm(dst []byte, args []Arg) ([]byte, Kind, bool, error) {
	if len(args) != 1 {
		return dst, KindNull, false, errInvalidArg("vector_norm expects 1 argument")
	}
	a := args[0]
	switch a.Kind {
	case KindVector32:
		if a.F32 != nil {
			return AppendFloat64(dst, VectorNormF32(a.F32)), KindFloat64, false, nil
		}
		sc := vectorScratchPool.Get()
		v, err := decodePackedF32(sc.f32a[:0], a.Bytes)
		if err != nil {
			vectorScratchPool.Put(sc)
			return dst, KindNull, false, err
		}
		sc.f32a = v
		res := VectorNormF32(v)
		vectorScratchPool.Put(sc)
		return AppendFloat64(dst, res), KindFloat64, false, nil
	case KindVector64:
		if a.F64 != nil {
			return AppendFloat64(dst, VectorNormF64(a.F64)), KindFloat64, false, nil
		}
		sc := vectorScratchPool.Get()
		v, err := decodePackedF64(sc.f64a[:0], a.Bytes)
		if err != nil {
			vectorScratchPool.Put(sc)
			return dst, KindNull, false, err
		}
		sc.f64a = v
		res := VectorNormF64(v)
		vectorScratchPool.Put(sc)
		return AppendFloat64(dst, res), KindFloat64, false, nil
	case KindText, KindBytes:
		sc := vectorScratchPool.Get()
		v, err := ParseVectorTextF32(sc.f32a[:0], a.Bytes)
		if err != nil {
			vectorScratchPool.Put(sc)
			return dst, KindNull, false, err
		}
		sc.f32a = v
		res := VectorNormF32(v)
		vectorScratchPool.Put(sc)
		return AppendFloat64(dst, res), KindFloat64, false, nil
	default:
		return dst, KindNull, false, errInvalidArg("vector_norm expects a vector argument")
	}
}

// --- Vectorized BatchFunc implementations (0 B/op, 0 allocs/op) --------------

// A broadcast vector starts at offset zero in every row.
func (c *BatchColumn) vectorStride() int {
	if c.Broadcast {
		return 0
	}
	return c.Dims
}

func evalBatchVectorBinary(op vectorOp) BatchFuncFunc {
	return func(rows int, inputs []BatchColumn, out *BatchOutput) error {
		if len(inputs) != 2 {
			return errInvalidArg("batch vector function expects 2 input columns")
		}
		a, b := &inputs[0], &inputs[1]
		if a.Dims != b.Dims {
			return errDimMismatch(a.Dims, b.Dims)
		}
		dims := a.Dims
		dst := out.ResetFloat64(rows)
		if rows == 0 {
			return nil
		}
		strideA, strideB := a.vectorStride(), b.vectorStride()
		if a.Kind == KindVector32 && b.Kind == KindVector32 {
			for i := 0; i < rows; i++ {
				if a.IsNull(i) || b.IsNull(i) {
					out.Nulls[i] = true
					continue
				}
				ai, bi := i*strideA, i*strideB
				va := a.Float32[ai : ai+dims]
				vb := b.Float32[bi : bi+dims]
				dst[i] = applyVecOpF32(op, va, vb)
			}
			return nil
		}
		if a.Kind == KindVector64 && b.Kind == KindVector64 {
			for i := 0; i < rows; i++ {
				if a.IsNull(i) || b.IsNull(i) {
					out.Nulls[i] = true
					continue
				}
				ai, bi := i*strideA, i*strideB
				va := a.Float64[ai : ai+dims]
				vb := b.Float64[bi : bi+dims]
				dst[i] = applyVecOpF64(op, va, vb)
			}
			return nil
		}
		return errInvalidArg("batch vector function requires matching KindVector32 or KindVector64 columns")
	}
}

func evalBatchVectorNorm(rows int, inputs []BatchColumn, out *BatchOutput) error {
	if len(inputs) != 1 {
		return errInvalidArg("batch vector_norm expects 1 input column")
	}
	a := &inputs[0]
	dims, stride := a.Dims, a.vectorStride()
	dst := out.ResetFloat64(rows)
	if rows == 0 {
		return nil
	}
	if a.Kind == KindVector32 {
		for i := 0; i < rows; i++ {
			if a.IsNull(i) {
				out.Nulls[i] = true
				continue
			}
			start := i * stride
			va := a.Float32[start : start+dims]
			dst[i] = VectorNormF32(va)
		}
		return nil
	}
	if a.Kind == KindVector64 {
		for i := 0; i < rows; i++ {
			if a.IsNull(i) {
				out.Nulls[i] = true
				continue
			}
			start := i * stride
			va := a.Float64[start : start+dims]
			dst[i] = VectorNormF64(va)
		}
		return nil
	}
	return errInvalidArg("batch vector_norm requires KindVector32 or KindVector64 column")
}

func registerVector() {
	defaultRegistry.MustRegister(&Extension{
		Name:        "vector",
		Version:     "0.8.0",
		Comment:     "vector data type and ivfflat and hnsw access methods",
		Schema:      "public",
		Relocatable: true,
		ScalarFuncs: []ScalarFuncDef{
			{
				Name:       "l2_distance",
				MinArgs:    2,
				MaxArgs:    2,
				ReturnKind: KindFloat64,
				Strict:     true,
				Volatility: VolatilityImmutable,
				Func:       evalVectorBinary(vecOpL2),
			},
			{
				Name:       "cosine_distance",
				MinArgs:    2,
				MaxArgs:    2,
				ReturnKind: KindFloat64,
				Strict:     true,
				Volatility: VolatilityImmutable,
				Func:       evalVectorBinary(vecOpCosine),
			},
			{
				Name:       "inner_product",
				MinArgs:    2,
				MaxArgs:    2,
				ReturnKind: KindFloat64,
				Strict:     true,
				Volatility: VolatilityImmutable,
				Func:       evalVectorBinary(vecOpInner),
			},
			{
				Name:       "l1_distance",
				MinArgs:    2,
				MaxArgs:    2,
				ReturnKind: KindFloat64,
				Strict:     true,
				Volatility: VolatilityImmutable,
				Func:       evalVectorBinary(vecOpL1),
			},
			{
				Name:       "vector_dims",
				MinArgs:    1,
				MaxArgs:    1,
				ReturnKind: KindInt64,
				Strict:     true,
				Volatility: VolatilityImmutable,
				Func:       ScalarFuncFunc(evalVectorDims),
			},
			{
				Name:       "vector_norm",
				MinArgs:    1,
				MaxArgs:    1,
				ReturnKind: KindFloat64,
				Strict:     true,
				Volatility: VolatilityImmutable,
				Func:       ScalarFuncFunc(evalVectorNorm),
			},
			{
				Name:       "colbert_maxsim",
				MinArgs:    2,
				MaxArgs:    3,
				ReturnKind: KindFloat64,
				Strict:     true,
				Volatility: VolatilityImmutable,
				Func:       ScalarFuncFunc(evalColBERTMaxSim),
			},
			{
				Name:       "rrf_score",
				MinArgs:    1,
				MaxArgs:    2,
				ReturnKind: KindFloat64,
				Strict:     true,
				Volatility: VolatilityImmutable,
				Func:       ScalarFuncFunc(evalRRFScore),
			},
		},
		BatchFuncs: []BatchFuncDef{
			{
				Name:       "l2_distance",
				MinArgs:    2,
				MaxArgs:    2,
				ReturnKind: KindFloat64,
				Func:       evalBatchVectorBinary(vecOpL2),
			},
			{
				Name:       "cosine_distance",
				MinArgs:    2,
				MaxArgs:    2,
				ReturnKind: KindFloat64,
				Func:       evalBatchVectorBinary(vecOpCosine),
			},
			{
				Name:       "inner_product",
				MinArgs:    2,
				MaxArgs:    2,
				ReturnKind: KindFloat64,
				Func:       evalBatchVectorBinary(vecOpInner),
			},
			{
				Name:       "l1_distance",
				MinArgs:    2,
				MaxArgs:    2,
				ReturnKind: KindFloat64,
				Func:       evalBatchVectorBinary(vecOpL1),
			},
			{
				Name:       "vector_norm",
				MinArgs:    1,
				MaxArgs:    1,
				ReturnKind: KindFloat64,
				Func:       BatchFuncFunc(evalBatchVectorNorm),
			},
		},
	})
}
