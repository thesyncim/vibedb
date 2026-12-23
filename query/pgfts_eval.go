package query

import (
	"bytes"
	"fmt"
	"math"
	"strconv"

	"github.com/thesyncim/vibedb/ext"
	"github.com/thesyncim/vibedb/internal/pgfts"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
)

// pgftsEvalScratch owns reusable pgfts TSVector and TSQuery scratch buffers
// stored behind a lazy pointer inside extEvalState so statementScalar retains
// its exact pinned layout (1176 B on 64-bit / 604 B on 32-bit) and warm PG FTS
// SQL evaluations run at 0 B/op, 0 allocs/op.
type pgftsEvalScratch struct {
	tsvA     pgfts.TSVector
	tsvB     pgfts.TSVector
	tsvOut   pgfts.TSVector
	tsq      pgfts.TSQuery
	tsqRaw   []byte
	tsqValid bool

	fnName   string
	fnArgc   int
	fnCfgRaw []byte
	fnInRaw  []byte
	fnOutRaw []byte
	fnValid  bool
}

func (r *statementScalar) ensurePGFTSScratch() *pgftsEvalScratch {
	st := r.ensureExtState()
	if st.pgfts == nil {
		st.pgfts = &pgftsEvalScratch{}
	}
	return st.pgfts
}

func isPGFTSFuncName(name string) bool {
	switch name {
	case "to_tsvector", "setweight", "strip",
		"to_tsquery", "plainto_tsquery", "phraseto_tsquery", "websearch_to_tsquery",
		"ts_rank", "ts_rank_cd", "ts_headline", "tsvector_to_array":
		return true
	default:
		return false
	}
}

func pgftsScalarFuncValueType(name string) (ValueType, bool) {
	switch name {
	case "to_tsvector", "setweight", "strip",
		"to_tsquery", "plainto_tsquery", "phraseto_tsquery", "websearch_to_tsquery",
		"ts_headline":
		return TypeString, true
	case "ts_rank", "ts_rank_cd":
		return TypeNumber, true
	case "tsvector_to_array":
		// text[] is a JSON array, typed like string_to_array.
		return TypeAny, true
	default:
		return TypeAny, false
	}
}

// isTSVectorScalarNode reports whether node idx produces a PostgreSQL tsvector
// value so `tsv1 || tsv2` routes to pgfts.ConcatInto instead of raw text concat.
func (r *statementScalar) isTSVectorScalarNode(idx int32) bool {
	if idx < 0 || int(idx) >= len(r.nodes) {
		return false
	}
	node := &r.nodes[idx]
	switch node.kind {
	case statementScalarFunc:
		return node.funcName == "to_tsvector" || node.funcName == "setweight" || node.funcName == "strip"
	case statementScalarBinary:
		if node.op == sqlast.ScalarConcat {
			return r.isTSVectorScalarNode(node.left) || r.isTSVectorScalarNode(node.right)
		}
	}
	return false
}

// evalPGFTSFunc evaluates PostgreSQL FTS built-in scalar functions directly
// against internal/pgfts using lazy per-statement scratch (0 allocs/op warm).
func (r *statementScalar) evalPGFTSFunc(
	name string,
	argIdx []int32,
	arena *[]byte,
) (statementScalarValue, error) {
	// All PG FTS functions are STRICT (return NULL if any argument is NULL).
	for _, idx := range argIdx {
		if r.values[idx].isNull() {
			return nullScalarValue(), nil
		}
	}
	sc := r.ensurePGFTSScratch()
	argc := len(argIdx)

	switch name {
	case "to_tsvector":
		cfg := pgfts.ConfigEnglish
		var docBytes []byte
		switch argc {
		case 1:
			a := scalarValueToExtArg(r.values[argIdx[0]])
			docBytes = a.Bytes
		case 2:
			cfgArg := scalarValueToExtArg(r.values[argIdx[0]])
			var err error
			cfg, err = pgfts.ParseConfig(byteview.String(cfgArg.Bytes))
			if err != nil {
				return statementScalarValue{}, err
			}
			docBytes = scalarValueToExtArg(r.values[argIdx[1]]).Bytes
		default:
			return statementScalarValue{}, fmt.Errorf("%w: to_tsvector expects 1 or 2 arguments, got %d", ErrScalarType, argc)
		}
		pgfts.ToTSVectorBytesInto(&sc.tsvOut, cfg, docBytes)
		start := len(*arena)
		*arena = pgfts.FormatTSVectorAppend(*arena, &sc.tsvOut)
		return arenaStringValue(arena, start), nil

	case "setweight":
		if argc != 2 {
			return statementScalarValue{}, fmt.Errorf("%w: setweight expects 2 arguments, got %d", ErrScalarType, argc)
		}
		tsvArg := scalarValueToExtArg(r.values[argIdx[0]])
		wArg := scalarValueToExtArg(r.values[argIdx[1]])
		if len(wArg.Bytes) == 0 {
			return statementScalarValue{}, fmt.Errorf("%w: setweight label must be 'A', 'B', 'C', or 'D'", ErrScalarType)
		}
		w, err := pgfts.ParseWeight(wArg.Bytes[0])
		if err != nil {
			return statementScalarValue{}, err
		}
		if err := parseTSVectorOrTextInto(&sc.tsvA, tsvArg.Bytes); err != nil {
			return statementScalarValue{}, err
		}
		pgfts.SetWeightInto(&sc.tsvOut, &sc.tsvA, w)
		start := len(*arena)
		*arena = pgfts.FormatTSVectorAppend(*arena, &sc.tsvOut)
		return arenaStringValue(arena, start), nil

	case "strip":
		if argc != 1 {
			return statementScalarValue{}, fmt.Errorf("%w: strip expects 1 argument, got %d", ErrScalarType, argc)
		}
		tsvArg := scalarValueToExtArg(r.values[argIdx[0]])
		if err := parseTSVectorOrTextInto(&sc.tsvA, tsvArg.Bytes); err != nil {
			return statementScalarValue{}, err
		}
		pgfts.StripInto(&sc.tsvOut, &sc.tsvA)
		start := len(*arena)
		*arena = pgfts.FormatTSVectorAppend(*arena, &sc.tsvOut)
		return arenaStringValue(arena, start), nil

	case "tsvector_to_array":
		// The lexemes in the tsvector's sorted order, without positions or
		// weights.
		if argc != 1 {
			return statementScalarValue{}, fmt.Errorf("%w: tsvector_to_array expects 1 argument, got %d", ErrScalarType, argc)
		}
		if err := parseTSVectorOrTextInto(&sc.tsvA, scalarValueToExtArg(r.values[argIdx[0]]).Bytes); err != nil {
			return statementScalarValue{}, err
		}
		start := len(*arena)
		*arena = append(*arena, '[')
		for i := 0; i < sc.tsvA.Len(); i++ {
			if i > 0 {
				*arena = append(*arena, ',')
			}
			*arena = appendJSONString(*arena, byteview.String(sc.tsvA.LexemeBytes(i)))
		}
		*arena = append(*arena, ']')
		return arenaJSONValue(arena, start), nil

	case "to_tsquery", "plainto_tsquery", "phraseto_tsquery", "websearch_to_tsquery":
		var cfgBytes, qBytes []byte
		switch argc {
		case 1:
			qBytes = scalarValueToExtArg(r.values[argIdx[0]]).Bytes
		case 2:
			cfgBytes = scalarValueToExtArg(r.values[argIdx[0]]).Bytes
			qBytes = scalarValueToExtArg(r.values[argIdx[1]]).Bytes
		default:
			return statementScalarValue{}, fmt.Errorf("%w: %s expects 1 or 2 arguments, got %d", ErrScalarType, name, argc)
		}
		if sc.fnValid && sc.fnName == name && sc.fnArgc == argc &&
			bytes.Equal(sc.fnCfgRaw, cfgBytes) && bytes.Equal(sc.fnInRaw, qBytes) {
			start := len(*arena)
			*arena = append(*arena, sc.fnOutRaw...)
			return arenaStringValue(arena, start), nil
		}
		cfg := pgfts.ConfigEnglish
		if argc == 2 {
			var err error
			cfg, err = pgfts.ParseConfig(byteview.String(cfgBytes))
			if err != nil {
				return statementScalarValue{}, err
			}
		}
		qStr := byteview.String(qBytes)
		sc.tsqValid = false
		sc.fnValid = false
		switch name {
		case "to_tsquery":
			if err := pgfts.ToTSQueryInto(&sc.tsq, cfg, qStr); err != nil {
				return statementScalarValue{}, err
			}
		case "plainto_tsquery":
			pgfts.PlainToTSQueryInto(&sc.tsq, cfg, qStr)
		case "phraseto_tsquery":
			pgfts.PhraseToTSQueryInto(&sc.tsq, cfg, qStr)
		case "websearch_to_tsquery":
			pgfts.WebsearchToTSQueryInto(&sc.tsq, cfg, qStr)
		}
		start := len(*arena)
		*arena = pgfts.FormatTSQueryAppend(*arena, &sc.tsq)
		out := (*arena)[start:]
		sc.tsqRaw = append(sc.tsqRaw[:0], out...)
		sc.tsqValid = true
		sc.fnName = name
		sc.fnArgc = argc
		sc.fnCfgRaw = append(sc.fnCfgRaw[:0], cfgBytes...)
		sc.fnInRaw = append(sc.fnInRaw[:0], qBytes...)
		sc.fnOutRaw = append(sc.fnOutRaw[:0], out...)
		sc.fnValid = true
		return arenaStringValue(arena, start), nil

	case "ts_rank", "ts_rank_cd":
		if argc < 2 || argc > 4 {
			return statementScalarValue{}, fmt.Errorf("%w: %s expects 2..4 arguments, got %d", ErrScalarType, name, argc)
		}
		weights := pgfts.DefaultWeights
		norm := uint32(pgfts.RankNormNone)
		tsvPos := 0
		if argc >= 3 {
			// Check if arg 0 is a weights array (e.g. '{0.1,0.2,0.4,1.0}' or [0.1,0.2,0.4,1.0]).
			if w, ok := tryParseTSRankWeights(r.values[argIdx[0]]); ok {
				weights = w
				tsvPos = 1
			}
		}
		tsqPos := tsvPos + 1
		if tsqPos >= argc {
			return statementScalarValue{}, fmt.Errorf("%w: %s missing tsquery argument", ErrScalarType, name)
		}
		if tsqPos+1 < argc {
			nArg := scalarValueToExtArg(r.values[argIdx[tsqPos+1]])
			switch nArg.Kind {
			case ext.KindInt64:
				if nArg.Int64 >= 0 {
					norm = uint32(nArg.Int64)
				}
			case ext.KindFloat64:
				if nArg.Float >= 0 {
					norm = uint32(nArg.Float)
				}
			default:
				return statementScalarValue{}, fmt.Errorf("%w: %s normalization argument must be an integer", ErrScalarType, name)
			}
		}
		tsvArg := scalarValueToExtArg(r.values[argIdx[tsvPos]])
		tsqArg := scalarValueToExtArg(r.values[argIdx[tsqPos]])
		if err := parseTSVectorOrTextInto(&sc.tsvA, tsvArg.Bytes); err != nil {
			return statementScalarValue{}, err
		}
		if err := parseCachedTSQueryInto(sc, tsqArg.Bytes); err != nil {
			return statementScalarValue{}, err
		}
		var score float32
		if name == "ts_rank_cd" {
			score = pgfts.RankCD(&sc.tsvA, &sc.tsq, weights, norm)
		} else {
			score = pgfts.Rank(&sc.tsvA, &sc.tsq, weights, norm)
		}
		f := float64(score)
		if math.IsNaN(f) || math.IsInf(f, 0) {
			f = 0
		}
		return statementScalarValue{value: arenaFloatScalar(arena, f)}, nil

	case "ts_headline":
		if argc < 2 || argc > 4 {
			return statementScalarValue{}, fmt.Errorf("%w: ts_headline expects 2..4 arguments, got %d", ErrScalarType, argc)
		}
		cfg := pgfts.ConfigEnglish
		opts := pgfts.DefaultHeadlineOptions()
		docPos := 0
		if argc == 4 {
			var err error
			cfg, err = pgfts.ParseConfig(byteview.String(scalarValueToExtArg(r.values[argIdx[0]]).Bytes))
			if err != nil {
				return statementScalarValue{}, err
			}
			docPos = 1
			opts, err = pgfts.ParseHeadlineOptions(byteview.String(scalarValueToExtArg(r.values[argIdx[3]]).Bytes))
			if err != nil {
				return statementScalarValue{}, err
			}
		} else if argc == 3 {
			// Disambiguate ts_headline(config, doc, tsq) vs ts_headline(doc, tsq, opts).
			first := byteview.String(scalarValueToExtArg(r.values[argIdx[0]]).Bytes)
			if parsedCfg, err := pgfts.ParseConfig(first); err == nil {
				cfg = parsedCfg
				docPos = 1
			} else {
				parsedOpts, oErr := pgfts.ParseHeadlineOptions(byteview.String(scalarValueToExtArg(r.values[argIdx[2]]).Bytes))
				if oErr != nil {
					return statementScalarValue{}, oErr
				}
				opts = parsedOpts
			}
		}
		docStr := byteview.String(scalarValueToExtArg(r.values[argIdx[docPos]]).Bytes)
		tsqBytes := scalarValueToExtArg(r.values[argIdx[docPos+1]]).Bytes
		if err := parseCachedTSQueryInto(sc, tsqBytes); err != nil {
			return statementScalarValue{}, err
		}
		start := len(*arena)
		*arena = pgfts.HeadlineAppend(*arena, cfg, docStr, &sc.tsq, opts)
		return arenaStringValue(arena, start), nil
	}

	return statementScalarValue{}, fmt.Errorf("query: unsupported PG FTS function %q", name)
}

func parseTSVectorOrTextInto(dst *pgfts.TSVector, b []byte) error {
	if len(b) == 0 {
		dst.Reset()
		return nil
	}
	if err := pgfts.ParseTSVectorInto(dst, byteview.String(b)); err == nil {
		return nil
	}
	// Fallback: PostgreSQL allows implicit text -> tsvector conversion for raw text.
	pgfts.ToTSVectorBytesInto(dst, pgfts.ConfigSimple, b)
	return nil
}

func parseCachedTSQueryInto(sc *pgftsEvalScratch, raw []byte) error {
	if sc.tsqValid && bytes.Equal(sc.tsqRaw, raw) {
		return nil
	}
	if err := pgfts.ParseTSQueryInto(&sc.tsq, byteview.String(raw)); err != nil {
		return err
	}
	sc.tsqRaw = append(sc.tsqRaw[:0], raw...)
	sc.tsqValid = true
	return nil
}

func tryParseTSRankWeights(v statementScalarValue) ([4]float32, bool) {
	var raw []byte
	if v.value.kind == kindContainer {
		raw = v.value.raw
	} else if v.value.kind == kindString {
		s := trimSQLSpace(v.value.sval)
		if len(s) >= 2 && (s[0] == '{' || s[0] == '[') && (s[len(s)-1] == '}' || s[len(s)-1] == ']') {
			raw = byteview.Bytes(s)
		}
	}
	if len(raw) < 2 {
		return pgfts.DefaultWeights, false
	}
	inner := bytes.TrimSpace(raw[1 : len(raw)-1])
	var weights [4]float32
	count := 0
	for len(inner) > 0 && count < 4 {
		comma := bytes.IndexByte(inner, ',')
		var part []byte
		if comma < 0 {
			part = bytes.TrimSpace(inner)
			inner = nil
		} else {
			part = bytes.TrimSpace(inner[:comma])
			inner = inner[comma+1:]
		}
		f, err := strconv.ParseFloat(byteview.String(part), 32)
		if err != nil {
			return pgfts.DefaultWeights, false
		}
		weights[count] = float32(f)
		count++
	}
	if count != 4 || len(inner) > 0 {
		return pgfts.DefaultWeights, false
	}
	return weights, true
}

// evalTSMatch evaluates PostgreSQL's `tsvector @@ tsquery` match operator at
// 0 B/op, 0 allocs/op on warm row loops.
func (r *statementScalar) evalTSMatch(left, right statementScalarValue) (statementScalarValue, error) {
	if left.isNull() || right.isNull() {
		return nullScalarValue(), nil
	}
	sc := r.ensurePGFTSScratch()
	lArg := scalarValueToExtArg(left)
	rArg := scalarValueToExtArg(right)
	if err := parseTSVectorOrTextInto(&sc.tsvA, lArg.Bytes); err != nil {
		return statementScalarValue{}, err
	}
	if err := parseCachedTSQueryInto(sc, rArg.Bytes); err != nil {
		return statementScalarValue{}, err
	}
	return statementScalarValue{value: scalar{kind: kindBool, bval: pgfts.Match(&sc.tsvA, &sc.tsq)}}, nil
}

// evalTSVectorConcat evaluates PostgreSQL's `tsvector || tsvector` position-shifting
// merge operator at 0 B/op, 0 allocs/op.
func (r *statementScalar) evalTSVectorConcat(
	left, right statementScalarValue,
	arena *[]byte,
) (statementScalarValue, error) {
	if left.isNull() || right.isNull() {
		return nullScalarValue(), nil
	}
	sc := r.ensurePGFTSScratch()
	lArg := scalarValueToExtArg(left)
	rArg := scalarValueToExtArg(right)
	if err := parseTSVectorOrTextInto(&sc.tsvA, lArg.Bytes); err != nil {
		return statementScalarValue{}, err
	}
	if err := parseTSVectorOrTextInto(&sc.tsvB, rArg.Bytes); err != nil {
		return statementScalarValue{}, err
	}
	pgfts.ConcatInto(&sc.tsvOut, &sc.tsvA, &sc.tsvB)
	start := len(*arena)
	*arena = pgfts.FormatTSVectorAppend(*arena, &sc.tsvOut)
	return arenaStringValue(arena, start), nil
}

// evalScalarOverlaps evaluates PostgreSQL's `&&` operator for both DATERANGE
// values and JSON/SQL arrays with zero heap allocations.
func evalScalarOverlaps(left, right statementScalarValue) (statementScalarValue, error) {
	if left.isNull() || right.isNull() {
		return nullScalarValue(), nil
	}
	// 1. DATERANGE overlap when both sides are range strings.
	if left.value.kind == kindString && right.value.kind == kindString {
		a, errA := ext.ParseDateRange(byteview.Bytes(left.value.sval))
		if errA == nil {
			b, errB := ext.ParseDateRange(byteview.Bytes(right.value.sval))
			if errB == nil {
				return statementScalarValue{value: scalar{kind: kindBool, bval: a.Overlaps(b)}}, nil
			}
		}
	}
	// 2. JSON array overlap (any common element).
	lRaw := left.value.raw
	if len(lRaw) == 0 && (left.direct || left.exact) {
		lRaw = left.cell.raw
	}
	rRaw := right.value.raw
	if len(rRaw) == 0 && (right.direct || right.exact) {
		rRaw = right.cell.raw
	}
	if len(lRaw) >= 2 && lRaw[0] == '[' && len(rRaw) >= 2 && rRaw[0] == '[' {
		overlap := false
		_ = vibejson.EachArray(lRaw, func(_ int, le vibejson.RawValue) error {
			if overlap {
				return nil
			}
			_ = vibejson.EachArray(rRaw, func(_ int, re vibejson.RawValue) error {
				if !overlap && bytes.Equal(bytes.TrimSpace(le.Src), bytes.TrimSpace(re.Src)) {
					overlap = true
				}
				return nil
			})
			return nil
		})
		return statementScalarValue{value: scalar{kind: kindBool, bval: overlap}}, nil
	}
	return statementScalarValue{}, &ScalarTypeError{
		Operation: "overlaps",
		Left:      valueTypeOfScalar(left.value),
		Right:     valueTypeOfScalar(right.value),
	}
}
