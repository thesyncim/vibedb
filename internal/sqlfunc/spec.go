package sqlfunc

import (
	"bytes"
	"errors"
	"fmt"
	"strings"

	"github.com/thesyncim/vibedb/internal/bytemap"
)

// Execution safety limits enforced at runtime to prevent DoS.
const (
	// MaxLoopIterations caps total loop iterations per top-level evaluation.
	MaxLoopIterations = 100_000
	// MaxRecursionDepth caps nested / recursive SQL/PLpgSQL function call depth.
	MaxRecursionDepth = 64
	// MaxOutputBytes caps the size of a single scalar string/array result to prevent OOM.
	MaxOutputBytes = 4 << 20
)

// Sentinel errors returned by compilation, registry, and VM execution.
var (
	ErrFunctionExists    = errors.New("sqlfunc: function already exists")
	ErrFunctionNotFound  = errors.New("sqlfunc: function not found")
	ErrInvalidSpec       = errors.New("sqlfunc: invalid function specification")
	ErrCompile           = errors.New("sqlfunc: compile error")
	ErrRuntime           = errors.New("sqlfunc: runtime error")
	ErrArityMismatch     = errors.New("sqlfunc: argument count mismatch")
	ErrTypeMismatch      = errors.New("sqlfunc: type mismatch")
	ErrDivisionByZero    = errors.New("sqlfunc: division by zero")
	ErrMaxLoopIterations = errors.New("sqlfunc: maximum loop iterations exceeded")
	ErrMaxRecursionDepth = errors.New("sqlfunc: maximum recursion depth exceeded")
	ErrUnknownFunction   = errors.New("sqlfunc: unknown function")
	ErrOutputLimit       = errors.New("sqlfunc: scalar output size limit exceeded")
)

// ValueKind identifies the runtime domain of a scalar VM value.
type ValueKind uint8

const (
	KindNull ValueKind = iota
	KindBool
	KindInt64
	KindFloat64
	KindText
	KindBytes
	KindArray
)

// String returns the canonical name of k.
func (k ValueKind) String() string {
	switch k {
	case KindNull:
		return "null"
	case KindBool:
		return "bool"
	case KindInt64:
		return "int64"
	case KindFloat64:
		return "float64"
	case KindText:
		return "text"
	case KindBytes:
		return "bytes"
	case KindArray:
		return "array"
	default:
		return "unknown"
	}
}

// Value is a flat, allocation-free tagged scalar value used across the VM
// stack, locals, function arguments, and return values.
//
// For KindText, KindBytes, and KindArray, Bytes may alias either caller-owned
// argument slices, immutable compiled literal bytes, or the caller's
// EvalScratch byte arena.
type Value struct {
	Kind  ValueKind
	Bool  bool
	Int64 int64
	Float float64
	Bytes []byte
}

// NullValue returns a SQL NULL value.
func NullValue() Value { return Value{Kind: KindNull} }

// BoolValue returns a boolean Value.
func BoolValue(v bool) Value { return Value{Kind: KindBool, Bool: v} }

// Int64Value returns an int64 Value.
func Int64Value(v int64) Value { return Value{Kind: KindInt64, Int64: v} }

// Float64Value returns a float64 Value.
func Float64Value(v float64) Value { return Value{Kind: KindFloat64, Float: v} }

// TextValue returns a UTF-8 text Value referencing b without copying.
func TextValue(b []byte) Value { return Value{Kind: KindText, Bytes: b} }

// TextStringValue constructs a text Value from a Go string (convenience helper;
// converts s to []byte). Hot callers should prefer TextValue with a pre-owned
// []byte slice to avoid allocations.
func TextStringValue(s string) Value { return Value{Kind: KindText, Bytes: []byte(s)} }

// BytesValue returns a binary bytea Value referencing b without copying.
func BytesValue(b []byte) Value { return Value{Kind: KindBytes, Bytes: b} }

// ArrayValue returns an array Value (JSON `[...]` or PG `{...}` text) referencing b.
func ArrayValue(b []byte) Value { return Value{Kind: KindArray, Bytes: b} }

// IsNull reports whether v is SQL NULL.
func (v Value) IsNull() bool { return v.Kind == KindNull }

// Text returns string(v.Bytes) for text/bytes/array values.
func (v Value) Text() string { return string(v.Bytes) }

// EqualValue compares two Values for Go-level equality (useful in tests).
func (v Value) EqualValue(other Value) bool {
	if v.Kind != other.Kind {
		return false
	}
	switch v.Kind {
	case KindNull:
		return true
	case KindBool:
		return v.Bool == other.Bool
	case KindInt64:
		return v.Int64 == other.Int64
	case KindFloat64:
		return v.Float == other.Float
	case KindText, KindBytes, KindArray:
		return bytes.Equal(v.Bytes, other.Bytes)
	default:
		return false
	}
}

// ExtLookupFunc bridges external scalar functions (for example from ext/) into
// compiled SQL and PL/pgSQL function bodies without allocations.
// Returning found=false indicates the function is not provided by the hook.
type ExtLookupFunc func(name string, args []Value, scratch *EvalScratch) (Value, bool, error)

// Volatility matches PostgreSQL function volatility categories.
type Volatility string

const (
	VolatilityImmutable Volatility = "IMMUTABLE"
	VolatilityStable    Volatility = "STABLE"
	VolatilityVolatile  Volatility = "VOLATILE"
)

// ParallelSafety matches PostgreSQL parallel safety annotations.
type ParallelSafety string

const (
	ParallelSafe       ParallelSafety = "SAFE"
	ParallelRestricted ParallelSafety = "RESTRICTED"
	ParallelUnsafe     ParallelSafety = "UNSAFE"
)

// ParamSpec describes a single formal parameter of a stored function.
type ParamSpec struct {
	Mode       string `json:"mode,omitempty"` // Empty for IN, otherwise OUT or INOUT.
	Name       string `json:"name,omitempty"`
	Type       string `json:"type"`
	Default    string `json:"default,omitempty"`
	HasDefault bool   `json:"has_default,omitempty"`
}

// FuncSpec describes a PostgreSQL stored function definition ready to be
// compiled and stored in a Registry (and persisted or exposed via pg_proc).
type FuncSpec struct {
	Schema     string         `json:"schema,omitempty"`
	Name       string         `json:"name"`
	Params     []ParamSpec    `json:"params,omitempty"`
	ReturnType string         `json:"return_type,omitempty"`
	Language   string         `json:"language"`
	Body       string         `json:"body"`
	Volatility Volatility     `json:"volatility,omitempty"`
	Strict     bool           `json:"strict,omitempty"`
	Parallel   ParallelSafety `json:"parallel,omitempty"`
	OrReplace  bool           `json:"or_replace,omitempty"`
}

// QualifiedName returns "<schema>.<name>" using normalized lowercase names.
func (s FuncSpec) QualifiedName() string {
	schema := strings.TrimSpace(s.Schema)
	if schema == "" {
		schema = "public"
	}
	name := strings.TrimSpace(s.Name)
	b := make(identifierBuffer, 0, len(schema)+1+len(name))
	return b.qualified(schema, name)
}

// MinArgs returns the minimum number of arguments required when invoking s.
func (s FuncSpec) MinArgs() int {
	n := len(s.Params)
	for i := len(s.Params) - 1; i >= 0; i-- {
		if s.Params[i].HasDefault || s.Params[i].Default != "" {
			n = i
		} else {
			break
		}
	}
	return n
}

// Normalized validates s and returns a canonical deep copy with defaults applied.
func (s FuncSpec) Normalized() (FuncSpec, error) {
	out := s
	schema := strings.TrimSpace(out.Schema)
	name := strings.TrimSpace(out.Name)
	if name == "" {
		return FuncSpec{}, fmt.Errorf("%w: empty function name", ErrInvalidSpec)
	}
	if dot := strings.IndexByte(name, '.'); dot >= 0 {
		if schema != "" {
			return FuncSpec{}, fmt.Errorf("%w: schema specified twice (%q and %q)", ErrInvalidSpec, schema, name)
		}
		schema = strings.TrimSpace(name[:dot])
		name = strings.TrimSpace(name[dot+1:])
	}
	schema = unquoteIdent(schema)
	name = unquoteIdent(name)
	if schema == "" {
		schema = "public"
	}
	if name == "" {
		return FuncSpec{}, fmt.Errorf("%w: empty function name", ErrInvalidSpec)
	}
	var names identifierBuffer
	out.Schema = names.lower(schema)
	out.Name = names.lower(name)

	lang := matchWord(strings.TrimSpace(out.Language), "sql", "plpgsql")
	if lang == "" {
		return FuncSpec{}, fmt.Errorf("%w: unsupported language %q (want sql or plpgsql)", ErrInvalidSpec, out.Language)
	}
	out.Language = lang

	wordVolatility := strings.TrimSpace(string(out.Volatility))
	switch {
	case wordVolatility == "" || strings.EqualFold(wordVolatility, string(VolatilityVolatile)):
		out.Volatility = VolatilityVolatile
	case strings.EqualFold(wordVolatility, string(VolatilityImmutable)):
		out.Volatility = VolatilityImmutable
	case strings.EqualFold(wordVolatility, string(VolatilityStable)):
		out.Volatility = VolatilityStable
	default:
		return FuncSpec{}, fmt.Errorf("%w: invalid volatility %q", ErrInvalidSpec, out.Volatility)
	}

	wordParallel := strings.TrimSpace(string(out.Parallel))
	switch {
	case wordParallel == "" || strings.EqualFold(wordParallel, string(ParallelUnsafe)):
		out.Parallel = ParallelUnsafe
	case strings.EqualFold(wordParallel, string(ParallelSafe)):
		out.Parallel = ParallelSafe
	case strings.EqualFold(wordParallel, string(ParallelRestricted)):
		out.Parallel = ParallelRestricted
	default:
		return FuncSpec{}, fmt.Errorf("%w: invalid parallel safety %q", ErrInvalidSpec, out.Parallel)
	}

	out.ReturnType = strings.TrimSpace(out.ReturnType)
	if out.ReturnType == "" {
		out.ReturnType = "text"
	}

	if len(s.Params) > 0 {
		out.Params = make([]ParamSpec, len(s.Params))
		var seenLarge *bytemap.Set
		seenDefault := false
		for i, p := range s.Params {
			np := ParamSpec{
				Mode:       strings.TrimSpace(p.Mode),
				Name:       names.lower(unquoteIdent(strings.TrimSpace(p.Name))),
				Type:       strings.TrimSpace(p.Type),
				Default:    strings.TrimSpace(p.Default),
				HasDefault: p.HasDefault || strings.TrimSpace(p.Default) != "",
			}
			switch {
			case np.Mode == "" || strings.EqualFold(np.Mode, "IN"):
				np.Mode = ""
			case strings.EqualFold(np.Mode, "OUT"):
				np.Mode = "OUT"
			case strings.EqualFold(np.Mode, "INOUT"):
				np.Mode = "INOUT"
			default:
				return FuncSpec{}, fmt.Errorf("%w: invalid parameter mode %q", ErrInvalidSpec, np.Mode)
			}
			if np.Type == "" {
				np.Type = "text"
			}
			if np.Name != "" {
				if i < 16 {
					for j := 0; j < i; j++ {
						if out.Params[j].Name == np.Name {
							return FuncSpec{}, fmt.Errorf("%w: duplicate parameter name %q", ErrInvalidSpec, np.Name)
						}
					}
				} else {
					if seenLarge == nil {
						seenLarge = bytemap.NewSet(len(s.Params))
						for j := 0; j < i; j++ {
							if out.Params[j].Name != "" {
								seenLarge.AddString(out.Params[j].Name)
							}
						}
					}
					if seenLarge.HasString(np.Name) {
						return FuncSpec{}, fmt.Errorf("%w: duplicate parameter name %q", ErrInvalidSpec, np.Name)
					}
					seenLarge.AddString(np.Name)
				}
			}
			if np.HasDefault {
				seenDefault = true
			} else if seenDefault {
				return FuncSpec{}, fmt.Errorf("%w: parameter %d after default parameter must also have a default", ErrInvalidSpec, i+1)
			}
			out.Params[i] = np
		}
	} else {
		out.Params = nil
	}

	body, err := unwrapFunctionBody(out.Body)
	if err != nil {
		return FuncSpec{}, err
	}
	if strings.TrimSpace(body) == "" {
		return FuncSpec{}, fmt.Errorf("%w: empty function body", ErrInvalidSpec)
	}
	out.Body = body
	return out, nil
}

func unquoteIdent(s string) string {
	if len(s) >= 2 && s[0] == '"' && s[len(s)-1] == '"' {
		return strings.ReplaceAll(s[1:len(s)-1], `""`, `"`)
	}
	return s
}

// unwrapFunctionBody strips optional outer dollar-quoting ($tag$ ... $tag$) or
// outer single-quoting from a function body string.
func unwrapFunctionBody(raw string) (string, error) {
	s := strings.TrimSpace(raw)
	if len(s) >= 2 && s[0] == '$' {
		if tag, end, ok := matchDollarTag(s, 0); ok {
			closeIdx := strings.Index(s[end:], tag)
			if closeIdx < 0 {
				return "", fmt.Errorf("%w: unterminated dollar-quoted body %s", ErrCompile, tag)
			}
			afterClose := strings.TrimSpace(s[end+closeIdx+len(tag):])
			if afterClose == "" || afterClose == ";" {
				return s[end : end+closeIdx], nil
			}
		}
	}
	return s, nil
}

// matchDollarTag checks if s[pos:] starts with a valid PostgreSQL dollar-quote
// delimiter ($tag$ or $$). Note that positional params like $1 are NOT tags.
func matchDollarTag(s string, pos int) (tag string, end int, ok bool) {
	if pos >= len(s) || s[pos] != '$' {
		return "", 0, false
	}
	i := pos + 1
	if i < len(s) && s[i] == '$' {
		return "$$", i + 1, true
	}
	if i >= len(s) || !isIdentStart(s[i]) {
		return "", 0, false
	}
	i++
	for i < len(s) && isDollarTagCont(s[i]) {
		i++
	}
	if i < len(s) && s[i] == '$' {
		return s[pos : i+1], i + 1, true
	}
	return "", 0, false
}

func isDollarTagCont(c byte) bool {
	return isIdentStart(c) || (c >= '0' && c <= '9')
}

func isIdentStart(c byte) bool {
	return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '_' || c >= 0x80
}

func isIdentCont(c byte) bool {
	return isIdentStart(c) || (c >= '0' && c <= '9') || c == '$'
}

// ParseCreateFunction parses a PostgreSQL `CREATE [OR REPLACE] FUNCTION ...`
// DDL statement into a FuncSpec. Clauses (LANGUAGE, IMMUTABLE/STABLE/VOLATILE,
// STRICT/RETURNS NULL ON NULL INPUT, PARALLEL, AS $$...$$) may appear in any
// PostgreSQL-legal order.
func ParseCreateFunction(ddl string) (FuncSpec, error) {
	l := newLexer(ddl)
	var spec FuncSpec

	tok, err := l.next()
	if err != nil {
		return FuncSpec{}, err
	}
	if !tok.isKeyword("CREATE") {
		return FuncSpec{}, fmt.Errorf("%w: expected CREATE, got %q", ErrInvalidSpec, tok.lit)
	}
	tok, err = l.next()
	if err != nil {
		return FuncSpec{}, err
	}
	if tok.isKeyword("OR") {
		tok, err = l.next()
		if err != nil {
			return FuncSpec{}, err
		}
		if !tok.isKeyword("REPLACE") {
			return FuncSpec{}, fmt.Errorf("%w: expected REPLACE after OR", ErrInvalidSpec)
		}
		spec.OrReplace = true
		tok, err = l.next()
		if err != nil {
			return FuncSpec{}, err
		}
	}
	if !tok.isKeyword("FUNCTION") {
		return FuncSpec{}, fmt.Errorf("%w: expected FUNCTION, got %q", ErrInvalidSpec, tok.lit)
	}

	// [schema.]name
	nameTok, err := l.next()
	if err != nil {
		return FuncSpec{}, err
	}
	if nameTok.kind != tokIdent {
		return FuncSpec{}, fmt.Errorf("%w: expected function name, got %q", ErrInvalidSpec, nameTok.lit)
	}
	peek, err := l.peek()
	if err != nil {
		return FuncSpec{}, err
	}
	if peek.kind == tokDot {
		_, _ = l.next()
		fnTok, err := l.next()
		if err != nil {
			return FuncSpec{}, err
		}
		if fnTok.kind != tokIdent {
			return FuncSpec{}, fmt.Errorf("%w: expected function name after '.', got %q", ErrInvalidSpec, fnTok.lit)
		}
		spec.Schema = nameTok.lit
		spec.Name = fnTok.lit
	} else {
		spec.Name = nameTok.lit
	}

	// Parameter list: ( ... )
	lparen, err := l.next()
	if err != nil {
		return FuncSpec{}, err
	}
	if lparen.kind != tokLParen {
		return FuncSpec{}, fmt.Errorf("%w: expected '(' after function name", ErrInvalidSpec)
	}
	params, err := l.parseDDLParamList()
	if err != nil {
		return FuncSpec{}, err
	}
	spec.Params = params

	// RETURNS type
	retKw, err := l.next()
	if err != nil {
		return FuncSpec{}, err
	}
	if !retKw.isKeyword("RETURNS") {
		return FuncSpec{}, fmt.Errorf("%w: expected RETURNS, got %q", ErrInvalidSpec, retKw.lit)
	}
	retType, err := l.parseDDLTypeName()
	if err != nil {
		return FuncSpec{}, err
	}
	spec.ReturnType = retType

	// Function attributes & AS body in arbitrary order.
	hasBody := false
	for {
		tok, err = l.next()
		if err != nil {
			return FuncSpec{}, err
		}
		if tok.kind == tokEOF || tok.kind == tokSemi {
			break
		}
		switch ddlClause(tok.lit) {
		case "LANGUAGE":
			langTok, err := l.next()
			if err != nil {
				return FuncSpec{}, err
			}
			if langTok.kind != tokIdent && langTok.kind != tokString {
				return FuncSpec{}, fmt.Errorf("%w: expected language name", ErrInvalidSpec)
			}
			spec.Language = langTok.lit
		case "IMMUTABLE":
			spec.Volatility = VolatilityImmutable
		case "STABLE":
			spec.Volatility = VolatilityStable
		case "VOLATILE":
			spec.Volatility = VolatilityVolatile
		case "STRICT":
			spec.Strict = true
		case "RETURNS":
			// RETURNS NULL ON NULL INPUT
			for _, kw := range []string{"NULL", "ON", "NULL", "INPUT"} {
				t2, err := l.next()
				if err != nil || !t2.isKeyword(kw) {
					return FuncSpec{}, fmt.Errorf("%w: expected RETURNS NULL ON NULL INPUT", ErrInvalidSpec)
				}
			}
			spec.Strict = true
		case "CALLED":
			// CALLED ON NULL INPUT
			for _, kw := range []string{"ON", "NULL", "INPUT"} {
				t2, err := l.next()
				if err != nil || !t2.isKeyword(kw) {
					return FuncSpec{}, fmt.Errorf("%w: expected CALLED ON NULL INPUT", ErrInvalidSpec)
				}
			}
			spec.Strict = false
		case "PARALLEL":
			pTok, err := l.next()
			if err != nil {
				return FuncSpec{}, err
			}
			spec.Parallel = ParallelSafety(pTok.lit)
		case "AS":
			bodyTok, err := l.next()
			if err != nil {
				return FuncSpec{}, err
			}
			if bodyTok.kind != tokString {
				return FuncSpec{}, fmt.Errorf("%w: expected string or dollar-quoted body after AS, got %q", ErrInvalidSpec, bodyTok.lit)
			}
			spec.Body = bodyTok.lit
			hasBody = true
		case "SECURITY":
			// SECURITY INVOKER | DEFINER (accepted metadata)
			if _, err := l.next(); err != nil {
				return FuncSpec{}, err
			}
		case "COST", "ROWS":
			// COST <num> | ROWS <num> (accepted metadata)
			if _, err := l.next(); err != nil {
				return FuncSpec{}, err
			}
		case "SET":
			// SET config_param { TO | = } value (skip until next keyword clause or ;)
			for {
				p, err := l.peek()
				if err != nil {
					return FuncSpec{}, err
				}
				if p.kind == tokEOF || p.kind == tokSemi || ddlClause(p.lit) != "" {
					break
				}
				_, _ = l.next()
			}
		default:
			return FuncSpec{}, fmt.Errorf("%w: unexpected function attribute %q", ErrInvalidSpec, tok.lit)
		}
	}
	if !hasBody {
		return FuncSpec{}, fmt.Errorf("%w: missing AS function body", ErrInvalidSpec)
	}
	return spec.Normalized()
}

func ddlClause(s string) string {
	return matchWord(s, "LANGUAGE", "IMMUTABLE", "STABLE", "VOLATILE", "STRICT", "RETURNS", "CALLED", "PARALLEL", "AS", "SECURITY", "COST", "ROWS", "SET")
}

func (l *lexer) parseDDLParamList() ([]ParamSpec, error) {
	p, err := l.peek()
	if err != nil {
		return nil, err
	}
	if p.kind == tokRParen {
		_, _ = l.next()
		return nil, nil
	}
	var params []ParamSpec
	for {
		param, err := l.parseDDLParam()
		if err != nil {
			return nil, err
		}
		params = append(params, param)
		sep, err := l.next()
		if err != nil {
			return nil, err
		}
		if sep.kind == tokRParen {
			break
		}
		if sep.kind != tokComma {
			return nil, fmt.Errorf("%w: expected ',' or ')' in parameter list, got %q", ErrInvalidSpec, sep.lit)
		}
	}
	return params, nil
}

func (l *lexer) parseDDLParam() (ParamSpec, error) {
	// Skip optional IN mode keyword.
	p, err := l.peek()
	if err != nil {
		return ParamSpec{}, err
	}
	if p.isKeyword("IN") {
		_, _ = l.next()
	}

	// Collect tokens up to DEFAULT / = / := / ',' / ')' to distinguish
	// unnamed `(TEXT)` vs named `(input_text TEXT)` vs `(arr TEXT[])`.
	var headToks []token
	var defaultExpr string
	hasDefault := false

	depth := 0
	for {
		pk, err := l.peek()
		if err != nil {
			return ParamSpec{}, err
		}
		if depth == 0 && (pk.kind == tokComma || pk.kind == tokRParen || pk.kind == tokEOF) {
			break
		}
		if depth == 0 && (pk.isKeyword("DEFAULT") || pk.kind == tokEq || pk.kind == tokAssign) {
			_, _ = l.next()
			hasDefault = true
			startPos := -1
			endPos := -1
			dDepth := 0
			for {
				dp, err := l.peek()
				if err != nil {
					return ParamSpec{}, err
				}
				if dDepth == 0 && (dp.kind == tokComma || dp.kind == tokRParen || dp.kind == tokEOF) {
					break
				}
				dt, err := l.next()
				if err != nil {
					return ParamSpec{}, err
				}
				if startPos < 0 {
					startPos = dt.start
				}
				endPos = dt.end
				if dt.kind == tokLParen {
					dDepth++
				} else if dt.kind == tokRParen {
					dDepth--
				}
			}
			if startPos >= 0 && endPos >= startPos {
				defaultExpr = strings.TrimSpace(l.src[startPos:endPos])
			}
			break
		}
		t, err := l.next()
		if err != nil {
			return ParamSpec{}, err
		}
		if t.kind == tokLParen {
			depth++
		} else if t.kind == tokRParen {
			depth--
		}
		headToks = append(headToks, t)
	}

	if len(headToks) == 0 {
		return ParamSpec{}, fmt.Errorf("%w: empty parameter declaration", ErrInvalidSpec)
	}

	// Determine whether headToks[0] is a parameter name or the start of an unnamed type.
	var name string
	typeToks := headToks
	if len(headToks) >= 2 && headToks[0].kind == tokIdent && !isMultiWordTypeStart(headToks) {
		name = headToks[0].lit
		typeToks = headToks[1:]
	}
	return ParamSpec{
		Name:       name,
		Type:       joinTypeTokens(typeToks),
		Default:    defaultExpr,
		HasDefault: hasDefault,
	}, nil
}

func isMultiWordTypeStart(toks []token) bool {
	if len(toks) < 2 {
		return false
	}
	t0, t1 := toks[0].lit, toks[1].lit
	// Unnamed types with modifiers or brackets like `VARCHAR(255)` or `TEXT[]`
	if toks[1].kind == tokLParen || toks[1].kind == tokLBracket {
		return true
	}
	switch {
	case strings.EqualFold(t0, "DOUBLE"):
		return strings.EqualFold(t1, "PRECISION")
	case strings.EqualFold(t0, "CHARACTER"), strings.EqualFold(t0, "BIT"):
		return strings.EqualFold(t1, "VARYING")
	case strings.EqualFold(t0, "TIMESTAMP"), strings.EqualFold(t0, "TIME"):
		return strings.EqualFold(t1, "WITH") || strings.EqualFold(t1, "WITHOUT")
	}
	return false
}

func joinTypeTokens(toks []token) string {
	var b strings.Builder
	for i, t := range toks {
		if i > 0 && t.kind != tokLBracket && t.kind != tokRBracket && t.kind != tokLParen && t.kind != tokRParen && t.kind != tokComma &&
			toks[i-1].kind != tokLParen && toks[i-1].kind != tokLBracket {
			b.WriteByte(' ')
		}
		b.WriteString(t.raw)
	}
	return b.String()
}

func (l *lexer) parseDDLTypeName() (string, error) {
	var toks []token
	depth := 0
	for {
		pk, err := l.peek()
		if err != nil {
			return "", err
		}
		if depth == 0 {
			if pk.kind == tokEOF || pk.kind == tokSemi || ddlClause(pk.lit) != "" {
				break
			}
		}
		t, err := l.next()
		if err != nil {
			return "", err
		}
		if t.kind == tokLParen {
			depth++
		} else if t.kind == tokRParen {
			depth--
		}
		toks = append(toks, t)
	}
	if len(toks) == 0 {
		return "", fmt.Errorf("%w: missing return type", ErrInvalidSpec)
	}
	return joinTypeTokens(toks), nil
}
