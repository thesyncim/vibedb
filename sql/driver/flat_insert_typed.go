package driver

import (
	"math"
	"strconv"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibeexpr/pginput"
	vibejsonsimd "github.com/thesyncim/vibejson/simd"
	"github.com/thesyncim/vibejson/x/byteview"
	"github.com/thesyncim/vibejson/x/scanner"
)

const maxInlineFlatInsertFields = 32

type flatJSONMode uint8

const (
	flatJSONNone flatJSONMode = iota
	flatJSONText
	flatJSONBinary
)

type flatInsertField struct {
	key         string
	keyPrefix   []byte // pre-encoded "key": (or ,"key": for fields after index 0)
	ordinal     int    // >= 0: insert.Columns[ordinal]; -1: omitted static default
	staticJSON  []byte
	hasSchema   bool
	schemaTypes store.SchemaType
	typedKind   typedColumnKind
	jsonMode    flatJSONMode
	float       bool        // a float8 column; typedKind is typedNone
	textLimit   int         // the n of a VARCHAR(n) column
	numeric     typedColumn // a NUMERIC(p,s) column; typedKind is typedNumeric
	keyClean    bool
}

// FlatInsertPlan caches the compiled single-pass encoding and validation plan
// for one flat INSERT statement so callers can reuse its storage across
// statements without allocating. One FlatInsertPlan serves one statement at a
// time; call Reset before reusing it for another statement.
type FlatInsertPlan struct {
	compiled      bool
	ok            bool
	fields        []flatInsertField
	inline        [maxInlineFlatInsertFields]flatInsertField
	prefixBuf     [512]byte
	cleanJSON     [16]string
	cleanJSONNext uint8
}

// Reset clears p so it can be reused for another INSERT statement while
// keeping its inline storage.
func (p *FlatInsertPlan) Reset() {
	if p == nil {
		return
	}
	p.compiled, p.ok = false, false
	p.fields = nil
	p.cleanJSON = [16]string{}
	p.cleanJSONNext = 0
}

// PrepareFlatInto encodes a VALUES row with an explicit column list into dst,
// applying defaults, typed-column checks, schema validation, and CHECK
// constraints. It returns the updated dst buffer and the prepared row slice.
//
// When the statement and row fit the direct path, canonical JSON encoding,
// static defaults, typed integer range checks, and top-level schema checks run
// in one pass without parsing the JSON back. Any other case falls back to
// encoder.EncodeInto and Prepare, preserving identical errors and priority.
func (r *InsertRows) PrepareFlatInto(
	dst []byte,
	encoder *FlatInsertEncoder,
	plan *FlatInsertPlan,
	row *sqlast.InsertRow,
	args []any,
	canonical bool,
) ([]byte, []byte, error) {
	if r != nil && encoder != nil && plan != nil && row != nil && len(row.Exprs) == 0 && !r.triggers && r.meta != nil && (encoder.meta == nil || r.meta == encoder.meta) {
		if out, doc, ok := encoder.encodePreparedFlat(dst, plan, row, args, r.meta, r.schema, r.maxBytes); ok {
			if err := r.checkConstraints(doc); err != nil {
				return out, nil, err
			}
			return out, doc, nil
		}
	}
	start := len(dst)
	dst, err := encoder.EncodeInto(dst, row, args, r.maxBytes)
	if err != nil {
		return dst[:start], nil, err
	}
	doc, err := r.Prepare(dst[start:len(dst):len(dst)], canonical)
	if err != nil {
		return dst, nil, err
	}
	return dst, doc, nil
}

// CompleteFlatInto encodes a VALUES row with an explicit column list into dst,
// applying static defaults, typed-integer range checks, and top-level schema
// checks in one pass while leaving NOT NULL and CHECK rules to the replicas.
// changed reports whether rules rewrote the row beyond its operands.
func (r *InsertRows) CompleteFlatInto(
	dst []byte,
	encoder *FlatInsertEncoder,
	plan *FlatInsertPlan,
	row *sqlast.InsertRow,
	args []any,
) ([]byte, []byte, bool, error) {
	if r != nil && encoder != nil && plan != nil && row != nil && len(row.Exprs) == 0 && !r.triggers && r.meta != nil && (encoder.meta == nil || r.meta == encoder.meta) {
		if out, doc, ok := encoder.encodePreparedFlat(dst, plan, row, args, r.meta, r.schema, r.maxBytes); ok {
			return out, doc, false, nil
		}
	}
	start := len(dst)
	dst, err := encoder.EncodeInto(dst, row, args, r.maxBytes)
	if err != nil {
		return dst[:start], nil, false, err
	}
	doc, rewritten, err := r.Complete(dst[start:len(dst):len(dst)])
	if err != nil {
		return dst, nil, false, err
	}
	return dst, doc, rewritten || len(row.Exprs) != 0, nil
}

// encodePreparedFlat writes row in canonical JSON order while enforcing
// omitted static defaults, typed integer widths, and top-level schema types.
// Returning ok=false leaves dst at its original length so the caller falls
// back to the standard path without altering any error behavior.
func (e *FlatInsertEncoder) encodePreparedFlat(
	dst []byte,
	plan *FlatInsertPlan,
	row *sqlast.InsertRow,
	args []any,
	meta *tableMeta,
	schema *store.Schema,
	maxBytes int,
) ([]byte, []byte, bool) {
	if maxBytes < 0 || e.insert == nil || len(e.insert.Columns) != len(row.Values) {
		return dst, nil, false
	}
	if !plan.compiled {
		e.compileDirectPlan(plan, meta, schema)
	}
	if !plan.ok {
		return dst, nil, false
	}
	start := len(dst)
	dst = append(dst, '{')
	for i := range plan.fields {
		f := &plan.fields[i]
		dst = append(dst, f.keyPrefix...)
		if f.ordinal < 0 {
			dst = append(dst, f.staticJSON...)
			continue
		}
		var ok bool
		if dst, ok = appendFlatTypedValue(dst, &row.Values[f.ordinal], args, f, plan); !ok {
			return dst[:start], nil, false
		}
	}
	dst = append(dst, '}')
	if len(dst)-start > maxBytes {
		return dst[:start], nil, false
	}
	return dst, dst[start:len(dst):len(dst)], true
}

func (e *FlatInsertEncoder) compileDirectPlan(plan *FlatInsertPlan, meta *tableMeta, schema *store.Schema) {
	plan.compiled = true
	plan.ok = false
	cc, total, ok := e.validateDirectPlanEligibility(meta, schema)
	if !ok {
		return
	}
	if total <= maxInlineFlatInsertFields {
		plan.fields = plan.inline[:0]
	} else {
		plan.fields = make([]flatInsertField, 0, total)
	}
	if !e.appendDirectExplicitFields(plan, meta, cc) {
		return
	}
	if !e.appendDirectDefaultFields(plan, meta, cc) {
		return
	}
	if !attachDirectSchemaAndPrefixes(plan, meta, schema) {
		return
	}
	plan.ok = true
}

func (e *FlatInsertEncoder) validateDirectPlanEligibility(meta *tableMeta, schema *store.Schema) (*compiledTableConstraints, int, bool) {
	if meta == nil || e.insert == nil || e.insert.Source != nil {
		return nil, 0, false
	}
	if len(e.insert.Columns) == 0 || meta.hasArrayColumns() || meta.hasGeneratedColumns() {
		return nil, 0, false
	}
	if schema != nil {
		if root := schema.RootType(); root != 0 && root&store.SchemaObject == 0 {
			return nil, 0, false
		}
	} else if meta.Schema != nil && meta.Schema.Root != 0 && store.SchemaType(meta.Schema.Root)&store.SchemaObject == 0 {
		return nil, 0, false
	}
	cc := meta.compiledConstraintsFor()
	if cc == nil || cc.triggers {
		return nil, 0, false
	}
	// Reject typed columns other than integers, timestamps, UUIDs, text, bool, and numeric.
	for i := range cc.typed {
		k := cc.typed[i].kind
		if k < typedInt2 && k != typedTimestamp && k != typedTimestampTZ && k != typedUUID && k != typedVarchar && k != typedText && k != typedBool && k != typedNumeric {
			return nil, 0, false
		}
	}
	nCols := len(e.insert.Columns)
	total := nCols
	for i := range cc.defaults {
		df := &cc.defaults[i]
		present := false
		for j := range nCols {
			col := e.insert.Columns[j]
			if col == nil || len(col.Segments) != 1 || col.Segments[0].IsIndex {
				return nil, 0, false
			}
			if col.Segments[0].Key == df.key {
				present = true
				break
			}
		}
		if present {
			if df.identity != "" {
				// Identity columns require OVERRIDING checks in the full path.
				return nil, 0, false
			}
			continue
		}
		if df.staticJSON == nil || df.identity != "" || df.isIdentitySeqDefault {
			return nil, 0, false
		}
		total++
	}
	return cc, total, true
}

func (e *FlatInsertEncoder) appendDirectExplicitFields(plan *FlatInsertPlan, meta *tableMeta, cc *compiledTableConstraints) bool {
	nCols := len(e.insert.Columns)
	for i := range nCols {
		col := e.insert.Columns[i]
		if col == nil || len(col.Segments) != 1 || col.Segments[0].IsIndex {
			return false
		}
		key := col.Segments[0].Key
		for j := range plan.fields {
			if plan.fields[j].key == key {
				return false
			}
		}
		var tk typedColumnKind
		textLimit := math.MaxInt
		var numeric typedColumn
		float := false
		for j := range cc.typed {
			if cc.typed[j].key == key {
				tk = cc.typed[j].kind
				if tk == typedVarchar {
					// Text of at most n bytes needs no other check.
					tk, textLimit = typedNone, cc.typed[j].dim
				} else if tk == typedText || tk == typedBool {
					tk = typedNone // the schema's type is the only check
				} else if tk == typedFloat8 {
					tk, float = typedNone, true
				} else if tk == typedNumeric && cc.typed[j].dim != 0 {
					numeric = cc.typed[j]
				} else if tk == typedNumeric {
					// Unconstrained: a number is stored as written.
					tk = typedNone
				}
				break
			}
		}
		var jsonMode flatJSONMode
		if meta.Schema != nil {
			for j := range meta.Schema.Fields {
				sf := &meta.Schema.Fields[j]
				if !isJSONSQLType(sf.SQLType) {
					continue
				}
				if sfKey, ok := unescapeTopLevelPointerKey(sf.Path); ok && sfKey == key {
					if sf.SQLType == "JSONB" {
						jsonMode = flatJSONBinary
					} else {
						jsonMode = flatJSONText
					}
					break
				}
			}
		}
		plan.fields = append(plan.fields, flatInsertField{
			key:       key,
			ordinal:   i,
			typedKind: tk,
			jsonMode:  jsonMode,
			float:     float,
			textLimit: textLimit,
			numeric:   numeric,
			keyClean:  isCleanJSONText(key),
		})
	}
	return true
}

func (e *FlatInsertEncoder) appendDirectDefaultFields(plan *FlatInsertPlan, meta *tableMeta, cc *compiledTableConstraints) bool {
	nCols := len(e.insert.Columns)
	for i := range cc.defaults {
		df := &cc.defaults[i]
		present := false
		for j := range nCols {
			if e.insert.Columns[j].Segments[0].Key == df.key {
				present = true
				break
			}
		}
		if present {
			continue
		}
		if meta.isJSONColumn(df.key) {
			return false
		}
		for j := range cc.typed {
			if cc.typed[j].key == df.key && cc.typed[j].kind != typedText && cc.typed[j].kind != typedBool {
				// Verify static default fits the typed integer column via fallback.
				return false
			}
		}
		plan.fields = append(plan.fields, flatInsertField{
			key:        df.key,
			ordinal:    -1,
			staticJSON: df.staticJSON,
			keyClean:   isCleanJSONText(df.key),
		})
	}
	return true
}

// attachDirectSchemaAndPrefixes attaches top-level schema constraints from the
// authoritative compiled store.Schema when present, else from meta.Schema
// entries carrying a non-zero type mask, then sorts fields in canonical UTF-8
// key order and pre-encodes their JSON key prefixes.
func attachDirectSchemaAndPrefixes(plan *FlatInsertPlan, meta *tableMeta, schema *store.Schema) bool {
	attach := func(path string, types store.SchemaType, required bool) bool {
		key, ok := unescapeTopLevelPointerKey(path)
		if !ok {
			return false
		}
		idx := -1
		for j := range plan.fields {
			if plan.fields[j].key == key {
				idx = j
				break
			}
		}
		if idx < 0 {
			return !required
		}
		f := &plan.fields[idx]
		if f.ordinal < 0 {
			return staticJSONMatchesSchema(f.staticJSON, types)
		}
		if !f.hasSchema {
			f.hasSchema = true
			f.schemaTypes = types
		} else {
			f.schemaTypes &= types
		}
		return true
	}
	if schema != nil {
		for i := 0; ; i++ {
			sf, ok := schema.FieldAt(i)
			if !ok {
				break
			}
			if !attach(sf.Path, sf.Types, sf.Required) {
				return false
			}
		}
	} else if meta.Schema != nil {
		for i := range meta.Schema.Fields {
			sf := &meta.Schema.Fields[i]
			if sf.Types == 0 && !sf.Required {
				continue
			}
			if !attach(sf.Path, store.SchemaType(sf.Types), sf.Required) {
				return false
			}
		}
	}
	// Sort in canonical UTF-8 key order (matches InsertFlatLayout.Compile and
	// vibejson.AppendCanonicalize).
	for i := 1; i < len(plan.fields); i++ {
		cur := plan.fields[i]
		j := i - 1
		for j >= 0 && plan.fields[j].key > cur.key {
			plan.fields[j+1] = plan.fields[j]
			j--
		}
		plan.fields[j+1] = cur
	}
	pbuf := plan.prefixBuf[:0]
	for i := range plan.fields {
		f := &plan.fields[i]
		start := len(pbuf)
		if i > 0 {
			pbuf = append(pbuf, ',')
		}
		if f.keyClean {
			pbuf = append(pbuf, '"')
			pbuf = append(pbuf, f.key...)
			pbuf = append(pbuf, '"', ':')
		} else {
			pbuf = appendJSONString(pbuf, f.key)
			pbuf = append(pbuf, ':')
		}
		f.keyPrefix = pbuf[start:len(pbuf):len(pbuf)]
	}
	return true
}

// isCleanJSONText reports whether s holds only bytes safe to embed verbatim
// inside an HTML-safe RFC 8259 JSON string (no escaping or UTF-8 check needed).
func isCleanJSONText[T string | []byte](s T) bool {
	switch v := any(s).(type) {
	case string:
		raw := byteview.Bytes(v)
		return scanner.IndexHTMLStringSpecial(raw, 0) == len(raw)
	case []byte:
		return scanner.IndexHTMLStringSpecial(v, 0) == len(v)
	}
	return false
}

func staticJSONMatchesSchema(raw []byte, types store.SchemaType) bool {
	if len(raw) == 0 {
		return false
	}
	switch raw[0] {
	case 'n':
		return types&store.SchemaNull != 0
	case 't', 'f':
		return types&store.SchemaBool != 0
	case '"':
		return types&store.SchemaString != 0
	case '-', '0', '1', '2', '3', '4', '5', '6', '7', '8', '9':
		if types&store.SchemaNumber != 0 {
			return true
		}
		if types&store.SchemaInteger != 0 {
			_, ok := parseCanonicalPlainInt(raw)
			return ok
		}
		return false
	}
	return false
}

func appendFlatNull(dst []byte, f *flatInsertField) ([]byte, bool) {
	if f.hasSchema && f.schemaTypes&store.SchemaNull == 0 {
		return dst, false
	}
	return append(dst, "null"...), true
}

func appendFlatBool(dst []byte, v bool, f *flatInsertField) ([]byte, bool) {
	if f.hasSchema && f.schemaTypes&store.SchemaBool == 0 {
		return dst, false
	}
	if v {
		return append(dst, "true"...), true
	}
	return append(dst, "false"...), true
}

func appendFlatJSON(dst, raw []byte, f *flatInsertField) ([]byte, bool) {
	if len(raw) < 2 || (raw[0] != '{' && raw[0] != '[') {
		return dst, false
	}
	if f.hasSchema {
		if raw[0] == '{' && f.schemaTypes&store.SchemaObject == 0 {
			return dst, false
		}
		if raw[0] == '[' && f.schemaTypes&store.SchemaArray == 0 {
			return dst, false
		}
	}
	if !isCanonicalJSONB(raw, 64) {
		return dst, false
	}
	return append(dst, raw...), true
}

func appendFlatJSONString(dst []byte, v string, f *flatInsertField, plan *FlatInsertPlan) ([]byte, bool) {
	if len(v) < 2 || (v[0] != '{' && v[0] != '[') {
		return dst, false
	}
	if f.hasSchema {
		if v[0] == '{' && f.schemaTypes&store.SchemaObject == 0 {
			return dst, false
		}
		if v[0] == '[' && f.schemaTypes&store.SchemaArray == 0 {
			return dst, false
		}
	}
	if plan != nil {
		for i := range plan.cleanJSON {
			if v == plan.cleanJSON[i] {
				return append(dst, v...), true
			}
		}
	}
	if !isCanonicalJSONB(byteview.Bytes(v), 64) {
		return dst, false
	}
	if plan != nil && len(v) <= 512 {
		plan.cleanJSON[plan.cleanJSONNext&15] = v
		plan.cleanJSONNext++
	}
	return append(dst, v...), true
}

var lowerHexInvalid = func() [256]byte {
	var t [256]byte
	for i := range t {
		t[i] = 1
	}
	for c := '0'; c <= '9'; c++ {
		t[c] = 0
	}
	for c := 'a'; c <= 'f'; c++ {
		t[c] = 0
	}
	return t
}()

func isCanonicalUUID(raw []byte) bool {
	if len(raw) != 36 || raw[8] != '-' || raw[13] != '-' || raw[18] != '-' || raw[23] != '-' {
		return false
	}
	bad := lowerHexInvalid[raw[0]] | lowerHexInvalid[raw[1]] | lowerHexInvalid[raw[2]] | lowerHexInvalid[raw[3]] |
		lowerHexInvalid[raw[4]] | lowerHexInvalid[raw[5]] | lowerHexInvalid[raw[6]] | lowerHexInvalid[raw[7]] |
		lowerHexInvalid[raw[9]] | lowerHexInvalid[raw[10]] | lowerHexInvalid[raw[11]] | lowerHexInvalid[raw[12]] |
		lowerHexInvalid[raw[14]] | lowerHexInvalid[raw[15]] | lowerHexInvalid[raw[16]] | lowerHexInvalid[raw[17]] |
		lowerHexInvalid[raw[19]] | lowerHexInvalid[raw[20]] | lowerHexInvalid[raw[21]] | lowerHexInvalid[raw[22]] |
		lowerHexInvalid[raw[24]] | lowerHexInvalid[raw[25]] | lowerHexInvalid[raw[26]] | lowerHexInvalid[raw[27]] |
		lowerHexInvalid[raw[28]] | lowerHexInvalid[raw[29]] | lowerHexInvalid[raw[30]] | lowerHexInvalid[raw[31]] |
		lowerHexInvalid[raw[32]] | lowerHexInvalid[raw[33]] | lowerHexInvalid[raw[34]] | lowerHexInvalid[raw[35]]
	return bad == 0
}

func appendFlatUUID(dst, raw []byte, f *flatInsertField) ([]byte, bool) {
	if f.hasSchema && f.schemaTypes&store.SchemaString == 0 {
		return dst, false
	}
	if !isCanonicalUUID(raw) {
		return dst, false
	}
	dst = append(dst, '"')
	dst = append(dst, raw...)
	return append(dst, '"'), true
}

// appendFlatTypedValue validates op against f's typed integer width and schema
// type and appends its canonical JSON spelling to dst. Any non-trivial case
// returns ok=false so the caller takes the full EncodeInto + Prepare path.
func appendFlatTypedValue(dst []byte, op *sqlast.Operand, args []any, f *flatInsertField, plan *FlatInsertPlan) ([]byte, bool) {
	if f.jsonMode != flatJSONNone {
		switch op.Kind {
		case sqlast.OperandNull:
			return appendFlatNull(dst, f)
		case sqlast.OperandString:
			return appendFlatJSONString(dst, op.Text, f, plan)
		case sqlast.OperandParam:
			if op.Ordinal >= len(args) {
				return dst, false
			}
			switch v := args[op.Ordinal].(type) {
			case nil:
				return appendFlatNull(dst, f)
			case string:
				return appendFlatJSONString(dst, v, f, plan)
			case *string:
				if v == nil {
					return dst, false
				}
				return appendFlatJSONString(dst, *v, f, plan)
			case []byte:
				return appendFlatJSON(dst, v, f)
			}
		}
		return dst, false
	}
	switch op.Kind {
	case sqlast.OperandNull:
		return appendFlatNull(dst, f)
	case sqlast.OperandBool:
		return appendFlatBool(dst, op.Bool, f)
	case sqlast.OperandString:
		if op.Text == "null" && f.typedKind != typedTimestamp && f.typedKind != typedTimestampTZ {
			return dst, false
		}
		return appendFlatString(dst, op.Text, f)
	case sqlast.OperandNumber:
		raw := byteview.Bytes(op.Text)
		if f.typedKind == typedNumeric {
			return appendFlatNumeric(dst, raw, f)
		}
		if f.float && pginput.IsPlainFloat8(raw) {
			return append(dst, raw...), true
		}
		v, ok := parseCanonicalPlainInt(raw)
		if !ok || f.float {
			return dst, false
		}
		if !typedIntFits(f.typedKind, v) || f.typedKind == typedFloat4 && !isPlainFloat4Int(v) {
			return dst, false
		}
		if f.hasSchema && f.schemaTypes&(store.SchemaNumber|store.SchemaInteger) == 0 {
			return dst, false
		}
		return append(dst, op.Text...), true
	case sqlast.OperandParam:
		if op.Ordinal >= len(args) {
			return dst, false
		}
		switch v := args[op.Ordinal].(type) {
		case nil:
			return appendFlatNull(dst, f)
		case bool:
			return appendFlatBool(dst, v, f)
		case *bool:
			if v == nil {
				return dst, false
			}
			return appendFlatBool(dst, *v, f)
		case int:
			return appendFlatInt(dst, int64(v), f)
		case int64:
			return appendFlatInt(dst, v, f)
		case *int64:
			if v == nil {
				return dst, false
			}
			return appendFlatInt(dst, *v, f)
		case int32:
			return appendFlatInt(dst, int64(v), f)
		case int16:
			return appendFlatInt(dst, int64(v), f)
		case int8:
			return appendFlatInt(dst, int64(v), f)
		case float64:
			return appendFlatFloat(dst, v, f)
		case float32:
			return appendFlatFloat(dst, float64(v), f)
		case *float64:
			if v == nil {
				return dst, false
			}
			return appendFlatFloat(dst, *v, f)
		case string:
			return appendFlatString(dst, v, f)
		case []byte:
			return appendFlatString(dst, byteview.String(v), f)
		case *string:
			if v == nil {
				return dst, false
			}
			return appendFlatString(dst, *v, f)
		}
	}
	return dst, false
}

func appendFlatInt(dst []byte, v int64, f *flatInsertField) ([]byte, bool) {
	if f.typedKind == typedTimestamp || f.typedKind == typedTimestampTZ {
		return dst, false
	}
	if f.typedKind == typedNumeric {
		var digits [20]byte
		return appendFlatNumeric(dst, strconv.AppendInt(digits[:0], v, 10), f)
	}
	if !typedIntFits(f.typedKind, v) || f.float && !isPlainFloatInt(v) || f.typedKind == typedFloat4 && !isPlainFloat4Int(v) {
		return dst, false
	}
	if f.hasSchema && f.schemaTypes&(store.SchemaNumber|store.SchemaInteger) == 0 {
		return dst, false
	}
	return strconv.AppendInt(dst, v, 10), true
}

// appendFlatNumeric rounds raw to the scale of a NUMERIC(p,s) column. A number
// that does not fit takes the full path, which reports the overflow.
func appendFlatNumeric(dst, raw []byte, f *flatInsertField) ([]byte, bool) {
	if f.hasSchema && f.schemaTypes&store.SchemaNumber == 0 {
		return dst, false
	}
	precision, scale := f.numeric.numericPrecisionScale()
	out, digits, ok := appendRoundedDecimal(dst, raw, scale, precision)
	if !ok || digits > precision-scale {
		return dst, false
	}
	return out, true
}

func appendFlatFloat(dst []byte, v float64, f *flatInsertField) ([]byte, bool) {
	if f.typedKind == typedNumeric {
		var digits [32]byte
		raw, ok := vibejsonsimd.AppendFloat64(digits[:0], v)
		if !ok {
			return dst, false
		}
		return appendFlatNumeric(dst, raw, f)
	}
	if f.typedKind != typedNone {
		return dst, false
	}
	if f.hasSchema && f.schemaTypes&store.SchemaNumber == 0 {
		return dst, false
	}
	if f.float {
		return appendStoredFloat(dst, v)
	}
	return vibejsonsimd.AppendFloat64(dst, v)
}

// appendStoredFloat appends v as a float8 column stores it. ok is false for a
// value JSON cannot spell.
func appendStoredFloat(dst []byte, v float64) (out []byte, ok bool) {
	if math.IsNaN(v) || math.IsInf(v, 0) {
		return dst, false
	}
	if v == 0 {
		v = 0 // not -0
	}
	return pginput.AppendFloat8(dst, v), true
}

func appendFlatString(dst []byte, v string, f *flatInsertField) ([]byte, bool) {
	if f.typedKind == typedUUID {
		return appendFlatUUID(dst, byteview.Bytes(v), f)
	}
	if f.typedKind == typedTimestamp || f.typedKind == typedTimestampTZ {
		if f.hasSchema && f.schemaTypes&store.SchemaString == 0 {
			return dst, false
		}
		return appendFlatCanonicalTimestamp(dst, byteview.Bytes(v), f.typedKind == typedTimestampTZ)
	}
	if f.typedKind != typedNone || f.float || len(v) > f.textLimit {
		return dst, false
	}
	if f.hasSchema && f.schemaTypes&store.SchemaString == 0 {
		return dst, false
	}
	if !isCleanJSONText(v) {
		return dst, false
	}
	dst = append(dst, '"')
	dst = append(dst, v...)
	return append(dst, '"'), true
}

func appendFlatCanonicalTimestamp(dst, raw []byte, withTZ bool) ([]byte, bool) {
	start := len(dst)
	dst = append(dst, '"')
	if sqlast.IsCanonicalTimestamptzASCII(raw) {
		dst = append(dst, raw...)
		return append(dst, '"'), true
	}
	out, ok := parseFastCanonicalTimestamp(dst, raw, withTZ)
	if !ok {
		return dst[:start], false
	}
	return append(out, '"'), true
}

// isPlainFloat4Int reports whether float4out spells integer v with plain digits.
// All integers with |v| < 1_000_000 are both exact in float32 (1e6 < 2^24) and
// formatted with 'f' rather than 'e' by pginput.AppendFloat4.
func isPlainFloat4Int(v int64) bool { return v > -1_000_000 && v < 1_000_000 }

func typedIntFits(kind typedColumnKind, v int64) bool {
	switch kind {
	case typedInt2:
		return v >= -32768 && v <= 32767
	case typedInt4:
		return v >= -2147483648 && v <= 2147483647
	case typedFloat4:
		return v >= -(1<<24) && v <= (1<<24)
	default:
		return true
	}
}

// parseCanonicalPlainInt parses a canonical JSON integer that fits int64,
// rejecting leading zeros, "-0", fractions, and exponents.
func parseCanonicalPlainInt(src []byte) (int64, bool) {
	if len(src) == 0 {
		return 0, false
	}
	if src[0] == '-' {
		if len(src) == 1 || src[1] == '0' {
			return 0, false
		}
	} else if src[0] == '0' {
		if len(src) == 1 {
			return 0, true
		}
		return 0, false
	}
	return parsePlainJSONInt(src)
}
