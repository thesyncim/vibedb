package pgwire

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"slices"
	"time"
	"unicode/utf8"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/query"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibeexpr/pginput"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
)

// bindArgs converts a Bind message's parameters into the engine's argument
// vector, copying every wire value it keeps exactly once.
//
// The copy is not optional. The parameter values view the reader's message
// buffer, which the next frontend message overwrites, and a portal outlives
// arbitrarily many messages. Copying into one contiguous store rather than
// per-value keeps a bound portal at a fixed number of allocations regardless
// of its parameter count. wireArgs is the crucial intermediate representation:
// repeated $n placeholders append another interface header to args, not another
// copy of the parameter bytes.
// maxRecycledBindStore bounds the capacity of a portal's retained argStore and
// decodeStore across idle cycles while still allowing geometric growth below
// this threshold to eliminate per-Bind reallocations on variable-length inputs.
const maxRecycledBindStore = 16 << 10

func growBindStore(cur []byte, need, slack int) ([]byte, int) {
	if cap(cur) >= need {
		return cur, slack
	}
	target := need
	if need <= maxRecycledBindStore && slack > 0 {
		geom := min(maxRecycledBindStore, max(128, 2*cap(cur), need))
		if geom > need {
			target = min(geom, need+slack)
			slack -= target - need
		}
	}
	return make([]byte, 0, target), slack
}

func bindArgs(
	args, wireArgs []any,
	valueSlots []boundValueSlot,
	store []byte,
	decodeStore []byte,
	m *frontendMessage,
	stmt *prepared,
	check func() error,
) ([]any, []any, []boundValueSlot, []byte, []byte, error) {
	return bindArgsWithSlack(args, wireArgs, valueSlots, store, decodeStore, m, stmt, maxRecycledBindStore, check)
}

func bindArgsWithSlack(
	args, wireArgs []any,
	valueSlots []boundValueSlot,
	store []byte,
	decodeStore []byte,
	m *frontendMessage,
	stmt *prepared,
	storeSlack int,
	check func() error,
) ([]any, []any, []boundValueSlot, []byte, []byte, error) {
	if check != nil {
		if err := check(); err != nil {
			return args, wireArgs, valueSlots, store, decodeStore, err
		}
	}
	// Interface slices are scanned to capacity by the garbage collector.
	// Clear stale entries before shortening them so a bind with fewer
	// parameters cannot pin an older value-slot backing array.
	clear(args[:cap(args)])
	clear(wireArgs[:cap(wireArgs)])
	clear(valueSlots[:cap(valueSlots)])
	nParams := len(m.params)
	needArgs := nParams
	if stmt.paramOrder != nil {
		needArgs = len(stmt.paramOrder)
	}
	reuseWireAsArgs := stmt.paramOrder == nil && cap(args) < needArgs
	if !reuseWireAsArgs {
		args = slices.Grow(args[:0], needArgs)
	}
	wireArgs = slices.Grow(wireArgs[:0], nParams)
	if cap(valueSlots) < nParams {
		valueSlots = make([]boundValueSlot, nParams)
	} else {
		valueSlots = valueSlots[:nParams]
	}
	store = store[:0]
	decodeStore = decodeStore[:0]
	// Hoist uniform format codes (0 or 1 entries cover almost all Bind traffic).
	uniformFmt := len(m.paramFormats) <= 1
	singleFmt := int16(formatText)
	if len(m.paramFormats) == 1 {
		singleFmt = m.paramFormats[0]
	}
	// Reserve both contiguous arenas in a single pass so views taken below
	// cannot be invalidated by a later append growing a backing array. Summing
	// wire values, rather than placeholder occurrences, prevents a repeated $1
	// from amplifying one bounded Bind message into an unbounded allocation.
	total := 0
	decoded := 0
	for i, raw := range m.params {
		if check != nil && i&255 == 0 {
			if err := check(); err != nil {
				return args, wireArgs, valueSlots, store, decodeStore, err
			}
		}
		total += len(raw)
		if raw != nil {
			fmtCode := singleFmt
			if !uniformFmt {
				fmtCode = formatFor(m.paramFormats, i)
			}
			need := paramDecodeNeed(raw, fmtCode, stmt.parameterOID(i), stmt.paramKind(i))
			if need > maxPortalBytes-decoded {
				decoded = maxPortalBytes + 1
			} else {
				decoded += need
			}
		}
	}
	store, storeSlack = growBindStore(store, total, storeSlack)
	decodeStore, _ = growBindStore(decodeStore, decoded, storeSlack)
	for wire, raw := range m.params {
		if check != nil && wire&255 == 0 {
			if err := check(); err != nil {
				return args, wireArgs, valueSlots, store, decodeStore, err
			}
		}
		kind := stmt.paramKind(wire)
		if raw == nil {
			if kind == sqldriver.ParamDocument {
				return args, wireArgs, valueSlots, store, decodeStore,
					stmt.documentBindError(wire,
						newError(sqlstateInvalidParameterValue,
							"value cannot be SQL NULL; bind the JSON literal null explicitly"))
			}
			wireArgs = append(wireArgs, nil)
			continue
		}
		start := len(store)
		if check == nil {
			store = append(store, raw...)
		} else {
			for len(raw) > 0 {
				if err := check(); err != nil {
					return args, wireArgs, valueSlots, store, decodeStore, err
				}
				chunk := min(len(raw), 4<<10)
				store = append(store, raw[:chunk]...)
				raw = raw[chunk:]
			}
		}
		fmtCode := singleFmt
		if !uniformFmt {
			fmtCode = formatFor(m.paramFormats, wire)
		}
		value, err := bindParameterWithJSONContainer(store[start:len(store):len(store)],
			fmtCode, stmt.parameterOID(wire),
			kind, stmt.paramType(wire),
			stmt.allowsJSONContainerParam(wire),
			&valueSlots[wire], &decodeStore)
		if err != nil {
			return args, wireArgs, valueSlots, store, decodeStore,
				stmt.documentBindError(wire, err)
		}
		if check != nil {
			if err := check(); err != nil {
				return args, wireArgs, valueSlots, store, decodeStore, err
			}
		}
		wireArgs = append(wireArgs, value)
	}
	if stmt.paramOrder == nil {
		if reuseWireAsArgs {
			return wireArgs, wireArgs, valueSlots, store, decodeStore, nil
		}
		args = append(args, wireArgs...)
		return args, wireArgs, valueSlots, store, decodeStore, nil
	}
	for index, wire := range stmt.paramOrder {
		if check != nil && index&255 == 0 {
			if err := check(); err != nil {
				return args, wireArgs, valueSlots, store, decodeStore, err
			}
		}
		args = append(args, wireArgs[wire-1])
	}
	return args, wireArgs, valueSlots, store, decodeStore, nil
}

func oidAt(oids []int32, i int) int32 {
	if i < 0 || i >= len(oids) {
		return 0
	}
	return oids[i]
}

func (p *prepared) paramKind(i int) sqldriver.ParamKind {
	if p == nil || i < 0 || i >= len(p.paramKinds) {
		return sqldriver.ParamScalar
	}
	return p.paramKinds[i]
}

func (p *prepared) paramType(i int) sqldriver.ParamType {
	if p == nil || i < 0 || i >= len(p.paramTypes) {
		return sqldriver.ParamTypeUnspecified
	}
	return p.paramTypes[i]
}

// documentBindError adds protocol-facing identity and source attribution only
// to a document parameter conversion failure. It never includes the bound
// bytes; hostile or secret input therefore cannot be reflected through an
// ErrorResponse. Scalar conversion and cancellation errors pass through
// unchanged.
func (p *prepared) documentBindError(wire int, err error) error {
	if err == nil || p == nil || p.paramKind(wire) != sqldriver.ParamDocument {
		return err
	}
	var pg *pgError
	if !errors.As(err, &pg) || pg == nil {
		return err
	}
	pg.message = fmt.Sprintf("document parameter $%d: %s", wire+1, pg.message)
	if pg.position == 0 && wire >= 0 && wire < len(p.paramPositions) &&
		p.paramPositions[wire] != 0 {
		pg.position = charPosition(p.sql, p.paramPositions[wire]-1)
	}
	return pg
}

func (p *prepared) allowsJSONContainerParam(i int) bool {
	return p != nil && i >= 0 && i < len(p.dmlValueParams) && p.dmlValueParams[i]
}

func (p *prepared) parameterOID(i int) int32 {
	declared := oidAt(p.paramOIDs, i)
	if inferred := inferredParameterOID(p.paramType(i)); inferred != 0 {
		// UNKNOWN is PostgreSQL's unresolved string domain. An analyzed typed
		// context resolves it exactly like an omitted OID, so advertise the
		// selected domain rather than preserving UNKNOWN.
		if declared == 0 || declared == oidUnknown {
			return inferred
		}
		return declared
	}
	if declared != 0 && declared != oidUnknown {
		return declared
	}
	if declared == 0 && p.paramKind(i) == sqldriver.ParamDocument {
		// Advertising json removes an otherwise unavoidable ambiguity for
		// clients such as pgx: they can choose the correct text/binary encoder
		// without guessing from a Go []byte or string.
		return oidJSON
	}
	if colOID := oidAt(p.colParamOIDs, i); colOID != 0 {
		return colOID
	}
	return declared
}

func inferredParameterOID(paramType sqldriver.ParamType) int32 {
	switch paramType {
	case sqldriver.ParamTypeBool:
		return oidBool
	case sqldriver.ParamTypeText:
		return oidText
	case sqldriver.ParamTypeVarchar:
		return oidVarchar
	case sqldriver.ParamTypeName:
		return oidName
	case sqldriver.ParamTypeBPChar:
		return oidBPChar
	case sqldriver.ParamTypeInt2:
		return oidInt2
	case sqldriver.ParamTypeInt4:
		return oidInt4
	case sqldriver.ParamTypeInt8:
		return oidInt8
	default:
		return 0
	}
}

func (p *prepared) validateDeclaredParamOIDs() error {
	if p == nil || len(p.paramOIDs) == 0 || len(p.paramTypes) == 0 {
		return nil
	}
	for wire, declared := range p.paramOIDs {
		inferred := p.paramType(wire)
		if inferred == sqldriver.ParamTypeUnspecified || declared == 0 ||
			declared == oidUnknown || declaredParamTypeCompatible(inferred, declared) {
			continue
		}
		err := newError(sqlstateDatatypeMismatch, fmt.Sprintf(
			"parameter $%d has declared type OID %d but is inferred as %s",
			wire+1, declared, inferred))
		if wire < len(p.paramTypePositions) && p.paramTypePositions[wire] != 0 {
			err.position = charPosition(p.sql, p.paramTypePositions[wire]-1)
		}
		return err
	}
	return nil
}

func declaredParamTypeCompatible(paramType sqldriver.ParamType, oid int32) bool {
	switch paramType {
	case sqldriver.ParamTypeBool:
		return oid == oidBool
	case sqldriver.ParamTypeText,
		sqldriver.ParamTypeVarchar,
		sqldriver.ParamTypeName,
		sqldriver.ParamTypeBPChar:
		// PostgreSQL's string-category parameters have implicit coercions to
		// one another during common-type selection; numeric, boolean, JSON, and
		// bytea parameters do not.
		return isStringParameterOID(oid)
	case sqldriver.ParamTypeInt2, sqldriver.ParamTypeInt4, sqldriver.ParamTypeInt8, sqldriver.ParamTypeOther:
		return oid != 0 && oid != oidUnknown && oid != oidBool &&
			!isStringParameterOID(oid)
	default:
		return false
	}
}

func isStringParameterOID(oid int32) bool {
	return oid == oidText || oid == oidVarchar || oid == oidName || oid == oidBPChar
}

func isStringParameterType(paramType sqldriver.ParamType) bool {
	return paramType == sqldriver.ParamTypeText ||
		paramType == sqldriver.ParamTypeVarchar ||
		paramType == sqldriver.ParamTypeName ||
		paramType == sqldriver.ParamTypeBPChar
}

// PostgreSQL OIDs a client may declare for a parameter. Only the ones whose
// binary encoding is unambiguous and whose meaning maps onto a JSON scalar are
// listed; a parameter declared as anything else is refused rather than guessed
// at.
const (
	oidBytea   = 17
	oidInt2    = 21
	oidInt4    = 23
	oidFloat4  = 700
	oidFloat8  = 701
	oidVarchar = 1043
	oidName    = 19
	oidBPChar  = 1042
	oidUnknown = 705
)

func bindParameterWithJSONContainer(
	raw []byte,
	format int16,
	oid int32,
	role sqldriver.ParamKind,
	inferred sqldriver.ParamType,
	allowJSONContainer bool,
	slot *boundValueSlot,
	decodeStore *[]byte,
) (any, error) {
	if role == sqldriver.ParamDocument {
		return bindJSONDocument(raw, format, oid, slot)
	}
	stringTarget := inferred
	if stringTarget == sqldriver.ParamTypeUnspecified &&
		isStringParameterOID(oid) {
		// An external backend may implement neither optional type-metadata
		// interface. The declared wire domain still owns its input semantics;
		// only analysis-time coercion is unavailable in that fallback.
		stringTarget = declaredParamType(oid)
	}
	if isStringParameterType(stringTarget) {
		if format != formatBinary {
			if err := validateTextParameter(raw); err != nil {
				return nil, err
			}
		}
		var err error
		raw, err = coerceDeclaredStringParameter(raw, format, oid, stringTarget)
		if err != nil {
			return nil, err
		}
		slot.text = byteview.String(raw)
		return &slot.text, nil
	}
	return bindValue(raw, format, oid, allowJSONContainer, slot, decodeStore)
}

func isValidPGUTF8(raw []byte) bool {
	return utf8.Valid(raw) && !containsNUL(raw)
}

func validateTextParameter(raw []byte) error {
	if !isValidPGUTF8(raw) {
		return newError(sqlstateCharacterNotInRepertoire,
			"a text-format parameter is not valid PostgreSQL UTF-8 text")
	}
	return nil
}

func containsNUL(raw []byte) bool {
	return bytes.IndexByte(raw, 0) >= 0
}

// coerceDeclaredStringParameter applies PostgreSQL's source input semantics
// and then its implicit coercion to the analyzed string-category target.
// Every returned slice aliases portal-owned input and the scans allocate
// nothing.
func coerceDeclaredStringParameter(
	raw []byte,
	format int16,
	oid int32,
	target sqldriver.ParamType,
) ([]byte, error) {
	if format == formatBinary && !isValidPGUTF8(raw) {
		return nil, newError(sqlstateCharacterNotInRepertoire,
			"a binary string parameter is not valid PostgreSQL UTF-8 text")
	}
	switch oid {
	case oidName:
		if len(raw) > postgresNameDataBytes {
			// PostgreSQL's text and binary input functions deliberately differ
			// here. namein clips an overlength textual identifier, while namerecv
			// rejects the same bytes instead of silently changing a binary value.
			if format == formatBinary {
				return nil, newError(sqlstateNameTooLong, "identifier too long").
					withDetail("Identifier must be less than 64 characters.")
			}
			raw = clipPostgresName(raw)
		}
	case oidBPChar:
		if target != sqldriver.ParamTypeBPChar {
			raw = trimBPCharSpaces(raw)
		}
	}
	// A cast into name clips regardless of the source parameter's wire format:
	// binary belongs to the source receive function, not to the target cast.
	if target == sqldriver.ParamTypeName && oid != oidName &&
		len(raw) > postgresNameDataBytes {
		raw = clipPostgresName(raw)
	}
	return raw, nil
}

const postgresNameDataBytes = 63

func clipPostgresName(raw []byte) []byte {
	end := postgresNameDataBytes
	for end > 0 && raw[end]&0xc0 == 0x80 {
		end--
	}
	return raw[:end:end]
}

func trimBPCharSpaces(raw []byte) []byte {
	end := len(raw)
	for end > 0 && raw[end-1] == ' ' {
		end--
	}
	return raw[:end:end]
}

// bindJSONDocument validates one complete JSON value while preserving its
// exact bytes. Objects and arrays are intentionally admitted here even though
// scalar predicate parameters reject them.
func bindJSONDocument(
	raw []byte,
	format int16,
	oid int32,
	slot *boundValueSlot,
) (any, error) {
	document := raw
	if format == formatBinary {
		switch oid {
		case oidJSON, oidText, oidVarchar, oidName, oidBPChar, oidUnknown, oidBytea:
			// These binary encodings are their bytes unchanged.
		case oidJSONB:
			if len(document) == 0 || document[0] != 1 {
				return nil, newError(sqlstateInvalidParameterValue,
					"a binary jsonb document must begin with version byte 1")
			}
			document = document[1:]
		default:
			return nil, newError(sqlstateFeatureNotSupported, fmt.Sprintf(
				"this server cannot decode a JSON document parameter of binary type OID %d",
				oid)).
				withHint("bind the document as json, jsonb, text, or bytea")
		}
	} else {
		switch oid {
		case 0, oidUnknown, oidJSON, oidJSONB, oidText, oidVarchar, oidName, oidBPChar, oidBytea:
		default:
			return nil, newError(sqlstateDatatypeMismatch, fmt.Sprintf(
				"a whole-document parameter cannot have scalar type OID %d", oid)).
				withHint("bind the document as json, jsonb, text, or bytea")
		}
	}
	if !isValidPGUTF8(document) {
		return nil, newError(sqlstateCharacterNotInRepertoire,
			"value is not valid UTF-8")
	}
	if err := vibejson.Validate(document); err != nil {
		return nil, newError(sqlstateInvalidParameterValue,
			"value is not one valid JSON value")
	}
	slot.text = byteview.String(document)
	return &slot.text, nil
}

// bindValue converts one bound parameter into a value the engine can compare
// against.
//
// # Text format, no declared type
//
// This is the case almost every client produces, because ParameterDescription
// reports every parameter as unspecified and a client with no type to encode
// for sends the value's text. The rule is: text that spells a JSON scalar is
// that scalar, and anything else is a string. So 21 binds as the exact decimal
// 21, true binds as a boolean, and Ada Lovelace binds as a string.
//
// The rule is inferred and therefore has an edge, which is worth stating
// plainly rather than burying: a client binding the *string* "21" against a
// path holding strings gets a number and matches nothing, because the text on
// the wire is identical to the number's. There are three ways out and this
// package takes all three. A client may declare the parameter's OID in Parse,
// which is honoured below and is what pgx does when it knows the Go type. A
// client may bind in binary with a declared OID, which is unambiguous. Or the
// statement may be written with a literal, which this dialect spells in JSON
// and never has to guess about.
//
// The alternative rule — every untyped text parameter is a string — was
// rejected because it makes the overwhelmingly common case wrong: WHERE age >=
// $1 with 21 would compare a number against a string and, under this engine's
// cross-type total order, match nothing at all, silently.
//
// Numbers keep their exact decimal spelling as a [query.Number] rather than
// being parsed into a float64, for the same reason the result encoding does:
// this engine compares by exact decimal value, and 9007199254740993 must not
// become 9007199254740992 on the way in any more than on the way out.
func bindValue(
	raw []byte,
	format int16,
	oid int32,
	allowJSONContainer bool,
	slot *boundValueSlot,
	decodeStore *[]byte,
) (any, error) {
	if format == formatBinary {
		return bindBinary(raw, oid, allowJSONContainer, slot, decodeStore)
	}
	if !isValidPGUTF8(raw) {
		return nil, newError(sqlstateCharacterNotInRepertoire,
			"a text-format parameter is not valid UTF-8")
	}
	// raw already lives in the portal's retained argStore. Aliasing it avoids
	// making a second per-parameter copy merely to change the slice header into
	// a string header.
	text := byteview.String(raw)
	switch oid {
	case oidInt2, oidInt4, oidInt8, oidFloat4, oidFloat8, oidNumeric:
		// The error does not echo the value. Besides leaking application data
		// into an ErrorResponse, quoting a hostile 16 MiB parameter can expand
		// it severalfold and leave that capacity pinned in the session writer.
		value, err := sqlast.CoerceUnknown(numericParameterType(oid), text, time.Time{})
		if err != nil {
			var inputErr *sqlast.InputError
			if errors.As(err, &inputErr) && validSQLState(inputErr.Code) {
				return nil, newError(inputErr.Code, inputErr.Error())
			}
			return nil, newError(sqlstateInvalidTextRepresentation, err.Error())
		}
		if value.Kind != sqlast.OperandNumber {
			slot.text = value.Text // NaN and the infinities
			return &slot.text, nil
		}
		if !vibejson.ValidNumber(byteview.Bytes(value.Text)) {
			start := len(*decodeStore)
			normalized, ok := appendNormalizedPGNumeric(*decodeStore, raw)
			if !ok {
				return nil, newError(sqlstateInvalidTextRepresentation,
					"invalid input syntax for type numeric")
			}
			*decodeStore = normalized
			slot.number = query.Number(byteview.String(normalized[start:len(normalized):len(normalized)]))
			return &slot.number, nil
		}
		slot.number = query.Number(value.Text)
		return &slot.number, nil
	case oidBool:
		value, ok := pginput.Boolean(text)
		if !ok {
			return nil, newError(sqlstateInvalidTextRepresentation,
				"parameter declared boolean does not spell a boolean")
		}
		slot.boolean = value
		return &slot.boolean, nil
	case oidText, oidVarchar, oidName, oidBPChar:
		slot.text = text
		return &slot.text, nil
	case oidDate:
		return bindTextDate(raw, slot, decodeStore)
	case oidTime:
		return bindTextTime(raw, slot, decodeStore)
	case oidTimestamp:
		return bindTextTimestamp(raw, false, slot, decodeStore)
	case oidTimestamptz:
		return bindTextTimestamp(raw, true, slot, decodeStore)
	case oidUUID:
		return bindTextUUID(raw, slot, decodeStore)
	case oidBytea:
		return bindTextBytea(raw, slot, decodeStore)
	case oidJSON, oidJSONB:
		return bindJSONScalar(raw, allowJSONContainer, slot, decodeStore)
	case 0, oidUnknown:
		// Only an unspecified value uses the compatibility inference below.
		// A declared JSON value has JSON's quoted-string and validation
		// semantics and was handled above.
	default:
		return nil, newError(sqlstateFeatureNotSupported, fmt.Sprintf(
			"this server has no conversion for a parameter of type OID %d", oid)).
			withHint("bind the parameter without declaring its type, and it will be read " +
				"as a JSON scalar")
	}
	switch text {
	case "true":
		slot.boolean = true
		return &slot.boolean, nil
	case "false":
		slot.boolean = false
		return &slot.boolean, nil
	case "null":
		return nil, nil
	}
	if vibejson.ValidNumber(raw) {
		slot.number = query.Number(text)
		return &slot.number, nil
	}
	slot.text = text
	return &slot.text, nil
}

func numericParameterType(oid int32) sqlast.SQLType {
	switch oid {
	case oidInt2:
		return sqlast.SQLTypeInt2
	case oidInt4:
		return sqlast.SQLTypeInt4
	case oidInt8:
		return sqlast.SQLTypeInt8
	case oidFloat4:
		return sqlast.SQLTypeFloat4
	case oidFloat8:
		return sqlast.SQLTypeFloat8
	}
	return sqlast.SQLTypeNumeric
}

// bindJSONScalar decodes one declared json/jsonb value without building a tree.
// Strings are unescaped directly into portal-owned capacity, numbers keep their
// exact spelling, and containers are refused explicitly because query
// predicates accept scalar literals only.
func bindJSONScalar(raw []byte, allowContainer bool, slot *boundValueSlot, decodeStore *[]byte) (any, error) {
	raw = (vibejson.RawValue{Src: raw}).TrimSpace().Src
	if len(raw) == 0 {
		return nil, newError(sqlstateInvalidParameterValue,
			"a parameter declared as json/jsonb is empty")
	}
	switch raw[0] {
	case '"':
		start := len(*decodeStore)
		decoded, ok, err := (vibejson.RawValue{Src: raw}).AppendText(*decodeStore)
		if err != nil {
			return nil, newError(sqlstateInvalidParameterValue,
				fmt.Sprintf("parameter declared as json/jsonb is invalid JSON: %v", err))
		}
		if !ok {
			return nil, newError(sqlstateInvalidParameterValue,
				"parameter declared as json/jsonb is not a JSON string")
		}
		return storeDecodedText(slot, decodeStore, decoded, start), nil
	case 't':
		if len(raw) == 4 && string(raw) == "true" {
			slot.boolean = true
			return &slot.boolean, nil
		}
	case 'f':
		if len(raw) == 5 && string(raw) == "false" {
			slot.boolean = false
			return &slot.boolean, nil
		}
	case 'n':
		if len(raw) == 4 && string(raw) == "null" {
			return nil, nil
		}
	case '[', '{':
		if err := vibejson.Validate(raw); err != nil {
			return nil, newError(sqlstateInvalidParameterValue,
				fmt.Sprintf("parameter declared as json/jsonb is invalid JSON: %v", err))
		}
		if allowContainer {
			return vibejson.RawValue{Src: raw}, nil
		}
		return nil, newError(sqlstateFeatureNotSupported,
			"JSON array and object parameters are not supported in scalar predicates").
			withHint("bind a JSON string, number, boolean, or null")
	default:
		if vibejson.ValidNumber(raw) {
			slot.number = query.Number(byteview.String(raw))
			return &slot.number, nil
		}
	}
	return nil, newError(sqlstateInvalidParameterValue,
		"parameter declared as json/jsonb is not one valid JSON value")
}

// bindBinary decodes a parameter sent in binary format.
//
// A binary parameter with no declared type is refused, and the refusal is the
// correct answer rather than a limitation: binary encodings are per-type and a
// server that does not know the type cannot decode the bytes. Guessing would
// produce a value the client never sent, which is the failure mode this package
// avoids everywhere else.
func bindBinary(
	raw []byte,
	oid int32,
	allowJSONContainer bool,
	slot *boundValueSlot,
	decodeStore *[]byte,
) (any, error) {
	switch oid {
	case oidBool:
		if len(raw) != 1 {
			return nil, badBinary("bool", len(raw), 1)
		}
		slot.boolean = raw[0] != 0
		return &slot.boolean, nil
	case oidInt2:
		if len(raw) != 2 {
			return nil, badBinary("int2", len(raw), 2)
		}
		slot.integer = int64(int16(binary.BigEndian.Uint16(raw)))
		return &slot.integer, nil
	case oidInt4:
		if len(raw) != 4 {
			return nil, badBinary("int4", len(raw), 4)
		}
		slot.integer = int64(int32(binary.BigEndian.Uint32(raw)))
		return &slot.integer, nil
	case oidInt8:
		if len(raw) != 8 {
			return nil, badBinary("int8", len(raw), 8)
		}
		slot.integer = int64(binary.BigEndian.Uint64(raw))
		return &slot.integer, nil
	case oidFloat4:
		if len(raw) != 4 {
			return nil, badBinary("float4", len(raw), 4)
		}
		value := float64(math.Float32frombits(binary.BigEndian.Uint32(raw)))
		if math.IsNaN(value) || math.IsInf(value, 0) {
			return nil, nonFiniteBinary("float4")
		}
		slot.floating = value
		return &slot.floating, nil
	case oidFloat8:
		if len(raw) != 8 {
			return nil, badBinary("float8", len(raw), 8)
		}
		value := math.Float64frombits(binary.BigEndian.Uint64(raw))
		if math.IsNaN(value) || math.IsInf(value, 0) {
			return nil, nonFiniteBinary("float8")
		}
		slot.floating = value
		return &slot.floating, nil
	case oidText, oidVarchar, oidName, oidBPChar, oidUnknown:
		// These types' binary encoding is their text bytes unchanged.
		if !isValidPGUTF8(raw) {
			return nil, newError(sqlstateCharacterNotInRepertoire,
				"a binary text parameter is not valid UTF-8")
		}
		slot.text = byteview.String(raw)
		return &slot.text, nil
	case oidNumeric:
		return bindBinaryNumeric(raw, slot, decodeStore)
	case oidDate:
		return bindBinaryDate(raw, slot, decodeStore)
	case oidTime:
		return bindBinaryTime(raw, slot, decodeStore)
	case oidTimestamp:
		return bindBinaryTimestamp(raw, false, slot, decodeStore)
	case oidTimestamptz:
		return bindBinaryTimestamp(raw, true, slot, decodeStore)
	case oidUUID:
		return bindBinaryUUID(raw, slot, decodeStore)
	case oidBytea:
		return bindBinaryBytea(raw, slot, decodeStore)
	case oidJSON:
		// json's binary encoding is its text bytes unchanged.
		return bindJSONScalar(raw, allowJSONContainer, slot, decodeStore)
	case oidJSONB:
		// PostgreSQL's jsonb binary format is one version byte followed by the
		// textual JSON representation. Version 1 is the only defined version.
		if len(raw) == 0 || raw[0] != 1 {
			return nil, newError(sqlstateInvalidParameterValue,
				"a binary jsonb parameter must begin with version byte 1")
		}
		return bindJSONScalar(raw[1:], allowJSONContainer, slot, decodeStore)
	}
	return nil, newError(sqlstateFeatureNotSupported, fmt.Sprintf(
		"this server cannot decode a binary parameter of type OID %d", oid)).
		withHint("send the parameter in text format, or declare a type this server decodes: " +
			"bool, int2, int4, int8, float4, float8, numeric, date, time, timestamp, timestamptz, uuid, bytea, text, varchar, json, or jsonb")
}

func badBinary(name string, size, expected int) error {
	code := sqlstateInvalidBinaryRepresentation
	if size < expected {
		code = sqlstateProtocolViolation
	}
	return newError(code, fmt.Sprintf(
		"a binary %s parameter is the wrong length: %d bytes", name, size))
}

func nonFiniteBinary(name string) error {
	return newError(sqlstateInvalidParameterValue, fmt.Sprintf(
		"a binary %s parameter is non-finite; JSON numbers must be finite", name))
}
