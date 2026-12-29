package sql

import "strconv"

// Column definitions and SQL type parsing.

const (
	colTypeDouble uint8 = 1 << iota
	colTypeCharacter
	colTypeTimestamp
	colTypeTime
	colTypeVector
	colTypeSparseVec
)

type colTypeSpec struct {
	sqlType  string
	modified string
	serial   SerialKind
	exact    bool
	flags    uint8
}

var columnTypeSpecs = map[string]colTypeSpec{
	"SMALLSERIAL": {sqlType: "SMALLINT", serial: SerialSmall}, "SERIAL2": {sqlType: "SMALLINT", serial: SerialSmall},
	"SERIAL": {sqlType: "INTEGER", serial: SerialInt}, "SERIAL4": {sqlType: "INTEGER", serial: SerialInt},
	"BIGSERIAL": {sqlType: "BIGINT", serial: SerialBig}, "SERIAL8": {sqlType: "BIGINT", serial: SerialBig},
	"SMALLINT": {sqlType: "SMALLINT"}, "INT2": {sqlType: "SMALLINT"}, "TINYINT": {sqlType: "SMALLINT"},
	"INTEGER": {sqlType: "INTEGER"}, "INT": {sqlType: "INTEGER"}, "INT4": {sqlType: "INTEGER"},
	"BIGINT": {sqlType: "BIGINT"}, "INT8": {sqlType: "BIGINT"}, "OID": {sqlType: "OID"},
	"NUMERIC": {sqlType: "NUMERIC", modified: "NUMERIC", exact: true}, "DECIMAL": {sqlType: "NUMERIC", modified: "NUMERIC", exact: true},
	"MONEY":  {sqlType: "NUMERIC", exact: true},
	"DOUBLE": {sqlType: "DOUBLE PRECISION", flags: colTypeDouble},
	"FLOAT":  {sqlType: "DOUBLE PRECISION"}, "FLOAT8": {sqlType: "DOUBLE PRECISION"}, "REAL": {sqlType: "DOUBLE PRECISION"}, "FLOAT4": {sqlType: "DOUBLE PRECISION"},
	"DATE": {sqlType: "DATE"}, "TIME": {sqlType: "TIME", flags: colTypeTime}, "TIMETZ": {sqlType: "TIMETZ"},
	"INTERVAL": {sqlType: "INTERVAL"}, "TIMESTAMP": {sqlType: "TIMESTAMP", flags: colTypeTimestamp},
	"DATETIME": {sqlType: "TIMESTAMP"}, "TIMESTAMPTZ": {sqlType: "TIMESTAMPTZ"},
	"UUID": {sqlType: "UUID"}, "BYTEA": {sqlType: "BYTEA"}, "JSON": {sqlType: "JSON"}, "JSONB": {sqlType: "JSONB"},
	"DATERANGE": {sqlType: "DATERANGE"}, "TSVECTOR": {sqlType: "TSVECTOR"}, "TSQUERY": {sqlType: "TSQUERY"},
	"VECTOR": {sqlType: "VECTOR", flags: colTypeVector}, "SPARSEVEC": {sqlType: "SPARSEVEC", flags: colTypeSparseVec},
	"VARCHAR": {modified: "VARCHAR"}, "BPCHAR": {modified: "BPCHAR"},
	"NAME": {sqlType: "NAME"},
	"CHAR": {sqlType: "BPCHAR(1)", modified: "BPCHAR"}, "NCHAR": {sqlType: "BPCHAR(1)", modified: "BPCHAR"},
	"CHARACTER": {sqlType: "BPCHAR(1)", modified: "BPCHAR", flags: colTypeCharacter},
}

func (p *Parser) parseColumnDef() (ColumnDef, error) {
	column := ColumnDef{Pos: p.tok.pos}
	path, err := p.parsePath(false)
	if err != nil {
		return column, err
	}
	if len(path.Segments) == 0 {
		return column, p.errAt(path.Pos, "a column names a path inside the document; \"$doc\" denotes the whole replacement document")
	}
	column.Path = path
	kind, serial, exactNumeric, sqlType, vectorDim, err := p.parseColumnTypeWithSerial()
	if err != nil {
		return column, err
	}
	column.Serial = serial
	column.ExactNumeric = exactNumeric
	column.SQLType = sqlType
	column.VectorDim = vectorDim
	// SQL columns are nullable unless constrained otherwise. Carry null in the
	// type set itself so the AST and the lowered store schema say the same
	// thing: absence is allowed by Required=false, while an explicit JSON null
	// is allowed by TypeNull.
	if serial != SerialNone {
		column.Required = true
		column.Type = kind
	} else {
		column.Type = kind | TypeNull
	}
	var nullability uint8
	var colConstraintName string
	for {
		switch {
		case p.atKeyword(kwNot):
			if nullability != 0 {
				return column, p.errHere("NULL and NOT NULL are contradictory column constraints")
			}
			p.advance()
			if err := p.expectKeyword(kwNull, "NULL after NOT"); err != nil {
				return column, err
			}
			nullability = 2
			column.Required = true
			column.Type &^= TypeNull
			if column.Type == 0 {
				return column, p.errAt(column.Pos, "a column whose type is NULL cannot also be NOT NULL")
			}
			colConstraintName = ""
		case p.atKeyword(kwNull):
			if nullability != 0 {
				return column, p.errHere("NULL and NOT NULL are contradictory column constraints")
			}
			if column.PrimaryKey {
				return column, p.errHere("PRIMARY KEY and NULL are contradictory column constraints")
			}
			if column.Serial != SerialNone {
				return column, p.errHere("SERIAL and NULL are contradictory column constraints")
			}
			if column.Identity != IdentityNone {
				return column, p.errHere("GENERATED AS IDENTITY and NULL are contradictory column constraints")
			}
			p.advance()
			nullability = 1
			column.Required = false
			column.Type |= TypeNull
			column.explicitNull = true
			colConstraintName = ""
		case p.atKeyword(kwPrimary):
			p.advance()
			if err := p.expectKeyword(kwKey, "KEY after PRIMARY"); err != nil {
				return column, err
			}
			if column.PrimaryKey {
				return column, p.errHere("PRIMARY KEY is declared twice")
			}
			if column.explicitNull {
				return column, p.errHere("PRIMARY KEY and NULL are contradictory column constraints")
			}
			column.PrimaryKey = true
			column.Required = true
			column.Type &^= TypeNull
			if column.Type == 0 {
				return column, p.errAt(column.Pos, "a PRIMARY KEY cannot have the type NULL")
			}
			colConstraintName = ""
		case p.atKeyword(kwDefault):
			if column.Identity != IdentityNone {
				return column, p.errHere("multiple default values specified for column: cannot combine DEFAULT and GENERATED AS IDENTITY")
			}
			if column.HasGenerated {
				return column, p.errHere("multiple default values specified for column: cannot combine DEFAULT and GENERATED ALWAYS AS (...) STORED")
			}
			if column.Serial != SerialNone {
				return column, p.errHere("multiple default values specified for column: cannot combine DEFAULT and SERIAL")
			}
			p.advance()
			if err := p.parseDefaultExpr(&column); err != nil {
				return column, err
			}
			colConstraintName = ""
		case tokenTextEqual(p.tok, "GENERATED"):
			if column.Identity != IdentityNone || column.HasGenerated {
				return column, p.errHere("multiple generated or identity specifications for column")
			}
			if column.HasDefault || column.Serial != SerialNone {
				return column, p.errHere("cannot combine GENERATED with DEFAULT or SERIAL")
			}
			p.advance() // GENERATED
			var idKind IdentityKind
			switch {
			case tokenTextEqual(p.tok, "ALWAYS"):
				p.advance()
				idKind = IdentityAlways
			case p.atKeyword(kwBy):
				p.advance()
				if err := p.expectKeyword(kwDefault, "DEFAULT after BY"); err != nil {
					return column, err
				}
				idKind = IdentityByDefault
			default:
				return column, p.errHere("expected ALWAYS or BY DEFAULT after GENERATED")
			}
			if err := p.expectKeyword(kwAs, "AS after GENERATED ALWAYS/BY DEFAULT"); err != nil {
				return column, err
			}
			if p.tok.kind == tokLParen {
				if idKind != IdentityAlways {
					return column, p.errHere("GENERATED BY DEFAULT AS (...) is not supported; use GENERATED ALWAYS AS (...) STORED")
				}
				p.advance() // '('
				genStart := p.tok.pos
				genExpr, err := p.parseScalarExpression(scalarSelect)
				if err != nil {
					return column, err
				}
				genEnd := p.tok.pos
				if err := p.expect(tokRParen, "')' after generated column expression"); err != nil {
					return column, err
				}
				if !tokenTextEqual(p.tok, "STORED") {
					return column, p.errHere("expected STORED after GENERATED ALWAYS AS (...)")
				}
				p.advance() // STORED
				column.HasGenerated = true
				column.GeneratedExpr = genExpr
				column.GeneratedSQL = p.trimmedSlice(genStart, genEnd)
				colConstraintName = ""
				continue
			}
			if !tokenTextEqual(p.tok, "IDENTITY") {
				return column, p.errHere("expected IDENTITY or (expr) STORED after GENERATED ... AS")
			}
			if column.explicitNull {
				return column, p.errHere("GENERATED AS IDENTITY and NULL are contradictory column constraints")
			}
			if column.Type&TypeInteger == 0 {
				return column, p.errHere("identity column type must be an integer type")
			}
			p.advance()
			var idOpts *SequenceOptions
			if p.tok.kind == tokLParen {
				p.advance()
				opts, err := p.parseSequenceOptions(false, true)
				if err != nil {
					return column, err
				}
				if err := p.expect(tokRParen, "')' after identity sequence options"); err != nil {
					return column, err
				}
				idOpts = &opts
			}
			column.Identity = idKind
			column.IdentityOptions = idOpts
			column.Required = true
			column.Type &^= TypeNull
			colConstraintName = ""
		case p.atKeyword(kwUnique):
			p.advance()
			column.Unique = true
			colConstraintName = ""
		case tokenTextEqual(p.tok, "CHECK"):
			chk, chkSQL, err := p.parseCheckConstraint()
			if err != nil {
				return column, err
			}
			column.CheckExpr = chk
			column.CheckSQL = chkSQL
			column.CheckName = colConstraintName
			colConstraintName = ""
		case tokenTextEqual(p.tok, "REFERENCES"):
			refPos := p.tok.pos
			ref, refCols, onDelete, onUpdate, err := p.parseReferencesClause()
			if err != nil {
				return column, err
			}
			column.References = ref
			fkCols := p.ddlPaths.allocDirty(1)
			fkCols[0] = column.Path
			fk := p.ddlFKPtrs.one()
			*fk = ForeignKeyDef{
				Name:       colConstraintName,
				Columns:    fkCols,
				RefTable:   ref,
				RefColumns: refCols,
				OnDelete:   onDelete,
				OnUpdate:   onUpdate,
				Pos:        refPos,
			}
			column.ForeignKey = fk
			colConstraintName = ""
		case tokenTextEqual(p.tok, "CONSTRAINT"):
			p.advance()
			cname, err := p.parseAliasName("a constraint name")
			if err != nil {
				return column, err
			}
			colConstraintName = cname
		case p.atKeyword(kwCollate):
			return column, p.errHere("COLLATE is not supported: strings compare by decoded content")
		default:
			return column, nil
		}
	}
}

func (p *Parser) parseColumnTypeWithSerial() (JSONType, SerialKind, bool, string, int, error) {
	if p.tok.kind != tokIdent && p.tok.kind != tokQuotedIdent {
		return 0, SerialNone, false, "", 0, p.errHere("expected a column type: one of NULL, BOOL, NUMBER, INTEGER, STRING, ARRAY, OBJECT, or ANY")
	}
	// Strip optional pg_catalog. or public. schema prefix emitted by pg_dump
	// (e.g. public.vector(1024), public.sparsevec(250002), pg_catalog.text).
	if isPublicSchemaToken(p.tok) || (p.tok.kind == tokIdent && equalFoldASCII(p.tok.text, "pg_catalog")) {
		peek := p.lx
		if peek.next().kind == tokDot {
			p.advance() // schema
			p.advance() // '.'
			if p.tok.kind != tokIdent && p.tok.kind != tokQuotedIdent {
				return 0, SerialNone, false, "", 0, p.errHere("expected a column type after '.'")
			}
		}
	}
	var fold [maxTypeNameLen]byte
	name := foldASCII(&fold, p.tok.text)
	pos := p.tok.pos
	kind, ok := jsonTypeOf(name)
	if !ok {
		reason, refused := refusedTypeReason(name)
		if refused && string(name) == "POINT" {
			// PostgreSQL defines point; this engine deliberately does not.
			return 0, SerialNone, false, "", 0, newFeatureNotSupportedError(p.lx.src, pos, "the type point has no JSON equivalent: "+reason)
		}
		// PostgreSQL folds an unquoted type name to lower case and keeps a
		// quoted one verbatim; either way the name is not in the catalog.
		spelled := p.tok.text
		if p.tok.kind == tokIdent {
			p.tmp = p.appendLowerName(p.tmp[:0], spelled)
			spelled = string(p.tmp)
		}
		return 0, SerialNone, false, "", 0, p.undefinedTypeError(pos, spelled, reason)
	}
	var (
		serial       SerialKind
		exactNumeric bool
		sqlType      string
		modified     string
		isDouble     bool
		isCharacter  bool
		isTimestamp  bool
		isTime       bool
		isVector     bool
		isSparseVec  bool
	)
	// modified is the type whose length or precision the column keeps:
	// VARCHAR(n), BPCHAR(n) or NUMERIC(p,s), as they are recorded.
	if spec, ok := columnTypeSpecs[string(name)]; ok {
		serial, exactNumeric, sqlType, modified = spec.serial, spec.exact, spec.sqlType, spec.modified
		isDouble = spec.flags&colTypeDouble != 0
		isCharacter = spec.flags&colTypeCharacter != 0
		isTimestamp = spec.flags&colTypeTimestamp != 0
		isTime = spec.flags&colTypeTime != 0
		isVector = spec.flags&colTypeVector != 0
		isSparseVec = spec.flags&colTypeSparseVec != 0
	}
	isTimestampOrTime := isTimestamp || isTime
	var vectorDim int
	p.advance()
	// Handle standard PostgreSQL multi-word type spellings:
	// DOUBLE PRECISION, CHARACTER VARYING, BIT VARYING,
	// TIMESTAMP/TIME [WITH|WITHOUT TIME ZONE].
	if isDouble {
		if tokenTextEqual(p.tok, "PRECISION") {
			p.advance()
		}
	} else if isCharacter {
		if tokenTextEqual(p.tok, "VARYING") {
			p.advance()
			modified, sqlType = "VARCHAR", ""
		}
	}
	// Accept standard PostgreSQL type modifiers: VARCHAR(255), NUMERIC(10, 2), TIMESTAMP(6), VECTOR(1024).
	if p.tok.kind == tokLParen {
		p.advance()
		if p.tok.kind != tokNumber {
			return 0, SerialNone, false, "", 0, p.errHere("expected positive integer type modifier")
		}
		modTok := p.tok
		p.advance()
		if isVector || isSparseVec {
			label, maxDim, parseFn := "VECTOR", 65536, parsePositiveVectorDim
			if isSparseVec {
				label, maxDim, parseFn = "SPARSEVEC", 1000000, parsePositiveSparseOrVectorDim
			}
			dim, valid := parseFn(modTok.text)
			if !valid {
				return 0, SerialNone, false, "", 0, p.errfAt(modTok.pos, "%s dimension must be a positive integer between 1 and %d", label, maxDim)
			}
			if p.tok.kind == tokComma {
				return 0, SerialNone, false, "", 0, p.errfHere("%s accepts a single positive integer dimension", label)
			}
			vectorDim = dim
		} else if modified != "" {
			var err error
			if sqlType, err = p.typeModifier(modified, modTok); err != nil {
				return 0, SerialNone, false, "", 0, err
			}
		} else if p.tok.kind == tokComma {
			p.advance()
			if p.tok.kind != tokNumber {
				return 0, SerialNone, false, "", 0, p.errHere("expected scale integer in type modifier")
			}
			p.advance()
		}
		if err := p.expect(tokRParen, "')' after type modifier"); err != nil {
			return 0, SerialNone, false, "", 0, err
		}
	}
	if isTimestampOrTime {
		if tokenTextEqual(p.tok, "WITH") || tokenTextEqual(p.tok, "WITHOUT") {
			withTZ := tokenTextEqual(p.tok, "WITH")
			p.advance()
			if !tokenTextEqual(p.tok, "TIME") {
				return 0, SerialNone, false, "", 0, p.errHere("expected TIME ZONE")
			}
			p.advance()
			if !tokenTextEqual(p.tok, "ZONE") {
				return 0, SerialNone, false, "", 0, p.errHere("expected ZONE after TIME")
			}
			p.advance()
			if withTZ {
				if isTimestamp {
					sqlType = "TIMESTAMPTZ"
				} else {
					sqlType = "TIMETZ"
				}
			}
		}
	}
	// Accept PostgreSQL array type suffix: TEXT[], INTEGER[], UUID[], etc.
	if p.tok.kind == tokLBracket {
		p.advance()
		if err := p.expect(tokRBracket, "']' for array type"); err != nil {
			return 0, SerialNone, false, "", 0, err
		}
		kind = TypeArray
		serial = SerialNone
		exactNumeric = false
		sqlType = ""
		vectorDim = 0
	}
	if isVector && vectorDim > 0 {
		// Keep the dimension with the type, as format_type spells it, so
		// every catalog copy of the column carries it.
		var buf [32]byte
		b := append(buf[:0], "VECTOR("...)
		b = strconv.AppendInt(b, int64(vectorDim), 10)
		b = append(b, ')')
		sqlType = p.intern(b)
	}
	return kind, serial, exactNumeric, sqlType, vectorDim, nil
}

// typeModifier reads the rest of the modifier of a VARCHAR, BPCHAR or NUMERIC
// column, whose first number is already read, and returns the recorded type.
func (p *Parser) typeModifier(name string, first token) (string, error) {
	n, ok := parsePositiveBoundedDim(first.text, maxCharLength)
	if name != "NUMERIC" {
		display := "varchar"
		if name == "BPCHAR" {
			display = "char"
		}
		if !ok {
			return "", p.invalidTypeModifier(first.pos, display, first.text, maxCharLength)
		}
		if p.tok.kind == tokComma {
			return "", newInvalidParameterError(p.lx.src, p.tok.pos, "invalid type modifier")
		}
		var buf [32]byte
		b := append(buf[:0], name...)
		b = append(b, '(')
		b = strconv.AppendInt(b, int64(n), 10)
		b = append(b, ')')
		return p.intern(b), nil
	}
	if !ok || n > maxNumericPrecision {
		return "", newInvalidParameterError(p.lx.src, first.pos,
			"NUMERIC precision "+first.text+" must be between 1 and 1000")
	}
	scale := 0
	if p.tok.kind == tokComma {
		p.advance()
		sign := ""
		if p.tok.kind == tokMinus {
			sign = "-"
			p.advance()
		}
		if p.tok.kind != tokNumber {
			return "", p.errHere("expected scale integer in type modifier")
		}
		text := sign + p.tok.text
		var err error
		if scale, err = strconv.Atoi(text); err != nil || scale < -1000 || scale > 1000 {
			return "", newInvalidParameterError(p.lx.src, p.tok.pos,
				"NUMERIC scale "+text+" must be between -1000 and 1000")
		}
		p.advance()
	}
	var buf [32]byte
	b := append(buf[:0], "NUMERIC("...)
	b = strconv.AppendInt(b, int64(n), 10)
	b = append(b, ',')
	b = strconv.AppendInt(b, int64(scale), 10)
	b = append(b, ')')
	return p.intern(b), nil
}

func (p *Parser) invalidTypeModifier(pos int, name, text string, limit int) error {
	if parsed, err := strconv.Atoi(text); err == nil && parsed > 0 {
		return newInvalidParameterError(p.lx.src, pos,
			"length for type "+name+" cannot exceed "+strconv.Itoa(limit))
	}
	return newInvalidParameterError(p.lx.src, pos, "length for type "+name+" must be at least 1")
}

const (
	maxCharLength       = 10485760 // PostgreSQL's MaxAttrSize
	maxNumericPrecision = 1000
)

const maxVectorDim = 65536
const maxSparseVecDim = 1000000

func parsePositiveVectorDim(text string) (int, bool) {
	return parsePositiveBoundedDim(text, maxVectorDim)
}

func parsePositiveSparseOrVectorDim(text string) (int, bool) {
	return parsePositiveBoundedDim(text, maxSparseVecDim)
}

func parsePositiveBoundedDim(text string, maxDim int) (int, bool) {
	if len(text) == 0 || text[0] == '-' {
		return 0, false
	}
	n := 0
	for i := 0; i < len(text); i++ {
		c := text[i]
		if c < '0' || c > '9' {
			return 0, false
		}
		n = n*10 + int(c-'0')
		if n > maxDim {
			return 0, false
		}
	}
	return n, n > 0
}

// jsonTypeOf maps a folded type spelling to its JSON type set.
func jsonTypeOf(name []byte) (JSONType, bool) {
	switch string(name) {
	case "NULL":
		return TypeNull, true
	case "BOOL", "BOOLEAN":
		return TypeBool, true
	case "NUMBER", "FLOAT", "FLOAT4", "FLOAT8", "REAL", "DOUBLE", "DECIMAL", "NUMERIC", "MONEY":
		return TypeNumber, true
	case "INTEGER", "INT", "INT2", "INT4", "INT8", "BIGINT", "SMALLINT", "TINYINT",
		"SERIAL", "SMALLSERIAL", "BIGSERIAL", "SERIAL2", "SERIAL4", "SERIAL8", "OID":
		return TypeInteger, true
	case "STRING", "TEXT", "VARCHAR", "CLOB", "CHAR", "CHARACTER", "NCHAR", "BPCHAR", "NAME",
		"DATE", "TIME", "TIMETZ", "DATETIME", "TIMESTAMP", "TIMESTAMPTZ", "INTERVAL",
		"DATERANGE", "TSVECTOR", "TSQUERY", "SPARSEVEC",
		"UUID", "BYTEA", "INET", "CIDR", "MACADDR", "XML":
		return TypeString, true
	case "ARRAY", "VECTOR":
		return TypeArray, true
	case "OBJECT":
		return TypeObject, true
	case "ANY", "JSON", "JSONB":
		return TypeAny, true
	}
	return 0, false
}

// refusedTypeReason names the types that exist in other dialects, have no JSON
// counterpart, and are therefore refused rather than mapped. Refusing by name
// with a reason is the difference between "unknown type" — which reads as a
// typo — and an answer. It is consulted only for names jsonTypeOf does not
// map; the date/time, UUID, BYTEA, network, MONEY, CHAR, XML, and JSONB names
// are accepted there as string or ANY aliases.
func refusedTypeReason(name []byte) (string, bool) {
	switch string(name) {
	case "BLOB", "BINARY", "VARBINARY":
		return "JSON has no byte string; store it as STRING with an encoding your application chooses", true
	case "ENUM":
		return "the schema constrains types rather than value sets, so an enumeration would be accepted and never checked", true
	case "NVARCHAR":
		return "its omitted-length semantics vary by SQL dialect and are not part of this PostgreSQL-oriented subset; use STRING or VARCHAR", true
	case "RECORD", "STRUCT":
		return "a composite type promises a declared field shape, while OBJECT constrains only the JSON kind; use OBJECT", true
	case "GEOMETRY", "GEOGRAPHY", "POINT":
		return "this engine stores JSON and has no such value", true
	}
	return "", false
}
