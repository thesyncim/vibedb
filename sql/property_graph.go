package sql

import "strings"

// Property graph DDL: the SQL:2023 SQL/PGQ (ISO/IEC 9075-16) CREATE PROPERTY
// GRAPH and DROP PROPERTY GRAPH statements, plus four extensions for element
// tables whose rows are polymorphic, labelled per row, time-bounded, or tuned
// by options. The extensions are marked below.
//
//	create-property-graph = "CREATE" "PROPERTY" "GRAPH" [ "IF" "NOT" "EXISTS" ] name
//	                        vertex-tables [ edge-tables ] [ graph-options ] ;
//	vertex-tables = ( "VERTEX" | "NODE" ) "TABLES" "(" vertex-table { "," vertex-table } ")" ;
//	edge-tables   = ( "EDGE" | "RELATIONSHIP" ) "TABLES" "(" edge-table { "," edge-table } ")" ;
//	vertex-table  = element-head [ labels ] ;
//	edge-table    = element-head
//	                "SOURCE" "KEY" column-list "REFERENCES" alias [ column-list ]
//	                "DESTINATION" "KEY" column-list "REFERENCES" alias [ column-list ]
//	                [ "VALID" "FROM" column ]                      -- extension
//	                [ labels ] ;
//	element-head  = table [ "AS" alias ]
//	                [ "WHERE" predicate ]                          -- extension
//	                [ "KEY" column-list ] ;
//	labels        = properties | label { label }
//	              | "LABEL" "COLUMN" column [ properties ] ;       -- extension
//	label         = ( "LABEL" name | "DEFAULT" "LABEL" ) [ properties ] ;
//	properties    = "PROPERTIES" "(" column [ "AS" name ] { "," column [ "AS" name ] } ")"
//	              | "PROPERTIES" [ "ARE" ] "ALL" "COLUMNS" [ "EXCEPT" column-list ]
//	              | "NO" "PROPERTIES" ;
//	column-list   = "(" column { "," column } ")" ;
//	graph-options = "WITH" "(" option { "," option } ")" ;         -- extension
//
//	drop-property-graph = "DROP" "PROPERTY" "GRAPH" [ "IF" "EXISTS" ] name
//	                      [ "CASCADE" | "RESTRICT" ] ;
//
// graph-options is CREATE INDEX's WITH grammar, parsed by the same code into
// the same [IndexStorageParam] values.
//
// The words this grammar introduces (PROPERTY, GRAPH, VERTEX, NODE, EDGE,
// RELATIONSHIP, TABLES, SOURCE, DESTINATION, REFERENCES, LABEL, PROPERTIES,
// ARE, COLUMNS, COLUMN, VALID) are matched by spelling at the one position each
// can appear, and none is reserved: tables, columns, and JSON fields keep those
// names everywhere else. LABEL COLUMN is the one place a spelling is ambiguous,
// because a label may itself be named "column"; see atLabelColumn for the
// rule, under which every statement the standard grammar accepts keeps its
// standard reading.
//
// The parser checks what the statement alone determines: element table aliases
// are unique across the graph, every SOURCE and DESTINATION names a vertex
// table alias declared in the statement, an explicit referenced column list
// matches its KEY's arity, no list is empty or repeats a column, an element
// table's labels are distinct, LABEL COLUMN and a label-less properties clause
// stand alone, and an element filter is a parameter-free, subquery-free row
// predicate. Whether the named tables and columns exist, what a KEY or filter
// means against them, and what the options mean are catalog questions the
// parser does not answer.

// CreatePropertyGraphStmt is one parsed CREATE PROPERTY GRAPH statement.
type CreatePropertyGraphStmt struct {
	// Temporary requests a session-scoped binding over existing tables.
	Temporary bool
	// Name is the property graph's name. Qualified names are refused.
	Name string
	// IfNotExists records IF NOT EXISTS.
	IfNotExists bool
	// VertexTables are the vertex element tables in source order. An accepted
	// statement has at least one.
	VertexTables []PropertyGraphElementTable
	// EdgeTables are the edge element tables in source order. It is nil when
	// the statement has no EDGE TABLES clause.
	EdgeTables []PropertyGraphEdgeTable
	// WithParams holds the graph options of a trailing WITH (k = v, ...) clause
	// in source order, with names lowercased and values as written. The parser
	// does not validate the keys. It is nil when there is no WITH clause.
	WithParams []IndexStorageParam
	// Pos is the byte offset of Name.
	Pos int
}

// PropertyGraphElementTable is one element table: a table, or the filtered
// subset of one, exposed as graph vertices. It is also the part of an edge
// element table that vertices and edges share; see [PropertyGraphEdgeTable].
type PropertyGraphElementTable struct {
	// Table is the underlying table, resolved by the same rule as a DML target.
	Table string
	// Alias is the element table alias: the AS name, or Table when no AS was
	// written. Aliases are unique across all vertex and edge element tables of
	// one graph, so one table may back several element tables only under
	// distinct aliases.
	Alias string
	// HasAlias records whether AS alias was written.
	HasAlias bool
	// Where is the element filter (extension): only rows for which it is true
	// are elements. Its paths are resolved against the element table as the
	// single range variable (Source 0), addressable by Alias. It is nil when
	// no WHERE was written.
	Where *Expr
	// WhereSQL is Where's source text, trimmed. It is empty when Where is nil.
	WhereSQL string
	// Key lists the KEY (...) columns in source order. It is nil when no KEY
	// clause was written, which SQL:2023 defines as the table's primary key.
	Key []string
	// KeyPos holds the byte offset of each Key column.
	KeyPos []int
	// Labels are the element table's label clauses in source order. It is nil
	// when none was written, which SQL:2023 defines as DEFAULT LABEL
	// PROPERTIES ARE ALL COLUMNS.
	Labels []PropertyGraphLabel
	// Pos is the byte offset of Table.
	Pos int
	// AliasPos is the byte offset of Alias. It is zero when HasAlias is false.
	AliasPos int
	// WherePos is the byte offset of the element filter's first token. It is
	// zero when Where is nil.
	WherePos int
}

// PropertyGraphEdgeTable is one edge element table: an element table whose
// rows connect a source vertex to a destination vertex.
type PropertyGraphEdgeTable struct {
	PropertyGraphElementTable
	// Source and Destination are the edge's endpoint clauses.
	Source      PropertyGraphEndpoint
	Destination PropertyGraphEndpoint
	// ValidFrom names the edge table column holding the start of each edge's
	// validity (extension). It is empty when no VALID FROM was written.
	ValidFrom string
	// ValidFromPos is the byte offset of ValidFrom, zero when it is empty.
	ValidFromPos int
}

// PropertyGraphEndpoint is one SOURCE or DESTINATION clause of an edge table:
//
//	{SOURCE | DESTINATION} KEY (column, ...) REFERENCES vertex-alias [(column, ...)]
type PropertyGraphEndpoint struct {
	// Key lists the edge table's referencing columns in source order.
	Key []string
	// KeyPos holds the byte offset of each Key column.
	KeyPos []int
	// Vertex is the referenced vertex element table alias. The parser
	// guarantees it names an entry of [CreatePropertyGraphStmt.VertexTables].
	Vertex string
	// Columns lists the referenced vertex table columns, with the same arity
	// as Key. It is nil when omitted, which references the vertex table's key.
	Columns []string
	// ColumnPos holds the byte offset of each Columns entry.
	ColumnPos []int
	// Pos is the byte offset of SOURCE or DESTINATION; VertexPos is the byte
	// offset of Vertex.
	Pos       int
	VertexPos int
}

// PropertyGraphLabelKind says how a [PropertyGraphLabel] names its label.
type PropertyGraphLabelKind uint8

const (
	// PropertyGraphLabelName is LABEL name: one label, Name.
	PropertyGraphLabelName PropertyGraphLabelKind = iota + 1
	// PropertyGraphLabelDefault is DEFAULT LABEL, or a properties clause
	// written without a label clause: the label is the element table alias.
	PropertyGraphLabelDefault
	// PropertyGraphLabelColumn is LABEL COLUMN column (extension): each row's
	// label is the value of column Name. It is the element table's only label
	// clause.
	PropertyGraphLabelColumn
)

// PropertyGraphPropertiesKind says which properties clause a label carries.
type PropertyGraphPropertiesKind uint8

const (
	// PropertyGraphPropertiesImplicit means no properties clause was written;
	// SQL:2023 then exposes every column, as PROPERTIES ARE ALL COLUMNS does.
	PropertyGraphPropertiesImplicit PropertyGraphPropertiesKind = iota
	// PropertyGraphPropertiesList is PROPERTIES (column [AS name], ...).
	PropertyGraphPropertiesList
	// PropertyGraphPropertiesAllColumns is PROPERTIES [ARE] ALL COLUMNS
	// [EXCEPT (column, ...)].
	PropertyGraphPropertiesAllColumns
	// PropertyGraphPropertiesNone is NO PROPERTIES.
	PropertyGraphPropertiesNone
)

// PropertyGraphLabel is one label clause of an element table and the
// properties exposed under that label.
type PropertyGraphLabel struct {
	// Kind says how the label is named.
	Kind PropertyGraphLabelKind
	// Name is the label for PropertyGraphLabelName and the label column for
	// PropertyGraphLabelColumn. It is empty for PropertyGraphLabelDefault.
	Name string
	// Properties says which properties clause was written.
	Properties PropertyGraphPropertiesKind
	// PropertyList holds PROPERTIES (...) entries in source order. Property
	// names are distinct. It is nil for every other Properties kind.
	PropertyList []PropertyGraphProperty
	// Except lists the EXCEPT (...) columns of PROPERTIES ALL COLUMNS. It is
	// nil when no EXCEPT was written.
	Except []string
	// ExceptPos holds the byte offset of each Except column.
	ExceptPos []int
	// Pos is the byte offset of the clause's first token: LABEL, DEFAULT,
	// PROPERTIES, or NO. NamePos is the byte offset of Name, zero when Name is
	// empty.
	Pos     int
	NamePos int
}

// PropertyGraphProperty is one entry of a PROPERTIES (...) list.
type PropertyGraphProperty struct {
	// Column is the element table column exposed.
	Column string
	// Name is the property name: the AS name, or Column when no AS was written.
	Name string
	// HasAlias records whether AS name was written.
	HasAlias bool
	// Pos is the byte offset of Column; NamePos is the byte offset of the AS
	// name, zero when HasAlias is false.
	Pos     int
	NamePos int
}

// DropPropertyGraphStmt is one parsed DROP PROPERTY GRAPH statement.
type DropPropertyGraphStmt struct {
	// Name is the property graph removed.
	Name string
	// IfExists makes dropping an absent graph a successful no-op.
	IfExists bool
	// Cascade and Restrict record an explicit CASCADE or RESTRICT; at most one
	// is set.
	Cascade  bool
	Restrict bool
	// Pos is the byte offset of Name.
	Pos int
}

// RefusePropertyGraphDDL returns the typed refusal for a parsed CREATE or DROP
// PROPERTY GRAPH statement, positioned at the graph name in src, and nil for
// every other statement. Execution paths that cannot serve a declaration
// use the same [FeatureNotSupportedError] (SQLSTATE 0A000 over pgwire).
func RefusePropertyGraphDDL(src string, s *Statement) error {
	if s == nil {
		return nil
	}
	switch s.Kind {
	case KindCreatePropertyGraph:
		pos := 0
		if s.CreatePropertyGraph != nil {
			pos = s.CreatePropertyGraph.Pos
		}
		return NewFeatureNotSupportedError(src, pos, "CREATE PROPERTY GRAPH is not supported")
	case KindDropPropertyGraph:
		pos := 0
		if s.DropPropertyGraph != nil {
			pos = s.DropPropertyGraph.Pos
		}
		return NewFeatureNotSupportedError(src, pos, "DROP PROPERTY GRAPH is not supported")
	}
	return nil
}

// parseCreatePropertyGraph parses CREATE PROPERTY GRAPH. The current token is
// PROPERTY.
func (p *Parser) parseCreatePropertyGraph() error {
	p.createGraph = CreatePropertyGraphStmt{}
	p.advance() // PROPERTY
	if !tokenTextEqual(p.tok, "GRAPH") {
		return p.errHere("expected GRAPH after PROPERTY")
	}
	p.advance()
	exists, err := p.parseIfNotExists()
	if err != nil {
		return err
	}
	p.createGraph.IfNotExists = exists
	name, pos, err := p.parsePropertyGraphName()
	if err != nil {
		return err
	}
	p.createGraph.Name, p.createGraph.Pos = name, pos
	if !tokenTextEqual(p.tok, "VERTEX") && !tokenTextEqual(p.tok, "NODE") {
		return p.errHere("expected VERTEX TABLES after the property graph name")
	}
	if err := p.parseGraphElementTables(false); err != nil {
		return err
	}
	if tokenTextEqual(p.tok, "EDGE") || tokenTextEqual(p.tok, "RELATIONSHIP") {
		if err := p.parseGraphElementTables(true); err != nil {
			return err
		}
	}
	if p.atKeyword(kwWith) {
		params, err := p.parseWithParams()
		if err != nil {
			return err
		}
		p.createGraph.WithParams = params
	}
	return p.expectEnd()
}

// parseDropPropertyGraph parses DROP PROPERTY GRAPH. The current token is
// PROPERTY.
func (p *Parser) parseDropPropertyGraph() error {
	p.dropGraph = DropPropertyGraphStmt{}
	p.advance() // PROPERTY
	if !tokenTextEqual(p.tok, "GRAPH") {
		return p.errHere("expected GRAPH after PROPERTY")
	}
	p.advance()
	if p.acceptKeyword(kwIf) {
		if err := p.expectKeyword(kwExists, "EXISTS after IF"); err != nil {
			return err
		}
		p.dropGraph.IfExists = true
	}
	name, pos, err := p.parsePropertyGraphName()
	if err != nil {
		return err
	}
	p.dropGraph.Name, p.dropGraph.Pos = name, pos
	switch p.acceptDropBehavior() {
	case dropCascade:
		p.dropGraph.Cascade = true
	case dropRestrict:
		p.dropGraph.Restrict = true
	}
	return p.expectEnd()
}

func (p *Parser) parsePropertyGraphName() (string, int, error) {
	name, pos, err := p.parseGraphIdent("a property graph name")
	if err != nil {
		return "", pos, err
	}
	if p.tok.kind == tokDot {
		return "", pos, p.errHere("qualified property graph names (schema.graph) are not supported")
	}
	return name, pos, nil
}

// parseGraphIdent reads one unqualified name: a quoted identifier, or an
// unquoted word that is not reserved.
func (p *Parser) parseGraphIdent(what string) (string, int, error) {
	pos := p.tok.pos
	switch p.tok.kind {
	case tokIdent:
		if err := p.checkNameable(what); err != nil {
			return "", pos, err
		}
	case tokQuotedIdent:
	default:
		return "", pos, p.errfHere("expected %s", what)
	}
	if p.tok.text == "" {
		return "", pos, p.errfHere("%s may not be empty", what)
	}
	name := p.internToken(p.tok)
	p.advance()
	return name, pos, nil
}

// parseGraphElementTables parses one VERTEX TABLES or EDGE TABLES clause (or
// a synonym) into p.createGraph. The current token is its first word.
func (p *Parser) parseGraphElementTables(edges bool) error {
	word := asciiUpper(p.tok.text)
	p.advance()
	if !tokenTextEqual(p.tok, "TABLES") {
		return p.errfHere("expected TABLES after %s", word)
	}
	p.advance()
	clause := word + " TABLES"
	if p.tok.kind != tokLParen {
		return p.errfHere("expected '(' after %s", clause)
	}
	p.advance()
	if p.tok.kind == tokRParen {
		return p.errfHere("the %s list may not be empty", clause)
	}
	for count := 1; ; count++ {
		pos := p.tok.pos
		if count > maxClauseItems {
			return p.errfAt(pos, "the %s list may declare at most %d element tables", clause, maxClauseItems)
		}
		if edges {
			edge, err := p.parseGraphEdgeTable()
			if err != nil {
				return err
			}
			p.createGraph.EdgeTables = append(p.createGraph.EdgeTables, edge)
		} else {
			vertex, err := p.parseGraphVertexTable()
			if err != nil {
				return err
			}
			p.createGraph.VertexTables = append(p.createGraph.VertexTables, vertex)
		}
		switch p.tok.kind {
		case tokComma:
			p.advance()
		case tokRParen:
			p.advance()
			return nil
		default:
			if edges {
				return p.errHere("expected ',' or ')' after an edge table definition")
			}
			return p.errHere("expected ',' or ')' after a vertex table definition")
		}
	}
}

func (p *Parser) parseGraphVertexTable() (PropertyGraphElementTable, error) {
	var vertex PropertyGraphElementTable
	if err := p.parseGraphElementHead(&vertex); err != nil {
		return vertex, err
	}
	if tokenTextEqual(p.tok, "SOURCE") || tokenTextEqual(p.tok, "DESTINATION") ||
		tokenTextEqual(p.tok, "VALID") {
		clause := asciiUpper(p.tok.text)
		if clause == "VALID" {
			clause = "VALID FROM"
		}
		return vertex, p.errfHere("%s is valid only in an EDGE TABLES definition", clause)
	}
	labels, err := p.parseGraphLabels(vertex.Alias)
	if err != nil {
		return vertex, err
	}
	vertex.Labels = labels
	return vertex, nil
}

func (p *Parser) parseGraphEdgeTable() (PropertyGraphEdgeTable, error) {
	var edge PropertyGraphEdgeTable
	if err := p.parseGraphElementHead(&edge.PropertyGraphElementTable); err != nil {
		return edge, err
	}
	var err error
	if edge.Source, err = p.parseGraphEndpoint("SOURCE"); err != nil {
		return edge, err
	}
	if edge.Destination, err = p.parseGraphEndpoint("DESTINATION"); err != nil {
		return edge, err
	}
	if tokenTextEqual(p.tok, "VALID") {
		p.advance()
		if !p.atKeyword(kwFrom) {
			return edge, p.errHere("expected FROM after VALID")
		}
		p.advance()
		if edge.ValidFrom, edge.ValidFromPos, err = p.parseGraphIdent("a column name after VALID FROM"); err != nil {
			return edge, err
		}
	}
	if edge.Labels, err = p.parseGraphLabels(edge.Alias); err != nil {
		return edge, err
	}
	return edge, nil
}

// parseGraphElementHead parses what vertex and edge element tables share:
// table [AS alias] [WHERE predicate] [KEY (column, ...)].
func (p *Parser) parseGraphElementHead(element *PropertyGraphElementTable) error {
	table, pos, err := p.parseTableName()
	if err != nil {
		return err
	}
	element.Table, element.Alias, element.Pos = table, table, pos
	aliasPos := pos
	if p.acceptKeyword(kwAs) {
		aliasPos = p.tok.pos
		alias, err := p.parseAliasName("an element table alias after AS")
		if err != nil {
			return err
		}
		element.Alias, element.HasAlias, element.AliasPos = alias, true, aliasPos
	}
	if p.graphAliasDeclared(element.Alias) {
		return p.errfAt(aliasPos, "element table alias %q is declared twice", element.Alias)
	}
	if p.atKeyword(kwWhere) {
		if err := p.parseGraphElementFilter(element); err != nil {
			return err
		}
	}
	if p.atKeyword(kwKey) {
		p.advance()
		element.Key, element.KeyPos, err = p.parseGraphColumnList("KEY column list")
		if err != nil {
			return err
		}
	}
	return nil
}

// parseGraphElementFilter parses an element table's WHERE predicate with the
// ordinary predicate grammar and resolves its paths against the element table
// alone, exactly as an UPDATE's WHERE resolves against its target. The current
// token is WHERE.
//
// A filter decides which rows of one table are graph elements, so it is a row
// predicate: a placeholder has no value to bind in a stored definition, and a
// subquery would make membership depend on other tables. Both are refused as
// unsupported rather than as syntax errors, because both are valid predicates.
func (p *Parser) parseGraphElementFilter(element *PropertyGraphElementTable) error {
	p.advance() // WHERE
	start := p.tok.pos
	alias := ""
	if element.HasAlias {
		alias = element.Alias
	}
	p.beginMutationFilter(element.Table, alias, element.Pos)
	p.setHiddenMutationTarget(element.Table, alias)
	defer p.setHiddenMutationTarget("", "")
	p.pending = p.pending[:0]
	where, err := p.parseExpr(ctxWhere)
	if err != nil {
		return err
	}
	end := p.tok.pos
	if p.nested != nil && p.nested.used != 0 {
		return newFeatureNotSupportedError(p.lx.src, start,
			"a property graph element filter cannot contain a subquery")
	}
	if p.params != 0 {
		return newFeatureNotSupportedError(p.lx.src, firstParameterPosition(p.lx.src, start),
			"a property graph element filter cannot contain parameters: a graph definition binds no values")
	}
	if err := p.resolvePaths(); err != nil {
		return err
	}
	p.pending = p.pending[:0]
	element.Where, element.WherePos = where, start
	element.WhereSQL = p.internString(strings.TrimSpace(p.lx.src[start:end]))
	return nil
}

// graphAliasDeclared reports whether an element table already parsed into
// p.createGraph uses alias.
func (p *Parser) graphAliasDeclared(alias string) bool {
	if p.graphVertexDeclared(alias) {
		return true
	}
	for i := range p.createGraph.EdgeTables {
		if p.createGraph.EdgeTables[i].Alias == alias {
			return true
		}
	}
	return false
}

func (p *Parser) graphVertexDeclared(alias string) bool {
	for i := range p.createGraph.VertexTables {
		if p.createGraph.VertexTables[i].Alias == alias {
			return true
		}
	}
	return false
}

// parseGraphEndpoint parses an edge table's SOURCE or DESTINATION clause;
// word names which one is required here.
func (p *Parser) parseGraphEndpoint(word string) (PropertyGraphEndpoint, error) {
	var endpoint PropertyGraphEndpoint
	if !tokenTextEqual(p.tok, word) {
		return endpoint, p.errfHere("expected %s in an edge table definition", word)
	}
	endpoint.Pos = p.tok.pos
	p.advance()
	if !p.atKeyword(kwKey) {
		return endpoint, p.errfHere("expected KEY after %s", word)
	}
	p.advance()
	keyList := word + " KEY column list"
	key, keyPos, err := p.parseGraphColumnList(keyList)
	if err != nil {
		return endpoint, err
	}
	endpoint.Key, endpoint.KeyPos = key, keyPos
	if !tokenTextEqual(p.tok, "REFERENCES") {
		return endpoint, p.errfHere("expected REFERENCES after the %s", keyList)
	}
	p.advance()
	endpoint.VertexPos = p.tok.pos
	vertex, err := p.parseAliasName("a vertex table alias after REFERENCES")
	if err != nil {
		return endpoint, err
	}
	if !p.graphVertexDeclared(vertex) {
		return endpoint, p.errfAt(endpoint.VertexPos,
			"unknown vertex table alias %q in %s REFERENCES", vertex, word)
	}
	endpoint.Vertex = vertex
	if p.tok.kind == tokLParen {
		listPos := p.tok.pos
		columns, positions, err := p.parseGraphColumnList("referenced column list")
		if err != nil {
			return endpoint, err
		}
		if len(columns) != len(key) {
			return endpoint, p.errfAt(listPos,
				"%s KEY lists %d columns but REFERENCES %q lists %d",
				word, len(key), vertex, len(columns))
		}
		endpoint.Columns, endpoint.ColumnPos = columns, positions
	}
	return endpoint, nil
}

// parseGraphColumnList parses "(" column { "," column } ")". list names the
// list in diagnostics.
func (p *Parser) parseGraphColumnList(list string) ([]string, []int, error) {
	if p.tok.kind != tokLParen {
		return nil, nil, p.errfHere("expected '(' to begin the %s", list)
	}
	p.advance()
	if p.tok.kind == tokRParen {
		return nil, nil, p.errfHere("the %s may not be empty", list)
	}
	var names []string
	var positions []int
	for {
		name, pos, err := p.parseGraphIdent("a column name")
		if err != nil {
			return nil, nil, err
		}
		for _, previous := range names {
			if previous == name {
				return nil, nil, p.errfAt(pos, "column %q appears twice in the %s", name, list)
			}
		}
		names = append(names, name)
		positions = append(positions, pos)
		if len(names) > maxClauseItems {
			return nil, nil, p.errfAt(pos, "the %s may name at most %d columns", list, maxClauseItems)
		}
		if p.tok.kind != tokComma {
			break
		}
		p.advance()
	}
	if p.tok.kind != tokRParen {
		return nil, nil, p.errfHere("expected ',' or ')' in the %s", list)
	}
	p.advance()
	return names, positions, nil
}

// parseGraphLabels parses an element table's label clauses. alias names the
// element table in diagnostics.
func (p *Parser) parseGraphLabels(alias string) ([]PropertyGraphLabel, error) {
	var labels []PropertyGraphLabel
	bareProperties, labelColumn := false, false
	for {
		start := p.tok.pos
		isLabel := tokenTextEqual(p.tok, "LABEL")
		isDefault := p.atKeyword(kwDefault)
		isBare := tokenTextEqual(p.tok, "PROPERTIES") || p.atKeyword(kwNo)
		if !isLabel && !isDefault && !isBare {
			return labels, nil
		}
		if bareProperties || (isBare && len(labels) != 0) {
			return nil, p.errHere("a properties clause written without LABEL applies to the default label and must be the element table's only label clause")
		}
		if labelColumn {
			return nil, p.errHere("LABEL COLUMN must be the element table's only label clause")
		}
		label := PropertyGraphLabel{Kind: PropertyGraphLabelDefault, Pos: start}
		switch {
		case isLabel:
			p.advance() // LABEL
			if p.atLabelColumn() {
				if len(labels) != 0 {
					return nil, p.errAt(start, "LABEL COLUMN must be the element table's only label clause")
				}
				p.advance() // COLUMN
				name, pos, err := p.parseGraphIdent("a column name after LABEL COLUMN")
				if err != nil {
					return nil, err
				}
				label.Kind, label.Name, label.NamePos = PropertyGraphLabelColumn, name, pos
				labelColumn = true
				break
			}
			label.NamePos = p.tok.pos
			name, err := p.parseAliasName("a label name after LABEL")
			if err != nil {
				return nil, err
			}
			label.Kind, label.Name = PropertyGraphLabelName, name
		case isDefault:
			p.advance() // DEFAULT
			if !tokenTextEqual(p.tok, "LABEL") {
				return nil, p.errHere("expected LABEL after DEFAULT")
			}
			p.advance()
		default:
			bareProperties = true
		}
		for i := range labels {
			previous := &labels[i]
			if label.Kind == PropertyGraphLabelName && previous.Kind == PropertyGraphLabelName &&
				previous.Name == label.Name {
				return nil, p.errfAt(label.NamePos, "label %q is declared twice on element table %q", label.Name, alias)
			}
			if label.Kind == PropertyGraphLabelDefault && previous.Kind == PropertyGraphLabelDefault {
				return nil, p.errfAt(label.Pos, "DEFAULT LABEL is declared twice on element table %q", alias)
			}
		}
		if err := p.parseGraphProperties(&label); err != nil {
			return nil, err
		}
		labels = append(labels, label)
		if len(labels) > maxClauseItems {
			return nil, p.errfAt(start, "an element table may declare at most %d labels", maxClauseItems)
		}
	}
}

// atLabelColumn reports whether the token after LABEL begins LABEL COLUMN
// column rather than naming a label "column". COLUMN must be unquoted and be
// followed by a column name; the standard reading wins whenever the words
// after COLUMN continue the standard grammar: PROPERTIES, NO, LABEL followed
// by a name, or DEFAULT LABEL. A column with one of those names is quoted.
func (p *Parser) atLabelColumn() bool {
	if !tokenTextEqual(p.tok, "COLUMN") {
		return false
	}
	peek := p.lx
	next := peek.next()
	switch {
	case next.kind == tokQuotedIdent:
		return true
	case next.kind != tokIdent, tokenTextEqual(next, "PROPERTIES"), next.kw == kwNo:
		return false
	case tokenTextEqual(next, "LABEL"):
		after := peek.next()
		return after.kind != tokIdent && after.kind != tokQuotedIdent
	case next.kw == kwDefault:
		return !tokenTextEqual(peek.next(), "LABEL")
	}
	return true
}

// parseGraphProperties parses an optional properties clause into label.
func (p *Parser) parseGraphProperties(label *PropertyGraphLabel) error {
	switch {
	case p.atKeyword(kwNo):
		p.advance() // NO
		if !tokenTextEqual(p.tok, "PROPERTIES") {
			return p.errHere("expected PROPERTIES after NO")
		}
		p.advance()
		label.Properties = PropertyGraphPropertiesNone
		return nil
	case tokenTextEqual(p.tok, "PROPERTIES"):
		p.advance()
	default:
		return nil
	}
	if p.tok.kind == tokLParen {
		list, err := p.parseGraphPropertyList()
		if err != nil {
			return err
		}
		label.Properties, label.PropertyList = PropertyGraphPropertiesList, list
		return nil
	}
	if tokenTextEqual(p.tok, "ARE") {
		p.advance()
		if !p.atKeyword(kwAll) {
			return p.errHere("expected ALL COLUMNS after ARE")
		}
	} else if !p.atKeyword(kwAll) {
		return p.errHere("expected a property list or ARE ALL COLUMNS after PROPERTIES")
	}
	p.advance() // ALL
	if !tokenTextEqual(p.tok, "COLUMNS") {
		return p.errHere("expected COLUMNS after ALL")
	}
	p.advance()
	label.Properties = PropertyGraphPropertiesAllColumns
	if p.atKeyword(kwExcept) {
		p.advance()
		except, positions, err := p.parseGraphColumnList("EXCEPT column list")
		if err != nil {
			return err
		}
		label.Except, label.ExceptPos = except, positions
	}
	return nil
}

// parseGraphPropertyList parses "(" column [AS name] { "," ... } ")". The
// current token is '('.
func (p *Parser) parseGraphPropertyList() ([]PropertyGraphProperty, error) {
	p.advance() // '('
	if p.tok.kind == tokRParen {
		return nil, p.errHere("the PROPERTIES list may not be empty")
	}
	var list []PropertyGraphProperty
	for {
		column, pos, err := p.parseGraphIdent("a column name")
		if err != nil {
			return nil, err
		}
		property := PropertyGraphProperty{Column: column, Name: column, Pos: pos}
		namePos := pos
		if p.acceptKeyword(kwAs) {
			namePos = p.tok.pos
			name, err := p.parseAliasName("a property name after AS")
			if err != nil {
				return nil, err
			}
			property.Name, property.HasAlias, property.NamePos = name, true, namePos
		}
		for i := range list {
			if list[i].Name == property.Name {
				return nil, p.errfAt(namePos, "property %q is declared twice", property.Name)
			}
		}
		list = append(list, property)
		if len(list) > maxClauseItems {
			return nil, p.errfAt(pos, "the PROPERTIES list may name at most %d properties", maxClauseItems)
		}
		if p.tok.kind != tokComma {
			break
		}
		p.advance()
	}
	if p.tok.kind != tokRParen {
		return nil, p.errHere("expected ',' or ')' in the PROPERTIES list: a property is a column name with an optional AS name")
	}
	p.advance()
	return list, nil
}
