package sql

import (
	"errors"
	"strings"
	"testing"
)

// propertyGraphExample exercises every clause of the grammar over a neutral
// schema: two vertex tables, a plain edge table, and one polymorphic links
// table (src_kind, src_id, dst_kind, dst_id, kind, since) exposed as two edge
// element tables by alias and filter.
const propertyGraphExample = `CREATE PROPERTY GRAPH IF NOT EXISTS social
  VERTEX TABLES (
    people KEY (id) LABEL person PROPERTIES (id, name AS full_name),
    accounts AS account KEY (id) DEFAULT LABEL PROPERTIES ARE ALL COLUMNS EXCEPT (secret)
  )
  EDGE TABLES (
    transfers KEY (id)
      SOURCE KEY (from_account) REFERENCES account (id)
      DESTINATION KEY (to_account) REFERENCES account (id)
      LABEL transfer PROPERTIES (amount, at),
    links AS follows WHERE src_kind = 'person' AND dst_kind = 'person'
      SOURCE KEY (src_id) REFERENCES people (id)
      DESTINATION KEY (dst_id) REFERENCES people (id)
      VALID FROM since
      LABEL COLUMN kind,
    links AS owns WHERE src_kind = 'person' AND dst_kind = 'account'
      SOURCE KEY (src_id) REFERENCES people (id)
      DESTINATION KEY (dst_id) REFERENCES account (id)
      VALID FROM since
      LABEL holds NO PROPERTIES
  )
  WITH (max_hops = 8, directed)`

func TestCreatePropertyGraphExampleAST(t *testing.T) {
	stmt, err := ParseStatement(propertyGraphExample)
	if err != nil {
		t.Fatal(err)
	}
	if stmt.Kind != KindCreatePropertyGraph || stmt.CreatePropertyGraph == nil ||
		stmt.Kind.String() != "CREATE PROPERTY GRAPH" || stmt.Table() != "social" || stmt.Params() != 0 {
		t.Fatalf("statement = %v table=%q params=%d", stmt.Kind, stmt.Table(), stmt.Params())
	}
	checkAnyStatement(t, stmt)
	want := `create property graph social ifnotexists` +
		` vertex[people key(id) label person props(id,name as full_name)]` +
		` vertex[accounts as account key(id) defaultlabel allcolumns except(secret)]` +
		` edge[transfers key(id) source key(from_account) -> account(id) destination key(to_account) -> account(id) label transfer props(amount,at)]` +
		` edge[links as follows where (and (cmp = 0:src_kind s"person") (cmp = 0:dst_kind s"person")) sql="src_kind = 'person' AND dst_kind = 'person'"` +
		` source key(src_id) -> people(id) destination key(dst_id) -> people(id) validfrom since labelcolumn kind]` +
		` edge[links as owns where (and (cmp = 0:src_kind s"person") (cmp = 0:dst_kind s"account")) sql="src_kind = 'person' AND dst_kind = 'account'"` +
		` source key(src_id) -> people(id) destination key(dst_id) -> account(id) validfrom since label holds noprops]` +
		` with max_hops="8" directed="on"`
	if got := dumpCreatePropertyGraph(stmt.CreatePropertyGraph, false); got != want {
		t.Fatalf("AST\n got %s\nwant %s", got, want)
	}

	// Every position names the token it describes.
	g := stmt.CreatePropertyGraph
	at := func(what string, pos int, token string) {
		t.Helper()
		if !strings.HasPrefix(propertyGraphExample[pos:], token) {
			t.Errorf("%s position %d points at %.20q, want %q", what, pos, propertyGraphExample[pos:], token)
		}
	}
	at("graph", g.Pos, "social")
	people, account := &g.VertexTables[0], &g.VertexTables[1]
	at("people table", people.Pos, "people KEY")
	at("people key", people.KeyPos[0], "id) LABEL")
	at("people label", people.Labels[0].Pos, "LABEL person")
	at("people label name", people.Labels[0].NamePos, "person PROPERTIES")
	at("property column", people.Labels[0].PropertyList[1].Pos, "name AS")
	at("property name", people.Labels[0].PropertyList[1].NamePos, "full_name")
	at("account alias", account.AliasPos, "account KEY")
	at("default label", account.Labels[0].Pos, "DEFAULT LABEL")
	at("except", account.Labels[0].ExceptPos[0], "secret")
	follows := &g.EdgeTables[1]
	at("follows filter", follows.WherePos, "src_kind = 'person' AND dst_kind = 'person'")
	at("follows source", follows.Source.Pos, "SOURCE KEY (src_id)")
	at("follows source key", follows.Source.KeyPos[0], "src_id")
	at("follows source vertex", follows.Source.VertexPos, "people (id)")
	at("follows destination", follows.Destination.Pos, "DESTINATION KEY (dst_id) REFERENCES people")
	at("follows valid from", follows.ValidFromPos, "since\n      LABEL COLUMN")
	at("follows label column", follows.Labels[0].NamePos, "kind")
	at("option", g.WithParams[1].Pos, "directed")
	if people.AliasPos != 0 || people.WherePos != 0 || g.EdgeTables[0].ValidFromPos != 0 {
		t.Fatal("an absent clause carries a position")
	}
}

func TestPropertyGraphDDLGrammarShapes(t *testing.T) {
	cases := []struct {
		name string
		src  string
		want string
	}{
		{
			name: "minimal",
			src:  `CREATE PROPERTY GRAPH g VERTEX TABLES (people)`,
			want: `create property graph g vertex[people]`,
		},
		{
			name: "NODE and RELATIONSHIP are the standard synonyms",
			src:  `create property graph g node tables (people) relationship tables (follows source key (a) references people destination key (b) references people)`,
			want: `create property graph g vertex[people] edge[follows source key(a) -> people destination key(b) -> people]`,
		},
		{
			name: "ARE is optional before ALL COLUMNS",
			src:  `CREATE PROPERTY GRAPH g VERTEX TABLES (people PROPERTIES ALL COLUMNS)`,
			want: `create property graph g vertex[people defaultlabel allcolumns]`,
		},
		{
			name: "a label-less properties clause is the default label's",
			src:  `CREATE PROPERTY GRAPH g VERTEX TABLES (people NO PROPERTIES)`,
			want: `create property graph g vertex[people defaultlabel noprops]`,
		},
		{
			name: "several labels on one element table",
			src:  `CREATE PROPERTY GRAPH g VERTEX TABLES (people LABEL person LABEL customer PROPERTIES (email) DEFAULT LABEL)`,
			want: `create property graph g vertex[people label person label customer props(email) defaultlabel]`,
		},
		{
			name: "one table under two aliases with filters",
			src:  `CREATE PROPERTY GRAPH g VERTEX TABLES (people AS adults WHERE age >= 18, people AS minors WHERE age < 18)`,
			want: `create property graph g vertex[people as adults where (cmp >= 0:age n18) sql="age >= 18"] vertex[people as minors where (cmp < 0:age n18) sql="age < 18"]`,
		},
		{
			name: "a filter may qualify paths with the alias or, without AS, the table",
			src:  `CREATE PROPERTY GRAPH g VERTEX TABLES (people AS p WHERE p.active = TRUE, accounts WHERE accounts.open = TRUE)`,
			want: `create property graph g vertex[people as p where (cmp = 0:active true) sql="p.active = TRUE"] vertex[accounts where (cmp = 0:open true) sql="accounts.open = TRUE"]`,
		},
		{
			name: "a filter is the ordinary predicate grammar",
			src:  `CREATE PROPERTY GRAPH g VERTEX TABLES (people WHERE NOT (age BETWEEN 1 AND 2 OR name IS NULL) KEY (id))`,
			want: `create property graph g vertex[people where (not (or (between 0:age n1 n2) (isnull 0:name))) sql="NOT (age BETWEEN 1 AND 2 OR name IS NULL)" key(id)]`,
		},
		{
			name: "a label named column",
			src:  `CREATE PROPERTY GRAPH g VERTEX TABLES (people LABEL column, accounts LABEL column PROPERTIES (id))`,
			want: `create property graph g vertex[people label column] vertex[accounts label column props(id)]`,
		},
		{
			name: "COLUMN keeps its standard reading before LABEL name and DEFAULT LABEL",
			src:  `CREATE PROPERTY GRAPH g VERTEX TABLES (people LABEL column LABEL x, accounts LABEL column DEFAULT LABEL NO PROPERTIES)`,
			want: `create property graph g vertex[people label column label x] vertex[accounts label column defaultlabel noprops]`,
		},
		{
			name: "LABEL COLUMN over columns named label and default",
			src:  `CREATE PROPERTY GRAPH g VERTEX TABLES (people LABEL COLUMN label, accounts LABEL COLUMN default PROPERTIES (id))`,
			want: `create property graph g vertex[people labelcolumn label] vertex[accounts labelcolumn default props(id)]`,
		},
		{
			name: "LABEL COLUMN with a quoted column and properties",
			src:  `CREATE PROPERTY GRAPH g VERTEX TABLES (people LABEL COLUMN "no" PROPERTIES (id))`,
			want: `create property graph g vertex[people labelcolumn no props(id)]`,
		},
		{
			name: "quoted and public-qualified names",
			src:  `CREATE PROPERTY GRAPH "Graph" VERTEX TABLES (public.people AS "P" KEY ("Id") LABEL "Person")`,
			want: `create property graph Graph vertex[people as P key(Id) label Person]`,
		},
		{
			name: "an edge may connect a vertex table to itself and omit referenced columns",
			src:  `CREATE PROPERTY GRAPH g VERTEX TABLES (people) EDGE TABLES (links SOURCE KEY (src_id) REFERENCES people DESTINATION KEY (dst_id) REFERENCES people VALID FROM since)`,
			want: `create property graph g vertex[people] edge[links source key(src_id) -> people destination key(dst_id) -> people validfrom since]`,
		},
		{
			name: "composite endpoint keys",
			src:  `CREATE PROPERTY GRAPH g VERTEX TABLES (accounts KEY (bank, number)) EDGE TABLES (transfers SOURCE KEY (from_bank, from_number) REFERENCES accounts (bank, number) DESTINATION KEY (to_bank, to_number) REFERENCES accounts (bank, number))`,
			want: `create property graph g vertex[accounts key(bank,number)] edge[transfers source key(from_bank,from_number) -> accounts(bank,number) destination key(to_bank,to_number) -> accounts(bank,number)]`,
		},
		{
			name: "graph options use the CREATE INDEX WITH grammar",
			src:  `CREATE PROPERTY GRAPH g VERTEX TABLES (people) WITH (Fanout = 16, mode = 'strict', directed);`,
			want: `create property graph g vertex[people] with fanout="16" mode="strict" directed="on"`,
		},
		{
			name: "drop",
			src:  `DROP PROPERTY GRAPH g`,
			want: `drop property graph g`,
		},
		{
			name: "drop if exists cascade",
			src:  `DROP PROPERTY GRAPH IF EXISTS "G" CASCADE`,
			want: `drop property graph ifexists G cascade`,
		},
		{
			name: "drop restrict",
			src:  `drop property graph g restrict;`,
			want: `drop property graph g restrict`,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			stmt, err := ParseStatement(tc.src)
			if err != nil {
				t.Fatalf("ParseStatement(%q) = %v", tc.src, err)
			}
			checkAnyStatement(t, stmt)
			var got string
			switch stmt.Kind {
			case KindCreatePropertyGraph:
				got = dumpCreatePropertyGraph(stmt.CreatePropertyGraph, false)
			case KindDropPropertyGraph:
				got = dumpDropPropertyGraph(stmt.DropPropertyGraph, false)
			default:
				t.Fatalf("kind = %v", stmt.Kind)
			}
			if got != tc.want {
				t.Errorf("ParseStatement(%q)\n got %s\nwant %s", tc.src, got, tc.want)
			}
			if kind := KindOf(tc.src); kind != stmt.Kind {
				t.Errorf("KindOf = %v, parse = %v", kind, stmt.Kind)
			}
		})
	}
}

// TestPropertyGraphDDLRoundTrip renders each accepted statement back to SQL
// from its AST alone and reparses it: the two trees must agree on every field
// except source positions.
func TestPropertyGraphDDLRoundTrip(t *testing.T) {
	for _, src := range []string{
		propertyGraphExample,
		`CREATE PROPERTY GRAPH g VERTEX TABLES (people)`,
		`CREATE PROPERTY GRAPH g VERTEX TABLES (people PROPERTIES (a, b AS "it's"))`,
		`CREATE PROPERTY GRAPH "a""b" VERTEX TABLES ("x y" AS "p""q" WHERE "p""q".z = 'it''s' LABEL "column")`,
		`CREATE PROPERTY GRAPH g VERTEX TABLES (people LABEL COLUMN kind NO PROPERTIES) WITH (note = 'it''s', n = 1.5)`,
		`CREATE PROPERTY GRAPH g VERTEX TABLES (people AS p WHERE p.age > 1 /* c */ KEY (id)) EDGE TABLES (links SOURCE KEY (a) REFERENCES p (id) DESTINATION KEY (b) REFERENCES p)`,
	} {
		first, err := ParseStatement(src)
		if err != nil {
			t.Fatalf("ParseStatement(%q) = %v", src, err)
		}
		rendered := formatCreatePropertyGraph(first.CreatePropertyGraph)
		second, err := ParseStatement(rendered)
		if err != nil {
			t.Fatalf("reparse of %q = %v", rendered, err)
		}
		checkAnyStatement(t, second)
		if a, b := dumpCreatePropertyGraph(first.CreatePropertyGraph, false),
			dumpCreatePropertyGraph(second.CreatePropertyGraph, false); a != b {
			t.Fatalf("round trip of %q through %q\nfirst  %s\nsecond %s", src, rendered, a, b)
		}
	}
}

func TestPropertyGraphDDLRejections(t *testing.T) {
	const vertices = `CREATE PROPERTY GRAPH g VERTEX TABLES (people, accounts) EDGE TABLES (`
	cases := []struct {
		name        string
		src         string
		at          string // the error names the last occurrence of at; "" is end of input
		want        string // the exact message
		unsupported bool   // FeatureNotSupportedError (0A000) rather than a syntax error
	}{
		{"no name", `CREATE PROPERTY GRAPH`, ``, `expected a property graph name`, false},
		{"no GRAPH", `CREATE PROPERTY g VERTEX TABLES (t)`, `g`, `expected GRAPH after PROPERTY`, false},
		{"reserved name", `CREATE PROPERTY GRAPH select VERTEX TABLES (t)`, `select`, `expected a property graph name, but found the reserved word select; write "select" to use it as a name`, false},
		{"qualified name", `CREATE PROPERTY GRAPH s.g VERTEX TABLES (t)`, `.g`, `qualified property graph names (schema.graph) are not supported`, false},
		{"no vertex tables", `CREATE PROPERTY GRAPH g`, ``, `expected VERTEX TABLES after the property graph name`, false},
		{"edge tables first", `CREATE PROPERTY GRAPH g EDGE TABLES (t)`, `EDGE`, `expected VERTEX TABLES after the property graph name`, false},
		{"VERTEX without TABLES", `CREATE PROPERTY GRAPH g VERTEX (t)`, `(`, `expected TABLES after VERTEX`, false},
		{"NODE TABLE", `CREATE PROPERTY GRAPH g NODE TABLE (t)`, `TABLE`, `expected TABLES after NODE`, false},
		{"no list", `CREATE PROPERTY GRAPH g VERTEX TABLES t`, `t`, `expected '(' after VERTEX TABLES`, false},
		{"empty vertex list", `CREATE PROPERTY GRAPH g VERTEX TABLES ()`, `)`, `the VERTEX TABLES list may not be empty`, false},
		{"empty edge list", `CREATE PROPERTY GRAPH g VERTEX TABLES (t) RELATIONSHIP TABLES ()`, `)`, `the RELATIONSHIP TABLES list may not be empty`, false},
		{"duplicate implicit alias", `CREATE PROPERTY GRAPH g VERTEX TABLES (people, people)`, `people`, `element table alias "people" is declared twice`, false},
		{"duplicate explicit alias", `CREATE PROPERTY GRAPH g VERTEX TABLES (people AS p, accounts AS p)`, `p`, `element table alias "p" is declared twice`, false},
		{"edge alias repeats a vertex alias", vertices + `people SOURCE KEY (a) REFERENCES people DESTINATION KEY (b) REFERENCES people)`, `people SOURCE`, `element table alias "people" is declared twice`, false},
		{"duplicate edge alias", vertices + `links SOURCE KEY (a) REFERENCES people DESTINATION KEY (b) REFERENCES people, links SOURCE KEY (a) REFERENCES people DESTINATION KEY (b) REFERENCES people)`, `links`, `element table alias "links" is declared twice`, false},
		{"unknown source vertex", vertices + `links SOURCE KEY (a) REFERENCES nobody DESTINATION KEY (b) REFERENCES people)`, `nobody`, `unknown vertex table alias "nobody" in SOURCE REFERENCES`, false},
		{"destination references an edge", vertices + `l1 SOURCE KEY (a) REFERENCES people DESTINATION KEY (b) REFERENCES people, l2 SOURCE KEY (a) REFERENCES people DESTINATION KEY (b) REFERENCES l1)`, `l1)`, `unknown vertex table alias "l1" in DESTINATION REFERENCES`, false},
		{"a vertex alias is not its table", `CREATE PROPERTY GRAPH g VERTEX TABLES (people AS p) EDGE TABLES (links SOURCE KEY (a) REFERENCES people DESTINATION KEY (b) REFERENCES p)`, `people DEST`, `unknown vertex table alias "people" in SOURCE REFERENCES`, false},
		{"source arity", vertices + `links SOURCE KEY (a, b) REFERENCES people (id) DESTINATION KEY (c) REFERENCES people)`, `(id)`, `SOURCE KEY lists 2 columns but REFERENCES "people" lists 1`, false},
		{"destination arity", vertices + `links SOURCE KEY (a) REFERENCES people DESTINATION KEY (c) REFERENCES accounts (x, y))`, `(x, y)`, `DESTINATION KEY lists 1 columns but REFERENCES "accounts" lists 2`, false},
		{"no SOURCE", vertices + `links DESTINATION KEY (b) REFERENCES people)`, `DESTINATION`, `expected SOURCE in an edge table definition`, false},
		{"no DESTINATION", vertices + `links SOURCE KEY (a) REFERENCES people)`, `)`, `expected DESTINATION in an edge table definition`, false},
		{"DESTINATION before SOURCE", vertices + `links DESTINATION KEY (b) REFERENCES people SOURCE KEY (a) REFERENCES people)`, `DESTINATION`, `expected SOURCE in an edge table definition`, false},
		{"SOURCE without KEY", vertices + `links SOURCE (a) REFERENCES people DESTINATION KEY (b) REFERENCES people)`, `(a)`, `expected KEY after SOURCE`, false},
		{"SOURCE KEY without list", vertices + `links SOURCE KEY a REFERENCES people DESTINATION KEY (b) REFERENCES people)`, `a REF`, `expected '(' to begin the SOURCE KEY column list`, false},
		{"empty SOURCE KEY", vertices + `links SOURCE KEY () REFERENCES people DESTINATION KEY (b) REFERENCES people)`, `) REFERENCES people DEST`, `the SOURCE KEY column list may not be empty`, false},
		{"no REFERENCES", vertices + `links SOURCE KEY (a) people DESTINATION KEY (b) REFERENCES people)`, `people DEST`, `expected REFERENCES after the SOURCE KEY column list`, false},
		{"no referenced vertex", vertices + `links SOURCE KEY (a) REFERENCES)`, `)`, `expected a vertex table alias after REFERENCES`, false},
		{"empty referenced list", vertices + `links SOURCE KEY (a) REFERENCES people () DESTINATION KEY (b) REFERENCES people)`, `) DEST`, `the referenced column list may not be empty`, false},
		{"empty KEY", `CREATE PROPERTY GRAPH g VERTEX TABLES (people KEY ())`, `))`, `the KEY column list may not be empty`, false},
		{"repeated KEY column", `CREATE PROPERTY GRAPH g VERTEX TABLES (people KEY (id, id))`, `id`, `column "id" appears twice in the KEY column list`, false},
		{"unterminated KEY", `CREATE PROPERTY GRAPH g VERTEX TABLES (people KEY (id name))`, `name`, `expected ',' or ')' in the KEY column list`, false},
		{"reserved KEY column", `CREATE PROPERTY GRAPH g VERTEX TABLES (people KEY (from))`, `from`, `expected a column name, but found the reserved word from; write "from" to use it as a name`, false},
		{"SOURCE on a vertex table", `CREATE PROPERTY GRAPH g VERTEX TABLES (people SOURCE KEY (a) REFERENCES people)`, `SOURCE`, `SOURCE is valid only in an EDGE TABLES definition`, false},
		{"VALID FROM on a vertex table", `CREATE PROPERTY GRAPH g VERTEX TABLES (people VALID FROM since)`, `VALID`, `VALID FROM is valid only in an EDGE TABLES definition`, false},
		{"VALID without FROM", vertices + `links SOURCE KEY (a) REFERENCES people DESTINATION KEY (b) REFERENCES people VALID since)`, `since`, `expected FROM after VALID`, false},
		{"VALID FROM without column", vertices + `links SOURCE KEY (a) REFERENCES people DESTINATION KEY (b) REFERENCES people VALID FROM)`, `)`, `expected a column name after VALID FROM`, false},
		{"VALID FROM before DESTINATION", vertices + `links SOURCE KEY (a) REFERENCES people VALID FROM since DESTINATION KEY (b) REFERENCES people)`, `VALID`, `expected DESTINATION in an edge table definition`, false},
		{"DEFAULT without LABEL", `CREATE PROPERTY GRAPH g VERTEX TABLES (people DEFAULT PROPERTIES (a))`, `PROPERTIES`, `expected LABEL after DEFAULT`, false},
		{"LABEL without a name", `CREATE PROPERTY GRAPH g VERTEX TABLES (people LABEL)`, `)`, `expected a label name after LABEL`, false},
		{"repeated label", `CREATE PROPERTY GRAPH g VERTEX TABLES (people AS p LABEL a LABEL b LABEL a)`, `a)`, `label "a" is declared twice on element table "p"`, false},
		{"repeated default label", `CREATE PROPERTY GRAPH g VERTEX TABLES (people DEFAULT LABEL DEFAULT LABEL)`, `DEFAULT`, `DEFAULT LABEL is declared twice on element table "people"`, false},
		{"label after a label-less properties clause", `CREATE PROPERTY GRAPH g VERTEX TABLES (people PROPERTIES (a) LABEL x)`, `LABEL`, `a properties clause written without LABEL applies to the default label and must be the element table's only label clause`, false},
		{"second properties clause on one label", `CREATE PROPERTY GRAPH g VERTEX TABLES (people LABEL x PROPERTIES (a) NO PROPERTIES)`, `NO`, `a properties clause written without LABEL applies to the default label and must be the element table's only label clause`, false},
		{"LABEL COLUMN after a label", `CREATE PROPERTY GRAPH g VERTEX TABLES (people LABEL x LABEL COLUMN kind)`, `LABEL`, `LABEL COLUMN must be the element table's only label clause`, false},
		{"label after LABEL COLUMN", `CREATE PROPERTY GRAPH g VERTEX TABLES (people LABEL COLUMN kind LABEL x)`, `LABEL`, `LABEL COLUMN must be the element table's only label clause`, false},
		{"default label after LABEL COLUMN", vertices + `links SOURCE KEY (a) REFERENCES people DESTINATION KEY (b) REFERENCES people LABEL COLUMN kind DEFAULT LABEL)`, `DEFAULT`, `LABEL COLUMN must be the element table's only label clause`, false},
		{"empty LABEL COLUMN column", `CREATE PROPERTY GRAPH g VERTEX TABLES (people LABEL COLUMN "")`, `""`, `a column name after LABEL COLUMN may not be empty`, false},
		{"NO without PROPERTIES", `CREATE PROPERTY GRAPH g VERTEX TABLES (people NO COLUMNS)`, `COLUMNS`, `expected PROPERTIES after NO`, false},
		{"PROPERTIES without a list", `CREATE PROPERTY GRAPH g VERTEX TABLES (people PROPERTIES id)`, `id`, `expected a property list or ARE ALL COLUMNS after PROPERTIES`, false},
		{"ARE without ALL", `CREATE PROPERTY GRAPH g VERTEX TABLES (people PROPERTIES ARE COLUMNS)`, `COLUMNS`, `expected ALL COLUMNS after ARE`, false},
		{"ALL without COLUMNS", `CREATE PROPERTY GRAPH g VERTEX TABLES (people PROPERTIES ARE ALL)`, `)`, `expected COLUMNS after ALL`, false},
		{"empty PROPERTIES", `CREATE PROPERTY GRAPH g VERTEX TABLES (people PROPERTIES ())`, `))`, `the PROPERTIES list may not be empty`, false},
		{"repeated property name", `CREATE PROPERTY GRAPH g VERTEX TABLES (people PROPERTIES (a, b AS a))`, `a)`, `property "a" is declared twice`, false},
		{"expression property", `CREATE PROPERTY GRAPH g VERTEX TABLES (people PROPERTIES (a + b AS c))`, `+`, `expected ',' or ')' in the PROPERTIES list: a property is a column name with an optional AS name`, false},
		{"empty EXCEPT", `CREATE PROPERTY GRAPH g VERTEX TABLES (people PROPERTIES ALL COLUMNS EXCEPT ())`, `))`, `the EXCEPT column list may not be empty`, false},
		{"AS without alias", `CREATE PROPERTY GRAPH g VERTEX TABLES (people AS)`, `)`, `expected an element table alias after AS`, false},
		{"bare alias", `CREATE PROPERTY GRAPH g VERTEX TABLES (people p)`, `p)`, `expected ',' or ')' after a vertex table definition`, false},
		{"trailing input", `CREATE PROPERTY GRAPH g VERTEX TABLES (people) VERTEX TABLES (accounts)`, `VERTEX TABLES (accounts)`, `unexpected trailing input`, false},
		{"empty options", `CREATE PROPERTY GRAPH g VERTEX TABLES (people) WITH ()`, `)`, `WITH (...) storage parameter list may not be empty`, false},
		{"option without value", `CREATE PROPERTY GRAPH g VERTEX TABLES (people) WITH (a = )`, `)`, `expected a storage parameter value after '='`, false},
		{"filter parameter", `CREATE PROPERTY GRAPH g VERTEX TABLES (people WHERE id = ? KEY (id))`, `?`, `a property graph element filter cannot contain parameters: a graph definition binds no values`, true},
		{"filter subquery", `CREATE PROPERTY GRAPH g VERTEX TABLES (people WHERE EXISTS (SELECT 1 FROM accounts))`, `EXISTS`, `a property graph element filter cannot contain a subquery`, true},
		{"filter aggregate", `CREATE PROPERTY GRAPH g VERTEX TABLES (people WHERE count(*) > 1)`, `(*)`, `an aggregate is not allowed in WHERE: rows are filtered before they are reduced; use HAVING`, false},
		{"filter names the aliased table", `CREATE PROPERTY GRAPH g VERTEX TABLES (people AS p WHERE people.age > 1)`, `people.age`, `invalid reference to target table "people" after it was aliased as "p"`, false},
		{"drop without name", `DROP PROPERTY GRAPH`, ``, `expected a property graph name`, false},
		{"drop without GRAPH", `DROP PROPERTY g`, `g`, `expected GRAPH after PROPERTY`, false},
		{"drop IF without EXISTS", `DROP PROPERTY GRAPH IF g`, `g`, `expected EXISTS after IF`, false},
		{"drop two graphs", `DROP PROPERTY GRAPH g, h`, `,`, `unexpected trailing input`, false},
		{"drop two behaviors", `DROP PROPERTY GRAPH g CASCADE RESTRICT`, `RESTRICT`, `unexpected trailing input`, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			stmt, err := ParseStatement(tc.src)
			if err == nil {
				t.Fatalf("ParseStatement(%q) accepted %s", tc.src, dumpAny(stmt))
			}
			var parseErr *ParseError
			if !errors.As(err, &parseErr) {
				t.Fatalf("error = %T %v, want *ParseError", err, err)
			}
			want := len(tc.src)
			if tc.at != "" {
				want = strings.LastIndex(tc.src, tc.at)
			}
			if parseErr.Msg != tc.want || parseErr.Pos != want {
				t.Fatalf("ParseStatement(%q)\n got %q at %d\nwant %q at %d", tc.src, parseErr.Msg, parseErr.Pos, tc.want, want)
			}
			var unsupported *FeatureNotSupportedError
			if errors.As(err, &unsupported) != tc.unsupported {
				t.Fatalf("FeatureNotSupportedError = %t, want %t", !tc.unsupported, tc.unsupported)
			}
		})
	}
}

// TestPropertyGraphWordsStayUnreserved is the regression guard for the
// grammar's promise that it reserves nothing.
func TestPropertyGraphWordsStayUnreserved(t *testing.T) {
	const words = `property, graph, vertex, node, edge, relationship, tables, source, destination, label, properties, are, columns, column, valid`
	for _, src := range []string{
		`SELECT ` + words + `, references FROM graph`,
		`SELECT p.property FROM property AS p WHERE p.graph = 'g' AND p.label = 'x' ORDER BY p.valid`,
		`CREATE TABLE property (graph TEXT PRIMARY KEY, vertex TEXT, edge TEXT, node TEXT, relationship TEXT, tables TEXT, source TEXT, destination TEXT, label TEXT, properties TEXT, are TEXT, columns TEXT, column TEXT, valid DATE)`,
		`CREATE INDEX ON vertex (label, source)`,
		`INSERT INTO edge (source, destination, label) VALUES ('a', 'b', 'c')`,
		`UPDATE graph SET valid = '2020-01-01' WHERE property = 'x'`,
		`DELETE FROM relationship WHERE column = 1`,
		`DROP TABLE property`,
		`DROP TABLE IF EXISTS graph`,
		`ALTER TABLE node ADD COLUMN label TEXT`,
		`CREATE PROPERTY GRAPH graph VERTEX TABLES (vertex AS node KEY (property) LABEL label PROPERTIES (column AS columns)) EDGE TABLES (edge AS relationship SOURCE KEY (source) REFERENCES node (property) DESTINATION KEY (destination) REFERENCES node VALID FROM valid LABEL COLUMN label)`,
	} {
		stmt, err := ParseStatement(src)
		if err != nil {
			t.Fatalf("ParseStatement(%q) = %v", src, err)
		}
		if strings.HasPrefix(src, "CREATE PROPERTY") {
			checkAnyStatement(t, stmt)
		}
	}
}

func TestPropertyGraphKindOf(t *testing.T) {
	for src, want := range map[string]Kind{
		`CREATE PROPERTY GRAPH g VERTEX TABLES (t)`: KindCreatePropertyGraph,
		`create property graph g`:                   KindCreatePropertyGraph,
		`DROP PROPERTY GRAPH g`:                     KindDropPropertyGraph,
		`CREATE TABLE property (a TEXT)`:            KindCreateTable,
		`DROP TABLE property`:                       KindDropTable,
	} {
		if got := KindOf(src); got != want {
			t.Errorf("KindOf(%q) = %v, want %v", src, got, want)
		}
	}
}

// TestPropertyGraphParserReuse proves a warm parser keeps no state between a
// property graph statement and the next: no alias, filter scope, or label set
// leaks across parses.
func TestPropertyGraphParserReuse(t *testing.T) {
	var p Parser
	var stmt Statement
	first := `CREATE PROPERTY GRAPH g VERTEX TABLES (people AS p WHERE p.age > 1 LABEL a)`
	if err := p.ParseStatement(&stmt, first); err != nil {
		t.Fatal(err)
	}
	want := dumpAny(&stmt)
	for _, src := range []string{
		`CREATE PROPERTY GRAPH h VERTEX TABLES (p) EDGE TABLES (e SOURCE KEY (a) REFERENCES p DESTINATION KEY (b) REFERENCES p)`,
		`UPDATE people AS q SET n = 1 WHERE q.id = ?`,
		`DROP PROPERTY GRAPH g`,
	} {
		if err := p.ParseStatement(&stmt, src); err != nil {
			t.Fatalf("ParseStatement(%q) = %v", src, err)
		}
		checkAnyStatement(t, &stmt)
	}
	if err := p.ParseStatement(&stmt, first); err != nil {
		t.Fatal(err)
	}
	if got := dumpAny(&stmt); got != want {
		t.Fatalf("reparse after reuse\n got %s\nwant %s", got, want)
	}
	// A rejected statement leaves nothing behind for the next parse.
	if err := p.ParseStatement(&stmt, `CREATE PROPERTY GRAPH g VERTEX TABLES (people, people)`); err == nil {
		t.Fatal("duplicate alias accepted")
	}
	if stmt != (Statement{}) {
		t.Fatal("a rejected statement left fields behind")
	}
	if err := p.ParseStatement(&stmt, `CREATE PROPERTY GRAPH g VERTEX TABLES (people)`); err != nil {
		t.Fatal(err)
	}
}

func TestRefusePropertyGraphDDL(t *testing.T) {
	for _, tc := range []struct {
		src, at, msg string
	}{
		{`CREATE PROPERTY GRAPH social VERTEX TABLES (people)`, `social`, `CREATE PROPERTY GRAPH is not supported`},
		{"DROP PROPERTY GRAPH IF EXISTS\n  social", `social`, `DROP PROPERTY GRAPH is not supported`},
	} {
		stmt, err := ParseStatement(tc.src)
		if err != nil {
			t.Fatal(err)
		}
		err = RefusePropertyGraphDDL(tc.src, stmt)
		var unsupported *FeatureNotSupportedError
		if !errors.As(err, &unsupported) {
			t.Fatalf("RefusePropertyGraphDDL(%q) = %T %v", tc.src, err, err)
		}
		if unsupported.Msg != tc.msg || unsupported.Pos != strings.Index(tc.src, tc.at) {
			t.Fatalf("refusal = %q at %d, want %q at %d", unsupported.Msg, unsupported.Pos, tc.msg, strings.Index(tc.src, tc.at))
		}
	}
	for _, src := range []string{`SELECT a FROM t`, `CREATE TABLE t (a TEXT)`, `DROP TABLE t`} {
		stmt, err := ParseStatement(src)
		if err != nil {
			t.Fatal(err)
		}
		if err := RefusePropertyGraphDDL(src, stmt); err != nil {
			t.Fatalf("RefusePropertyGraphDDL(%q) = %v", src, err)
		}
	}
	if err := RefusePropertyGraphDDL("", nil); err != nil {
		t.Fatal(err)
	}
}
