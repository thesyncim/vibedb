package sql

import "testing"

// pg_dump deparses expressions from the catalog, which over-parenthesizes,
// attaches explicit casts to every literal, spells types in their SQL-standard
// multi-word form, and quotes the keyword-named functions "left" and "right".
// Each statement here is the minimal form of a shape a real PostgreSQL 16 dump
// produced that the parser used to reject.
func TestPGDumpDeparsedExpressionShapesParse(t *testing.T) {
	for _, src := range []string{
		`CREATE INDEX i ON public.t USING btree (s) WHERE (s <> ''::text)`,
		`SELECT 1 FROM t WHERE s = 'x'::text`,
		`CREATE TABLE t (a integer, b integer, r real, CONSTRAINT c CHECK ((((a + b) >= 5) OR (r IS NULL))))`,
		`CREATE TABLE t (x numeric, CONSTRAINT c CHECK (((x >= (100)::numeric) AND (x <= ('5000000000'::bigint)::numeric))))`,
		`CREATE TABLE t (c double precision, CONSTRAINT k CHECK (((c >= (0.0)::double precision) AND (c <= (1.0)::double precision))))`,
		`CREATE TABLE t (s text, CONSTRAINT k CHECK ((s = ANY (ARRAY['a'::text, 'b'::text]))))`,
		`SELECT setweight(to_tsvector('portuguese'::regconfig, a), 'A'::"char") FROM t`,
		`SELECT "left"(a, 40000), "right"(a, 2) FROM t`,
		`SELECT 1 FROM t WHERE "left"(a, 3) = 'abc'`,
		`SELECT CAST(a AS double precision), a::timestamp with time zone, a::timestamp without time zone, b::character varying FROM t`,
		`SELECT 1 FROM t WHERE (a) = 1 AND (b + 1) * 2 > 3 OR ((c)) IS NULL`,
		`SELECT 1 FROM t WHERE a = (b + 1)`,
		`SELECT 1 FROM t WHERE a = 1 + 2`,
		`CREATE TABLE t (name text NOT NULL, until timestamp with time zone DEFAULT to_timestamp((0)::double precision) NOT NULL)`,
	} {
		if _, err := ParseStatement(src); err != nil {
			t.Errorf("%s\n\t%v", src, err)
		}
	}
}

// A quoted "left" or "right" that is not a call stays an ordinary column, and
// grouping parentheses around whole conditions keep their meaning.
func TestPGDumpDeparsedExpressionShapesKeepExistingMeaning(t *testing.T) {
	for _, src := range []string{
		`SELECT "left", "right" FROM t WHERE "left" = 1`,
		`SELECT 1 FROM t WHERE (a = 1) AND (b > 2)`,
		`SELECT 1 FROM t WHERE a = (SELECT max(b) FROM u)`,
	} {
		if _, err := ParseStatement(src); err != nil {
			t.Errorf("%s\n\t%v", src, err)
		}
	}
}

// A text cast on a string literal is a typed constant, so the comparison must
// stay on the native path/literal lane that index planning recognizes; a
// computed right side takes the scalar lane.
func TestPGDumpCastLiteralComparisonKeepsNativeLane(t *testing.T) {
	native, err := Parse(`SELECT a FROM t WHERE s <> ''::text`)
	if err != nil {
		t.Fatal(err)
	}
	if native.Where == nil || native.Where.Kind != ExprCompare || native.Where.Value.Kind != OperandString {
		t.Fatalf("cast literal comparison = %+v, want native ExprCompare with a string operand", native.Where)
	}
	computed, err := Parse(`SELECT a FROM t WHERE x >= (100)::numeric + 1`)
	if err != nil {
		t.Fatal(err)
	}
	if computed.Where == nil || computed.Where.Kind != ExprScalarCompare {
		t.Fatalf("computed comparison = %+v, want ExprScalarCompare", computed.Where)
	}
}
