package sql

import (
	"fmt"
	"strings"
	"testing"
)

// The property graph renderers the tests assert against, and the invariants an
// accepted property graph statement promises.
//
// dumpCreatePropertyGraph follows dump_test.go's rule: every field, so a case
// about one clause still fails if another regresses. Positions are included
// on request, because a reparse of the same text must reproduce them while a
// round trip through formatCreatePropertyGraph cannot.
//
// formatCreatePropertyGraph renders canonical SQL from the AST alone. Parsing
// that SQL and comparing position-free dumps is the round trip: a field the
// renderer cannot reproduce from the AST is a field the AST lost.

type graphDumper struct {
	b         strings.Builder
	positions bool
}

func (d *graphDumper) at(pos int) {
	if d.positions {
		fmt.Fprintf(&d.b, "@%d", pos)
	}
}

func (d *graphDumper) names(names []string, positions []int) {
	d.b.WriteByte('(')
	for i, name := range names {
		if i != 0 {
			d.b.WriteByte(',')
		}
		d.b.WriteString(name)
		d.at(positions[i])
	}
	d.b.WriteByte(')')
}

func dumpCreatePropertyGraph(s *CreatePropertyGraphStmt, positions bool) string {
	d := &graphDumper{positions: positions}
	d.b.WriteString("create property graph ")
	d.b.WriteString(s.Name)
	d.at(s.Pos)
	if s.IfNotExists {
		d.b.WriteString(" ifnotexists")
	}
	for i := range s.VertexTables {
		d.b.WriteString(" vertex[")
		d.elementHead(&s.VertexTables[i])
		d.labels(s.VertexTables[i].Labels)
		d.b.WriteByte(']')
	}
	for i := range s.EdgeTables {
		edge := &s.EdgeTables[i]
		d.b.WriteString(" edge[")
		d.elementHead(&edge.PropertyGraphElementTable)
		d.endpoint("source", &edge.Source)
		d.endpoint("destination", &edge.Destination)
		if edge.ValidFrom != "" || edge.ValidFromPos != 0 {
			d.b.WriteString(" validfrom ")
			d.b.WriteString(edge.ValidFrom)
			d.at(edge.ValidFromPos)
		}
		d.labels(edge.Labels)
		d.b.WriteByte(']')
	}
	if s.WithParams != nil {
		d.b.WriteString(" with")
		for _, param := range s.WithParams {
			fmt.Fprintf(&d.b, " %s=%q", param.Name, param.Value)
			d.at(param.Pos)
		}
	}
	return d.b.String()
}

func (d *graphDumper) elementHead(e *PropertyGraphElementTable) {
	d.b.WriteString(e.Table)
	d.at(e.Pos)
	if e.HasAlias {
		d.b.WriteString(" as ")
		d.b.WriteString(e.Alias)
		d.at(e.AliasPos)
	} else if e.Alias != e.Table || e.AliasPos != 0 {
		fmt.Fprintf(&d.b, " BAD-IMPLICIT-ALIAS(%q@%d)", e.Alias, e.AliasPos)
	}
	if e.Where != nil {
		d.b.WriteString(" where ")
		dumpExpr(&d.b, e.Where)
		d.at(e.WherePos)
		fmt.Fprintf(&d.b, " sql=%q", e.WhereSQL)
	} else if e.WhereSQL != "" || e.WherePos != 0 {
		fmt.Fprintf(&d.b, " BAD-WHERE(%q@%d)", e.WhereSQL, e.WherePos)
	}
	if e.Key != nil {
		d.b.WriteString(" key")
		d.names(e.Key, e.KeyPos)
	}
}

func (d *graphDumper) endpoint(word string, e *PropertyGraphEndpoint) {
	d.b.WriteByte(' ')
	d.b.WriteString(word)
	d.at(e.Pos)
	d.b.WriteString(" key")
	d.names(e.Key, e.KeyPos)
	d.b.WriteString(" -> ")
	d.b.WriteString(e.Vertex)
	d.at(e.VertexPos)
	if e.Columns != nil {
		d.names(e.Columns, e.ColumnPos)
	}
}

func (d *graphDumper) labels(labels []PropertyGraphLabel) {
	for i := range labels {
		label := &labels[i]
		switch label.Kind {
		case PropertyGraphLabelName:
			d.b.WriteString(" label")
		case PropertyGraphLabelDefault:
			d.b.WriteString(" defaultlabel")
		case PropertyGraphLabelColumn:
			d.b.WriteString(" labelcolumn")
		default:
			fmt.Fprintf(&d.b, " BAD-LABEL-KIND(%d)", label.Kind)
		}
		d.at(label.Pos)
		if label.Name != "" || label.NamePos != 0 {
			d.b.WriteByte(' ')
			d.b.WriteString(label.Name)
			d.at(label.NamePos)
		}
		switch label.Properties {
		case PropertyGraphPropertiesImplicit:
		case PropertyGraphPropertiesList:
			d.b.WriteString(" props(")
			for j, property := range label.PropertyList {
				if j != 0 {
					d.b.WriteByte(',')
				}
				d.b.WriteString(property.Column)
				d.at(property.Pos)
				if property.HasAlias {
					d.b.WriteString(" as ")
					d.b.WriteString(property.Name)
					d.at(property.NamePos)
				} else if property.Name != property.Column || property.NamePos != 0 {
					fmt.Fprintf(&d.b, " BAD-PROPERTY-NAME(%q@%d)", property.Name, property.NamePos)
				}
			}
			d.b.WriteByte(')')
		case PropertyGraphPropertiesAllColumns:
			d.b.WriteString(" allcolumns")
		case PropertyGraphPropertiesNone:
			d.b.WriteString(" noprops")
		default:
			fmt.Fprintf(&d.b, " BAD-PROPERTIES-KIND(%d)", label.Properties)
		}
		if label.Except != nil {
			d.b.WriteString(" except")
			d.names(label.Except, label.ExceptPos)
		}
	}
}

func dumpDropPropertyGraph(s *DropPropertyGraphStmt, positions bool) string {
	d := &graphDumper{positions: positions}
	d.b.WriteString("drop property graph ")
	if s.IfExists {
		d.b.WriteString("ifexists ")
	}
	d.b.WriteString(s.Name)
	d.at(s.Pos)
	if s.Cascade {
		d.b.WriteString(" cascade")
	}
	if s.Restrict {
		d.b.WriteString(" restrict")
	}
	return d.b.String()
}

func quoteGraphIdent(name string) string {
	return `"` + strings.ReplaceAll(name, `"`, `""`) + `"`
}

func formatGraphNames(b *strings.Builder, names []string) {
	b.WriteString(" (")
	for i, name := range names {
		if i != 0 {
			b.WriteString(", ")
		}
		b.WriteString(quoteGraphIdent(name))
	}
	b.WriteByte(')')
}

// formatCreatePropertyGraph renders s as canonical SQL: every identifier
// quoted, VERTEX/EDGE spellings, DEFAULT LABEL for the default label, and the
// element filter from its retained source text.
func formatCreatePropertyGraph(s *CreatePropertyGraphStmt) string {
	var b strings.Builder
	b.WriteString("CREATE PROPERTY GRAPH ")
	if s.IfNotExists {
		b.WriteString("IF NOT EXISTS ")
	}
	b.WriteString(quoteGraphIdent(s.Name))
	b.WriteString(" VERTEX TABLES (")
	for i := range s.VertexTables {
		if i != 0 {
			b.WriteString(", ")
		}
		formatGraphElementHead(&b, &s.VertexTables[i])
		formatGraphLabels(&b, s.VertexTables[i].Labels)
	}
	b.WriteByte(')')
	if s.EdgeTables != nil {
		b.WriteString(" EDGE TABLES (")
		for i := range s.EdgeTables {
			if i != 0 {
				b.WriteString(", ")
			}
			edge := &s.EdgeTables[i]
			formatGraphElementHead(&b, &edge.PropertyGraphElementTable)
			formatGraphEndpoint(&b, "SOURCE", &edge.Source)
			formatGraphEndpoint(&b, "DESTINATION", &edge.Destination)
			if edge.ValidFrom != "" {
				b.WriteString(" VALID FROM ")
				b.WriteString(quoteGraphIdent(edge.ValidFrom))
			}
			formatGraphLabels(&b, edge.Labels)
		}
		b.WriteByte(')')
	}
	if s.WithParams != nil {
		b.WriteString(" WITH (")
		for i, param := range s.WithParams {
			if i != 0 {
				b.WriteString(", ")
			}
			fmt.Fprintf(&b, "%s = '%s'", quoteGraphIdent(param.Name), strings.ReplaceAll(param.Value, "'", "''"))
		}
		b.WriteByte(')')
	}
	return b.String()
}

func formatGraphElementHead(b *strings.Builder, e *PropertyGraphElementTable) {
	b.WriteString(quoteGraphIdent(e.Table))
	if e.HasAlias {
		b.WriteString(" AS ")
		b.WriteString(quoteGraphIdent(e.Alias))
	}
	if e.Where != nil {
		b.WriteString(" WHERE ")
		b.WriteString(e.WhereSQL)
	}
	if e.Key != nil {
		b.WriteString(" KEY")
		formatGraphNames(b, e.Key)
	}
}

func formatGraphEndpoint(b *strings.Builder, word string, e *PropertyGraphEndpoint) {
	b.WriteByte(' ')
	b.WriteString(word)
	b.WriteString(" KEY")
	formatGraphNames(b, e.Key)
	b.WriteString(" REFERENCES ")
	b.WriteString(quoteGraphIdent(e.Vertex))
	if e.Columns != nil {
		formatGraphNames(b, e.Columns)
	}
}

func formatGraphLabels(b *strings.Builder, labels []PropertyGraphLabel) {
	for i := range labels {
		label := &labels[i]
		switch label.Kind {
		case PropertyGraphLabelName:
			b.WriteString(" LABEL ")
			b.WriteString(quoteGraphIdent(label.Name))
		case PropertyGraphLabelDefault:
			b.WriteString(" DEFAULT LABEL")
		case PropertyGraphLabelColumn:
			b.WriteString(" LABEL COLUMN ")
			b.WriteString(quoteGraphIdent(label.Name))
		}
		switch label.Properties {
		case PropertyGraphPropertiesList:
			b.WriteString(" PROPERTIES (")
			for j, property := range label.PropertyList {
				if j != 0 {
					b.WriteString(", ")
				}
				b.WriteString(quoteGraphIdent(property.Column))
				if property.HasAlias {
					b.WriteString(" AS ")
					b.WriteString(quoteGraphIdent(property.Name))
				}
			}
			b.WriteByte(')')
		case PropertyGraphPropertiesAllColumns:
			b.WriteString(" PROPERTIES ARE ALL COLUMNS")
			if label.Except != nil {
				b.WriteString(" EXCEPT")
				formatGraphNames(b, label.Except)
			}
		case PropertyGraphPropertiesNone:
			b.WriteString(" NO PROPERTIES")
		}
	}
}

// checkCreatePropertyGraph asserts what an accepted CREATE PROPERTY GRAPH
// promises a binder, which relies on these without re-checking them.
func checkCreatePropertyGraph(t *testing.T, s *CreatePropertyGraphStmt) {
	t.Helper()
	if s.Name == "" || len(s.VertexTables) == 0 {
		t.Fatal("an accepted CREATE PROPERTY GRAPH has no name or no vertex tables")
	}
	if s.EdgeTables != nil && len(s.EdgeTables) == 0 {
		t.Fatal("an accepted CREATE PROPERTY GRAPH has an empty edge table list")
	}
	if s.WithParams != nil && len(s.WithParams) == 0 {
		t.Fatal("an accepted CREATE PROPERTY GRAPH has an empty WITH list")
	}
	aliases := make(map[string]bool)
	vertices := make(map[string]bool)
	checkElement := func(e *PropertyGraphElementTable) {
		if e.Table == "" || e.Alias == "" || (!e.HasAlias && e.Alias != e.Table) {
			t.Fatalf("element table %q has alias %q (explicit %t)", e.Table, e.Alias, e.HasAlias)
		}
		if aliases[e.Alias] {
			t.Fatalf("element table alias %q is declared twice", e.Alias)
		}
		aliases[e.Alias] = true
		if (e.Where == nil) != (e.WhereSQL == "") {
			t.Fatalf("element table %q has filter %v with source %q", e.Alias, e.Where, e.WhereSQL)
		}
		if e.Where != nil {
			scope := SelectStmt{From: []TableRef{{Name: e.Table, Alias: e.Alias, HasAlias: e.HasAlias}}}
			if params := checkExpr(t, &scope, e.Where, false); params != 0 {
				t.Fatalf("element table %q filter holds %d placeholders", e.Alias, params)
			}
		}
		checkGraphColumns(t, e.Key, e.KeyPos, e.Key != nil)
		checkGraphLabels(t, e.Labels)
	}
	for i := range s.VertexTables {
		checkElement(&s.VertexTables[i])
		vertices[s.VertexTables[i].Alias] = true
	}
	for i := range s.EdgeTables {
		edge := &s.EdgeTables[i]
		checkElement(&edge.PropertyGraphElementTable)
		if (edge.ValidFrom == "") != (edge.ValidFromPos == 0) {
			t.Fatalf("edge table %q has VALID FROM %q at %d", edge.Alias, edge.ValidFrom, edge.ValidFromPos)
		}
		for _, endpoint := range []*PropertyGraphEndpoint{&edge.Source, &edge.Destination} {
			if !vertices[endpoint.Vertex] {
				t.Fatalf("edge table %q references unknown vertex alias %q", edge.Alias, endpoint.Vertex)
			}
			checkGraphColumns(t, endpoint.Key, endpoint.KeyPos, true)
			if endpoint.Columns != nil {
				checkGraphColumns(t, endpoint.Columns, endpoint.ColumnPos, true)
				if len(endpoint.Columns) != len(endpoint.Key) {
					t.Fatalf("edge table %q endpoint arity %d != %d", edge.Alias, len(endpoint.Key), len(endpoint.Columns))
				}
			}
		}
	}
}

func checkGraphColumns(t *testing.T, names []string, positions []int, required bool) {
	t.Helper()
	if required && len(names) == 0 {
		t.Fatal("a required property graph column list is empty")
	}
	if len(names) != len(positions) {
		t.Fatalf("%d property graph columns carry %d positions", len(names), len(positions))
	}
	seen := make(map[string]bool, len(names))
	for _, name := range names {
		if name == "" || seen[name] {
			t.Fatalf("property graph column list %q is empty or repeats a column", names)
		}
		seen[name] = true
	}
}

func checkGraphLabels(t *testing.T, labels []PropertyGraphLabel) {
	t.Helper()
	if labels != nil && len(labels) == 0 {
		t.Fatal("an element table carries an empty label list")
	}
	names := make(map[string]bool)
	defaults := 0
	for i := range labels {
		label := &labels[i]
		switch label.Kind {
		case PropertyGraphLabelName:
			if label.Name == "" || names[label.Name] {
				t.Fatalf("label %q is empty or repeated", label.Name)
			}
			names[label.Name] = true
		case PropertyGraphLabelDefault:
			if label.Name != "" {
				t.Fatalf("the default label carries name %q", label.Name)
			}
			defaults++
		case PropertyGraphLabelColumn:
			if label.Name == "" || len(labels) != 1 {
				t.Fatal("LABEL COLUMN is unnamed or shares its element table")
			}
		default:
			t.Fatalf("label %d has kind %d", i, label.Kind)
		}
		if defaults > 1 {
			t.Fatal("an element table declares the default label twice")
		}
		if (label.Properties == PropertyGraphPropertiesList) != (len(label.PropertyList) != 0) {
			t.Fatalf("label %q properties kind %d has %d listed properties", label.Name, label.Properties, len(label.PropertyList))
		}
		if label.Except != nil && label.Properties != PropertyGraphPropertiesAllColumns {
			t.Fatalf("label %q carries EXCEPT without ALL COLUMNS", label.Name)
		}
		checkGraphColumns(t, label.Except, label.ExceptPos, label.Except != nil)
		properties := make(map[string]bool, len(label.PropertyList))
		for _, property := range label.PropertyList {
			if property.Column == "" || property.Name == "" || properties[property.Name] {
				t.Fatalf("label %q property %+v is empty or repeated", label.Name, property)
			}
			properties[property.Name] = true
		}
	}
}
