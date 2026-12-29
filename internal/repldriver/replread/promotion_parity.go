package replread

import (
	"fmt"
	"slices"
	"strings"

	vibesql "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibekit/bytemap"
)

// VerifyDeclarationViews refuses a cluster declaration whose row rules differ
// from the embedded source table declaration.
func VerifyDeclarationViews(
	source TableDeclView,
	declared TableDeclView,
	reservedTriggerPrefix string,
	tables map[string]TableDeclView,
) error {
	// A promotion installs physical pages unchanged. Reject a layout
	// change before creating any member, including for lazy empty tables.
	if source.Columnar != declared.Columnar {
		return fmt.Errorf("declared storage layout differs from the source")
	}
	for _, name := range source.CheckNames {
		if strings.HasPrefix(name, reservedTriggerPrefix) {
			return fmt.Errorf("check constraint %q uses a reserved name", name)
		}
	}
	if !SameTrimmedMultiset(source.Checks, declared.Checks) {
		return fmt.Errorf("declared CHECK constraints differ from the source: have %q, source %q", declared.Checks, source.Checks)
	}
	if err := CheckDeclaredColumns(source.Fields, declared.Fields); err != nil {
		return err
	}
	local := make([]string, 0, len(source.ForeignKeys))
	for _, fk := range source.ForeignKeys {
		local = append(local, ForeignKeySignature(fk.Columns, fk.RefTable, fk.RefColumns, fk.OnDelete, fk.OnUpdate))
	}
	remote := make([]string, 0, len(declared.ForeignKeys))
	for _, fk := range declared.ForeignKeys {
		refs := make([]string, len(fk.RefColumns))
		for i, c := range fk.RefColumns {
			refs[i] = ColumnToPointer(c)
		}
		if len(refs) == 0 {
			parent, ok := tables[fk.RefTable]
			if !ok {
				return fmt.Errorf("foreign key %q references %q outside the promoted tables", fk.Name, fk.RefTable)
			}
			refs = parent.PrimaryKeys
		}
		remote = append(remote, ForeignKeySignature(fk.Columns, fk.RefTable, refs, fk.OnDelete, fk.OnUpdate))
	}
	if !SameTrimmedMultiset(local, remote) {
		return fmt.Errorf("declared FOREIGN KEY constraints differ from the source")
	}
	// The cluster enforces a parent delete or update through the parent's
	// primary key. Any other referenced key needs a unique relation that
	// promotion does not carry yet.
	for _, fk := range source.ForeignKeys {
		parent, ok := tables[fk.RefTable]
		if !ok {
			return fmt.Errorf("foreign key %q references %q outside the promoted tables", fk.Name, fk.RefTable)
		}
		if !slices.Equal(fk.RefColumns, parent.PrimaryKeys) {
			return fmt.Errorf("foreign key %q must reference the primary key of %q", fk.Name, fk.RefTable)
		}
	}
	return nil
}

// ColumnToPointer converts a bare column name to a JSON Pointer.
func ColumnToPointer(c string) string {
	if strings.HasPrefix(c, "/") {
		return c
	}
	return "/" + strings.ReplaceAll(strings.ReplaceAll(c, "~", "~0"), "/", "~1")
}

// ForeignKeySignature builds a canonical order-independent FK comparison key.
func ForeignKeySignature(cols []string, table string, refs []string, onDelete, onUpdate string) string {
	return strings.Join(cols, "\x01") + "\x00" + table + "\x00" + strings.Join(refs, "\x01") + "\x00" + onDelete + "\x00" + onUpdate
}

// SameTrimmedMultiset compares SQL fragments without regard to order.
func SameTrimmedMultiset(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	x, y := make([]string, len(a)), make([]string, len(b))
	for i := range a {
		x[i], y[i] = strings.TrimSpace(a[i]), strings.TrimSpace(b[i])
	}
	slices.Sort(x)
	slices.Sort(y)
	return slices.Equal(x, y)
}

// DeclaredColumnRule captures the non-digest column semantics compared during promotion.
type DeclaredColumnRule struct {
	DefaultSQL, Generated, Identity, Coercion string
	Sequence                                  bool
}

// ColumnRuleTable maps field paths to compiled DeclaredColumnRule entries.
type ColumnRuleTable struct {
	Idx   bytemap.Table[uint32]
	Paths []string
	Rules []DeclaredColumnRule
}

func eqFoldASCII(a, b string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := 0; i < len(a); i++ {
		ca, cb := a[i], b[i]
		if ca >= 'A' && ca <= 'Z' {
			ca += 'a' - 'A'
		}
		if cb >= 'A' && cb <= 'Z' {
			cb += 'a' - 'A'
		}
		if ca != cb {
			return false
		}
	}
	return true
}

// CompileColumnRules builds a ColumnRuleTable from normalized schema field views.
func CompileColumnRules(fields []SchemaFieldView) ColumnRuleTable {
	var out ColumnRuleTable
	if len(fields) == 0 {
		return out
	}
	out.Idx.Reserve(len(fields))
	out.Paths = make([]string, 0, len(fields))
	out.Rules = make([]DeclaredColumnRule, 0, len(fields))
	for _, f := range fields {
		r := DeclaredColumnRule{
			DefaultSQL: strings.TrimSpace(f.DefaultSQL),
			Generated:  strings.TrimSpace(f.GeneratedExpr),
			Identity:   f.Identity,
			Sequence:   f.IdentitySequence != "",
		}
		switch t := strings.TrimSpace(f.SQLType); {
		case eqFoldASCII(t, "JSON"):
			r.Coercion = "JSON"
		case eqFoldASCII(t, "JSONB"):
			r.Coercion = "JSONB"
		default:
			switch vibesql.ClassifyTimestampSQLType(f.SQLType) {
			case vibesql.TimestampTypeWithTZ:
				r.Coercion = "TIMESTAMPTZ"
			case vibesql.TimestampTypeNoTZ:
				r.Coercion = "TIMESTAMP"
			}
		}
		if r != (DeclaredColumnRule{}) {
			if pos, exists := out.Idx.GetString(f.Path); exists {
				out.Rules[pos] = r
			} else {
				out.Idx.PutString(f.Path, uint32(len(out.Rules)))
				out.Paths = append(out.Paths, f.Path)
				out.Rules = append(out.Rules, r)
			}
		}
	}
	return out
}

// CheckDeclaredColumns verifies that source and declared column rules match exactly.
func CheckDeclaredColumns(source, declared []SchemaFieldView) error {
	want, have := CompileColumnRules(source), CompileColumnRules(declared)
	for i, path := range want.Paths {
		pos, ok := have.Idx.GetString(path)
		if !ok || have.Rules[pos] != want.Rules[i] {
			return fmt.Errorf("declared column %q differs from the source in DEFAULT, GENERATED, identity or type", strings.TrimPrefix(path, "/"))
		}
	}
	for _, path := range have.Paths {
		if !want.Idx.HasString(path) {
			return fmt.Errorf("declared column %q adds a DEFAULT, GENERATED, identity or type rule absent from the source", strings.TrimPrefix(path, "/"))
		}
	}
	return nil
}
