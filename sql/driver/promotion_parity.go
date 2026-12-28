//go:build !norepl

package driver

import (
	"fmt"
	"slices"
	"strings"

	"github.com/thesyncim/vibedb/internal/bytemap"
	vibesql "github.com/thesyncim/vibedb/sql"
)

// VerifyDeclaration refuses a cluster declaration whose row rules differ
// from the embedded table. The shard identity digest covers only column
// types, NOT NULL and trigger validators, so CHECK, FOREIGN KEY, DEFAULT,
// GENERATED and identity rules are compared here against what the gateway
// compiles from createTable. tables supplies the referenced parents.
func (t ImageTable) VerifyDeclaration(createTable string, tables map[string]ImageTable) error {
	m := t.meta
	if m == nil {
		return fmt.Errorf("%w: missing source table", ErrReplicatedShardStoreProfile)
	}
	compiled, err := CompileClusterTableConstraints(createTable)
	if err != nil {
		return err
	}
	var declared *tableMeta
	var fks []ClusterForeignKey
	if compiled != nil {
		declared, fks = compiled.meta, compiled.fks
	}
	if declared == nil {
		declared = &tableMeta{}
	}
	// A promotion installs physical pages unchanged. Reject a layout
	// change before creating any member, including for lazy empty tables.
	if m.Columnar != declared.Columnar {
		return fmt.Errorf("declared storage layout differs from the source")
	}
	for _, name := range m.CheckNames {
		if strings.HasPrefix(name, ReplicatedTriggerPrefix) {
			return fmt.Errorf("check constraint %q uses a reserved name", name)
		}
	}
	if !sameTrimmedMultiset(m.Checks, declared.Checks) {
		return fmt.Errorf("declared CHECK constraints differ from the source: have %q, source %q", declared.Checks, m.Checks)
	}
	if err = m.Schema.checkDeclaredColumns(declared.Schema); err != nil {
		return err
	}
	local := make([]string, 0, len(m.ForeignKeys))
	for _, fk := range m.ForeignKeys {
		local = append(local, foreignKeySignature(fk.Columns, fk.RefTable, fk.RefColumns, fk.OnDelete, fk.OnUpdate))
	}
	remote := make([]string, 0, len(fks))
	for _, fk := range fks {
		refs := make([]string, len(fk.RefColumns))
		for i, c := range fk.RefColumns {
			refs[i] = columnToPointer(c)
		}
		if len(refs) == 0 {
			parent, ok := tables[fk.RefTable]
			if !ok || parent.meta == nil {
				return fmt.Errorf("foreign key %q references %q outside the promoted tables", fk.Name, fk.RefTable)
			}
			refs = parent.meta.primaryKeyPointers()
		}
		remote = append(remote, foreignKeySignature(fk.Pointers, fk.RefTable, refs,
			referentialActionToMeta(fk.OnDelete), referentialActionToMeta(fk.OnUpdate)))
	}
	if !sameTrimmedMultiset(local, remote) {
		return fmt.Errorf("declared FOREIGN KEY constraints differ from the source")
	}
	// The cluster enforces a parent delete or update through the parent's
	// primary key. Any other referenced key needs a unique relation that
	// promotion does not carry yet.
	for _, fk := range m.ForeignKeys {
		parent, ok := tables[fk.RefTable]
		if !ok || parent.meta == nil {
			return fmt.Errorf("foreign key %q references %q outside the promoted tables", fk.Name, fk.RefTable)
		}
		if !slices.Equal(fk.RefColumns, parent.meta.primaryKeyPointers()) {
			return fmt.Errorf("foreign key %q must reference the primary key of %q", fk.Name, fk.RefTable)
		}
	}
	return nil
}

func columnToPointer(c string) string {
	if strings.HasPrefix(c, "/") {
		return c
	}
	return "/" + strings.ReplaceAll(strings.ReplaceAll(c, "~", "~0"), "/", "~1")
}

func foreignKeySignature(cols []string, table string, refs []string, onDelete, onUpdate string) string {
	return strings.Join(cols, "\x01") + "\x00" + table + "\x00" + strings.Join(refs, "\x01") + "\x00" + onDelete + "\x00" + onUpdate
}

// sameTrimmedMultiset compares SQL fragments without regard to order.
func sameTrimmedMultiset(a, b []string) bool {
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

type declaredColumnRule struct {
	defaultSQL, generated, identity, coercion string
	sequence                                  bool
}

type columnRuleTable struct {
	idx   bytemap.Table[uint32]
	paths []string
	rules []declaredColumnRule
}

func (s *schemaMeta) columnRules() columnRuleTable {
	var out columnRuleTable
	if s == nil {
		return out
	}
	out.idx.Reserve(len(s.Fields))
	out.paths = make([]string, 0, len(s.Fields))
	out.rules = make([]declaredColumnRule, 0, len(s.Fields))
	for _, f := range s.Fields {
		r := declaredColumnRule{defaultSQL: strings.TrimSpace(f.DefaultSQL), generated: strings.TrimSpace(f.GeneratedExpr),
			identity: f.Identity, sequence: f.IdentitySequence != ""}
		switch t := strings.TrimSpace(f.SQLType); {
		case eqFoldASCII(t, "JSON"):
			r.coercion = "JSON"
		case eqFoldASCII(t, "JSONB"):
			r.coercion = "JSONB"
		default:
			switch vibesql.ClassifyTimestampSQLType(f.SQLType) {
			case vibesql.TimestampTypeWithTZ:
				r.coercion = "TIMESTAMPTZ"
			case vibesql.TimestampTypeNoTZ:
				r.coercion = "TIMESTAMP"
			}
		}
		if r != (declaredColumnRule{}) {
			if pos, exists := out.idx.GetString(f.Path); exists {
				out.rules[pos] = r
			} else {
				out.idx.PutString(f.Path, uint32(len(out.rules)))
				out.paths = append(out.paths, f.Path)
				out.rules = append(out.rules, r)
			}
		}
	}
	return out
}

func (source *schemaMeta) checkDeclaredColumns(declared *schemaMeta) error {
	want, have := source.columnRules(), declared.columnRules()
	for i, path := range want.paths {
		pos, ok := have.idx.GetString(path)
		if !ok || have.rules[pos] != want.rules[i] {
			return fmt.Errorf("declared column %q differs from the source in DEFAULT, GENERATED, identity or type", strings.TrimPrefix(path, "/"))
		}
	}
	for _, path := range have.paths {
		if !want.idx.HasString(path) {
			return fmt.Errorf("declared column %q adds a DEFAULT, GENERATED, identity or type rule absent from the source", strings.TrimPrefix(path, "/"))
		}
	}
	return nil
}
