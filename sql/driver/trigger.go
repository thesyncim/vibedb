package driver

import (
	"context"
	"database/sql/driver"
	"errors"
	"fmt"
	"slices"
	"strings"

	ast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibejson"
)

// Each immutable binding carries the resolved predicate so recovery and
// validation never depend on an external function registry or its lifetime.
type triggerMeta = TriggerInfo

var errTriggerDependency = &wasmFuncError{"2BP01", "drop dependent triggers before altering the table"}

func (c *conn) hasTriggerFunctionLocked(name string) bool {
	matches := func(m *tableMeta) bool {
		for _, tr := range m.Triggers {
			if tr.Function == name {
				return true
			}
		}
		return false
	}
	if c.temps != nil {
		for _, t := range c.temps.tables {
			if matches(t.meta) {
				return true
			}
		}
	}
	if c.memory == nil {
		for _, t := range c.db.tables {
			if matches(t.meta) {
				return true
			}
		}
	}
	return false
}

func (c *conn) changeTrigger(ctx context.Context, s *ast.Statement) (driver.Result, error) {
	if err := c.requireDirectWriteAllowed(); err != nil {
		return nil, err
	}
	if c.inActiveTx() {
		return nil, ErrDDLInTransaction
	}
	var tableName, name string
	create := s.CreateTrigger
	if create != nil {
		tableName, name = create.Table, create.Name
	} else {
		tableName, name = s.DropTrigger.Table, s.DropTrigger.Name
	}
	var meta *tableMeta
	d := c.db
	// A temporary table, which shadows a durable one of the same name,
	// keeps its triggers in the session, as a memory session keeps all.
	temporary := c.memory != nil
	if t := c.lookupTempTable(tableName); t != nil {
		temporary = true
		if t.materialization == nil {
			meta = t.meta
		}
	}
	if temporary {
		if c.memory == nil {
			// The function catalog of a file session loads under the
			// database lock.
			if err := lockContext(ctx, &d.mu); err != nil {
				return nil, err
			}
			defer d.mu.Unlock()
			if d.closed {
				return nil, driver.ErrBadConn
			}
		}
	} else {
		if err := lockContext(ctx, &d.mu); err != nil {
			return nil, err
		}
		defer d.mu.Unlock()
		if d.closed {
			return nil, driver.ErrBadConn
		}
		if err := d.settleCatalogLocked(); err != nil {
			return nil, err
		}
		if t := d.tables[tableName]; t != nil && !t.meta.isMaterializedView() {
			meta = t.meta
		}
	}
	if meta == nil {
		return nil, fmt.Errorf("%w: %q", ErrTableNotFound, tableName)
	}
	prev := meta.Triggers
	pos, found := slices.BinarySearchFunc(prev, name, func(t triggerMeta, n string) int { return strings.Compare(t.Name, n) })
	var next []triggerMeta
	if create == nil {
		if !found {
			if s.DropTrigger.IfExists {
				return result{}, nil
			}
			return nil, &wasmFuncError{"42704", "trigger does not exist: " + name}
		}
		next = slices.Delete(slices.Clone(prev), pos, pos+1)
	} else {
		if found && !create.Replace {
			return nil, &wasmFuncError{"42710", "trigger already exists: " + name}
		}
		if !found && len(prev) >= maxTableTriggers {
			return nil, &wasmFuncError{"54000", "too many triggers on table"}
		}
		if meta.Schema == nil || meta.Columnar {
			return nil, &wasmFuncError{"0A000", "trigger requires a declared row table"}
		}
		fn, err := c.lookupTriggerFunction(create.Function)
		if err != nil {
			return nil, err
		}
		for _, col := range fn.Columns {
			matched := false
			for _, f := range meta.Schema.Fields {
				if field, ok := unescapeTopLevelPointerKey(f.Path); ok && field == col {
					if f.GeneratedExpr != "" {
						return nil, &wasmFuncError{"0A000", "BEFORE trigger cannot read a generated column"}
					}
					matched = true
					break
				}
			}
			if !matched {
				return nil, &wasmFuncError{"42703", "NEW has no column " + col}
			}
		}
		tr, err := BindRowTrigger(create, fn, meta.PrimaryKey, meta.PrimaryKeys, hasGeneratedColumns(meta))
		if err != nil {
			return nil, err
		}
		if found {
			next = slices.Clone(prev)
			next[pos] = tr
		} else {
			next = make([]triggerMeta, len(prev)+1)
			copy(next, prev[:pos])
			next[pos] = tr
			copy(next[pos+1:], prev[pos:])
		}
		if err := (&tableMeta{Schema: meta.Schema, PrimaryKey: meta.PrimaryKey, PrimaryKeys: meta.PrimaryKeys, Triggers: next}).validateRules(); err != nil {
			return nil, err
		}
	}
	if temporary {
		meta.Triggers = next
		meta.invalidateCompiledConstraints()
		c.temps.epoch++
		return result{}, nil
	}
	// Install a new descriptor instead of modifying a transaction's pinned
	// schema. Publish the layout epoch even on an uncertain post-rename sync.
	// Commit compares the table identity, not just its schema revision.
	// Give the new incarnation its own conflict clock. Existing writers
	// must retry before they can publish a row checked under the old rules.
	old := d.tables[tableName]
	replacement := cloneShadowTable(old)
	replacement.file, replacement.collection = old.file, old.collection
	replacement.meta.Triggers = next
	d.catalog.Tables[tableName] = replacement.meta
	published, err := d.persistCatalogLocked()
	if !published {
		d.catalog.Tables[tableName] = meta
		return nil, err
	}
	replacement.schemaRev = d.nextTableSchemaRevLocked()
	d.tables[tableName] = replacement
	d.advanceLayoutEpochLocked()
	if err != nil {
		return nil, err
	}
	return result{}, nil
}

func triggerQuery(predicate string) string { return "SELECT * FROM _check WHERE (" + predicate + ")" }

const maxTableTriggers = 128

func appendTriggers(w vibejson.TrustedAppender, triggers []triggerMeta) vibejson.TrustedAppender {
	w = w.RawUnchecked(`,"triggers":[`)
	for i, t := range triggers {
		if i > 0 {
			w = w.RawByteUnchecked(',')
		}
		w = w.RawByteUnchecked('[').String(t.Name).RawByteUnchecked(',').String(t.Function).RawByteUnchecked(',').String(t.Predicate).RawByteUnchecked(',').String(t.Message)
		if t.special() {
			w = w.RawByteUnchecked(',').String(t.options())
		}
		w = w.RawByteUnchecked(']')
	}
	return w.RawByteUnchecked(']')
}

func decodeTriggers(c *vibejson.DecodeCursor, dst *[]triggerMeta) error {
	invalid := errors.New("vibedb: invalid SQL catalog trigger binding")
	if err := c.BeginArray("triggers"); err != nil {
		return err
	}
	for {
		ok, err := c.NextElement(len(*dst) == 0)
		if err != nil || !ok {
			return err
		}
		if len(*dst) >= maxTableTriggers {
			return invalid
		}
		if err := c.BeginArray("trigger binding"); err != nil {
			return err
		}
		var t triggerMeta
		for i, v := range [...]*string{&t.Name, &t.Function, &t.Predicate, &t.Message} {
			ok, err := c.NextElement(i == 0)
			if err != nil || !ok {
				return invalid
			}
			if err := decodeBoundedCatalogString(c, v, maxCatalogBytes, "trigger field"); err != nil {
				return err
			}
		}
		if extra, err := c.NextElement(false); err != nil {
			return invalid
		} else if extra {
			var opts string
			if decodeBoundedCatalogString(c, &opts, maxCatalogBytes, "trigger options") != nil || !t.readOptions(opts) {
				return invalid
			}
			if extra, err = c.NextElement(false); err != nil || extra {
				return invalid
			}
		}
		if _, err := validateTriggerFields(t); err != nil {
			return invalid
		}
		if t.Name == "" || t.Function == "" || len(*dst) > 0 && (*dst)[len(*dst)-1].Name >= t.Name {
			return invalid
		}
		*dst = append(*dst, t)
	}
}

// Legacy zero masks denote INSERT OR UPDATE only.
func hasDeleteTriggers(m *tableMeta) bool {
	if m != nil {
		for i := range m.Triggers {
			if m.Triggers[i].Events&uint8(ast.TriggerDelete) != 0 {
				return true
			}
		}
	}
	return false
}
