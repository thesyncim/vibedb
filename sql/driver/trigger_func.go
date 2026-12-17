package driver

import (
	"encoding/json"
	"errors"
	"maps"
	"os"
	"path/filepath"
	"strings"

	"github.com/thesyncim/vibedb/internal/sqlfunc"
)

type triggerFunctionFile struct {
	Version   int
	Functions map[string]string
}

// The caller holds the database catalog lock or owns the memory connection.
func (c *conn) triggerFunctionCatalog() (*map[string]string, string, error) {
	if c.memory != nil {
		return &c.memory.triggerFunctions, "", nil
	}
	d := c.db
	if d.dataDir == "" {
		return &d.triggerFunctions, "", nil
	}
	path := filepath.Join(d.dataDir, "trigger_functions.json")
	if d.triggerFunctions == nil {
		raw, err := os.ReadFile(path)
		switch {
		case errors.Is(err, os.ErrNotExist):
			d.triggerFunctions = make(map[string]string)
		case err != nil:
			return nil, "", err
		default:
			var doc triggerFunctionFile
			if err := json.Unmarshal(raw, &doc); err != nil {
				return nil, "", err
			}
			if doc.Version != 1 || doc.Functions == nil {
				return nil, "", errors.New("invalid trigger function catalog")
			}
			d.triggerFunctions = doc.Functions
		}
	}
	return &d.triggerFunctions, path, nil
}

// Resolve at CREATE TRIGGER time only. Row validation uses the immutable
// predicate bound to the table, with no function registry lookup.
func (c *conn) lookupTriggerFunction(name string) (*sqlfunc.Trigger, error) {
	catalog, _, err := c.triggerFunctionCatalog()
	if err != nil {
		return nil, err
	}
	body, ok := (*catalog)[name]
	if !ok {
		return nil, &wasmFuncError{"42883", "trigger function does not exist: " + name}
	}
	return sqlfunc.CompileTrigger(body)
}

// Trigger functions share CREATE/DROP FUNCTION syntax but never enter the
// scalar registry. A bound trigger owns its predicate until explicitly dropped.
func (c *conn) changeTriggerFunctionLocked(stmt *preparedWASMFuncDDL) (bool, error) {
	var name, schema string
	if f := stmt.create; f != nil {
		name, schema = f.Name, f.Schema
	} else {
		name, schema = stmt.drop.Name, stmt.drop.Schema
	}
	if schema != "" && !strings.EqualFold(schema, "public") {
		if c.memory != nil || stmt.create != nil && stmt.create.ReturnType == "TRIGGER" {
			return true, &wasmFuncError{"3F000", "trigger functions require the public schema"}
		}
		return false, nil
	}
	catalog, path, err := c.triggerFunctionCatalog()
	if err != nil {
		return true, err
	}
	current := *catalog
	_, exists := current[name]
	if f := stmt.create; f != nil {
		if f.ReturnType != "TRIGGER" {
			if exists {
				return true, &wasmFuncError{"42723", "trigger function already exists: " + name}
			}
			return false, nil
		}
		if exists && !f.OrReplace || c.db != nil && c.db.wasmFuncs.HasFunc(name) {
			return true, &wasmFuncError{"42723", "function already exists: " + name}
		}
		if _, err := sqlfunc.CompileTrigger(f.Source); err != nil {
			return true, &wasmFuncError{"0A000", err.Error()}
		}
	} else if !exists || stmt.drop.HasArity && stmt.drop.Arity != 0 {
		if !exists && c.memory == nil {
			return false, nil
		}
		if stmt.drop.IfExists {
			return true, nil
		}
		return true, &wasmFuncError{"42883", "trigger function does not exist: " + name}
	}
	if c.hasTriggerFunctionLocked(name) {
		return true, &wasmFuncError{"2BP01", "drop dependent triggers before changing function " + name}
	}
	next := current
	if path != "" {
		next = maps.Clone(current)
	}
	if f := stmt.create; f != nil {
		if next == nil {
			next = make(map[string]string)
		}
		next[strings.Clone(name)] = strings.Clone(f.Source)
	} else {
		delete(next, name)
	}
	if path != "" {
		data, err := json.Marshal(triggerFunctionFile{Version: 1, Functions: next})
		if err != nil {
			return true, err
		}
		// Invalidate snapshot readers even if directory sync fails after rename.
		c.db.advanceLayoutEpochLocked()
		if err := atomicWriteFile(path, data, c.db.directorySync); err != nil {
			// A directory sync may fail after rename. Reload before the next DDL.
			*catalog = nil
			return true, err
		}
	}
	*catalog = next
	return true, nil
}
