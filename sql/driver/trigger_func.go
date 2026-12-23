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
		return nil, missingTriggerFunction(name)
	}
	return sqlfunc.CompileTrigger(body)
}

func eqPublicASCII(s string) bool {
	const want = "public"
	if len(s) != len(want) {
		return false
	}
	for i := 0; i < len(want); i++ {
		c := s[i]
		if c >= 'A' && c <= 'Z' {
			c += 'a' - 'A'
		}
		if c != want[i] {
			return false
		}
	}
	return true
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
	if schema != "" && !eqPublicASCII(schema) {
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
	old := current[name]
	if f := stmt.create; f != nil {
		if f.ReturnType != "TRIGGER" {
			if old != "" {
				return true, &wasmFuncError{"42723", "trigger function already exists: " + name}
			}
			return false, nil
		}
		if c.db != nil && c.db.wasmFuncs.HasFunc(name) {
			return true, &wasmFuncError{"42723", "function already exists: " + name}
		}
	} else if old == "" && c.memory == nil {
		return false, nil
	}
	body, changed, err := ChangeTriggerFunction(stmt.create, stmt.drop, old, func(name string) (bool, error) {
		return c.hasTriggerFunctionLocked(name), nil
	})
	if err != nil || !changed {
		return true, err
	}
	next := current
	if path != "" {
		next = maps.Clone(current)
	}
	if body != "" {
		if next == nil {
			next = make(map[string]string)
		}
		next[strings.Clone(name)] = body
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
