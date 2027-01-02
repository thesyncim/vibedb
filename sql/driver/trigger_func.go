package driver

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"

	"github.com/thesyncim/vibeexpr/sqlfunc"
)

type triggerFunctionFile struct {
	Version   int
	Functions map[string]string
}

// Materialize the JSON object only for persistence or export.
func newTriggerFunctionFile(src *nameTable[string]) triggerFunctionFile {
	doc := triggerFunctionFile{Version: 1, Functions: make(map[string]string, src.len())}
	for name, body := range src.all {
		doc.Functions[name] = body
	}
	return doc
}

// The caller holds the database catalog lock or owns the memory connection.
func (c *conn) triggerFunctionCatalog() (*nameTable[string], string, error) {
	if c.memory != nil {
		return c.memory.triggerFunctions, "", nil
	}
	d := c.db
	if d.dataDir == "" {
		return d.triggerFunctions, "", nil
	}
	path := filepath.Join(d.dataDir, "trigger_functions.json")
	if d.triggerFunctions == nil {
		raw, err := os.ReadFile(path)
		switch {
		case errors.Is(err, os.ErrNotExist):
			d.triggerFunctions = newNameTable[string](0)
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
			functions := newNameTable[string](len(doc.Functions))
			for name, body := range doc.Functions {
				functions.set(name, body)
			}
			d.triggerFunctions = functions
		}
	}
	return d.triggerFunctions, path, nil
}

// Resolve at CREATE TRIGGER time only. Row validation uses the immutable
// predicate bound to the table, with no function registry lookup.
func (c *conn) lookupTriggerFunction(name string) (*sqlfunc.Trigger, error) {
	catalog, _, err := c.triggerFunctionCatalog()
	if err != nil {
		return nil, err
	}
	body, ok := catalog.find(name)
	if !ok {
		return nil, missingTriggerFunction(name)
	}
	return sqlfunc.CompileTrigger(body)
}

func eqPublicASCII(s string) bool { return eqFoldASCII(s, "public") }

// Trigger functions share CREATE/DROP FUNCTION syntax but never enter the
// scalar registry. A bound trigger owns its predicate until explicitly dropped.
func (c *conn) changeTriggerFunctionLocked(stmt *preparedFunctionDDL) (bool, error) {
	var name, schema string
	if f := stmt.create; f != nil {
		name, schema = f.Name, f.Schema
	} else {
		name, schema = stmt.drop.Name, stmt.drop.Schema
	}
	if schema != "" && !eqPublicASCII(schema) {
		if c.memory != nil || stmt.create != nil && stmt.create.ReturnType == "TRIGGER" {
			return true, &routineError{"3F000", "trigger functions require the public schema"}
		}
		return false, nil
	}
	catalog, path, err := c.triggerFunctionCatalog()
	if err != nil {
		return true, err
	}
	old := catalog.get(name)
	if f := stmt.create; f != nil {
		if f.ReturnType != "TRIGGER" {
			if old != "" {
				return true, &routineError{"42723", "trigger function already exists: " + name}
			}
			return false, nil
		}
		if c.functionRegistry().HasFunc(name) {
			return true, &routineError{"42723", "function already exists: " + name}
		}
	} else if old == "" && (c.memory == nil || c.functionRegistry().HasFunc(name)) {
		return false, nil
	}
	body, changed, err := ChangeTriggerFunction(stmt.create, stmt.drop, old, func(name string) (bool, error) {
		return c.hasTriggerFunctionLocked(name), nil
	})
	if err != nil || !changed {
		return true, err
	}
	if path != "" {
		doc := newTriggerFunctionFile(catalog)
		if body == "" {
			delete(doc.Functions, name)
		} else {
			doc.Functions[name] = body
		}
		data, err := json.Marshal(doc)
		if err != nil {
			return true, err
		}
		// Invalidate snapshot readers even if directory sync fails after rename.
		c.db.advanceLayoutEpochLocked()
		if err := atomicWriteFile(path, data, c.db.directorySync); err != nil {
			// A directory sync may fail after rename. Reload before the next DDL.
			c.db.triggerFunctions = nil
			return true, err
		}
	}
	if body == "" {
		catalog.remove(name)
	} else {
		if catalog == nil {
			catalog = newNameTable[string](1)
			if c.memory != nil {
				c.memory.triggerFunctions = catalog
			} else {
				c.db.triggerFunctions = catalog
			}
		}
		catalog.set(strings.Clone(name), body)
	}
	return true, nil
}
