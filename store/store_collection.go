package store

import (
	"errors"
	"slices"
	"strings"
	"sync"
	"unicode/utf8"
)

var (
	// ErrTableName reports an empty, invalid UTF-8, or NUL-bearing
	// table name.
	ErrTableName = errors.New(
		"vibedb: invalid table name",
	)
	// ErrTableExists reports duplicate table creation.
	ErrTableExists = errors.New(
		"vibedb: table already exists",
	)
)

// Name returns the immutable catalog name, or "" for a standalone table
// that no [Database] published.
func (c *Table) Name() string {
	if c == nil {
		return ""
	}
	return c.name
}

// TableInfo is a detached catalog summary. Its name is immutable owned
// text; it does not retain a table or snapshot graph.
type TableInfo struct {
	Name       string
	Documents  int
	Generation uint64
	Schema     bool
}

// Database is a concurrency-safe catalog of independent JSON tables.
// Its zero value is ready to use. DDL takes the catalog lock; holding a
// table handle removes that lock and name lookup from every data
// operation. Dropping a name does not invalidate handles or snapshots already
// acquired from that table.
type Database struct {
	mu          sync.RWMutex
	collections map[string]*Table
}

// CreateTable atomically publishes a new empty table. Its options
// are validated and frozen before catalog publication.
func (d *Database) CreateTable(
	name string,
	options Options,
) (*Table, error) {
	if d == nil || !validTableName(name) {
		return nil, ErrTableName
	}
	collection, err := New(options)
	if err != nil {
		return nil, err
	}
	collection.name = strings.Clone(name)
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.collections == nil {
		d.collections = make(map[string]*Table)
	}
	if _, exists := d.collections[name]; exists {
		return nil, ErrTableExists
	}
	d.collections[collection.name] = collection
	return collection, nil
}

// Table resolves name and reports whether it is currently cataloged.
func (d *Database) Table(name string) (*Table, bool) {
	if d == nil {
		return nil, false
	}
	d.mu.RLock()
	collection, ok := d.collections[name]
	d.mu.RUnlock()
	return collection, ok
}

// DropTable removes name from the catalog. Existing handles and
// snapshots remain valid and continue to own their table.
func (d *Database) DropTable(name string) bool {
	if d == nil {
		return false
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if _, ok := d.collections[name]; !ok {
		return false
	}
	delete(d.collections, name)
	return true
}

// AppendTables appends a name-ordered catalog snapshot to dst.
func (d *Database) AppendTables(
	dst []TableInfo,
) []TableInfo {
	if d == nil {
		return dst
	}
	d.mu.RLock()
	start := len(dst)
	for _, collection := range d.collections {
		state := collection.state.Load()
		info := TableInfo{
			Name:   collection.name,
			Schema: collection.options.Schema != nil,
		}
		if state != nil {
			info.Documents = state.Count
			info.Generation = state.Generation
		}
		dst = append(dst, info)
	}
	d.mu.RUnlock()
	slices.SortFunc(
		dst[start:],
		func(a, b TableInfo) int {
			return strings.Compare(a.Name, b.Name)
		},
	)
	return dst
}

func validTableName(name string) bool {
	return name != "" && utf8.ValidString(name) &&
		!strings.ContainsRune(name, 0)
}
