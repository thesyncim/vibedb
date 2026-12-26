package store

import (
	"errors"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"unicode/utf8"

	"github.com/thesyncim/vibedb/internal/bytemap"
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

type databaseTableEntry struct {
	name  string
	table *Table
}

type databaseTableDir struct {
	byName  *bytemap.Table[uint32]
	ordered []databaseTableEntry // sorted by name for lock-free AppendTables
}

func newDatabaseTableDir(ordered []databaseTableEntry) *databaseTableDir {
	byName := bytemap.NewTable[uint32](len(ordered))
	for i, entry := range ordered {
		byName.PutString(entry.name, uint32(i))
	}
	return &databaseTableDir{byName: byName, ordered: ordered}
}

// Database is a concurrency-safe catalog of independent JSON tables.
// Its zero value is ready to use. Reads are wait-free via an immutable RCU
// directory snapshot; DDL takes the catalog mutex and publishes a copy.
// Dropping a name does not invalidate handles or snapshots already acquired
// from that table.
type Database struct {
	mu  sync.Mutex
	dir atomic.Pointer[databaseTableDir]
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
	prev := d.dir.Load()
	if prev != nil {
		if prev.byName.HasString(name) {
			return nil, ErrTableExists
		}
	}
	size := 1
	if prev != nil {
		size += len(prev.ordered)
	}
	ordered := make([]databaseTableEntry, 0, size)
	if prev != nil {
		ordered = append(ordered, prev.ordered...)
	}
	ordered = append(ordered, databaseTableEntry{name: collection.name, table: collection})
	slices.SortFunc(ordered, func(a, b databaseTableEntry) int {
		return strings.Compare(a.name, b.name)
	})
	d.dir.Store(newDatabaseTableDir(ordered))
	return collection, nil
}

// Table resolves name and reports whether it is currently cataloged.
// It is wait-free and performs no writes to shared memory.
func (d *Database) Table(name string) (*Table, bool) {
	if d == nil {
		return nil, false
	}
	dir := d.dir.Load()
	if dir == nil {
		return nil, false
	}
	idx, ok := dir.byName.GetString(name)
	if !ok {
		return nil, false
	}
	return dir.ordered[idx].table, true
}

// DropTable removes name from the catalog. Existing handles and
// snapshots remain valid and continue to own their table.
func (d *Database) DropTable(name string) bool {
	if d == nil {
		return false
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	prev := d.dir.Load()
	if prev == nil {
		return false
	}
	if !prev.byName.HasString(name) {
		return false
	}
	size := len(prev.ordered) - 1
	if size == 0 {
		d.dir.Store(nil)
		return true
	}
	ordered := make([]databaseTableEntry, 0, size)
	for _, entry := range prev.ordered {
		if entry.name != name {
			ordered = append(ordered, entry)
		}
	}
	d.dir.Store(newDatabaseTableDir(ordered))
	return true
}

// AppendTables appends a name-ordered catalog snapshot to dst.
// It reads the published directory snapshot without taking a lock.
func (d *Database) AppendTables(
	dst []TableInfo,
) []TableInfo {
	if d == nil {
		return dst
	}
	dir := d.dir.Load()
	if dir == nil {
		return dst
	}
	for _, entry := range dir.ordered {
		collection := entry.table
		state := collection.state.Load()
		info := TableInfo{
			Name:   entry.name,
			Schema: collection.options.Schema != nil,
		}
		if state != nil {
			info.Documents = state.Count
			info.Generation = state.Generation
		}
		dst = append(dst, info)
	}
	return dst
}

func validTableName(name string) bool {
	return name != "" && utf8.ValidString(name) &&
		!strings.ContainsRune(name, 0)
}
