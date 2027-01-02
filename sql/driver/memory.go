package driver

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/pkg/dbjob"
	"github.com/thesyncim/vibedb/query"
)

// OpenMemory opens an isolated SQL database backed by the in-process table
// engine. The connector owns the catalog across idle connection eviction.
func OpenMemory() *sql.DB {
	db := sql.OpenDB(&memoryConnector{catalog: newTempCatalog()})
	db.SetMaxOpenConns(1)
	return db
}

// One physical connection may borrow the catalog at a time. Raising the
// pool limit must never create a second database or share mutable maps.
type memoryConnector struct {
	routines         *functionRegistry
	triggerFunctions *nameTable[string]
	procedures       procedureCatalog
	jobs             dbjob.Registry
	schemaJob        dbjob.Job
	refreshing       bool
	stopRefresh      atomic.Bool
	mu               sync.Mutex
	catalog          *tempCatalog
	fast             *MemoryFastExecutor
	active           bool
}

func (m *memoryConnector) Driver() driver.Driver { return Driver{} }
func (m *memoryConnector) Connect(ctx context.Context) (driver.Conn, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if m.catalog == nil {
		return nil, ErrDatabaseClosed
	}
	if m.active {
		return nil, errors.New("vibedb: memory databases require MaxOpenConns(1)")
	}
	c := m.newConn()
	m.active = true
	return c, nil
}
func (m *memoryConnector) Close() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.fast != nil {
		_ = m.fast.Close()
		m.fast = nil
	}
	m.routines.CloseAll()
	m.routines = nil
	m.catalog = nil
	return nil
}

func (m *memoryConnector) fastExec() *MemoryFastExecutor {
	if m.fast == nil {
		m.fast = NewMemoryFastExecutor(0)
	}
	return m.fast
}
func (m *memoryConnector) release() {
	m.mu.Lock()
	m.active = false
	m.mu.Unlock()
}

// Route by parsed statement kind. Never rewrite SQL text or fall through
// to the file catalog when a memory operation is unavailable.
func prepareMemoryStatement(src string, tree *sqlast.Statement) error {
	switch tree.Kind {
	case sqlast.KindCreateTable:
		tree.CreateTable.Temporary = true
	case sqlast.KindCreateFunction:
		if tree.CreateFunction.ReturnType != "TRIGGER" && tree.CreateFunction.Language != "plan" {
			return fmt.Errorf("vibedb: %s requires a file catalog", tree.Kind)
		}
	case sqlast.KindDropFunction:
	case sqlast.KindCreateTrigger, sqlast.KindDropTrigger:
	case sqlast.KindCreateProcedure, sqlast.KindDropProcedure, sqlast.KindCall:
	case sqlast.KindCreatePropertyGraph, sqlast.KindDropPropertyGraph, sqlast.KindDo:
	case sqlast.KindCreateExtension, sqlast.KindDropExtension, sqlast.KindCreateView, sqlast.KindDropView, sqlast.KindRefreshMaterializedView:
	case sqlast.KindCreateIndex:
		if err := tree.CreateIndex.CheckUnique(src); err != nil {
			return err
		}
		if tree.CreateIndex.Method != "" && tree.CreateIndex.Method != "btree" && tree.CreateIndex.Method != "tin" {
			return fmt.Errorf("vibedb: index method %q requires a file catalog", tree.CreateIndex.Method)
		}
	case sqlast.KindSelect, sqlast.KindDropTable, sqlast.KindAlterTable, sqlast.KindTruncate, sqlast.KindDropIndex,
		sqlast.KindCreateSequence, sqlast.KindAlterSequence, sqlast.KindDropSequence,
		sqlast.KindInsert, sqlast.KindUpdate, sqlast.KindDelete, sqlast.KindMerge,
		sqlast.KindSavepoint, sqlast.KindReleaseSavepoint, sqlast.KindRollbackToSavepoint,
		sqlast.KindSetConfig, sqlast.KindComment, sqlast.KindAnalyze:
	default:
		return fmt.Errorf("vibedb: %s requires a file catalog", tree.Kind)
	}
	return nil
}

type memoryTx struct{ catalog *tempCatalog }

func (t *memoryTx) Commit() error {
	if t.catalog == nil {
		return sql.ErrTxDone
	}
	t.catalog.commitTx()
	t.catalog = nil
	return nil
}
func (t *memoryTx) Rollback() error {
	if t.catalog == nil {
		return sql.ErrTxDone
	}
	t.catalog.rollbackTx()
	t.catalog = nil
	return nil
}

// NewMemorySession creates a single-consumer SQL session. Prepared.QueryInto
// reuses caller-owned cursor storage without database/sql's row adapters.
func NewMemorySession() *Session {
	m := &memoryConnector{catalog: newTempCatalog(), active: true}
	return &Session{conn: m.newConn(), state: SessionIdle}
}

func (m *memoryConnector) newConn() *conn {
	c := &conn{memory: m, temps: m.catalog, exec: query.Exec{Options: query.ExecOptions{Workers: driverQueryWorkers}}}
	if m.routines != nil {
		c.exec.Options.CustomFuncs = m.routines
	}
	c.exec.Options.Extensions = m.catalog.extensions
	c.sequences.Source = connSequences{c}
	c.exec.Options.Sequences = &c.sequences

	return c
}
