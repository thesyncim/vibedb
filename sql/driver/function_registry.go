package driver

import (
	"sync"
	"sync/atomic"

	ext "github.com/thesyncim/vibedb-ext"
	"github.com/thesyncim/vibedb-ext/plan"
	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/query"
	jit "github.com/thesyncim/vibeexpr"
	"github.com/thesyncim/vibeexpr/sqlfunc"
	"github.com/thesyncim/vibekit/bytemap"
)

// routineError is a SQLSTATE-annotated error for CREATE/DROP FUNCTION DDL.
type routineError struct {
	code string
	msg  string
}

func (e *routineError) Error() string    { return e.msg }
func (e *routineError) SQLState() string { return e.code }

type preparedFunctionDDL struct {
	call    *procedureCall
	doBlock *preparedDo
	source  string
	create  *sqlast.CreateFunctionStmt
	drop    *sqlast.DropFunctionStmt
}

type compiledPlan struct {
	name string
	fn   *plan.Program
}

const (
	planSlot         uint32 = 1 << 31
	functionSlotMask uint32 = planSlot - 1
)

type functionSnapshot struct {
	generation uint64
	hasGraph   bool
	index      *bytemap.Table[uint32] // lowercase name -> (planSlot | slot) or sql slot
	plans      []compiledPlan
	sql        []compiledSQLFunc
}

var nextFunctionGeneration atomic.Uint64

var emptyFunctionSnapshot = &functionSnapshot{}

func buildFunctionSnapshot(plans []compiledPlan, sql []compiledSQLFunc) *functionSnapshot {
	total := len(plans) + len(sql)
	if total == 0 {
		return emptyFunctionSnapshot
	}
	idx := bytemap.NewTable[uint32](total)
	for i := range sql {
		if sql[i].name != "" {
			idx.PutString(sql[i].name, uint32(i))
		}
	}
	var hasGraph bool
	for i := range plans {
		if plans[i].fn.GraphName() != "" {
			hasGraph = true
		}
		idx.PutString(plans[i].name, planSlot|uint32(i))
	}
	return &functionSnapshot{
		generation: nextFunctionGeneration.Add(1),
		index:      idx, hasGraph: hasGraph,
		plans: plans,
		sql:   sql,
	}
}

func (s *functionSnapshot) lookupEncoded(name string) (uint32, bool) {
	if s == nil || s.index == nil || len(name) == 0 {
		return 0, false
	}
	var fold foldBuffer
	return s.index.GetString(fold.lower(name))
}

func (s *functionSnapshot) findPlan(canon string) (int, *compiledPlan) {
	if s == nil || s.index == nil {
		return -1, nil
	}
	enc, ok := s.index.GetString(canon)
	if !ok || enc&planSlot == 0 {
		return -1, nil
	}
	slot := int(enc & functionSlotMask)
	return slot, &s.plans[slot]
}

// Readers hold immutable snapshots. DROP or REPLACE may publish a new
// snapshot while an old statement finishes using its verified nodes.
type functionRegistry struct {
	mu     sync.Mutex
	cache  *jit.CodeCache
	sqlReg *sqlfunc.Registry
	snap   atomic.Pointer[functionSnapshot]
}

func newFunctionRegistry() *functionRegistry {
	r := &functionRegistry{}
	r.snap.Store(emptyFunctionSnapshot)
	return r
}

func (r *functionRegistry) Count() int {
	if r == nil {
		return 0
	}
	s := r.snap.Load()
	return len(s.plans) + len(s.sql)
}

func (r *functionRegistry) HasFunc(name string) bool {
	if r == nil {
		return false
	}
	_, ok := r.snap.Load().lookupEncoded(name)
	return ok
}

func (r *functionRegistry) LookupCustomFunc(name string) (query.CustomFunc, bool) {
	if r == nil {
		return nil, false
	}
	return r.snap.Load().LookupCustomFunc(name)
}

// SnapshotFunctions pins a catalog generation by ordinary Go reachability.
// A replacement becomes visible on the next execution of a prepared query.
func (r *functionRegistry) SnapshotFunctions() query.CustomFuncProvider {
	if r == nil {
		return nil
	}
	return r.snap.Load()
}

func (s *functionSnapshot) LookupCustomFunc(name string) (query.CustomFunc, bool) {
	enc, ok := s.lookupEncoded(name)
	if !ok {
		return nil, false
	}
	slot := enc & functionSlotMask
	if enc&planSlot != 0 {
		return s.plans[slot].fn, true
	}
	return &s.sql[slot], true
}

func (r *functionRegistry) CloseAll() {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.snap.Store(emptyFunctionSnapshot)
	if r.cache != nil {
		_ = r.cache.Close()
		r.cache = nil
	}
}

func (c *conn) functionRegistry() *functionRegistry {
	if c.db != nil {
		return c.db.routines
	}
	if c.memory != nil {
		return c.memory.routines
	}
	return nil
}

func (r *functionRegistry) hasGraph() bool {
	return r != nil && r.snap.Load().hasGraph
}

// A generated expression is parsed only against visible functions. Key the
// runner by generation rather than count so drop/create and replacements
// invalidate cached decisions without retaining old compiled programs.
type functionGenerations struct{ routines, extensions uint64 }
type functionScope struct {
	snapshot   *functionSnapshot
	extensions *ext.Manager
}

func visibleFunctions(r *functionRegistry, m *ext.Manager) functionScope {
	s := emptyFunctionSnapshot
	if r != nil {
		s = r.snap.Load()
	}
	return functionScope{s, m}
}
func (s functionScope) generations() functionGenerations {
	return functionGenerations{s.snapshot.generation, s.extensions.Generation()}
}
func (s functionScope) resolver() func(string) bool {
	if s.snapshot.index == nil && s.extensions.Generation() == 0 {
		return nil
	}
	return s.has
}
func (s functionScope) has(name string) bool {
	if _, ok := s.snapshot.lookupEncoded(name); ok {
		return true
	}
	_, ok := s.extensions.LookupScalar(name)
	return ok
}
