package shardservice

import (
	"context"
	"strings"

	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibejson/x/byteview"
)

// Bounds for the per-connection prepared-statement cache. A served
// connection executes its application's small statement set repeatedly; 16
// entries cover interleaved point reads and writes while keeping retained
// SQL text bounded. Longer texts bypass the cache instead of pinning
// unbounded request bytes.
const (
	shardStmtCacheMax    = 16
	shardStmtCacheMaxSQL = 4096
)

// shardStmtKey identifies one cacheable preparation: the exact SQL text, the
// wire parameter-type signature (nil and empty are the same empty signature),
// and the partial-aggregate lowering mode, which produces a different plan
// from the same text.
type shardStmtKey struct {
	sql     string
	params  string
	partial bool
}

func shardStmtCacheKey(
	sqlText string,
	parameterTypes []sqldriver.ParamType,
	partialAggregate bool,
	scratch []byte,
) (shardStmtKey, bool) {
	if len(sqlText) == 0 || len(sqlText) > shardStmtCacheMaxSQL ||
		len(parameterTypes) > maxParams {
		return shardStmtKey{}, false
	}
	var signature string
	if len(parameterTypes) != 0 {
		types := scratch[:0]
		if cap(types) < len(parameterTypes) {
			types = make([]byte, len(parameterTypes))
		} else {
			types = types[:len(parameterTypes)]
		}
		for index, parameterType := range parameterTypes {
			types[index] = byte(parameterType)
		}
		signature = byteview.String(types)
	}
	return shardStmtKey{sql: sqlText, params: signature, partial: partialAggregate}, true
}

// cachedStmt is one cache entry: the borrowed preparation plus the wire
// columns built once for it. Column names are constants of the lowered plan,
// so cloning them per response is pure recomputation.
type cachedStmt struct {
	prep    *sqldriver.Prepared
	columns []Column
}

func noopStmtRelease() {}

// prepareCached returns a prepared statement for one request, reusing the
// connection's cached preparation when the SQL text, parameter types, and
// lowering mode match and the catalog/layout generation the cached plan was
// lowered against still governs execution. Columns are the entry's cached
// wire columns (nil unless the statement returns rows); they borrow the
// entry's lifetime and must not be retained past the request.
//
// The returned release must run when the request finishes: it is a no-op for
// a cache hit and closes a freshly prepared statement that could not be
// cached. A borrowed hit must never be closed by the caller; every cached
// statement dies with the session at connection teardown.
func (c *shardConn) prepareCached(
	ctx context.Context,
	sqlText string,
	parameterTypes []sqldriver.ParamType,
	partialAggregate bool,
) (*sqldriver.Prepared, []Column, func(), error) {
	// A served connection is driven by one loop goroutine, so the cache
	// needs no lock; entries live until session teardown closes them.
	var key shardStmtKey
	var cacheable bool
	if len(parameterTypes) == 0 {
		if len(sqlText) > 0 && len(sqlText) <= shardStmtCacheMaxSQL {
			key = shardStmtKey{sql: sqlText, partial: partialAggregate}
			cacheable = true
		}
	} else {
		var sigScratch [64]byte
		key, cacheable = shardStmtCacheKey(sqlText, parameterTypes, partialAggregate, sigScratch[:0])
	}
	if cacheable {
		if entry, hit := c.stmtCache[key]; hit {
			if entry.prep.LayoutCurrent() {
				return entry.prep, entry.columns, noopStmtRelease, nil
			}
			// A generation boundary retired this entry. Drop it before a
			// fresh preparation replaces the slot below.
			c.evictStmt(key)
		}
	}
	prep, err := prepareShardSQL(ctx, c.sess, sqlText, parameterTypes, partialAggregate)
	if err != nil {
		return nil, nil, nil, err
	}
	if cacheable && prep.LayoutCurrent() {
		entry := c.storeStmt(key, prep)
		return entry.prep, entry.columns, noopStmtRelease, nil
	}
	return prep, nil, func() { _ = prep.Close() }, nil
}

// storeStmt inserts a preparation, evicting the oldest entry when the cache
// is full. A replaced entry is closed so its compiler arenas are released;
// entries otherwise live until session teardown closes them.
func (c *shardConn) storeStmt(key shardStmtKey, prep *sqldriver.Prepared) *cachedStmt {
	// Clone key strings into a fresh struct on cache miss: key.params may alias
	// the caller's stack scratch and key.sql may alias the decoded request frame.
	// Constructing a new shardStmtKey (rather than mutating the parameter in
	// place) lets Go's escape analysis prove that the caller's key and stack
	// scratch do not escape.
	owned := shardStmtKey{
		sql:     strings.Clone(key.sql),
		params:  strings.Clone(key.params),
		partial: key.partial,
	}
	entry := &cachedStmt{prep: prep}
	if prep.ReturnsRows() {
		entry.columns = responseColumns(prep)
	}
	if c.stmtCache == nil {
		c.stmtCache = make(map[shardStmtKey]*cachedStmt, shardStmtCacheMax)
	}
	if _, exists := c.stmtCache[owned]; !exists {
		for len(c.stmtOrder) >= shardStmtCacheMax {
			c.evictStmt(c.stmtOrder[0])
		}
		c.stmtOrder = append(c.stmtOrder, owned)
	} else if old := c.stmtCache[owned]; old.prep != prep {
		_ = old.prep.Close()
	}
	c.stmtCache[owned] = entry
	return entry
}

func (c *shardConn) evictStmt(key shardStmtKey) {
	entry, ok := c.stmtCache[key]
	if !ok {
		return
	}
	delete(c.stmtCache, key)
	_ = entry.prep.Close()
	for index, queued := range c.stmtOrder {
		if queued == key {
			c.stmtOrder = append(c.stmtOrder[:index], c.stmtOrder[index+1:]...)
			break
		}
	}
}
