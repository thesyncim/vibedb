package driver

import (
	"bytes"
	"context"
	"crypto/sha256"
	sqldriver "database/sql/driver"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson"
	jsondoc "github.com/thesyncim/vibejson/document"
	"github.com/thesyncim/vibejson/x/byteview"
	"github.com/thesyncim/vibekit/bytemap"
)

// ErrExclusionViolation reports that an INSERT or UPDATE conflicts with an
// existing row under a declared EXCLUDE USING gist constraint (PostgreSQL
// SQLSTATE 23P01: exclusion_violation).
var ErrExclusionViolation = &exclusionViolationSentinel{}

type exclusionViolationSentinel struct{}

func (*exclusionViolationSentinel) Error() string    { return "vibedb: exclusion constraint violated" }
func (*exclusionViolationSentinel) SQLState() string { return "23P01" }

func atomicWriteFile(path string, data []byte, syncDirFn func(string) error) error {
	dir := filepath.Dir(path)
	tmp, err := os.CreateTemp(dir, "."+filepath.Base(path)+".tmp-*")
	if err != nil {
		return err
	}
	tmpPath := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()
	if err := tmp.Chmod(0o600); err != nil {
		_ = tmp.Close()
		return err
	}
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpPath, path); err != nil {
		return err
	}
	cleanup = false
	if syncDirFn != nil {
		if err := syncDirFn(dir); err != nil {
			return err
		}
	}
	return nil
}

func unwrapScalarCast(e *sqlast.ScalarExpr) *sqlast.ScalarExpr {
	for e != nil && e.Kind == sqlast.ScalarCast {
		e = e.Left
	}
	return e
}

func bindStringArg(constText string, ordinal int, args []any) ([]byte, bool) {
	if ordinal < 0 {
		return byteview.Bytes(constText), true
	}
	if ordinal >= len(args) {
		return nil, false
	}
	switch v := args[ordinal].(type) {
	case string:
		return byteview.Bytes(v), true
	case []byte:
		return v, true
	case vibejson.RawValue:
		return v.Bytes(), true
	default:
		return nil, false
	}
}

func (c *conn) effectiveTrgmSimilarityThreshold() (float32, bool) {
	if local := c.txLocalSettings(); local != nil && local.hasTrgmSimThreshold {
		return local.trgmSimThreshold, true
	}
	if c.sidecars != nil && c.sidecars.hasTrgmSimThreshold {
		return c.sidecars.trgmSimThreshold, true
	}
	return 0.3, false
}

func (c *conn) applyTrgmExecOptions() {
	if th, set := c.effectiveTrgmSimilarityThreshold(); set {
		c.exec.Options.TrgmSimilarityThreshold = th
		c.exec.Options.TrgmSimilarityThresholdSet = true
	} else {
		c.exec.Options.TrgmSimilarityThreshold = 0
		c.exec.Options.TrgmSimilarityThresholdSet = false
	}
}

func sidecarFileBase(prefix, tableName, indexName string) string {
	h := sha256.Sum256([]byte(tableName + "\x00" + indexName))
	return prefix + "_" + hex.EncodeToString(h[:12])
}

// extractJSONStringBytes extracts a JSON string value at colPtr into dst[:0],
// decoding JSON escapes only when needed (0 allocs/op on unescaped strings).
func extractJSONStringBytes(colPtr vibejson.CompiledPointer, doc []byte, dst []byte) ([]byte, bool, error) {
	val, found, err := colPtr.GetRaw(doc)
	if err != nil || !found || val.IsNull() {
		return dst[:0], false, err
	}
	if val.Kind() != jsondoc.String {
		return dst[:0], false, nil
	}
	raw := val.Bytes()
	if len(raw) >= 2 && raw[0] == '"' && raw[len(raw)-1] == '"' {
		inner := raw[1 : len(raw)-1]
		if bytes.IndexByte(inner, '\\') < 0 {
			return append(dst[:0], inner...), true, nil
		}
	}
	var decoded string
	if err := json.Unmarshal(raw, &decoded); err != nil {
		return dst[:0], false, err
	}
	return append(dst[:0], decoded...), true, nil
}

// materializeSidecarKeysToSegment resolves a slice of sidecar docIDs against snap
// into c.pointDocs (reusing c.pointRaw) at 0 allocs/op warm, returning a
// query.Source ready for s.query.RunInto.
func (c *conn) materializeSidecarKeysToSegment(ctx context.Context, t *table, snap *durable.Snapshot, docIDs []uint64, keyAt func(uint64) []byte) (query.Source, error) {
	if len(docIDs) == 0 {
		return query.FromSnapshot(store.Snapshot{}), nil
	}
	c.pointDocs.Reset()
	document := c.pointRaw[:0]
	for i, docID := range docIDs {
		if i&31 == 0 {
			if err := contextCheckpoint(ctx); err != nil {
				c.pointRaw = document
				c.pointDocs.Reset()
				return query.Source{}, err
			}
		}
		key := keyAt(docID)
		if len(key) == 0 {
			continue
		}
		var found bool
		var err error
		document, found, err = t.snapshotAppendRaw(snap, document[:0], key)
		if err != nil {
			c.pointRaw = document
			c.pointDocs.Reset()
			return query.Source{}, err
		}
		if !found {
			continue
		}
		if _, err := c.pointDocs.Append(document); err != nil {
			c.pointRaw = document
			c.pointDocs.Reset()
			return query.Source{}, err
		}
	}
	c.pointRaw = document
	return query.FromSegment(&c.pointDocs), nil
}

func (c *conn) materializeDocIDsToSegment(
	ctx context.Context,
	t *table,
	snap *durable.Snapshot,
	docIDToKey []string,
	docIDs []uint64,
) (query.Source, error) {
	return c.materializeSidecarKeysToSegment(ctx, t, snap, docIDs, func(docID uint64) []byte {
		if docID == 0 || docID >= uint64(len(docIDToKey)) {
			return nil
		}
		return byteview.Bytes(docIDToKey[docID])
	})
}

func (c *conn) materializeDocIDSlabToSegment(
	ctx context.Context,
	t *table,
	snap *durable.Snapshot,
	docIDToKey *bytemap.OrderedSlab,
	docIDDead []uint64,
	docIDs []uint64,
) (query.Source, error) {
	return c.materializeSidecarKeysToSegment(ctx, t, snap, docIDs, func(docID uint64) []byte {
		return docIDSlabKey(docIDToKey, docIDDead, docID)
	})
}

// decodeJSONObjectKey extracts an object member's unescaped key bytes using
// scratch only when the raw JSON key contains escapes.
func decodeJSONObjectKey(key vibejson.RawValue, scratch []byte) ([]byte, []byte, error) {
	if raw, clean := key.StringBytes(); clean {
		return raw, scratch, nil
	}
	next, _, err := key.AppendText(scratch[:0])
	if err != nil {
		return nil, scratch, err
	}
	return next, next, nil
}

// execCommonSetConfig handles PostgreSQL session SET/RESET parameters that do
// not depend on build-tagged HNSW state.
func execCommonSetConfig(stmt *sqlast.SetConfigStmt, lowerName string) (sqldriver.Result, error) {
	switch lowerName {
	case "client_encoding":
		if !stmt.Reset {
			v := strings.TrimSpace(stmt.Value)
			if v != "" && !eqFoldASCII(v, "UTF8") && !eqFoldASCII(v, "UTF-8") && !eqFoldASCII(v, "UNICODE") && !eqFoldASCII(v, "DEFAULT") {
				return nil, fmt.Errorf("vibedb: unsupported client_encoding %q (expected UTF8)", stmt.Value)
			}
		}
		return result{}, nil
	case "standard_conforming_strings":
		if !stmt.Reset {
			v := strings.TrimSpace(stmt.Value)
			if v != "" && !eqFoldASCII(v, "on") && !eqFoldASCII(v, "true") && v != "1" && !eqFoldASCII(v, "yes") && !eqFoldASCII(v, "default") {
				return nil, fmt.Errorf("vibedb: standard_conforming_strings must be on (got %q)", stmt.Value)
			}
		}
		return result{}, nil
	case "search_path":
		if !stmt.Reset {
			for _, part := range strings.Split(stmt.Value, ",") {
				p := strings.Trim(strings.TrimSpace(part), `"`)
				if p == "" || eqFoldASCII(p, "public") || eqFoldASCII(p, "pg_catalog") || eqFoldASCII(p, "$user") || eqFoldASCII(p, "default") {
					continue
				}
				return nil, fmt.Errorf("vibedb: unsupported search_path schema %q", p)
			}
		}
		return result{}, nil
	case "pg_trgm.word_similarity_threshold",
		"ivfflat.probes",
		"statement_timeout",
		"lock_timeout",
		"idle_in_transaction_session_timeout",
		"idle_session_timeout",
		"check_function_bodies",
		"xmloption",
		"client_min_messages",
		"row_security",
		"default_tablespace",
		"default_table_access_method",
		"default_transaction_isolation",
		"default_transaction_read_only",
		"application_name",
		"bytea_output",
		"datestyle",
		"extra_float_digits",
		"intervalstyle",
		"synchronous_commit",
		"timezone",
		"transaction_timeout",
		"all":
		return result{}, nil
	default:
		return nil, fmt.Errorf("vibedb: unrecognized configuration parameter %q", stmt.Name)
	}
}

func sidecarWalkAndExprs(e *sqlast.Expr, visit func(*sqlast.Expr) bool) bool {
	if e == nil {
		return false
	}
	if e.Kind == sqlast.ExprAnd {
		for _, kid := range e.Kids {
			if sidecarWalkAndExprs(kid, visit) {
				return true
			}
		}
		return false
	}
	return visit(e)
}

func matchSidecarBinaryPathOperand(sc *sqlast.ScalarExpr, op sqlast.ScalarOp) (colPath string, q *sqlast.ScalarExpr, ok bool) {
	if sc == nil || sc.Kind != sqlast.ScalarBinary || sc.Op != op {
		return "", nil, false
	}
	l, r := unwrapScalarCast(sc.Left), unwrapScalarCast(sc.Right)
	if l == nil || r == nil {
		return "", nil, false
	}
	if l.Kind == sqlast.ScalarPath && l.Path != nil && l.Path.Source == 0 && len(l.Path.Segments) > 0 {
		return string(l.Path.AppendPointer(nil)), r, true
	}
	if r.Kind == sqlast.ScalarPath && r.Path != nil && r.Path.Source == 0 && len(r.Path.Segments) > 0 {
		return string(r.Path.AppendPointer(nil)), l, true
	}
	return "", nil, false
}

// localSettings holds SET LOCAL values. They last until the transaction
// that set them ends.
type localSettings struct {
	hnswEfSearch        int
	trgmSimThreshold    float32
	hasHNSWEfSearch     bool
	hasTrgmSimThreshold bool
}

func buildSidecarKeyToDocID(idToKey *bytemap.OrderedSlab, idDead []uint64) (*bytemap.Table[uint64], uint64) {
	n := idToKey.Len()
	km := bytemap.NewTable[uint64](n)
	var deadDocs uint64
	for i := 1; i < n; i++ {
		if k := docIDSlabKey(idToKey, idDead, uint64(i)); len(k) == 0 {
			deadDocs++
		} else {
			km.Put(k, uint64(i))
		}
	}
	return km, deadDocs
}

func (c *conn) materializeSidecarDocIDsSource(
	ctx context.Context,
	t *table,
	snap, ownSnapBuf *durable.Snapshot,
	mu *sync.RWMutex,
	idToKey *bytemap.OrderedSlab,
	idDead []uint64,
	docIDs []uint64,
) (query.Source, bool, error) {
	if len(docIDs) == 0 || (t.collection == nil && snap == nil) {
		mu.RUnlock()
		return query.FromSnapshot(store.Snapshot{}), true, nil
	}
	if snap == nil {
		if err := t.collection.SnapshotInto(ownSnapBuf); err != nil {
			mu.RUnlock()
			return query.Source{}, false, err
		}
		snap = ownSnapBuf
		defer ownSnapBuf.Close()
	}
	src, err := c.materializeDocIDSlabToSegment(ctx, t, snap, idToKey, idDead, docIDs)
	mu.RUnlock()
	if err != nil {
		return query.Source{}, false, err
	}
	return src, true, nil
}

// txLocalSettings returns the open transaction's SET LOCAL values, or nil
// outside a transaction, where SET LOCAL has no effect.
func (c *conn) txLocalSettings() *localSettings {
	if c.tx != nil {
		return &c.tx.local
	}
	if c.memory != nil && c.temps != nil && c.temps.inTx {
		return &c.temps.local
	}
	return nil
}
