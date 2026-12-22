package gateway

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"

	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	driver "github.com/thesyncim/vibedb/sql/driver"
)

// DistributedViewStore persists SQL view definitions across gateway restarts
// or shares them across multiple frontends.
type DistributedViewStore interface {
	Load(ctx context.Context) ([]driver.ViewInfo, error)
	Save(ctx context.Context, views []driver.ViewInfo) error
}

// fsyncDirHook syncs the directory of the gateway's file-backed statistics
// and view stores. Tests override it to inject faults after the atomic
// rename.
var fsyncDirHook = fsyncDir

// FileViewStore is a crash-safe, SHA-256-checksummed canonical binary store for
// distributed SQL view definitions. Writes use temp-file + chmod(0600) + fsync +
// atomic rename + directory fsync.
type FileViewStore struct {
	path string
	mu   sync.Mutex
}

// NewFileViewStore creates a FileViewStore persisted at path.
func NewFileViewStore(path string) (*FileViewStore, error) {
	if strings.TrimSpace(path) == "" {
		return nil, fmt.Errorf("gateway: empty view store path")
	}
	clean := filepath.Clean(path)
	if err := os.MkdirAll(filepath.Dir(clean), 0o700); err != nil {
		return nil, fmt.Errorf("gateway: create view store dir: %w", err)
	}
	return &FileViewStore{path: clean}, nil
}

var viewStoreMagic = [8]byte{'V', 'D', 'B', 'V', 'I', 'E', 'W', 0}

const (
	viewStoreFormatVersion   uint16 = 1
	viewStoreFormatVersionV2 uint16 = 2

	viewStoreFlagMaterialized byte = 1 << 0
	viewStoreFlagPopulated    byte = 1 << 1
)

func cloneViewInfo(v driver.ViewInfo) driver.ViewInfo {
	return driver.ViewInfo{
		Name:         v.Name,
		Query:        v.Query,
		Columns:      slices.Clone(v.Columns),
		Outputs:      slices.Clone(v.Outputs),
		Materialized: v.Materialized,
		Populated:    v.Populated,
		BackingTable: v.BackingTable,
	}
}

func encodeViewStoreFrame(views []driver.ViewInfo) []byte {
	sorted := make([]driver.ViewInfo, len(views))
	needsV2 := false
	for i, v := range views {
		sorted[i] = cloneViewInfo(v)
		if v.Materialized || v.Populated || v.BackingTable != "" || len(v.Outputs) > 0 {
			needsV2 = true
		}
	}
	slices.SortFunc(sorted, func(a, b driver.ViewInfo) int { return strings.Compare(a.Name, b.Name) })

	version := viewStoreFormatVersion
	if needsV2 {
		version = viewStoreFormatVersionV2
	}

	var buf []byte
	buf = append(buf, viewStoreMagic[:]...)
	buf = binary.LittleEndian.AppendUint16(buf, version)
	buf = binary.LittleEndian.AppendUint32(buf, uint32(len(sorted)))
	appendStr := func(s string) {
		buf = binary.LittleEndian.AppendUint32(buf, uint32(len(s)))
		buf = append(buf, s...)
	}
	for _, v := range sorted {
		appendStr(v.Name)
		appendStr(v.Query)
		buf = binary.LittleEndian.AppendUint32(buf, uint32(len(v.Columns)))
		for _, c := range v.Columns {
			appendStr(c)
		}
		if needsV2 {
			buf = binary.LittleEndian.AppendUint32(buf, uint32(len(v.Outputs)))
			for _, o := range v.Outputs {
				appendStr(o)
			}
			var flags byte
			if v.Materialized {
				flags |= viewStoreFlagMaterialized
			}
			if v.Populated {
				flags |= viewStoreFlagPopulated
			}
			buf = append(buf, flags)
			appendStr(v.BackingTable)
		}
	}
	sum := sha256.Sum256(buf)
	buf = append(buf, sum[:]...)
	return buf
}

func decodeViewStoreFrame(raw []byte) ([]driver.ViewInfo, error) {
	const headerLen = 8 + 2 + 4
	if len(raw) < headerLen+sha256.Size {
		return nil, fmt.Errorf("gateway: truncated view store frame (%d bytes)", len(raw))
	}
	payload := raw[:len(raw)-sha256.Size]
	trailer := raw[len(raw)-sha256.Size:]
	sum := sha256.Sum256(payload)
	if !bytes.Equal(sum[:], trailer) {
		return nil, fmt.Errorf("gateway: view store checksum mismatch")
	}
	if !bytes.Equal(payload[:8], viewStoreMagic[:]) {
		return nil, fmt.Errorf("gateway: invalid view store magic")
	}
	ver := binary.LittleEndian.Uint16(payload[8:10])
	if ver != viewStoreFormatVersion && ver != viewStoreFormatVersionV2 {
		return nil, fmt.Errorf("gateway: unsupported view store version %d", ver)
	}
	count := binary.LittleEndian.Uint32(payload[10:14])
	pos := 14
	readStr := func() (string, error) {
		if pos+4 > len(payload) {
			return "", fmt.Errorf("gateway: truncated view store string length")
		}
		n := int(binary.LittleEndian.Uint32(payload[pos : pos+4]))
		pos += 4
		if n < 0 || pos+n > len(payload) {
			return "", fmt.Errorf("gateway: truncated view store string payload")
		}
		s := string(payload[pos : pos+n])
		pos += n
		return s, nil
	}
	out := make([]driver.ViewInfo, 0, min(int(count), 1024))
	for i := uint32(0); i < count; i++ {
		name, err := readStr()
		if err != nil {
			return nil, err
		}
		q, err := readStr()
		if err != nil {
			return nil, err
		}
		if pos+4 > len(payload) {
			return nil, fmt.Errorf("gateway: truncated view store column count")
		}
		colCount := binary.LittleEndian.Uint32(payload[pos : pos+4])
		pos += 4
		var cols []string
		if colCount > 0 {
			cols = make([]string, 0, min(int(colCount), 1024))
			for j := uint32(0); j < colCount; j++ {
				col, err := readStr()
				if err != nil {
					return nil, err
				}
				cols = append(cols, col)
			}
		}
		info := driver.ViewInfo{Name: name, Query: q, Columns: cols}
		if ver == viewStoreFormatVersionV2 {
			if pos+4 > len(payload) {
				return nil, fmt.Errorf("gateway: truncated view store output count")
			}
			outCount := binary.LittleEndian.Uint32(payload[pos : pos+4])
			pos += 4
			if outCount > 0 {
				outputs := make([]string, 0, min(int(outCount), 1024))
				for j := uint32(0); j < outCount; j++ {
					outCol, err := readStr()
					if err != nil {
						return nil, err
					}
					outputs = append(outputs, outCol)
				}
				info.Outputs = outputs
			}
			if pos >= len(payload) {
				return nil, fmt.Errorf("gateway: truncated view store flags")
			}
			flags := payload[pos]
			pos++
			if flags&^(viewStoreFlagMaterialized|viewStoreFlagPopulated) != 0 {
				return nil, fmt.Errorf("gateway: unknown view store flags 0x%x", flags)
			}
			info.Materialized = flags&viewStoreFlagMaterialized != 0
			info.Populated = flags&viewStoreFlagPopulated != 0
			backing, err := readStr()
			if err != nil {
				return nil, err
			}
			info.BackingTable = backing
		}
		out = append(out, info)
	}
	if pos != len(payload) {
		return nil, fmt.Errorf("gateway: trailing bytes in view store frame")
	}
	return out, nil
}

func (s *FileViewStore) Load(ctx context.Context) ([]driver.ViewInfo, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	raw, err := os.ReadFile(s.path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil
		}
		return nil, err
	}
	return decodeViewStoreFrame(raw)
}

func (s *FileViewStore) Save(ctx context.Context, views []driver.ViewInfo) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	raw := encodeViewStoreFrame(views)
	dir := filepath.Dir(s.path)
	tmp, err := os.CreateTemp(dir, ".views-*.tmp")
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
	if _, err := tmp.Write(raw); err != nil {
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
	if err := os.Rename(tmpPath, s.path); err != nil {
		return err
	}
	cleanup = false
	if err := fsyncDirHook(dir); err != nil {
		return fmt.Errorf("gateway: sync view store directory %q: %w: %w", dir, ErrCommitOutcomeUnknown, err)
	}
	return nil
}

type distributedViewRegistry struct {
	mu         sync.RWMutex
	matviewMu  sync.Mutex
	views      map[string]driver.ViewInfo
	store      DistributedViewStore
	loadErr    error
	generation uint64
}

func newDistributedViewRegistry(store DistributedViewStore) *distributedViewRegistry {
	return &distributedViewRegistry{
		views: make(map[string]driver.ViewInfo),
		store: store,
	}
}

func (b *PostgreSQLBackend) viewRegistry() *distributedViewRegistry {
	b.viewsOnce.Do(func() {
		reg := newDistributedViewRegistry(b.ViewStore)
		if b.ViewStore != nil {
			loaded, err := b.ViewStore.Load(context.Background())
			if err != nil {
				reg.loadErr = err
			} else {
				for _, info := range loaded {
					if info.Name != "" {
						reg.views[info.Name] = cloneViewInfo(info)
					}
				}
			}
		}
		b.views = reg
	})
	return b.views
}

func (r *distributedViewRegistry) currentGeneration() uint64 {
	if r == nil {
		return 0
	}
	r.mu.RLock()
	gen := r.generation
	r.mu.RUnlock()
	return gen
}

func (r *distributedViewRegistry) list() []driver.ViewInfo {
	if r == nil {
		return nil
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	if len(r.views) == 0 {
		return nil
	}
	out := make([]driver.ViewInfo, 0, len(r.views))
	for _, info := range r.views {
		if info.Materialized {
			continue
		}
		out = append(out, cloneViewInfo(info))
	}
	slices.SortFunc(out, func(a, b driver.ViewInfo) int {
		return strings.Compare(a.Name, b.Name)
	})
	return out
}

func (r *distributedViewRegistry) listMatViews() []driver.ViewInfo {
	if r == nil {
		return nil
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	if len(r.views) == 0 {
		return nil
	}
	var out []driver.ViewInfo
	for _, info := range r.views {
		if !info.Materialized {
			continue
		}
		out = append(out, cloneViewInfo(info))
	}
	slices.SortFunc(out, func(a, b driver.ViewInfo) int {
		return strings.Compare(a.Name, b.Name)
	})
	return out
}

func (r *distributedViewRegistry) lookupRelation(name string) (driver.ViewInfo, bool) {
	if r == nil || name == "" {
		return driver.ViewInfo{}, false
	}
	r.mu.RLock()
	info, ok := r.views[name]
	r.mu.RUnlock()
	if !ok {
		return driver.ViewInfo{}, false
	}
	return cloneViewInfo(info), true
}

func (r *distributedViewRegistry) hasRelation(name string) bool {
	if r == nil || name == "" {
		return false
	}
	r.mu.RLock()
	_, ok := r.views[name]
	r.mu.RUnlock()
	return ok
}

func (r *distributedViewRegistry) snapshotLocked() []driver.ViewInfo {
	out := make([]driver.ViewInfo, 0, len(r.views))
	for _, info := range r.views {
		out = append(out, cloneViewInfo(info))
	}
	slices.SortFunc(out, func(a, b driver.ViewInfo) int {
		return strings.Compare(a.Name, b.Name)
	})
	return out
}

func (r *distributedViewRegistry) createView(stmt *sqlast.CreateViewStmt, hasTable func(string) bool) error {
	if stmt == nil {
		return ErrMalformedRequest
	}
	if strings.HasPrefix(stmt.Name, clusterMatViewBackingPrefix) {
		return fmt.Errorf("gateway: view name %q uses reserved internal prefix", stmt.Name)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.loadErr != nil {
		return r.loadErr
	}
	if hasTable != nil && hasTable(stmt.Name) {
		if stmt.OrReplace {
			return fmt.Errorf("%w: %q is a table, not a view", driver.ErrWrongObjectType, stmt.Name)
		}
		return fmt.Errorf("%w: %q", driver.ErrTableExists, stmt.Name)
	}
	prev, exists := r.views[stmt.Name]
	if exists {
		if prev.Materialized {
			if stmt.OrReplace {
				return fmt.Errorf("%w: %q is a materialized view, not a view", driver.ErrWrongObjectType, stmt.Name)
			}
			return fmt.Errorf("%w: %q", driver.ErrViewExists, stmt.Name)
		}
		if stmt.IfNotExists {
			return nil
		}
		if !stmt.OrReplace {
			return fmt.Errorf("%w: %q", driver.ErrViewExists, stmt.Name)
		}
	}
	if stmt.QuerySQL == "" {
		return ErrMalformedRequest
	}
	info := driver.ViewInfo{
		Name:    stmt.Name,
		Query:   stmt.QuerySQL,
		Columns: slices.Clone(stmt.Columns),
	}
	r.views[stmt.Name] = info
	if r.store != nil {
		if err := r.store.Save(context.Background(), r.snapshotLocked()); err != nil {
			if exists {
				r.views[stmt.Name] = prev
			} else {
				delete(r.views, stmt.Name)
			}
			return err
		}
	}
	r.generation++
	return nil
}

func (r *distributedViewRegistry) dropView(stmt *sqlast.DropViewStmt, hasTable func(string) bool) error {
	if stmt == nil {
		return ErrMalformedRequest
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.loadErr != nil {
		return r.loadErr
	}
	prev, exists := r.views[stmt.Name]
	if exists && prev.Materialized {
		return fmt.Errorf("%w: %q is a materialized view, not a view", driver.ErrWrongObjectType, stmt.Name)
	}
	if !exists {
		if hasTable != nil && hasTable(stmt.Name) {
			return fmt.Errorf("%w: %q is a table, not a view", driver.ErrWrongObjectType, stmt.Name)
		}
		if stmt.IfExists {
			return nil
		}
		return fmt.Errorf("%w: %q", driver.ErrViewNotFound, stmt.Name)
	}
	delete(r.views, stmt.Name)
	if r.store != nil {
		if err := r.store.Save(context.Background(), r.snapshotLocked()); err != nil {
			r.views[stmt.Name] = prev
			return err
		}
	}
	r.generation++
	return nil
}

// applyCatalog installs the views a newer catalog head lists: set replaces
// or adds, dropped removes.
func (r *distributedViewRegistry) applyCatalog(set map[string]driver.ViewInfo, dropped map[string][sha256.Size]byte) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for name, info := range set {
		r.views[name] = cloneViewInfo(info)
	}
	for name := range dropped {
		delete(r.views, name)
	}
	r.generation++
}

func (r *distributedViewRegistry) hasAny() bool {
	if r == nil {
		return false
	}
	r.mu.RLock()
	n := len(r.views)
	r.mu.RUnlock()
	return n > 0
}

// expandViews answers a query over stored tables for tree, which names views
// or materialized views, and reports whether it named any, also on an error. It uses tree up.
func (r *distributedViewRegistry) expandViews(tree *sqlast.SelectStmt) (string, bool, error) {
	if r == nil {
		return "", false, nil
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	return viewReader{views: r.views}.expand(tree)
}

// expandViews follows the views of the session's own transaction, or else the
// published ones.
func (s *postgresSession) expandViews(tree *sqlast.SelectStmt) (string, bool, error) {
	if s.txDDL != nil {
		return viewReader{views: s.txDDL.shadowViews}.expand(tree)
	}
	if s.backend == nil {
		return "", false, nil
	}
	text, viewed, err := s.backend.viewRegistry().expandViews(tree)
	s.usedViews = s.usedViews || viewed
	return text, viewed, err
}

// viewReader resolves the names of one generation of views for reading.
type viewReader struct {
	views map[string]driver.ViewInfo
	// unpopulated admits a materialized view without rows, whose columns are
	// known, to check a definition over it.
	unpopulated bool
}

func (v viewReader) expand(tree *sqlast.SelectStmt) (string, bool, error) {
	if len(v.views) == 0 || !sqlast.AnyTable(tree, func(ref *sqlast.TableRef) bool {
		_, ok := v.views[ref.Name]
		return ok
	}) {
		return "", false, nil
	}
	if _, err := query.ExpandSQLViews("", tree, v, query.SQLViewExpansionOptions{Merge: true}); err != nil {
		return "", true, err
	}
	text, err := sqlast.AppendSelect(make([]byte, 0, 256), tree)
	return string(text), true, err
}

// checkViews reports the error that reading a view tree names would meet.
func (r *distributedViewRegistry) checkViews(tree *sqlast.SelectStmt) (err error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if len(r.views) == 0 {
		return nil
	}
	v := viewReader{views: r.views}
	sqlast.AnyTable(tree, func(ref *sqlast.TableRef) bool {
		read := &sqlast.SelectStmt{From: []sqlast.TableRef{*ref}}
		_, err = query.ExpandSQLViews("", read, v, query.SQLViewExpansionOptions{Merge: true})
		return err != nil
	})
	return err
}

func (v viewReader) ResolveSQLView(name string) (query.SQLViewDefinition, bool, error) {
	info, ok := v.views[name]
	if !ok {
		return query.SQLViewDefinition{}, false, nil
	}
	if !info.Materialized {
		return query.SQLViewDefinition{Name: name, Query: info.Query, Columns: info.Columns}, true, nil
	}
	if !v.unpopulated {
		if !info.Populated {
			return query.SQLViewDefinition{}, false, fmt.Errorf(
				"%w: materialized view %q has not been populated", driver.ErrMaterializedViewNotPopulated, name)
		}
		if info.BackingTable == "" {
			return query.SQLViewDefinition{}, false, fmt.Errorf(
				"%w: materialized view %q has no backing storage", driver.ErrMaterializedViewNotPopulated, name)
		}
	}
	return query.SQLViewDefinition{Name: name, Query: buildMatViewReadQuery(info)}, true, nil
}

func (s *postgresSession) Views(ctx context.Context) ([]driver.ViewInfo, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if s.txDDL != nil {
		return s.txDDL.viewInfos(), nil
	}
	if s.backend == nil {
		return nil, nil
	}
	return s.backend.viewRegistry().list(), nil
}

// explainPrefix is the part of an EXPLAIN that stands before its query.
func explainPrefix(parsed *sqlast.Statement) string {
	switch {
	case parsed.Analyze:
		return "EXPLAIN ANALYZE "
	case parsed.Explain:
		return "EXPLAIN "
	}
	return ""
}

func isStarColumn(c *sqlast.ResultColumn) bool {
	return c.Agg == sqlast.AggNone && c.Window == nil && c.Scalar == nil && c.Alias == "" &&
		c.Path != nil && len(c.Path.Segments) == 0
}

// nameStars replaces every star of a query over one relation by its columns.
func nameStars(tree *sqlast.SelectStmt, names []string) {
	var columns []sqlast.ResultColumn
	for i := range tree.Columns {
		if !isStarColumn(&tree.Columns[i]) {
			columns = append(columns, tree.Columns[i])
			continue
		}
		for _, name := range names {
			c := sqlast.ResultColumn{Path: &sqlast.PathExpr{Segments: []sqlast.Segment{{Key: name}}}}
			// A bare name that needs escaping would head the column as a pointer.
			if strings.ContainsAny(name, "./~") {
				c.Alias = name
			}
			columns = append(columns, c)
		}
	}
	tree.Columns = columns
}
