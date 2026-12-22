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
	"strconv"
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
	mu                sync.RWMutex
	matviewMu         sync.Mutex
	views             map[string]driver.ViewInfo
	store             DistributedViewStore
	loadErr           error
	generation        uint64
	inlineTransparent bool
}

func newDistributedViewRegistry(store DistributedViewStore) *distributedViewRegistry {
	return &distributedViewRegistry{
		views:             make(map[string]driver.ViewInfo),
		store:             store,
		inlineTransparent: true,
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

func (r *distributedViewRegistry) ResolveSQLView(name string) (query.SQLViewDefinition, bool, error) {
	if r == nil {
		return query.SQLViewDefinition{}, false, nil
	}
	r.mu.RLock()
	info, ok := r.views[name]
	r.mu.RUnlock()
	if !ok || info.Materialized {
		return query.SQLViewDefinition{}, false, nil
	}
	return query.SQLViewDefinition{
		Name:    info.Name,
		Query:   info.Query,
		Columns: slices.Clone(info.Columns),
	}, true, nil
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

func (r *distributedViewRegistry) createView(stmt *sqlast.CreateViewStmt, text string, hasTable func(string) bool) error {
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
	querySQL := stmt.QuerySQL
	if querySQL == "" {
		querySQL = extractCreateViewQuery(text, stmt)
	}
	if querySQL == "" {
		return ErrMalformedRequest
	}
	info := driver.ViewInfo{
		Name:    stmt.Name,
		Query:   querySQL,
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

// sqlContainsIdentifier reports whether sql references ident as an unquoted or
// double-quoted SQL identifier outside single-quoted literals and comments.
func sqlContainsIdentifier(sql, ident string) bool {
	if ident == "" || len(sql) < len(ident) {
		return false
	}
	n := len(sql)
	for i := 0; i < n; {
		c := sql[i]
		// Skip single-quoted string literals.
		if c == '\'' {
			i++
			for i < n {
				if sql[i] == '\'' {
					i++
					if i < n && sql[i] == '\'' {
						i++
						continue
					}
					break
				}
				i++
			}
			continue
		}
		// Skip -- line comments.
		if c == '-' && i+1 < n && sql[i+1] == '-' {
			i += 2
			for i < n && sql[i] != '\n' {
				i++
			}
			continue
		}
		// Skip /* block comments */.
		if c == '/' && i+1 < n && sql[i+1] == '*' {
			i += 2
			for i+1 < n && !(sql[i] == '*' && sql[i+1] == '/') {
				i++
			}
			if i+1 < n {
				i += 2
			} else {
				break
			}
			continue
		}
		// Double-quoted identifier: decode "" escapes and compare exact/fold.
		if c == '"' {
			i++
			start := i
			var unescaped []byte
			for i < n {
				if sql[i] == '"' {
					if i+1 < n && sql[i+1] == '"' {
						if unescaped == nil {
							unescaped = append(unescaped, sql[start:i]...)
						}
						unescaped = append(unescaped, '"')
						i += 2
						continue
					}
					var got string
					if unescaped != nil {
						got = string(unescaped)
					} else {
						got = sql[start:i]
					}
					i++
					if strings.EqualFold(got, ident) {
						return true
					}
					break
				}
				if unescaped != nil {
					unescaped = append(unescaped, sql[i])
				}
				i++
			}
			continue
		}
		// Unquoted identifier token.
		if isIdentByte(c) {
			start := i
			i++
			for i < n && isIdentByte(sql[i]) {
				i++
			}
			if strings.EqualFold(sql[start:i], ident) {
				return true
			}
			continue
		}
		i++
	}
	return false
}

// expandViewSQL rewrites references to registered distributed views and
// populated materialized views.
// When transparent inlining is enabled on the registry and the outer query plus
// view chain satisfy all transparency invariants, the view is inlined directly
// onto its base physical table (merging predicates and expanding wildcards) so
// the distributed planner can perform single-shard pruning and pushdown without
// CTE materialization. Any non-transparent shape falls back seamlessly to
// topological WITH CTE expansion.
func (r *distributedViewRegistry) expandViewSQL(text string) (string, bool) {
	expanded, changed, err := r.expandViewAndMatViewSQL(text, nil)
	if err != nil {
		return text, false
	}
	return expanded, changed
}

func (r *distributedViewRegistry) expandViewAndMatViewSQL(text string, tree *sqlast.SelectStmt) (string, bool, error) {
	return r.expandViewAndMatViewSQLWithOptions(text, tree, false)
}

func (r *distributedViewRegistry) checkMatViewDependencies(tree *sqlast.SelectStmt) error {
	if !r.hasAny() || tree == nil {
		return nil
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	_, _, err := r.collectReferencedViewsLocked("", tree, false)
	return err
}

func (r *distributedViewRegistry) collectReferencedViewsLocked(
	text string,
	tree *sqlast.SelectStmt,
	allowUnpopulated bool,
) (map[string]driver.ViewInfo, []driver.ViewInfo, error) {
	if tree == nil && text != "" {
		var p sqlast.Parser
		var parsed sqlast.Statement
		if err := p.ParseStatement(&parsed, text); err == nil && parsed.Kind == sqlast.KindSelect {
			tree = parsed.Select
		}
	}
	needed := make(map[string]driver.ViewInfo)
	queue := make([]driver.ViewInfo, 0, len(r.views))
	if tree != nil {
		for _, refName := range coordinatorPhysicalTables(tree) {
			if info, ok := r.views[refName]; ok {
				if _, seen := needed[info.Name]; !seen {
					needed[info.Name] = info
					queue = append(queue, info)
				}
			}
		}
	} else {
		for _, info := range r.views {
			if sqlContainsIdentifier(text, info.Name) {
				needed[info.Name] = info
				queue = append(queue, info)
			}
		}
	}
	if len(needed) == 0 {
		return nil, nil, nil
	}
	for head := 0; head < len(queue); head++ {
		cur := queue[head]
		if cur.Materialized {
			if !cur.Populated && !allowUnpopulated {
				return nil, nil, fmt.Errorf(
					"%w: materialized view %q has not been populated",
					driver.ErrMaterializedViewNotPopulated, cur.Name,
				)
			}
			if cur.BackingTable == "" && !allowUnpopulated {
				return nil, nil, fmt.Errorf(
					"%w: materialized view %q has no backing storage",
					driver.ErrMaterializedViewNotPopulated, cur.Name,
				)
			}
			// Populated materialized views read directly from their backing table;
			// do not traverse their defining query's dependencies at read time.
			continue
		}
		var subParser sqlast.Parser
		var subParsed sqlast.Statement
		if err := subParser.ParseStatement(&subParsed, cur.Query); err == nil && subParsed.Kind == sqlast.KindSelect && subParsed.Select != nil {
			for _, refName := range coordinatorPhysicalTables(subParsed.Select) {
				if refName == cur.Name {
					continue
				}
				if _, seen := needed[refName]; seen {
					continue
				}
				if candidate, ok := r.views[refName]; ok {
					needed[candidate.Name] = candidate
					queue = append(queue, candidate)
				}
			}
			continue
		}
		for _, candidate := range r.views {
			if candidate.Name == cur.Name {
				continue
			}
			if _, seen := needed[candidate.Name]; seen {
				continue
			}
			if sqlContainsIdentifier(cur.Query, candidate.Name) {
				needed[candidate.Name] = candidate
				queue = append(queue, candidate)
			}
		}
	}
	return needed, queue, nil
}

func (r *distributedViewRegistry) expandViewAndMatViewSQLWithOptions(
	text string,
	tree *sqlast.SelectStmt,
	allowUnpopulated bool,
) (string, bool, error) {
	if !r.hasAny() {
		return text, false, nil
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	needed, _, err := r.collectReferencedViewsLocked(text, tree, allowUnpopulated)
	if err != nil {
		return "", false, err
	}
	if len(needed) == 0 {
		return text, false, nil
	}
	if r.inlineTransparent {
		if inlined, ok := r.tryInlineTransparentViewLocked(text, allowUnpopulated); ok {
			return inlined, true, nil
		}
	}
	// Topological sort (dependencies before dependents) with deterministic
	// alphabetical tie-breaking; cycles break deterministically via visit state.
	names := make([]string, 0, len(needed))
	for name := range needed {
		names = append(names, name)
	}
	slices.Sort(names)
	state := make(map[string]uint8, len(needed)) // 0=unvisited, 1=visiting, 2=done
	referenced := make([]driver.ViewInfo, 0, len(needed))
	var visit func(name string)
	visit = func(name string) {
		if state[name] != 0 {
			return
		}
		state[name] = 1
		info := needed[name]
		if !info.Materialized {
			for _, dep := range names {
				if dep == name {
					continue
				}
				if sqlContainsIdentifier(info.Query, dep) {
					visit(dep)
				}
			}
		}
		state[name] = 2
		referenced = append(referenced, info)
	}
	for _, name := range names {
		visit(name)
	}
	var b strings.Builder
	trimmed := strings.TrimSpace(text)
	hasExplain := false
	hasAnalyze := false
	if len(trimmed) >= 7 && strings.EqualFold(trimmed[:7], "EXPLAIN") {
		hasExplain = true
		trimmed = strings.TrimSpace(trimmed[7:])
		if len(trimmed) >= 7 && strings.EqualFold(trimmed[:7], "ANALYZE") {
			hasAnalyze = true
			trimmed = strings.TrimSpace(trimmed[7:])
		}
	}
	if hasExplain {
		b.WriteString("EXPLAIN ")
		if hasAnalyze {
			b.WriteString("ANALYZE ")
		}
	}
	hasLeadingWith := len(trimmed) >= 4 && strings.EqualFold(trimmed[:4], "WITH") && (len(trimmed) == 4 || !isIdentByte(trimmed[4]))
	hasRecursive := false
	afterWith := ""
	if hasLeadingWith {
		afterWith = strings.TrimSpace(trimmed[4:])
		if len(afterWith) >= 9 && strings.EqualFold(afterWith[:9], "RECURSIVE") && (len(afterWith) == 9 || !isIdentByte(afterWith[9])) {
			hasRecursive = true
			afterWith = strings.TrimSpace(afterWith[9:])
		}
	}
	if hasRecursive {
		b.WriteString("WITH RECURSIVE ")
	} else {
		b.WriteString("WITH ")
	}
	for i, v := range referenced {
		if i > 0 {
			b.WriteString(", ")
		}
		b.WriteString(quoteSQLIdentifier(v.Name))
		if v.Materialized {
			b.WriteString(" AS (")
			b.WriteString(buildMatViewReadQuery(v))
			b.WriteByte(')')
			continue
		}
		if len(v.Columns) > 0 {
			b.WriteByte('(')
			for ci, col := range v.Columns {
				if ci > 0 {
					b.WriteString(", ")
				}
				b.WriteString(quoteSQLIdentifier(col))
			}
			b.WriteByte(')')
		}
		b.WriteString(" AS (")
		b.WriteString(v.Query)
		b.WriteByte(')')
	}
	if hasLeadingWith {
		b.WriteString(", ")
		b.WriteString(afterWith)
	} else {
		b.WriteByte(' ')
		b.WriteString(trimmed)
	}
	return b.String(), true, nil
}

func extractCreateViewQuery(text string, stmt *sqlast.CreateViewStmt) string {
	trimmed := strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(text), ";"))
	upper := strings.ToUpper(trimmed)
	asIdx := findTopLevelKeyword(upper, "AS")
	if asIdx < 0 {
		return ""
	}
	return strings.TrimSpace(trimmed[asIdx+2:])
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

const maxTransparentViewDepth = 32

type transparentViewColumn struct {
	exposedName string
	baseColumn  string
}

type resolvedTransparentView struct {
	baseTable     string
	isWildcard    bool
	columns       []transparentViewColumn
	predicateSQLs []string
}

type sqlTextEdit struct {
	start       int
	end         int
	replacement string
}

// tryInlineTransparentViewLocked attempts to rewrite a single-table SELECT over
// a transparent view (or nested chain of transparent views) directly onto the
// underlying physical table. It returns ("", false) whenever any soundness
// precondition is not met, causing expandViewSQL to fall back to WITH CTE
// expansion.
func (r *distributedViewRegistry) tryInlineTransparentViewLocked(text string, allowUnpopulated bool) (string, bool) {
	var parser sqlast.Parser
	var parsed sqlast.Statement
	if err := parser.ParseStatement(&parsed, text); err != nil {
		return "", false
	}
	if parsed.Kind != sqlast.KindSelect || parsed.Select == nil {
		return "", false
	}
	outer := parsed.Select
	if outer.With != nil || outer.Set != nil || outer.Correlation != nil ||
		outer.LockMode != sqlast.RowLockNone ||
		len(outer.From) != 1 ||
		outer.From[0].Kind != sqlast.RelationTable ||
		outer.From[0].Query != nil ||
		outer.From[0].Lateral != nil {
		return "", false
	}
	viewName := outer.From[0].Name
	if _, ok := r.views[viewName]; !ok {
		return "", false
	}
	if selectHasNestedStatement(outer) {
		return "", false
	}

	outerAlias := outer.From[0].Alias
	if outerAlias == "" {
		outerAlias = viewName
	}

	visited := make(map[string]struct{}, 4)
	resolved, ok := r.peelTransparentViewLocked(viewName, outerAlias, visited, 0, allowUnpopulated)
	if !ok || resolved.baseTable == "" {
		return "", false
	}

	hasOuterWildcard, ok := validateOuterAgainstTransparentView(outer, resolved)
	if !ok {
		return "", false
	}

	var edits []sqlTextEdit

	// 1. Expand outer SELECT * / alias.* when the view projects explicit columns.
	if hasOuterWildcard && !resolved.isWildcard {
		projectionSQL := formatTransparentProjectionList(outerAlias, resolved.columns)
		for i := range outer.Columns {
			col := &outer.Columns[i]
			if !isOuterWildcardColumn(col) {
				continue
			}
			wStart, wEnd, ok := findWildcardSpan(text, col.Pos)
			if !ok {
				return "", false
			}
			edits = append(edits, sqlTextEdit{
				start:       wStart,
				end:         wEnd,
				replacement: projectionSQL,
			})
		}
	}

	// 2. Rewrite FROM <view> [[AS] <alias>] -> FROM <baseTable> AS <outerAlias>.
	fromStart, fromEnd, ok := findFromRefSpan(text, outer.From[0])
	if !ok {
		return "", false
	}
	fromReplacement := quoteSQLIdentifier(resolved.baseTable) + " AS " + quoteSQLIdentifier(outerAlias)

	// 3. Merge view WHERE predicates with outer WHERE (if any).
	if len(resolved.predicateSQLs) == 0 {
		edits = append(edits, sqlTextEdit{
			start:       fromStart,
			end:         fromEnd,
			replacement: fromReplacement,
		})
	} else {
		viewPredSQL := joinTransparentPredicates(resolved.predicateSQLs)
		afterFromEnd := fromEnd
		asOf := outer.AsOfSystemTimeClause()
		if asOf != nil {
			asOfLastEnd, ok := findAsOfLastTokenEnd(text, asOf)
			if !ok || asOfLastEnd < fromEnd {
				return "", false
			}
			afterFromEnd = asOfLastEnd
		}

		if outer.Where == nil {
			if asOf == nil {
				// Combine FROM rewrite and WHERE insertion into a single edit right
				// after the FROM relation token so trailing line comments stay intact.
				edits = append(edits, sqlTextEdit{
					start:       fromStart,
					end:         fromEnd,
					replacement: fromReplacement + " WHERE " + viewPredSQL,
				})
			} else {
				edits = append(edits, sqlTextEdit{
					start:       fromStart,
					end:         fromEnd,
					replacement: fromReplacement,
				})
				edits = append(edits, sqlTextEdit{
					start:       afterFromEnd,
					end:         afterFromEnd,
					replacement: " WHERE " + viewPredSQL,
				})
			}
		} else {
			edits = append(edits, sqlTextEdit{
				start:       fromStart,
				end:         fromEnd,
				replacement: fromReplacement,
			})
			whereExprStart, whereExprEnd, ok := findWhereExprSpan(text, afterFromEnd)
			if !ok || whereExprStart < afterFromEnd {
				return "", false
			}
			edits = append(edits, sqlTextEdit{
				start:       whereExprStart,
				end:         whereExprEnd,
				replacement: viewPredSQL + " AND (" + text[whereExprStart:whereExprEnd] + ")",
			})
		}
	}

	inlined, ok := applySQLTextEdits(text, edits)
	if !ok {
		return "", false
	}

	// Self-verify that the rewritten SQL parses cleanly with exact parameter count,
	// EXPLAIN/ANALYZE flags, and resolved base physical table.
	var verifyParser sqlast.Parser
	var verifyStmt sqlast.Statement
	if err := verifyParser.ParseStatement(&verifyStmt, inlined); err != nil {
		return "", false
	}
	if verifyStmt.Kind != sqlast.KindSelect || verifyStmt.Select == nil ||
		verifyStmt.Explain != parsed.Explain || verifyStmt.Analyze != parsed.Analyze ||
		verifyStmt.Select.Params != outer.Params ||
		len(verifyStmt.Select.From) != 1 ||
		verifyStmt.Select.From[0].Kind != sqlast.RelationTable ||
		verifyStmt.Select.From[0].Name != resolved.baseTable {
		return "", false
	}
	return inlined, true
}

func (r *distributedViewRegistry) peelTransparentViewLocked(
	viewName string,
	outerAlias string,
	visited map[string]struct{},
	depth int,
	allowUnpopulated bool,
) (resolvedTransparentView, bool) {
	if depth >= maxTransparentViewDepth {
		return resolvedTransparentView{}, false
	}
	if _, seen := visited[viewName]; seen {
		return resolvedTransparentView{}, false
	}
	info, ok := r.views[viewName]
	if !ok {
		return resolvedTransparentView{}, false
	}
	if info.Materialized {
		if (!info.Populated && !allowUnpopulated) || info.BackingTable == "" || len(info.Outputs) == 0 {
			return resolvedTransparentView{}, false
		}
		cols := make([]transparentViewColumn, len(info.Outputs))
		for i, outName := range info.Outputs {
			cols[i] = transparentViewColumn{
				exposedName: outName,
				baseColumn:  outName,
			}
		}
		return resolvedTransparentView{
			baseTable:  info.BackingTable,
			isWildcard: false,
			columns:    cols,
		}, true
	}
	visited[viewName] = struct{}{}
	defer delete(visited, viewName)

	var parser sqlast.Parser
	var parsed sqlast.Statement
	if err := parser.ParseStatement(&parsed, info.Query); err != nil {
		return resolvedTransparentView{}, false
	}
	if parsed.Kind != sqlast.KindSelect || parsed.Explain || parsed.Select == nil {
		return resolvedTransparentView{}, false
	}
	v := parsed.Select
	if !isTransparentViewSelect(v) {
		return resolvedTransparentView{}, false
	}

	sourceName := v.From[0].Name
	var base resolvedTransparentView
	if _, isNestedView := r.views[sourceName]; isNestedView {
		var nestedOK bool
		base, nestedOK = r.peelTransparentViewLocked(sourceName, outerAlias, visited, depth+1, allowUnpopulated)
		if !nestedOK {
			return resolvedTransparentView{}, false
		}
	} else {
		base = resolvedTransparentView{
			baseTable:  sourceName,
			isWildcard: true,
		}
	}

	// Render this view's WHERE clause in outerAlias / baseTable coordinates.
	predicateSQLs := base.predicateSQLs
	if v.Where != nil {
		var predBuf strings.Builder
		if !renderViewExpr(&predBuf, v.Where, outerAlias, base) {
			return resolvedTransparentView{}, false
		}
		predicateSQLs = append(slices.Clone(predicateSQLs), predBuf.String())
	}

	// Compose this view's projection list on top of base.
	if len(info.Columns) > len(v.Columns) {
		return resolvedTransparentView{}, false
	}
	if len(v.Columns) == 1 && isViewWildcardColumn(&v.Columns[0]) {
		if len(info.Columns) != 0 || v.Columns[0].Alias != "" {
			return resolvedTransparentView{}, false
		}
		return resolvedTransparentView{
			baseTable:     base.baseTable,
			isWildcard:    base.isWildcard,
			columns:       base.columns,
			predicateSQLs: predicateSQLs,
		}, true
	}

	composedCols := make([]transparentViewColumn, 0, len(v.Columns))
	for i := range v.Columns {
		col := &v.Columns[i]
		if col.Agg != sqlast.AggNone || col.Window != nil || col.Scalar != nil || col.Path == nil {
			return resolvedTransparentView{}, false
		}
		if col.Path.Source != 0 || col.Path.MergedUsing != 0 ||
			len(col.Path.Segments) != 1 || col.Path.Segments[0].IsIndex {
			return resolvedTransparentView{}, false
		}
		srcKey := col.Path.Segments[0].Key
		if srcKey == "" || srcKey == "*" || srcKey == "$doc" || srcKey == "$key" {
			return resolvedTransparentView{}, false
		}
		baseCol, ok := resolveBaseColumn(srcKey, base)
		if !ok {
			return resolvedTransparentView{}, false
		}
		exposedName := srcKey
		if col.Alias != "" {
			exposedName = col.Alias
		}
		if i < len(info.Columns) {
			exposedName = info.Columns[i]
		}
		if exposedName == "" || exposedName == "*" || exposedName == "$doc" || exposedName == "$key" {
			return resolvedTransparentView{}, false
		}
		composedCols = append(composedCols, transparentViewColumn{
			exposedName: exposedName,
			baseColumn:  baseCol,
		})
	}

	return resolvedTransparentView{
		baseTable:     base.baseTable,
		isWildcard:    false,
		columns:       composedCols,
		predicateSQLs: predicateSQLs,
	}, true
}

func isTransparentViewSelect(v *sqlast.SelectStmt) bool {
	if v == nil ||
		v.With != nil ||
		v.Set != nil ||
		v.Correlation != nil ||
		v.Params != 0 ||
		v.Distinct ||
		len(v.DistinctOnExprs()) != 0 ||
		len(v.GroupBy) != 0 ||
		len(v.GroupByScalarExprs()) != 0 ||
		v.Having != nil ||
		len(v.Windows) != 0 ||
		len(v.OrderBy) != 0 ||
		v.Limit != nil ||
		v.Offset != nil ||
		v.LockMode != sqlast.RowLockNone ||
		v.AsOfSystemTimeClause() != nil ||
		len(v.From) != 1 ||
		v.From[0].Kind != sqlast.RelationTable ||
		v.From[0].Query != nil ||
		v.From[0].Lateral != nil ||
		len(v.Columns) == 0 {
		return false
	}
	if selectHasNestedStatement(v) {
		return false
	}
	return true
}

func selectHasNestedStatement(root *sqlast.SelectStmt) bool {
	hasNested := false
	_ = sqlast.WalkSelectStatements(root, func(s *sqlast.SelectStmt) error {
		if s != root {
			hasNested = true
		}
		return nil
	})
	return hasNested
}

func isViewWildcardColumn(col *sqlast.ResultColumn) bool {
	return col != nil && col.Agg == sqlast.AggNone && col.Window == nil &&
		col.Scalar == nil && col.Path != nil && len(col.Path.Segments) == 0
}

func isOuterWildcardColumn(col *sqlast.ResultColumn) bool {
	return isViewWildcardColumn(col)
}

func resolveBaseColumn(name string, view resolvedTransparentView) (string, bool) {
	if view.isWildcard {
		return name, true
	}
	matched := ""
	count := 0
	for _, col := range view.columns {
		if col.exposedName == name {
			matched = col.baseColumn
			count++
		}
	}
	if count != 1 {
		return "", false
	}
	return matched, true
}

func validateOuterAgainstTransparentView(outer *sqlast.SelectStmt, resolved resolvedTransparentView) (hasWildcard bool, ok bool) {
	for i := range outer.Columns {
		col := &outer.Columns[i]
		if isOuterWildcardColumn(col) {
			if col.Alias != "" {
				return false, false
			}
			hasWildcard = true
		}
	}

	if resolved.isWildcard {
		return hasWildcard, true
	}

	// Expanding outer * to multiple explicit columns can shift positional
	// GROUP BY or ORDER BY ordinals (e.g., GROUP BY 1 / ORDER BY 2).
	if hasWildcard && len(resolved.columns) != 1 {
		if !outer.Distinct && (len(outer.GroupBy) != 0 || len(outer.GroupByScalarExprs()) != 0) {
			return false, false
		}
		for i := range outer.OrderBy {
			if outer.OrderBy[i].Output != 0 {
				return false, false
			}
		}
	}

	// Build unique exposed->base lookup for validating every outer path reference.
	counts := make(map[string]int, len(resolved.columns))
	baseOf := make(map[string]string, len(resolved.columns))
	for _, col := range resolved.columns {
		counts[col.exposedName]++
		baseOf[col.exposedName] = col.baseColumn
	}

	checkPath := func(path *sqlast.PathExpr, allowEmpty bool) bool {
		if path == nil {
			return true
		}
		if path.Source != 0 || path.MergedUsing != 0 {
			return false
		}
		if len(path.Segments) == 0 {
			return allowEmpty
		}
		if path.Segments[0].IsIndex {
			return false
		}
		key := path.Segments[0].Key
		if counts[key] != 1 {
			return false
		}
		// Require identity mapping for explicitly referenced columns so outer
		// expressions, aliases, GROUP BY, HAVING, and ORDER BY retain exact semantics.
		return baseOf[key] == key
	}

	var checkExpr func(*sqlast.Expr) bool
	var checkScalar func(*sqlast.ScalarExpr) bool
	checkScalar = func(s *sqlast.ScalarExpr) bool {
		if s == nil {
			return true
		}
		if !checkPath(s.Path, false) ||
			!checkScalar(s.Left) ||
			!checkScalar(s.Right) ||
			!checkScalar(s.Else) {
			return false
		}
		for i := range s.Whens {
			if !checkExpr(s.Whens[i].Predicate) ||
				!checkScalar(s.Whens[i].Match) ||
				!checkScalar(s.Whens[i].Result) {
				return false
			}
		}
		return true
	}
	checkExpr = func(e *sqlast.Expr) bool {
		if e == nil {
			return true
		}
		if e.Subquery != nil {
			return false
		}
		if !checkPath(e.Path, false) ||
			!checkPath(e.RightPath, false) ||
			!checkScalar(e.ScalarLeft) ||
			!checkScalar(e.ScalarRight) {
			return false
		}
		for _, kid := range e.Kids {
			if !checkExpr(kid) {
				return false
			}
		}
		return true
	}
	checkWindowSpec := func(spec *sqlast.WindowSpec) bool {
		for _, p := range spec.PartitionBy {
			if !checkPath(p, false) {
				return false
			}
		}
		for _, sc := range spec.PartitionScalars {
			if !checkScalar(sc) {
				return false
			}
		}
		for i := range spec.OrderBy {
			if !checkPath(spec.OrderBy[i].Path, false) || !checkScalar(spec.OrderBy[i].Scalar) {
				return false
			}
		}
		return true
	}

	for i := range outer.Columns {
		col := &outer.Columns[i]
		if !isOuterWildcardColumn(col) {
			if !checkPath(col.Path, false) ||
				!checkExpr(col.AggFilter) ||
				!checkScalar(col.Scalar) {
				return false, false
			}
			for j := range col.AggOrder {
				if !checkPath(col.AggOrder[j].Path, false) || !checkScalar(col.AggOrder[j].Scalar) {
					return false, false
				}
			}
			if col.Window != nil {
				if !checkPath(col.Window.Argument, false) ||
					!checkScalar(col.Window.ArgumentScalar) ||
					!checkWindowSpec(&col.Window.Spec) {
					return false, false
				}
			}
		}
	}
	if !checkExpr(outer.Where) || !checkExpr(outer.Having) {
		return false, false
	}
	for _, p := range outer.GroupBy {
		if !checkPath(p, outer.Distinct) {
			return false, false
		}
	}
	for _, sc := range outer.GroupByScalarExprs() {
		if !checkScalar(sc) {
			return false, false
		}
	}
	for _, key := range outer.DistinctOnExprs() {
		if !checkScalar(key) {
			return false, false
		}
	}
	for i := range outer.Windows {
		if !checkWindowSpec(&outer.Windows[i].Spec) {
			return false, false
		}
	}
	for i := range outer.OrderBy {
		if !checkPath(outer.OrderBy[i].Path, false) || !checkScalar(outer.OrderBy[i].Scalar) {
			return false, false
		}
	}
	return hasWildcard, true
}

func formatTransparentProjectionList(outerAlias string, cols []transparentViewColumn) string {
	var b strings.Builder
	quotedAlias := quoteSQLIdentifier(outerAlias)
	for i, col := range cols {
		if i > 0 {
			b.WriteString(", ")
		}
		b.WriteString(quotedAlias)
		b.WriteByte('.')
		writeViewProjectionColumn(&b, col.baseColumn, col.exposedName)
	}
	return b.String()
}

// An unaliased path containing a pointer escape is labeled by its JSON
// pointer. A view keeps the declared SQL name in both execution paths.
func writeViewProjectionColumn(b *strings.Builder, column, name string) {
	b.WriteString(quoteSQLIdentifier(column))
	if name != column || strings.ContainsAny(column, "./~") {
		b.WriteString(" AS ")
		b.WriteString(quoteSQLIdentifier(name))
	}
}

func joinTransparentPredicates(preds []string) string {
	if len(preds) == 1 {
		return "(" + preds[0] + ")"
	}
	var b strings.Builder
	for i, p := range preds {
		if i > 0 {
			b.WriteString(" AND ")
		}
		b.WriteByte('(')
		b.WriteString(p)
		b.WriteByte(')')
	}
	return b.String()
}

func quoteSQLString(s string) string {
	return "'" + strings.ReplaceAll(s, "'", "''") + "'"
}

func renderViewPath(b *strings.Builder, path *sqlast.PathExpr, outerAlias string, base resolvedTransparentView) bool {
	if path == nil || path.Source != 0 || path.MergedUsing != 0 ||
		len(path.Segments) == 0 || path.Segments[0].IsIndex {
		return false
	}
	baseCol, ok := resolveBaseColumn(path.Segments[0].Key, base)
	if !ok {
		return false
	}
	b.WriteString(quoteSQLIdentifier(outerAlias))
	b.WriteByte('.')
	b.WriteString(quoteSQLIdentifier(baseCol))
	for _, seg := range path.Segments[1:] {
		if seg.IsIndex {
			b.WriteByte('[')
			b.WriteString(strconv.Itoa(seg.Index))
			b.WriteByte(']')
		} else {
			b.WriteByte('.')
			b.WriteString(quoteSQLIdentifier(seg.Key))
		}
	}
	return true
}

func renderViewOperand(b *strings.Builder, op sqlast.Operand) bool {
	switch op.Kind {
	case sqlast.OperandString:
		b.WriteString(quoteSQLString(op.Text))
		return true
	case sqlast.OperandNumber:
		if op.Text == "" {
			return false
		}
		b.WriteString(op.Text)
		return true
	case sqlast.OperandBool:
		if op.Bool {
			b.WriteString("TRUE")
		} else {
			b.WriteString("FALSE")
		}
		return true
	case sqlast.OperandNull:
		b.WriteString("NULL")
		return true
	default:
		return false
	}
}

func renderViewScalar(b *strings.Builder, s *sqlast.ScalarExpr, outerAlias string, base resolvedTransparentView) bool {
	if s == nil {
		return false
	}
	switch s.Kind {
	case sqlast.ScalarPath:
		return renderViewPath(b, s.Path, outerAlias, base)
	case sqlast.ScalarLiteral:
		return renderViewOperand(b, s.Value)
	case sqlast.ScalarNull:
		b.WriteString("NULL")
		return true
	case sqlast.ScalarUnary:
		switch s.Op {
		case sqlast.ScalarPositive:
			b.WriteString("(+(")
		case sqlast.ScalarNegative:
			b.WriteString("(-(")
		default:
			return false
		}
		if !renderViewScalar(b, s.Left, outerAlias, base) {
			return false
		}
		b.WriteString("))")
		return true
	case sqlast.ScalarBinary:
		switch s.Op {
		case sqlast.ScalarAdd, sqlast.ScalarSubtract, sqlast.ScalarMultiply,
			sqlast.ScalarDivide, sqlast.ScalarModulo, sqlast.ScalarConcat,
			sqlast.ScalarDistinct, sqlast.ScalarNotDistinct:
			b.WriteByte('(')
			if !renderViewScalar(b, s.Left, outerAlias, base) {
				return false
			}
			switch s.Op {
			case sqlast.ScalarAdd:
				b.WriteString(" + ")
			case sqlast.ScalarSubtract:
				b.WriteString(" - ")
			case sqlast.ScalarMultiply:
				b.WriteString(" * ")
			case sqlast.ScalarDivide:
				b.WriteString(" / ")
			case sqlast.ScalarModulo:
				b.WriteString(" % ")
			case sqlast.ScalarConcat:
				b.WriteString(" || ")
			case sqlast.ScalarDistinct:
				b.WriteString(" IS DISTINCT FROM ")
			case sqlast.ScalarNotDistinct:
				b.WriteString(" IS NOT DISTINCT FROM ")
			}
			if !renderViewScalar(b, s.Right, outerAlias, base) {
				return false
			}
			b.WriteByte(')')
			return true
		case sqlast.ScalarCoalesce, sqlast.ScalarGreatest, sqlast.ScalarLeast, sqlast.ScalarNullIf:
			switch s.Op {
			case sqlast.ScalarCoalesce:
				b.WriteString("COALESCE(")
			case sqlast.ScalarGreatest:
				b.WriteString("GREATEST(")
			case sqlast.ScalarLeast:
				b.WriteString("LEAST(")
			case sqlast.ScalarNullIf:
				b.WriteString("NULLIF(")
			}
			if !renderViewScalar(b, s.Left, outerAlias, base) {
				return false
			}
			b.WriteString(", ")
			if !renderViewScalar(b, s.Right, outerAlias, base) {
				return false
			}
			b.WriteByte(')')
			return true
		default:
			return false
		}
	case sqlast.ScalarCast:
		var target string
		switch s.Cast {
		case sqlast.ScalarCastText:
			target = "TEXT"
		case sqlast.ScalarCastBoolean:
			target = "BOOLEAN"
		case sqlast.ScalarCastNumeric:
			target = "NUMERIC"
		case sqlast.ScalarCastJSON:
			target = "JSON"
		default:
			return false
		}
		b.WriteString("CAST(")
		if !renderViewScalar(b, s.Left, outerAlias, base) {
			return false
		}
		b.WriteString(" AS ")
		b.WriteString(target)
		b.WriteByte(')')
		return true
	case sqlast.ScalarCase:
		if len(s.Whens) == 0 {
			return false
		}
		b.WriteString("(CASE")
		if s.Left != nil {
			b.WriteByte(' ')
			if !renderViewScalar(b, s.Left, outerAlias, base) {
				return false
			}
		}
		for i := range s.Whens {
			arm := &s.Whens[i]
			b.WriteString(" WHEN ")
			if s.Left != nil {
				if !renderViewScalar(b, arm.Match, outerAlias, base) {
					return false
				}
			} else {
				if !renderViewExpr(b, arm.Predicate, outerAlias, base) {
					return false
				}
			}
			b.WriteString(" THEN ")
			if !renderViewScalar(b, arm.Result, outerAlias, base) {
				return false
			}
		}
		if s.Else != nil {
			b.WriteString(" ELSE ")
			if !renderViewScalar(b, s.Else, outerAlias, base) {
				return false
			}
		}
		b.WriteString(" END)")
		return true
	case sqlast.ScalarPredicate:
		pred := s.Predicate()
		if pred == nil {
			return false
		}
		b.WriteByte('(')
		if !renderViewExpr(b, pred, outerAlias, base) {
			return false
		}
		b.WriteByte(')')
		return true
	default:
		return false
	}
}

func renderViewExpr(b *strings.Builder, e *sqlast.Expr, outerAlias string, base resolvedTransparentView) bool {
	if e == nil || e.Agg != sqlast.AggNone || e.Subquery != nil {
		return false
	}
	switch e.Kind {
	case sqlast.ExprAnd, sqlast.ExprOr:
		if e.Negated || len(e.Kids) == 0 {
			return false
		}
		op := " AND "
		if e.Kind == sqlast.ExprOr {
			op = " OR "
		}
		b.WriteByte('(')
		for i, kid := range e.Kids {
			if i > 0 {
				b.WriteString(op)
			}
			if !renderViewExpr(b, kid, outerAlias, base) {
				return false
			}
		}
		b.WriteByte(')')
		return true
	case sqlast.ExprNot:
		if e.Negated || len(e.Kids) != 1 {
			return false
		}
		b.WriteString("(NOT (")
		if !renderViewExpr(b, e.Kids[0], outerAlias, base) {
			return false
		}
		b.WriteString("))")
		return true
	case sqlast.ExprCompare:
		if e.Negated {
			return false
		}
		b.WriteByte('(')
		if !renderViewPath(b, e.Path, outerAlias, base) {
			return false
		}
		b.WriteByte(' ')
		b.WriteString(e.Op.String())
		b.WriteByte(' ')
		if e.RightPath != nil {
			if !renderViewPath(b, e.RightPath, outerAlias, base) {
				return false
			}
		} else {
			if !renderViewOperand(b, e.Value) {
				return false
			}
		}
		b.WriteByte(')')
		return true
	case sqlast.ExprIn:
		if len(e.List) == 0 {
			return false
		}
		b.WriteByte('(')
		if !renderViewPath(b, e.Path, outerAlias, base) {
			return false
		}
		if e.Negated {
			b.WriteString(" NOT IN (")
		} else {
			b.WriteString(" IN (")
		}
		for i, item := range e.List {
			if i > 0 {
				b.WriteString(", ")
			}
			if !renderViewOperand(b, item) {
				return false
			}
		}
		b.WriteString("))")
		return true
	case sqlast.ExprBetween:
		if len(e.List) != 2 {
			return false
		}
		b.WriteByte('(')
		if !renderViewPath(b, e.Path, outerAlias, base) {
			return false
		}
		if e.Negated {
			b.WriteString(" NOT BETWEEN ")
		} else {
			b.WriteString(" BETWEEN ")
		}
		if !renderViewOperand(b, e.List[0]) {
			return false
		}
		b.WriteString(" AND ")
		if !renderViewOperand(b, e.List[1]) {
			return false
		}
		b.WriteByte(')')
		return true
	case sqlast.ExprIsNull:
		b.WriteByte('(')
		if !renderViewPath(b, e.Path, outerAlias, base) {
			return false
		}
		if e.Negated {
			b.WriteString(" IS NOT NULL)")
		} else {
			b.WriteString(" IS NULL)")
		}
		return true
	case sqlast.ExprIsMissing:
		b.WriteByte('(')
		if !renderViewPath(b, e.Path, outerAlias, base) {
			return false
		}
		if e.Negated {
			b.WriteString(" IS NOT MISSING)")
		} else {
			b.WriteString(" IS MISSING)")
		}
		return true
	case sqlast.ExprLike:
		b.WriteByte('(')
		if !renderViewPath(b, e.Path, outerAlias, base) {
			return false
		}
		if e.Negated {
			b.WriteString(" NOT")
		}
		if e.Insensitive {
			b.WriteString(" ILIKE ")
		} else {
			b.WriteString(" LIKE ")
		}
		if e.Value.Kind != sqlast.OperandString {
			return false
		}
		b.WriteString(quoteSQLString(e.Value.Text))
		b.WriteByte(')')
		return true
	case sqlast.ExprRegex:
		if e.Value.Kind != sqlast.OperandString {
			return false
		}
		b.WriteByte('(')
		if !renderViewPath(b, e.Path, outerAlias, base) {
			return false
		}
		switch {
		case e.Negated && e.Insensitive:
			b.WriteString(" !~* ")
		case e.Negated:
			b.WriteString(" !~ ")
		case e.Insensitive:
			b.WriteString(" ~* ")
		default:
			b.WriteString(" ~ ")
		}
		b.WriteString(quoteSQLString(e.Value.Text))
		b.WriteByte(')')
		return true
	case sqlast.ExprContains:
		if e.Negated || e.Value.Kind != sqlast.OperandJSON {
			return false
		}
		b.WriteByte('(')
		if !renderViewPath(b, e.Path, outerAlias, base) {
			return false
		}
		b.WriteString(" @> ")
		b.WriteString(quoteSQLString(e.Value.Text))
		b.WriteByte(')')
		return true
	case sqlast.ExprConstant:
		if e.Value.Kind != sqlast.OperandBool {
			return false
		}
		if e.Value.Bool != e.Negated {
			b.WriteString("TRUE")
		} else {
			b.WriteString("FALSE")
		}
		return true
	case sqlast.ExprScalarCompare:
		if e.Negated {
			return false
		}
		b.WriteByte('(')
		if !renderViewScalar(b, e.ScalarLeft, outerAlias, base) {
			return false
		}
		b.WriteByte(' ')
		b.WriteString(e.Op.String())
		b.WriteByte(' ')
		if !renderViewScalar(b, e.ScalarRight, outerAlias, base) {
			return false
		}
		b.WriteByte(')')
		return true
	case sqlast.ExprScalarIsNull:
		b.WriteByte('(')
		if !renderViewScalar(b, e.ScalarLeft, outerAlias, base) {
			return false
		}
		if e.Negated {
			b.WriteString(" IS NOT NULL)")
		} else {
			b.WriteString(" IS NULL)")
		}
		return true
	case sqlast.ExprScalarTruth:
		if e.Negated {
			b.WriteString("(NOT (")
			if !renderViewScalar(b, e.ScalarLeft, outerAlias, base) {
				return false
			}
			b.WriteString("))")
			return true
		}
		b.WriteByte('(')
		if !renderViewScalar(b, e.ScalarLeft, outerAlias, base) {
			return false
		}
		b.WriteByte(')')
		return true
	default:
		return false
	}
}

type sqlViewTokenKind uint8

const (
	sqlTokEOF sqlViewTokenKind = iota
	sqlTokWord
	sqlTokQuotedIdent
	sqlTokString
	sqlTokLParen
	sqlTokRParen
	sqlTokDot
	sqlTokStar
	sqlTokSemicolon
	sqlTokOther
)

type sqlViewToken struct {
	kind  sqlViewTokenKind
	start int
	end   int
}

type sqlViewScanner struct {
	src string
	pos int
}

func isSQLIdentStartByte(c byte) bool {
	return c == '_' || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c >= 0x80
}

func isSQLIdentPartByte(c byte) bool {
	return isSQLIdentStartByte(c) || (c >= '0' && c <= '9')
}

func (sc *sqlViewScanner) skipIgnored() {
	n := len(sc.src)
	for sc.pos < n {
		c := sc.src[sc.pos]
		if c == ' ' || c == '\t' || c == '\n' || c == '\r' || c == '\v' || c == '\f' {
			sc.pos++
			continue
		}
		if c == '-' && sc.pos+1 < n && sc.src[sc.pos+1] == '-' {
			sc.pos += 2
			for sc.pos < n && sc.src[sc.pos] != '\n' {
				sc.pos++
			}
			continue
		}
		if c == '/' && sc.pos+1 < n && sc.src[sc.pos+1] == '*' {
			sc.pos += 2
			for sc.pos+1 < n && !(sc.src[sc.pos] == '*' && sc.src[sc.pos+1] == '/') {
				sc.pos++
			}
			if sc.pos+1 < n {
				sc.pos += 2
			} else {
				sc.pos = n
			}
			continue
		}
		break
	}
}

func (sc *sqlViewScanner) next() sqlViewToken {
	sc.skipIgnored()
	n := len(sc.src)
	if sc.pos >= n {
		return sqlViewToken{kind: sqlTokEOF, start: sc.pos, end: sc.pos}
	}
	start := sc.pos
	c := sc.src[sc.pos]

	// PostgreSQL E'...' escape string literal.
	if (c == 'E' || c == 'e') && sc.pos+1 < n && sc.src[sc.pos+1] == '\'' {
		sc.pos += 2
		for sc.pos < n {
			ch := sc.src[sc.pos]
			sc.pos++
			if ch == '\\' && sc.pos < n {
				sc.pos++
				continue
			}
			if ch == '\'' {
				if sc.pos < n && sc.src[sc.pos] == '\'' {
					sc.pos++
					continue
				}
				break
			}
		}
		return sqlViewToken{kind: sqlTokString, start: start, end: sc.pos}
	}

	// Single-quoted string literal.
	if c == '\'' {
		sc.pos++
		for sc.pos < n {
			if sc.src[sc.pos] == '\'' {
				sc.pos++
				if sc.pos < n && sc.src[sc.pos] == '\'' {
					sc.pos++
					continue
				}
				break
			}
			sc.pos++
		}
		return sqlViewToken{kind: sqlTokString, start: start, end: sc.pos}
	}

	// Double-quoted identifier.
	if c == '"' {
		sc.pos++
		for sc.pos < n {
			if sc.src[sc.pos] == '"' {
				sc.pos++
				if sc.pos < n && sc.src[sc.pos] == '"' {
					sc.pos++
					continue
				}
				break
			}
			sc.pos++
		}
		return sqlViewToken{kind: sqlTokQuotedIdent, start: start, end: sc.pos}
	}

	// Dollar-quoted string literal ($$...$$ or $tag$...$tag$).
	if c == '$' && sc.pos+1 < n && (sc.src[sc.pos+1] == '$' || isSQLIdentStartByte(sc.src[sc.pos+1])) {
		i := sc.pos + 1
		for i < n && sc.src[i] != '$' && isSQLIdentPartByte(sc.src[i]) {
			i++
		}
		if i < n && sc.src[i] == '$' {
			tag := sc.src[start : i+1]
			bodyStart := i + 1
			if rel := strings.Index(sc.src[bodyStart:], tag); rel >= 0 {
				sc.pos = bodyStart + rel + len(tag)
				return sqlViewToken{kind: sqlTokString, start: start, end: sc.pos}
			}
			sc.pos = n
			return sqlViewToken{kind: sqlTokString, start: start, end: sc.pos}
		}
	}

	// Unquoted identifier or keyword.
	if isSQLIdentStartByte(c) {
		sc.pos++
		for sc.pos < n && isSQLIdentPartByte(sc.src[sc.pos]) {
			sc.pos++
		}
		return sqlViewToken{kind: sqlTokWord, start: start, end: sc.pos}
	}

	sc.pos++
	switch c {
	case '(':
		return sqlViewToken{kind: sqlTokLParen, start: start, end: sc.pos}
	case ')':
		return sqlViewToken{kind: sqlTokRParen, start: start, end: sc.pos}
	case '.':
		return sqlViewToken{kind: sqlTokDot, start: start, end: sc.pos}
	case '*':
		return sqlViewToken{kind: sqlTokStar, start: start, end: sc.pos}
	case ';':
		return sqlViewToken{kind: sqlTokSemicolon, start: start, end: sc.pos}
	default:
		return sqlViewToken{kind: sqlTokOther, start: start, end: sc.pos}
	}
}

func findWildcardSpan(src string, pos int) (int, int, bool) {
	if pos < 0 || pos >= len(src) {
		return 0, 0, false
	}
	sc := sqlViewScanner{src: src, pos: pos}
	t1 := sc.next()
	if t1.kind == sqlTokStar {
		return t1.start, t1.end, true
	}
	if t1.kind != sqlTokWord && t1.kind != sqlTokQuotedIdent {
		return 0, 0, false
	}
	t2 := sc.next()
	if t2.kind != sqlTokDot {
		return 0, 0, false
	}
	t3 := sc.next()
	if t3.kind != sqlTokStar {
		return 0, 0, false
	}
	return t1.start, t3.end, true
}

func findFromRefSpan(src string, ref sqlast.TableRef) (int, int, bool) {
	if ref.Pos < 0 || ref.Pos >= len(src) {
		return 0, 0, false
	}
	sc := sqlViewScanner{src: src, pos: ref.Pos}
	t1 := sc.next()
	if t1.kind != sqlTokWord && t1.kind != sqlTokQuotedIdent {
		return 0, 0, false
	}
	start, end := t1.start, t1.end
	if ref.HasAlias {
		t2 := sc.next()
		if t2.kind == sqlTokWord && strings.EqualFold(src[t2.start:t2.end], "AS") {
			t3 := sc.next()
			if t3.kind != sqlTokWord && t3.kind != sqlTokQuotedIdent {
				return 0, 0, false
			}
			end = t3.end
		} else if t2.kind == sqlTokWord || t2.kind == sqlTokQuotedIdent {
			end = t2.end
		} else {
			return 0, 0, false
		}
	}
	return start, end, true
}

func findAsOfLastTokenEnd(src string, asOf *sqlast.AsOfSystemTime) (int, bool) {
	if asOf == nil || asOf.Pos < 0 || asOf.EndPos < asOf.Pos || asOf.EndPos > len(src) {
		return 0, false
	}
	sc := sqlViewScanner{src: src, pos: asOf.Pos}
	lastEnd := -1
	for {
		tok := sc.next()
		if tok.kind == sqlTokEOF || tok.start >= asOf.EndPos {
			break
		}
		if tok.end > asOf.EndPos {
			return 0, false
		}
		lastEnd = tok.end
	}
	if lastEnd <= asOf.Pos {
		return 0, false
	}
	return lastEnd, true
}

func isWhereTerminatorKeyword(word string) bool {
	return strings.EqualFold(word, "GROUP") ||
		strings.EqualFold(word, "HAVING") ||
		strings.EqualFold(word, "WINDOW") ||
		strings.EqualFold(word, "ORDER") ||
		strings.EqualFold(word, "LIMIT") ||
		strings.EqualFold(word, "OFFSET")
}

func findWhereExprSpan(src string, scanStart int) (int, int, bool) {
	if scanStart < 0 || scanStart > len(src) {
		return 0, 0, false
	}
	sc := sqlViewScanner{src: src, pos: scanStart}
	kw := sc.next()
	if kw.kind != sqlTokWord || !strings.EqualFold(src[kw.start:kw.end], "WHERE") {
		return 0, 0, false
	}
	depth := 0
	firstStart := -1
	lastEnd := -1
	for {
		tok := sc.next()
		if tok.kind == sqlTokEOF {
			break
		}
		if depth == 0 {
			if tok.kind == sqlTokSemicolon {
				break
			}
			if tok.kind == sqlTokWord && isWhereTerminatorKeyword(src[tok.start:tok.end]) {
				break
			}
		}
		if tok.kind == sqlTokLParen {
			depth++
		} else if tok.kind == sqlTokRParen {
			if depth == 0 {
				return 0, 0, false
			}
			depth--
		}
		if firstStart < 0 {
			firstStart = tok.start
		}
		lastEnd = tok.end
	}
	if depth != 0 || firstStart < 0 || lastEnd <= firstStart {
		return 0, 0, false
	}
	return firstStart, lastEnd, true
}

func applySQLTextEdits(src string, edits []sqlTextEdit) (string, bool) {
	if len(edits) == 0 {
		return src, true
	}
	slices.SortFunc(edits, func(a, b sqlTextEdit) int {
		if a.start != b.start {
			return a.start - b.start
		}
		return a.end - b.end
	})
	var b strings.Builder
	b.Grow(len(src) + 64)
	cursor := 0
	for _, edit := range edits {
		if edit.start < cursor || edit.end < edit.start || edit.end > len(src) {
			return "", false
		}
		b.WriteString(src[cursor:edit.start])
		b.WriteString(edit.replacement)
		cursor = edit.end
	}
	b.WriteString(src[cursor:])
	return b.String(), true
}
