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

// FileViewStore is a crash-safe, SHA-256-checksummed canonical binary store for
// distributed SQL view definitions. Writes use temp-file + fsync + atomic rename.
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

const viewStoreFormatVersion uint16 = 1

func encodeViewStoreFrame(views []driver.ViewInfo) []byte {
	sorted := make([]driver.ViewInfo, len(views))
	for i, v := range views {
		sorted[i] = driver.ViewInfo{
			Name:    v.Name,
			Query:   v.Query,
			Columns: slices.Clone(v.Columns),
			Outputs: slices.Clone(v.Outputs),
		}
	}
	slices.SortFunc(sorted, func(a, b driver.ViewInfo) int { return strings.Compare(a.Name, b.Name) })

	var buf []byte
	buf = append(buf, viewStoreMagic[:]...)
	buf = binary.LittleEndian.AppendUint16(buf, viewStoreFormatVersion)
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
	if ver := binary.LittleEndian.Uint16(payload[8:10]); ver != viewStoreFormatVersion {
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
		out = append(out, driver.ViewInfo{Name: name, Query: q, Columns: cols})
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
	if df, derr := os.Open(dir); derr == nil {
		_ = df.Sync()
		_ = df.Close()
	}
	return nil
}

type distributedViewRegistry struct {
	mu      sync.RWMutex
	views   map[string]driver.ViewInfo
	store   DistributedViewStore
	loadErr error
}

func (b *PostgreSQLBackend) viewRegistry() *distributedViewRegistry {
	b.viewsOnce.Do(func() {
		reg := &distributedViewRegistry{
			views: make(map[string]driver.ViewInfo),
			store: b.ViewStore,
		}
		if b.ViewStore != nil {
			loaded, err := b.ViewStore.Load(context.Background())
			if err != nil {
				reg.loadErr = err
			} else {
				for _, info := range loaded {
					if info.Name != "" {
						reg.views[info.Name] = driver.ViewInfo{
							Name:    info.Name,
							Query:   info.Query,
							Columns: slices.Clone(info.Columns),
							Outputs: slices.Clone(info.Outputs),
						}
					}
				}
			}
		}
		b.views = reg
	})
	return b.views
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
		out = append(out, driver.ViewInfo{
			Name:    info.Name,
			Query:   info.Query,
			Columns: slices.Clone(info.Columns),
			Outputs: slices.Clone(info.Outputs),
		})
	}
	slices.SortFunc(out, func(a, b driver.ViewInfo) int {
		return strings.Compare(a.Name, b.Name)
	})
	return out
}

func (r *distributedViewRegistry) ResolveSQLView(name string) (query.SQLViewDefinition, bool, error) {
	if r == nil {
		return query.SQLViewDefinition{}, false, nil
	}
	r.mu.RLock()
	info, ok := r.views[name]
	r.mu.RUnlock()
	if !ok {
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
		out = append(out, driver.ViewInfo{
			Name:    info.Name,
			Query:   info.Query,
			Columns: slices.Clone(info.Columns),
			Outputs: slices.Clone(info.Outputs),
		})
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
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.loadErr != nil {
		return r.loadErr
	}
	if hasTable != nil && hasTable(stmt.Name) {
		return fmt.Errorf("%w: %q", driver.ErrTableExists, stmt.Name)
	}
	if _, exists := r.views[stmt.Name]; exists {
		return fmt.Errorf("%w: %q", driver.ErrViewExists, stmt.Name)
	}
	querySQL := extractCreateViewQuery(text, stmt)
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
			delete(r.views, stmt.Name)
			return err
		}
	}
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
	return nil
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

// expandViewSQL rewrites any FROM/JOIN references to registered distributed
// views as CTEs prefixed onto the query in topological dependency order so
// nested views resolve cleanly and string literals / substrings are untouched.
func (r *distributedViewRegistry) expandViewSQL(text string) (string, bool) {
	if !r.hasAny() {
		return text, false
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	// Discover direct and transitive view dependencies.
	needed := make(map[string]driver.ViewInfo)
	queue := make([]driver.ViewInfo, 0, len(r.views))
	for _, info := range r.views {
		if sqlContainsIdentifier(text, info.Name) {
			needed[info.Name] = info
			queue = append(queue, info)
		}
	}
	if len(needed) == 0 {
		return text, false
	}
	for head := 0; head < len(queue); head++ {
		cur := queue[head]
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
		for _, dep := range names {
			if dep == name {
				continue
			}
			if sqlContainsIdentifier(info.Query, dep) {
				visit(dep)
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
	b.WriteString("WITH ")
	for i, v := range referenced {
		if i > 0 {
			b.WriteString(", ")
		}
		b.WriteString(quoteSQLIdentifier(v.Name))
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
	if len(trimmed) >= 4 && strings.EqualFold(trimmed[:4], "WITH") && (len(trimmed) == 4 || !isIdentByte(trimmed[4])) {
		b.WriteString(", ")
		b.WriteString(strings.TrimSpace(trimmed[4:]))
	} else {
		b.WriteByte(' ')
		b.WriteString(trimmed)
	}
	return b.String(), true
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
	if s.backend == nil {
		return nil, nil
	}
	return s.backend.viewRegistry().list(), nil
}
