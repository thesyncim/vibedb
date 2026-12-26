package pitr

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/thesyncim/vibedb/internal/bytemap"
)

var (
	// ErrNotFound is returned when a requested object does not exist.
	ErrNotFound = errors.New("pitr: object not found")
	// ErrInvalidKey is returned when an object key or prefix fails safety validation.
	ErrInvalidKey = errors.New("pitr: invalid object key")
	// ErrCorrupted is returned when checksum, framing, or manifest verification fails.
	ErrCorrupted = errors.New("pitr: corrupted archive data")
	// ErrLSNGap is returned when WAL segments have a missing or non-contiguous LSN range.
	ErrLSNGap = errors.New("pitr: wal LSN gap detected")
	// ErrChainBroken is returned when a WAL segment's PrevSegmentSHA256 does not match the prior segment.
	ErrChainBroken = errors.New("pitr: wal sha256 chain broken")
	// ErrTargetOutOfRange is returned when a recovery target cannot be satisfied by the archive.
	ErrTargetOutOfRange = errors.New("pitr: recovery target out of range")
	// ErrEmptySegment is returned when encoding or archiving a segment with zero records.
	ErrEmptySegment = errors.New("pitr: empty wal segment")
	// ErrInvalidTarget is returned when a RecoveryTarget is malformed.
	ErrInvalidTarget = errors.New("pitr: invalid recovery target")
	// ErrConflict is returned when an archive write conflicts with an existing different object.
	ErrConflict = errors.New("pitr: archive conflict")
	// ErrInvalidChain is returned when an incremental backup manifest references
	// a missing, cyclic, or inconsistent parent/base backup chain.
	ErrInvalidChain = errors.New("pitr: invalid incremental backup chain")
	// ErrBackupHasDependents is returned when an operation attempts to delete a
	// backup still required by one or more retained incremental backups.
	ErrBackupHasDependents = errors.New("pitr: backup has dependent incremental backups")
	// ErrTransientIO marks a transient object-store I/O error eligible for
	// idempotent retry with exponential backoff.
	ErrTransientIO = errors.New("pitr: transient I/O error")
)

// ObjectInfo describes metadata about an object in an ObjectStore.
type ObjectInfo struct {
	Key     string
	Size    int64
	ETag    string
	ModTime time.Time
}

// ObjectStore is a pluggable off-host backup and WAL archive storage backend.
type ObjectStore interface {
	Put(ctx context.Context, key string, data []byte) error
	Get(ctx context.Context, key string) ([]byte, error)
	Head(ctx context.Context, key string) (ObjectInfo, error)
	Delete(ctx context.Context, key string) error
	List(ctx context.Context, prefix string) ([]ObjectInfo, error)
}

// PrehashedPutter is an optional ObjectStore extension for backends that can
// accept a caller-precomputed lowercase hex SHA-256 digest of data to avoid
// redundant hashing (e.g., S3 SigV4 X-Amz-Content-Sha256 or ETag generation).
type PrehashedPutter interface {
	PutWithSHA256(ctx context.Context, key string, data []byte, sha256HexDigest string) error
}

// StreamingObjectStore is an optional ObjectStore extension that streams an
// object body without buffering the entire payload in memory.
type StreamingObjectStore interface {
	Open(ctx context.Context, key string) (io.ReadCloser, ObjectInfo, error)
}

func validatePathSegments(s string) bool {
	for i := range len(s) {
		if s[i] == 0 || s[i] == '\\' {
			return false
		}
	}
	rest := s
	for {
		part, next, hasMore := strings.Cut(rest, "/")
		if part == "" || part == "." || part == ".." {
			return false
		}
		if !hasMore {
			return true
		}
		rest = next
	}
}

// ValidateKey validates an object key against path traversal and malformed segments.
func ValidateKey(key string) error {
	if key == "" || key[0] == '/' || key[len(key)-1] == '/' || !validatePathSegments(key) {
		return ErrInvalidKey
	}
	return nil
}

// ValidatePrefix validates a listing prefix against path traversal and control bytes.
// An empty prefix is valid and matches all keys. A trailing slash is permitted.
func ValidatePrefix(prefix string) error {
	if prefix == "" {
		return nil
	}
	if prefix[0] == '/' {
		return ErrInvalidKey
	}
	trimmed := strings.TrimSuffix(prefix, "/")
	if trimmed == "" || !validatePathSegments(trimmed) {
		return ErrInvalidKey
	}
	return nil
}

const memObjAlive uint8 = 1 << 0

type memoryObject struct {
	key     string
	data    []byte
	etag    string
	modTime time.Time
	flags   uint8
}

// MemoryStore is a thread-safe, zero-dependency in-memory ObjectStore.
type MemoryStore struct {
	mu      sync.RWMutex
	objIdx  bytemap.Table[uint32]
	objs    []memoryObject
	freeIdx []uint32
}

// NewMemoryStore creates an empty MemoryStore.
func NewMemoryStore() *MemoryStore {
	return &MemoryStore{}
}

func (m *MemoryStore) Put(ctx context.Context, key string, data []byte) error {
	return m.PutWithSHA256(ctx, key, data, "")
}

// PutWithSHA256 stores data at key using a caller-precomputed lowercase hex SHA-256
// digest as ETag when provided, avoiding redundant hashing of data.
func (m *MemoryStore) PutWithSHA256(ctx context.Context, key string, data []byte, sha256HexDigest string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := ValidateKey(key); err != nil {
		return err
	}
	etag := sha256HexDigest
	if etag == "" {
		sum := sha256.Sum256(data)
		etag = hex.EncodeToString(sum[:])
	} else {
		if !isValidSHA256Hex(etag) {
			return ErrCorrupted
		}
		if len(data) == 0 && etag != emptyPayloadSHA256 {
			return ErrCorrupted
		}
	}
	copied := make([]byte, len(data))
	copy(copied, data)
	obj := memoryObject{
		key:     key,
		data:    copied,
		etag:    etag,
		modTime: time.Now().UTC(),
		flags:   memObjAlive,
	}

	m.mu.Lock()
	if idx, ok := m.objIdx.GetString(key); ok {
		m.objs[idx] = obj
	} else {
		var idx uint32
		if n := len(m.freeIdx); n > 0 {
			idx = m.freeIdx[n-1]
			m.freeIdx = m.freeIdx[:n-1]
			m.objs[idx] = obj
		} else {
			idx = uint32(len(m.objs))
			m.objs = append(m.objs, obj)
		}
		m.objIdx.PutString(key, idx)
	}
	m.mu.Unlock()
	return nil
}

func (m *MemoryStore) Get(ctx context.Context, key string) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := ValidateKey(key); err != nil {
		return nil, err
	}
	m.mu.RLock()
	idx, ok := m.objIdx.GetString(key)
	if !ok {
		m.mu.RUnlock()
		return nil, ErrNotFound
	}
	obj := &m.objs[idx]
	out := make([]byte, len(obj.data))
	copy(out, obj.data)
	m.mu.RUnlock()
	return out, nil
}

// Open implements StreamingObjectStore over a copy of the stored object bytes.
func (m *MemoryStore) Open(ctx context.Context, key string) (io.ReadCloser, ObjectInfo, error) {
	if err := ctx.Err(); err != nil {
		return nil, ObjectInfo{}, err
	}
	if err := ValidateKey(key); err != nil {
		return nil, ObjectInfo{}, err
	}
	m.mu.RLock()
	idx, ok := m.objIdx.GetString(key)
	if !ok {
		m.mu.RUnlock()
		return nil, ObjectInfo{}, ErrNotFound
	}
	obj := &m.objs[idx]
	copied := make([]byte, len(obj.data))
	copy(copied, obj.data)
	info := ObjectInfo{
		Key:     key,
		Size:    int64(len(obj.data)),
		ETag:    obj.etag,
		ModTime: obj.modTime,
	}
	m.mu.RUnlock()
	return io.NopCloser(bytes.NewReader(copied)), info, nil
}

func (m *MemoryStore) Head(ctx context.Context, key string) (ObjectInfo, error) {
	if err := ctx.Err(); err != nil {
		return ObjectInfo{}, err
	}
	if err := ValidateKey(key); err != nil {
		return ObjectInfo{}, err
	}
	m.mu.RLock()
	idx, ok := m.objIdx.GetString(key)
	if !ok {
		m.mu.RUnlock()
		return ObjectInfo{}, ErrNotFound
	}
	obj := &m.objs[idx]
	info := ObjectInfo{
		Key:     key,
		Size:    int64(len(obj.data)),
		ETag:    obj.etag,
		ModTime: obj.modTime,
	}
	m.mu.RUnlock()
	return info, nil
}

func (m *MemoryStore) Delete(ctx context.Context, key string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := ValidateKey(key); err != nil {
		return err
	}
	m.mu.Lock()
	if idx, ok := m.objIdx.DeleteString(key); ok {
		m.objs[idx] = memoryObject{}
		m.freeIdx = append(m.freeIdx, idx)
	}
	m.mu.Unlock()
	return nil
}

// AppendList appends metadata for all stored objects matching prefix into dst
// and returns the extended slice, sorted by Key.
func (m *MemoryStore) AppendList(ctx context.Context, prefix string, dst []ObjectInfo) ([]ObjectInfo, error) {
	if err := ctx.Err(); err != nil {
		return dst, err
	}
	if err := ValidatePrefix(prefix); err != nil {
		return dst, err
	}
	start := len(dst)
	m.mu.RLock()
	for i := range m.objs {
		obj := &m.objs[i]
		if obj.flags&memObjAlive == 0 || !strings.HasPrefix(obj.key, prefix) {
			continue
		}
		dst = append(dst, ObjectInfo{
			Key:     obj.key,
			Size:    int64(len(obj.data)),
			ETag:    obj.etag,
			ModTime: obj.modTime,
		})
	}
	m.mu.RUnlock()
	added := dst[start:]
	slices.SortFunc(added, func(a, b ObjectInfo) int {
		return strings.Compare(a.Key, b.Key)
	})
	return dst, nil
}

func (m *MemoryStore) List(ctx context.Context, prefix string) ([]ObjectInfo, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := ValidatePrefix(prefix); err != nil {
		return nil, err
	}
	m.mu.RLock()
	results := make([]ObjectInfo, 0, m.objIdx.Len())
	for i := range m.objs {
		obj := &m.objs[i]
		if obj.flags&memObjAlive == 0 || !strings.HasPrefix(obj.key, prefix) {
			continue
		}
		results = append(results, ObjectInfo{
			Key:     obj.key,
			Size:    int64(len(obj.data)),
			ETag:    obj.etag,
			ModTime: obj.modTime,
		})
	}
	m.mu.RUnlock()
	slices.SortFunc(results, func(a, b ObjectInfo) int {
		return strings.Compare(a.Key, b.Key)
	})
	return results, nil
}
