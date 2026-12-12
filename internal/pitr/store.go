package pitr

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"bytes"
	"sort"
	"strings"
	"sync"
	"time"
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

// ValidateKey validates an object key against path traversal and malformed segments.
func ValidateKey(key string) error {
	if key == "" {
		return ErrInvalidKey
	}
	if strings.HasPrefix(key, "/") || strings.HasSuffix(key, "/") {
		return ErrInvalidKey
	}
	if strings.ContainsRune(key, '\x00') || strings.ContainsRune(key, '\\') {
		return ErrInvalidKey
	}
	parts := strings.Split(key, "/")
	for _, part := range parts {
		if part == "" || part == "." || part == ".." {
			return ErrInvalidKey
		}
	}
	return nil
}

// ValidatePrefix validates a listing prefix against path traversal and control bytes.
// An empty prefix is valid and matches all keys. A trailing slash is permitted.
func ValidatePrefix(prefix string) error {
	if prefix == "" {
		return nil
	}
	if strings.HasPrefix(prefix, "/") {
		return ErrInvalidKey
	}
	if strings.ContainsRune(prefix, '\x00') || strings.ContainsRune(prefix, '\\') {
		return ErrInvalidKey
	}
	trimmed := strings.TrimSuffix(prefix, "/")
	if trimmed == "" {
		return ErrInvalidKey
	}
	parts := strings.Split(trimmed, "/")
	for _, part := range parts {
		if part == "" || part == "." || part == ".." {
			return ErrInvalidKey
		}
	}
	return nil
}

type memoryObject struct {
	data    []byte
	etag    string
	modTime time.Time
}

// MemoryStore is a thread-safe, zero-dependency in-memory ObjectStore.
type MemoryStore struct {
	mu      sync.RWMutex
	objects map[string]memoryObject
}

// NewMemoryStore creates an empty MemoryStore.
func NewMemoryStore() *MemoryStore {
	return &MemoryStore{
		objects: make(map[string]memoryObject),
	}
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

	m.mu.Lock()
	m.objects[key] = memoryObject{
		data:    copied,
		etag:    etag,
		modTime: time.Now().UTC(),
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
	obj, ok := m.objects[key]
	if !ok {
		m.mu.RUnlock()
		return nil, ErrNotFound
	}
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
	obj, ok := m.objects[key]
	if !ok {
		m.mu.RUnlock()
		return nil, ObjectInfo{}, ErrNotFound
	}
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
	obj, ok := m.objects[key]
	if !ok {
		m.mu.RUnlock()
		return ObjectInfo{}, ErrNotFound
	}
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
	delete(m.objects, key)
	m.mu.Unlock()
	return nil
}

func (m *MemoryStore) List(ctx context.Context, prefix string) ([]ObjectInfo, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := ValidatePrefix(prefix); err != nil {
		return nil, err
	}
	m.mu.RLock()
	results := make([]ObjectInfo, 0, len(m.objects))
	for k, obj := range m.objects {
		if strings.HasPrefix(k, prefix) {
			results = append(results, ObjectInfo{
				Key:     k,
				Size:    int64(len(obj.data)),
				ETag:    obj.etag,
				ModTime: obj.modTime,
			})
		}
	}
	m.mu.RUnlock()
	sort.Slice(results, func(i, j int) bool {
		return results[i].Key < results[j].Key
	})
	return results, nil
}
