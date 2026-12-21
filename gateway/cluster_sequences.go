package gateway

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	driver "github.com/thesyncim/vibedb/sql/driver"
)

// ErrSequenceStoreConflict reports a compare-and-save version mismatch on a
// CAS-fenced DistributedSequenceStore.
var ErrSequenceStoreConflict = errors.New("gateway: distributed sequence store version conflict")

const (
	maxClusterSequences   = 4096
	maxSequenceStoreBytes = 8 << 20
)

// ClusterSequenceRecord is the durable metadata and high-water state of one
// standalone distributed cluster sequence.
type ClusterSequenceRecord struct {
	Name       string
	DataType   string // "SMALLINT", "INTEGER", or "BIGINT"
	Increment  int64
	MinValue   int64
	MaxValue   int64
	Start      int64
	Cache      int64
	Cycle      bool
	LastValue  int64
	IsCalled   bool
	Generation uint64
}

// DistributedSequenceStore persists cluster sequence descriptors and durable
// high-water marks across gateway restarts or across frontends.
type DistributedSequenceStore interface {
	Load(ctx context.Context) ([]ClusterSequenceRecord, error)
	Save(ctx context.Context, sequences []ClusterSequenceRecord) error
}

// CASDistributedSequenceStore is an optional compare-and-save extension of
// DistributedSequenceStore for version-fenced persistence.
type CASDistributedSequenceStore interface {
	DistributedSequenceStore
	LoadVersioned(ctx context.Context) (version uint64, sequences []ClusterSequenceRecord, err error)
	CompareAndSave(ctx context.Context, expectedVersion uint64, sequences []ClusterSequenceRecord) (newVersion uint64, err error)
}

// fsyncDirHook is the directory-sync primitive used by gateway file-backed
// metadata stores (FileSequenceStore, FileStatisticsStore, FileViewStore).
// Tests may override it to deterministically inject EIO/ENOSPC on parent
// directory sync after atomic rename.
var fsyncDirHook = fsyncDir

// FileSequenceStore is a crash-safe, SHA-256-checksummed canonical binary
// store for distributed SQL sequence definitions and durable high-water marks.
// Writes use temp-file + chmod(0600) + fsync + atomic rename + directory sync.
type FileSequenceStore struct {
	path       string
	mu         sync.Mutex
	version    uint64
	durableErr error // non-nil after post-rename fsyncDir failure; cleared only by a clean LoadVersioned
}

var _ CASDistributedSequenceStore = (*FileSequenceStore)(nil)

// NewFileSequenceStore creates a FileSequenceStore persisted at path.
func NewFileSequenceStore(path string) (*FileSequenceStore, error) {
	if strings.TrimSpace(path) == "" {
		return nil, fmt.Errorf("gateway: empty sequence store path")
	}
	clean := filepath.Clean(path)
	if err := os.MkdirAll(filepath.Dir(clean), 0o700); err != nil {
		return nil, fmt.Errorf("gateway: create sequence store dir: %w", err)
	}
	return &FileSequenceStore{path: clean}, nil
}

var sequenceStoreMagic = [8]byte{'V', 'D', 'B', 'S', 'E', 'Q', 0, 0}

const (
	sequenceStoreFormatVersion uint16 = 1
	seqFlagCycle               byte   = 1 << 0
	seqFlagIsCalled            byte   = 1 << 1
)

func encodeSequenceStoreFrame(version uint64, sequences []ClusterSequenceRecord) []byte {
	sorted := slices.Clone(sequences)
	slices.SortFunc(sorted, func(a, b ClusterSequenceRecord) int {
		return strings.Compare(a.Name, b.Name)
	})

	var buf []byte
	buf = append(buf, sequenceStoreMagic[:]...)
	buf = binary.LittleEndian.AppendUint16(buf, sequenceStoreFormatVersion)
	buf = binary.LittleEndian.AppendUint64(buf, version)
	buf = binary.LittleEndian.AppendUint32(buf, uint32(len(sorted)))
	appendStr := func(s string) {
		buf = binary.LittleEndian.AppendUint32(buf, uint32(len(s)))
		buf = append(buf, s...)
	}
	for _, rec := range sorted {
		dt := rec.DataType
		if dt == "" {
			dt = "BIGINT"
		}
		appendStr(rec.Name)
		appendStr(dt)
		buf = binary.LittleEndian.AppendUint64(buf, uint64(rec.Increment))
		buf = binary.LittleEndian.AppendUint64(buf, uint64(rec.MinValue))
		buf = binary.LittleEndian.AppendUint64(buf, uint64(rec.MaxValue))
		buf = binary.LittleEndian.AppendUint64(buf, uint64(rec.Start))
		buf = binary.LittleEndian.AppendUint64(buf, uint64(rec.Cache))
		buf = binary.LittleEndian.AppendUint64(buf, uint64(rec.LastValue))
		buf = binary.LittleEndian.AppendUint64(buf, rec.Generation)
		var flags byte
		if rec.Cycle {
			flags |= seqFlagCycle
		}
		if rec.IsCalled {
			flags |= seqFlagIsCalled
		}
		buf = append(buf, flags)
	}
	sum := sha256.Sum256(buf)
	buf = append(buf, sum[:]...)
	return buf
}

func decodeSequenceStoreFrame(raw []byte) (uint64, []ClusterSequenceRecord, error) {
	const headerLen = 8 + 2 + 8 + 4
	if len(raw) < headerLen+sha256.Size {
		return 0, nil, fmt.Errorf("%w: truncated sequence store frame (%d bytes)", driver.ErrSequenceStateCorrupt, len(raw))
	}
	payload := raw[:len(raw)-sha256.Size]
	trailer := raw[len(raw)-sha256.Size:]
	sum := sha256.Sum256(payload)
	if !bytes.Equal(sum[:], trailer) {
		return 0, nil, fmt.Errorf("%w: sequence store checksum mismatch", driver.ErrSequenceStateCorrupt)
	}
	if !bytes.Equal(payload[:8], sequenceStoreMagic[:]) {
		return 0, nil, fmt.Errorf("%w: invalid sequence store magic", driver.ErrSequenceStateCorrupt)
	}
	if ver := binary.LittleEndian.Uint16(payload[8:10]); ver != sequenceStoreFormatVersion {
		return 0, nil, fmt.Errorf("%w: unsupported sequence store version %d", driver.ErrSequenceStateCorrupt, ver)
	}
	storeVersion := binary.LittleEndian.Uint64(payload[10:18])
	count := binary.LittleEndian.Uint32(payload[18:22])
	if count > maxClusterSequences {
		return 0, nil, fmt.Errorf("%w: sequence count %d exceeds limit %d", driver.ErrSequenceStateCorrupt, count, maxClusterSequences)
	}
	pos := headerLen
	readStr := func() (string, error) {
		if pos+4 > len(payload) {
			return "", fmt.Errorf("%w: truncated sequence store string length", driver.ErrSequenceStateCorrupt)
		}
		n := int(binary.LittleEndian.Uint32(payload[pos : pos+4]))
		pos += 4
		if n < 0 || pos+n > len(payload) {
			return "", fmt.Errorf("%w: truncated sequence store string payload", driver.ErrSequenceStateCorrupt)
		}
		s := string(payload[pos : pos+n])
		pos += n
		return s, nil
	}
	readU64 := func() (uint64, error) {
		if pos+8 > len(payload) {
			return 0, fmt.Errorf("%w: truncated sequence store integer", driver.ErrSequenceStateCorrupt)
		}
		v := binary.LittleEndian.Uint64(payload[pos : pos+8])
		pos += 8
		return v, nil
	}
	out := make([]ClusterSequenceRecord, 0, min(int(count), 1024))
	seen := make(map[string]struct{}, min(int(count), 1024))
	for i := uint32(0); i < count; i++ {
		name, err := readStr()
		if err != nil {
			return 0, nil, err
		}
		if _, dup := seen[name]; dup {
			return 0, nil, fmt.Errorf("%w: duplicate sequence %q", driver.ErrSequenceStateCorrupt, name)
		}
		seen[name] = struct{}{}
		dt, err := readStr()
		if err != nil {
			return 0, nil, err
		}
		incU, err := readU64()
		if err != nil {
			return 0, nil, err
		}
		minU, err := readU64()
		if err != nil {
			return 0, nil, err
		}
		maxU, err := readU64()
		if err != nil {
			return 0, nil, err
		}
		startU, err := readU64()
		if err != nil {
			return 0, nil, err
		}
		cacheU, err := readU64()
		if err != nil {
			return 0, nil, err
		}
		lastU, err := readU64()
		if err != nil {
			return 0, nil, err
		}
		gen, err := readU64()
		if err != nil {
			return 0, nil, err
		}
		if pos >= len(payload) {
			return 0, nil, fmt.Errorf("%w: truncated sequence store flags", driver.ErrSequenceStateCorrupt)
		}
		flags := payload[pos]
		pos++
		if flags&^(seqFlagCycle|seqFlagIsCalled) != 0 {
			return 0, nil, fmt.Errorf("%w: unknown sequence store flags 0x%x", driver.ErrSequenceStateCorrupt, flags)
		}
		rec := ClusterSequenceRecord{
			Name:       name,
			DataType:   dt,
			Increment:  int64(incU),
			MinValue:   int64(minU),
			MaxValue:   int64(maxU),
			Start:      int64(startU),
			Cache:      int64(cacheU),
			Cycle:      flags&seqFlagCycle != 0,
			LastValue:  int64(lastU),
			IsCalled:   flags&seqFlagIsCalled != 0,
			Generation: gen,
		}
		if err := validateClusterSequenceRecord(rec); err != nil {
			return 0, nil, fmt.Errorf("%w: %v", driver.ErrSequenceStateCorrupt, err)
		}
		out = append(out, rec)
	}
	if pos != len(payload) {
		return 0, nil, fmt.Errorf("%w: trailing bytes in sequence store frame", driver.ErrSequenceStateCorrupt)
	}
	return storeVersion, out, nil
}

func (s *FileSequenceStore) Load(ctx context.Context) ([]ClusterSequenceRecord, error) {
	_, records, err := s.LoadVersioned(ctx)
	return records, err
}

func (s *FileSequenceStore) LoadVersioned(ctx context.Context) (uint64, []ClusterSequenceRecord, error) {
	if err := ctx.Err(); err != nil {
		return 0, nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.durableErr != nil {
		dir := filepath.Dir(s.path)
		if syncErr := fsyncDirHook(dir); syncErr != nil {
			durErr := fmt.Errorf("gateway: sync sequence store directory %q: %w: %w", dir, ErrCommitOutcomeUnknown, syncErr)
			s.durableErr = durErr
			return 0, nil, durErr
		}
	}
	file, err := os.Open(s.path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			s.version = 0
			s.durableErr = nil
			return 0, nil, nil
		}
		return 0, nil, err
	}
	info, statErr := file.Stat()
	if statErr != nil {
		_ = file.Close()
		return 0, nil, statErr
	}
	if info.Size() > maxSequenceStoreBytes {
		_ = file.Close()
		return 0, nil, fmt.Errorf("%w: sequence store exceeds %d bytes", driver.ErrSequenceStateCorrupt, maxSequenceStoreBytes)
	}
	raw, readErr := io.ReadAll(io.LimitReader(file, maxSequenceStoreBytes+1))
	closeErr := file.Close()
	if readErr != nil {
		return 0, nil, readErr
	}
	if closeErr != nil {
		return 0, nil, closeErr
	}
	if len(raw) > maxSequenceStoreBytes {
		return 0, nil, fmt.Errorf("%w: sequence store exceeds %d bytes", driver.ErrSequenceStateCorrupt, maxSequenceStoreBytes)
	}
	version, records, err := decodeSequenceStoreFrame(raw)
	if err != nil {
		return 0, nil, err
	}
	s.version = version
	s.durableErr = nil
	return version, records, nil
}

func (s *FileSequenceStore) Save(ctx context.Context, sequences []ClusterSequenceRecord) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.durableErr != nil {
		return s.durableErr
	}
	_, err := s.saveLocked(s.version+1, sequences)
	return err
}

func (s *FileSequenceStore) CompareAndSave(
	ctx context.Context,
	expectedVersion uint64,
	sequences []ClusterSequenceRecord,
) (uint64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.durableErr != nil {
		return 0, s.durableErr
	}
	if expectedVersion != s.version {
		return 0, ErrSequenceStoreConflict
	}
	return s.saveLocked(s.version+1, sequences)
}

func (s *FileSequenceStore) saveLocked(nextVersion uint64, sequences []ClusterSequenceRecord) (uint64, error) {
	raw := encodeSequenceStoreFrame(nextVersion, sequences)
	if len(raw) > maxSequenceStoreBytes {
		return 0, fmt.Errorf("gateway: sequence store frame exceeds %d bytes", maxSequenceStoreBytes)
	}
	dir := filepath.Dir(s.path)
	tmp, err := os.CreateTemp(dir, ".sequences-*.tmp")
	if err != nil {
		return 0, err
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
		return 0, err
	}
	if _, err := tmp.Write(raw); err != nil {
		_ = tmp.Close()
		return 0, err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return 0, err
	}
	if err := tmp.Close(); err != nil {
		return 0, err
	}
	if err := os.Rename(tmpPath, s.path); err != nil {
		return 0, err
	}
	cleanup = false
	if err := fsyncDirHook(dir); err != nil {
		durErr := fmt.Errorf("gateway: sync sequence store directory %q: %w: %w", dir, ErrCommitOutcomeUnknown, err)
		s.durableErr = durErr
		return 0, durErr
	}
	s.version = nextVersion
	return nextVersion, nil
}

type runtimeClusterSequence struct {
	mu             sync.Mutex
	meta           ClusterSequenceRecord
	curValue       int64
	curCalled      bool
	blockRemaining int64
	dropped        bool
}

// clusterSequenceManager coordinates durable standalone sequences across
// concurrent cluster sessions and restarts.
//
// Strict lock hierarchy (never reversed):
//
//	m.mu -> rt.mu -> m.persistMu
type clusterSequenceManager struct {
	mu        sync.RWMutex
	sequences map[string]*runtimeClusterSequence
	nextGen   uint64

	persistMu    sync.Mutex
	persisted    map[string]ClusterSequenceRecord
	store        DistributedSequenceStore
	casStore     CASDistributedSequenceStore
	keyed        KeyedSequenceStore
	storeVersion uint64

	loadErr   error
	poisonErr atomic.Pointer[error]
}

func (m *clusterSequenceManager) durableFailure() error {
	if m == nil {
		return nil
	}
	if p := m.poisonErr.Load(); p != nil {
		return *p
	}
	return nil
}

func (m *clusterSequenceManager) poison(err error) {
	if m == nil || err == nil {
		return
	}
	cp := err
	m.poisonErr.CompareAndSwap(nil, &cp)
}

// Reload reconciles the manager's in-memory sequence state against its backing
// DistributedSequenceStore and clears any prior durability poison only after a
// clean, checksum-verified load succeeds.
func (m *clusterSequenceManager) Reload(ctx context.Context) error {
	if m == nil || m.store == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	// Drain any in-flight per-sequence operations (which acquire rt.mu while
	// holding m.mu.RLock) before taking persistMu so lock order m.mu -> rt.mu ->
	// persistMu is preserved and no stale runtime sequence can persist after reload.
	for _, rt := range m.sequences {
		rt.mu.Lock()
		rt.mu.Unlock()
	}
	m.persistMu.Lock()
	defer m.persistMu.Unlock()

	var (
		version uint64
		loaded  []ClusterSequenceRecord
		err     error
	)
	if m.casStore != nil {
		version, loaded, err = m.casStore.LoadVersioned(ctx)
	} else {
		loaded, err = m.store.Load(ctx)
	}
	if err != nil {
		if errors.Is(err, ErrCommitOutcomeUnknown) {
			cp := err
			m.poisonErr.Store(&cp)
		} else {
			m.loadErr = err
		}
		return err
	}
	newSeqs := make(map[string]*runtimeClusterSequence, len(loaded))
	newPersisted := make(map[string]ClusterSequenceRecord, len(loaded))
	maxGen := m.nextGen
	for _, rec := range loaded {
		if rec.DataType == "" {
			rec.DataType = "BIGINT"
		}
		if err := validateClusterSequenceRecord(rec); err != nil {
			corruptErr := fmt.Errorf("%w: %v", driver.ErrSequenceStateCorrupt, err)
			m.loadErr = corruptErr
			return corruptErr
		}
		if rec.Generation > maxGen {
			maxGen = rec.Generation
		}
		newSeqs[rec.Name] = &runtimeClusterSequence{
			meta:           rec,
			curValue:       rec.LastValue,
			curCalled:      rec.IsCalled,
			blockRemaining: 0,
		}
		newPersisted[rec.Name] = rec
	}
	m.sequences = newSeqs
	m.persisted = newPersisted
	m.storeVersion = version
	m.nextGen = maxGen
	m.loadErr = nil
	m.poisonErr.Store(nil)
	return nil
}

var _ query.SequenceProvider = (*clusterSequenceManager)(nil)

func newClusterSequenceManager(store DistributedSequenceStore) *clusterSequenceManager {
	mgr := &clusterSequenceManager{
		sequences: make(map[string]*runtimeClusterSequence),
		persisted: make(map[string]ClusterSequenceRecord),
		store:     store,
	}
	if keyed, ok := store.(KeyedSequenceStore); ok {
		mgr.keyed = keyed
	} else if cas, ok := store.(CASDistributedSequenceStore); ok {
		mgr.casStore = cas
	}
	if store != nil {
		var (
			version uint64
			loaded  []ClusterSequenceRecord
			err     error
		)
		if mgr.casStore != nil {
			version, loaded, err = mgr.casStore.LoadVersioned(context.Background())
		} else {
			loaded, err = store.Load(context.Background())
		}
		if err != nil {
			mgr.loadErr = err
			return mgr
		}
		mgr.storeVersion = version
		for _, rec := range loaded {
			if rec.DataType == "" {
				rec.DataType = "BIGINT"
			}
			if err := validateClusterSequenceRecord(rec); err != nil {
				mgr.loadErr = fmt.Errorf("%w: %v", driver.ErrSequenceStateCorrupt, err)
				return mgr
			}
			if rec.Generation > mgr.nextGen {
				mgr.nextGen = rec.Generation
			}
			mgr.sequences[rec.Name] = &runtimeClusterSequence{
				meta:           rec,
				curValue:       rec.LastValue,
				curCalled:      rec.IsCalled,
				blockRemaining: 0,
			}
			mgr.persisted[rec.Name] = rec
		}
	}
	return mgr
}

func (b *PostgreSQLBackend) sequenceManager() *clusterSequenceManager {
	b.sequencesOnce.Do(func() {
		store := b.SequenceStore
		if store == nil {
			if fvs, ok := b.ViewStore.(*FileViewStore); ok && fvs != nil && fvs.path != "" {
				seqPath := strings.TrimSuffix(fvs.path, ".views") + ".sequences"
				if seqPath == fvs.path {
					seqPath = fvs.path + ".sequences"
				}
				if derived, err := NewFileSequenceStore(seqPath); err == nil {
					store = derived
				}
			}
		}
		mgr := newClusterSequenceManager(store)
		b.sequences = mgr
		if b.Executor != nil {
			driver.BindClusterSequenceProvider(b.Executor.clusterIDGen(), mgr)
		}
	})
	return b.sequences
}

func (s *postgresSession) sequenceSession() *clusterSequenceSession {
	if s.seqSession == nil && s.backend != nil {
		s.seqSession = &clusterSequenceSession{
			mgr:     s.backend.sequenceManager(),
			session: s,
		}
	}
	return s.seqSession
}

func (s *postgresSession) Sequences(ctx context.Context) ([]driver.SequenceInfo, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if s.txDDL != nil {
		seqs := s.txDDL.sequenceInfos()
		if s.database != "" {
			for i := range seqs {
				seqs[i].Catalog = s.database
			}
		}
		return seqs, nil
	}
	if s.backend == nil {
		return nil, nil
	}
	seqs, err := s.backend.sequenceManager().ListSequences()
	if err != nil || len(seqs) == 0 || s.database == "" {
		return seqs, err
	}
	for i := range seqs {
		seqs[i].Catalog = s.database
	}
	return seqs, nil
}

func (s *postgresSession) hasClusterRelation(name string) bool {
	if s.backend == nil {
		return false
	}
	if s.backend.Executor != nil && s.backend.Executor.catalog != nil {
		if snap := s.backend.Executor.catalog.Current(); snap != nil {
			for _, prof := range snap.ReplicatedTableProfiles() {
				if prof.Table == name {
					return true
				}
			}
		}
	}
	if s.backend.viewRegistry().hasRelation(name) {
		return true
	}
	return false
}

func clusterSequenceTypeBounds(dataType string) (int64, int64) {
	switch strings.ToUpper(dataType) {
	case "SMALLINT":
		return math.MinInt16, math.MaxInt16
	case "INTEGER":
		return math.MinInt32, math.MaxInt32
	default:
		return math.MinInt64, math.MaxInt64
	}
}

func validateClusterSequenceRecord(rec ClusterSequenceRecord) error {
	if strings.TrimSpace(rec.Name) == "" {
		return fmt.Errorf("%w: empty sequence name", driver.ErrInvalidSequenceDefinition)
	}
	dt := strings.ToUpper(rec.DataType)
	if dt == "" {
		dt = "BIGINT"
	}
	switch dt {
	case "SMALLINT", "INTEGER", "BIGINT":
	default:
		return fmt.Errorf("%w: unsupported sequence data type %q", driver.ErrInvalidSequenceDefinition, rec.DataType)
	}
	typeMin, typeMax := clusterSequenceTypeBounds(dt)
	if rec.Increment == 0 {
		return fmt.Errorf("%w: sequence %q INCREMENT must not be zero", driver.ErrInvalidSequenceDefinition, rec.Name)
	}
	if rec.MinValue < typeMin {
		return fmt.Errorf("%w: sequence %q MINVALUE (%d) is out of range for %s", driver.ErrInvalidSequenceDefinition, rec.Name, rec.MinValue, dt)
	}
	if rec.MaxValue > typeMax {
		return fmt.Errorf("%w: sequence %q MAXVALUE (%d) is out of range for %s", driver.ErrInvalidSequenceDefinition, rec.Name, rec.MaxValue, dt)
	}
	if rec.MinValue >= rec.MaxValue {
		return fmt.Errorf("%w: sequence %q MINVALUE (%d) must be less than MAXVALUE (%d)", driver.ErrInvalidSequenceDefinition, rec.Name, rec.MinValue, rec.MaxValue)
	}
	if rec.Start < rec.MinValue || rec.Start > rec.MaxValue {
		return fmt.Errorf("%w: sequence %q START (%d) must be between MINVALUE (%d) and MAXVALUE (%d)", driver.ErrInvalidSequenceDefinition, rec.Name, rec.Start, rec.MinValue, rec.MaxValue)
	}
	if rec.Cache < 1 {
		return fmt.Errorf("%w: sequence %q CACHE (%d) must be greater than zero", driver.ErrInvalidSequenceDefinition, rec.Name, rec.Cache)
	}
	if rec.LastValue < rec.MinValue || rec.LastValue > rec.MaxValue {
		return fmt.Errorf("%w: sequence %q value (%d) is out of bounds [%d, %d]", driver.ErrSequenceValueOutOfRange, rec.Name, rec.LastValue, rec.MinValue, rec.MaxValue)
	}
	return nil
}

func buildClusterSequenceRecord(name string, opts sqlast.SequenceOptions, gen uint64) (ClusterSequenceRecord, error) {
	dt := "BIGINT"
	if opts.HasDataType {
		dt = strings.ToUpper(opts.DataType)
	}
	typeMin, typeMax := clusterSequenceTypeBounds(dt)

	inc := int64(1)
	if opts.HasIncrement {
		inc = opts.Increment
	}
	if inc == 0 {
		return ClusterSequenceRecord{}, fmt.Errorf("%w: INCREMENT must not be zero", driver.ErrInvalidSequenceDefinition)
	}

	var minVal, maxVal int64
	if inc > 0 {
		minVal = 1
		maxVal = typeMax
	} else {
		minVal = typeMin
		maxVal = -1
	}
	if opts.HasMinValue {
		minVal = opts.MinValue
	}
	if opts.HasMaxValue {
		maxVal = opts.MaxValue
	}
	if minVal < typeMin {
		return ClusterSequenceRecord{}, fmt.Errorf("%w: MINVALUE (%d) is out of range for sequence data type %s", driver.ErrInvalidSequenceDefinition, minVal, dt)
	}
	if maxVal > typeMax {
		return ClusterSequenceRecord{}, fmt.Errorf("%w: MAXVALUE (%d) is out of range for sequence data type %s", driver.ErrInvalidSequenceDefinition, maxVal, dt)
	}
	if minVal >= maxVal {
		return ClusterSequenceRecord{}, fmt.Errorf("%w: MINVALUE (%d) must be less than MAXVALUE (%d)", driver.ErrInvalidSequenceDefinition, minVal, maxVal)
	}

	var start int64
	if inc > 0 {
		start = minVal
	} else {
		start = maxVal
	}
	if opts.HasStart {
		start = opts.Start
	}
	if start < minVal {
		return ClusterSequenceRecord{}, fmt.Errorf("%w: START value (%d) cannot be less than MINVALUE (%d)", driver.ErrInvalidSequenceDefinition, start, minVal)
	}
	if start > maxVal {
		return ClusterSequenceRecord{}, fmt.Errorf("%w: START value (%d) cannot be greater than MAXVALUE (%d)", driver.ErrInvalidSequenceDefinition, start, maxVal)
	}

	cache := int64(1)
	if opts.HasCache {
		cache = opts.Cache
	}
	if cache < 1 {
		return ClusterSequenceRecord{}, fmt.Errorf("%w: CACHE (%d) must be greater than zero", driver.ErrInvalidSequenceDefinition, cache)
	}

	rec := ClusterSequenceRecord{
		Name:       name,
		DataType:   dt,
		Increment:  inc,
		MinValue:   minVal,
		MaxValue:   maxVal,
		Start:      start,
		Cache:      cache,
		Cycle:      opts.HasCycle && opts.Cycle,
		LastValue:  start,
		IsCalled:   false,
		Generation: gen,
	}
	if err := validateClusterSequenceRecord(rec); err != nil {
		return ClusterSequenceRecord{}, err
	}
	return rec, nil
}

func (m *clusterSequenceManager) persistUpsert(ctx context.Context, rec ClusterSequenceRecord) error {
	m.persistMu.Lock()
	defer m.persistMu.Unlock()
	if err := m.durableFailure(); err != nil {
		return err
	}
	if m.keyed != nil {
		var prior *ClusterSequenceRecord
		if known, ok := m.persisted[rec.Name]; ok {
			prior = &known
		}
		return m.swapKeyedLocked(ctx, rec.Name, prior, &rec)
	}
	prev, hadPrev := m.persisted[rec.Name]
	m.persisted[rec.Name] = rec
	if err := m.savePersistedLocked(ctx); err != nil {
		if hadPrev {
			m.persisted[rec.Name] = prev
		} else {
			delete(m.persisted, rec.Name)
		}
		return err
	}
	return nil
}

func (m *clusterSequenceManager) persistDelete(ctx context.Context, name string) error {
	m.persistMu.Lock()
	defer m.persistMu.Unlock()
	if err := m.durableFailure(); err != nil {
		return err
	}
	prev, hadPrev := m.persisted[name]
	if !hadPrev {
		return nil
	}
	if m.keyed != nil {
		return m.swapKeyedLocked(ctx, name, &prev, nil)
	}
	delete(m.persisted, name)
	if err := m.savePersistedLocked(ctx); err != nil {
		m.persisted[name] = prev
		return err
	}
	return nil
}

func (m *clusterSequenceManager) savePersistedLocked(ctx context.Context) error {
	if m.store == nil {
		return nil
	}
	snapshot := make([]ClusterSequenceRecord, 0, len(m.persisted))
	for _, rec := range m.persisted {
		snapshot = append(snapshot, rec)
	}
	if m.casStore != nil {
		nextVersion, err := m.casStore.CompareAndSave(ctx, m.storeVersion, snapshot)
		if err != nil {
			if errors.Is(err, ErrCommitOutcomeUnknown) {
				m.poison(err)
			}
			return err
		}
		m.storeVersion = nextVersion
		return nil
	}
	if err := m.store.Save(ctx, snapshot); err != nil {
		if errors.Is(err, ErrCommitOutcomeUnknown) {
			m.poison(err)
		}
		return err
	}
	return nil
}

func (m *clusterSequenceManager) CreateSequence(
	ctx context.Context,
	stmt *sqlast.CreateSequenceStmt,
	hasRelation func(string) bool,
) error {
	if stmt == nil {
		return ErrMalformedRequest
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	name := normalizeClusterSequenceName(stmt.Name)
	if name == "" {
		return fmt.Errorf("%w: empty sequence name", driver.ErrInvalidSequenceDefinition)
	}
	m.adopt(name)

	m.mu.Lock()
	defer m.mu.Unlock()
	if m.loadErr != nil {
		return m.loadErr
	}
	if err := m.durableFailure(); err != nil {
		return err
	}
	if m.liveLocked(name) {
		if stmt.IfNotExists {
			return nil
		}
		return fmt.Errorf("%w: %q", driver.ErrSequenceExists, name)
	}
	if hasRelation != nil && hasRelation(name) {
		return fmt.Errorf("%w: relation %q already exists", driver.ErrSequenceExists, name)
	}
	if len(m.sequences) >= maxClusterSequences {
		return fmt.Errorf("%w: sequence limit %d reached", driver.ErrTooManySequences, maxClusterSequences)
	}

	gen := m.nextGen + 1
	rec, err := buildClusterSequenceRecord(name, stmt.Options, gen)
	if err != nil {
		return err
	}
	if err := m.persistUpsert(ctx, rec); err != nil {
		var stale *sequenceStaleError
		if errors.As(err, &stale) && stale.found {
			// Another gateway owns the name. Adopt it and keep it listed.
			m.sequences[name] = &runtimeClusterSequence{meta: stale.fresh, curValue: stale.fresh.LastValue, curCalled: stale.fresh.IsCalled}
			if listed, ok := m.keyed.(interface {
				ensureListed(context.Context, string) error
			}); ok {
				if err := listed.ensureListed(ctx, name); err != nil {
					return err
				}
			}
			if stmt.IfNotExists {
				return nil
			}
			return fmt.Errorf("%w: %q", driver.ErrSequenceExists, name)
		}
		return err
	}
	if m.keyed != nil {
		m.persistMu.Lock()
		rec = m.persisted[name]
		m.persistMu.Unlock()
		gen = max(gen, rec.Generation)
	}
	m.nextGen = gen
	m.sequences[name] = &runtimeClusterSequence{
		meta:           rec,
		curValue:       rec.Start,
		curCalled:      false,
		blockRemaining: 0,
	}
	return nil
}

func (m *clusterSequenceManager) AlterSequence(
	ctx context.Context,
	stmt *sqlast.AlterSequenceStmt,
) error {
	if stmt == nil {
		return ErrMalformedRequest
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	name := normalizeClusterSequenceName(stmt.Name)
	if name == "" {
		return fmt.Errorf("%w: empty sequence name", driver.ErrInvalidSequenceDefinition)
	}
	m.adopt(name)

	m.mu.Lock()
	defer m.mu.Unlock()
	if m.loadErr != nil {
		return m.loadErr
	}
	if err := m.durableFailure(); err != nil {
		return err
	}
	rt, exists := m.sequences[name]
	if !exists {
		if stmt.IfExists {
			return nil
		}
		return fmt.Errorf("%w: %q", driver.ErrSequenceNotFound, name)
	}

	rt.mu.Lock()
	defer rt.mu.Unlock()
	if rt.dropped {
		if stmt.IfExists {
			return nil
		}
		return fmt.Errorf("%w: %q", driver.ErrSequenceNotFound, name)
	}

	opts := stmt.Options
	updated := rt.meta
	dt := updated.DataType
	if dt == "" {
		dt = "BIGINT"
	}
	if opts.HasDataType {
		dt = strings.ToUpper(opts.DataType)
		updated.DataType = dt
	}
	typeMin, typeMax := clusterSequenceTypeBounds(dt)

	if opts.HasIncrement {
		if opts.Increment == 0 {
			return fmt.Errorf("%w: INCREMENT must not be zero", driver.ErrInvalidSequenceDefinition)
		}
		updated.Increment = opts.Increment
	}
	if opts.NoMinValue {
		if updated.Increment > 0 {
			updated.MinValue = 1
		} else {
			updated.MinValue = typeMin
		}
	} else if opts.HasMinValue {
		updated.MinValue = opts.MinValue
	}
	if opts.NoMaxValue {
		if updated.Increment > 0 {
			updated.MaxValue = typeMax
		} else {
			updated.MaxValue = -1
		}
	} else if opts.HasMaxValue {
		updated.MaxValue = opts.MaxValue
	}
	if opts.HasDataType {
		if updated.MinValue < typeMin {
			updated.MinValue = typeMin
		}
		if updated.MaxValue > typeMax {
			updated.MaxValue = typeMax
		}
	}
	if updated.MinValue < typeMin {
		return fmt.Errorf("%w: MINVALUE (%d) is out of range for sequence data type %s", driver.ErrInvalidSequenceDefinition, updated.MinValue, dt)
	}
	if updated.MaxValue > typeMax {
		return fmt.Errorf("%w: MAXVALUE (%d) is out of range for sequence data type %s", driver.ErrInvalidSequenceDefinition, updated.MaxValue, dt)
	}
	if updated.MinValue >= updated.MaxValue {
		return fmt.Errorf("%w: MINVALUE (%d) must be less than MAXVALUE (%d)", driver.ErrInvalidSequenceDefinition, updated.MinValue, updated.MaxValue)
	}
	if opts.HasStart {
		if opts.Start < updated.MinValue || opts.Start > updated.MaxValue {
			return fmt.Errorf("%w: START value (%d) must be between MINVALUE (%d) and MAXVALUE (%d)", driver.ErrInvalidSequenceDefinition, opts.Start, updated.MinValue, updated.MaxValue)
		}
		updated.Start = opts.Start
	} else {
		if updated.Start < updated.MinValue {
			updated.Start = updated.MinValue
		} else if updated.Start > updated.MaxValue {
			updated.Start = updated.MaxValue
		}
	}
	if opts.HasCache {
		if opts.Cache < 1 {
			return fmt.Errorf("%w: CACHE (%d) must be greater than zero", driver.ErrInvalidSequenceDefinition, opts.Cache)
		}
		updated.Cache = opts.Cache
	}
	if opts.HasCycle {
		updated.Cycle = opts.Cycle
	}

	newCur := rt.curValue
	newCalled := rt.curCalled
	if opts.HasRestart {
		if opts.HasRestartValue {
			if opts.RestartValue < updated.MinValue || opts.RestartValue > updated.MaxValue {
				return fmt.Errorf("%w: RESTART value (%d) must be between MINVALUE (%d) and MAXVALUE (%d)", driver.ErrInvalidSequenceDefinition, opts.RestartValue, updated.MinValue, updated.MaxValue)
			}
			newCur = opts.RestartValue
		} else {
			newCur = updated.Start
		}
		newCalled = false
	} else {
		if newCur < updated.MinValue || newCur > updated.MaxValue {
			return fmt.Errorf("%w: sequence %q current value (%d) is out of new bounds [%d, %d]", driver.ErrSequenceValueOutOfRange, name, newCur, updated.MinValue, updated.MaxValue)
		}
	}

	gen := m.nextGen + 1
	updated.Generation = gen
	updated.LastValue = newCur
	updated.IsCalled = newCalled
	if err := validateClusterSequenceRecord(updated); err != nil {
		return err
	}
	if err := m.persistUpsert(ctx, updated); err != nil {
		// The client retries ALTER against the rebased definition.
		var stale *sequenceStaleError
		if errors.As(err, &stale) {
			rt.rebase(stale)
		}
		return err
	}
	m.nextGen = gen
	rt.meta = updated
	rt.curValue = newCur
	rt.curCalled = newCalled
	rt.blockRemaining = 0
	return nil
}

func (m *clusterSequenceManager) DropSequence(
	ctx context.Context,
	stmt *sqlast.DropSequenceStmt,
) error {
	if stmt == nil {
		return ErrMalformedRequest
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	name := normalizeClusterSequenceName(stmt.Name)
	if name == "" {
		return fmt.Errorf("%w: %q", driver.ErrSequenceNotFound, stmt.Name)
	}
	m.adopt(name)

	m.mu.Lock()
	defer m.mu.Unlock()
	if m.loadErr != nil {
		return m.loadErr
	}
	if err := m.durableFailure(); err != nil {
		return err
	}
	rt, exists := m.sequences[name]
	if !exists {
		if stmt.IfExists {
			return nil
		}
		return fmt.Errorf("%w: %q", driver.ErrSequenceNotFound, name)
	}

	rt.mu.Lock()
	err := m.persistDelete(ctx, name)
	// DROP is absolute: retry over the rebased record.
	for attempt := 0; err != nil && attempt < maxSequenceRebases; attempt++ {
		var stale *sequenceStaleError
		if !errors.As(err, &stale) || !stale.found {
			break
		}
		err = m.persistDelete(ctx, name)
	}
	if err != nil {
		var stale *sequenceStaleError
		if errors.As(err, &stale) {
			rt.rebase(stale)
			if !stale.found {
				rt.mu.Unlock()
				delete(m.sequences, name)
				if stmt.IfExists {
					return nil
				}
				return fmt.Errorf("%w: %q", driver.ErrSequenceNotFound, name)
			}
		}
		rt.mu.Unlock()
		return err
	}
	rt.dropped = true
	rt.mu.Unlock()
	delete(m.sequences, name)
	return nil
}

// stepClusterSequenceValue advances cur by inc within [minVal, maxVal] using
// exact unsigned distance arithmetic so signed int64 overflow is impossible
// even at math.MinInt64 and math.MaxInt64.
func stepClusterSequenceValue(name string, cur, inc, minVal, maxVal int64, cycle bool) (next int64, wrapped bool, err error) {
	if inc > 0 {
		remaining := uint64(maxVal) - uint64(cur)
		step := uint64(inc)
		if step <= remaining {
			return int64(uint64(cur) + step), false, nil
		}
		if cycle {
			return minVal, true, nil
		}
		return 0, false, fmt.Errorf("%w: nextval: reached maximum value of sequence %q (%d)", driver.ErrSequenceExhausted, name, maxVal)
	}
	remaining := uint64(cur) - uint64(minVal)
	step := uint64(-(inc + 1)) + 1
	if step <= remaining {
		return int64(uint64(cur) - step), false, nil
	}
	if cycle {
		return maxVal, true, nil
	}
	return 0, false, fmt.Errorf("%w: nextval: reached minimum value of sequence %q (%d)", driver.ErrSequenceExhausted, name, minVal)
}

func (m *clusterSequenceManager) NextVal(rawName string) (int64, error) {
	if m == nil {
		return 0, fmt.Errorf("%w: %q", driver.ErrSequenceNotFound, rawName)
	}
	if err := m.durableFailure(); err != nil {
		return 0, err
	}
	name := normalizeClusterSequenceName(rawName)
	rt, err := m.lockRuntime(name)
	if err != nil {
		return 0, err
	}
	defer rt.mu.Unlock()
	for attempt := 0; ; attempt++ {
		next, err := m.nextValLocked(rt)
		if err == nil {
			return next, nil
		}
		stale := staleSequence(err)
		if stale == nil || attempt == maxSequenceRebases {
			return next, err
		}
		rt.rebase(stale)
		if rt.dropped {
			return 0, fmt.Errorf("%w: %q", driver.ErrSequenceNotFound, name)
		}
	}
}

// maxSequenceRebases bounds retries when other gateways keep advancing the
// same sequence. Each retry starts above their reservation.
const maxSequenceRebases = 64

// lockRuntime returns the live runtime sequence with rt.mu held.
// Only a miss consults a keyed store, so the cached path takes two locks.
func (m *clusterSequenceManager) lockRuntime(name string) (*runtimeClusterSequence, error) {
	for adopted := false; ; adopted = true {
		m.mu.RLock()
		if m.loadErr != nil {
			err := m.loadErr
			m.mu.RUnlock()
			return nil, err
		}
		rt, ok := m.sequences[name]
		if ok {
			rt.mu.Lock()
			m.mu.RUnlock()
			if err := m.durableFailure(); err != nil {
				rt.mu.Unlock()
				return nil, err
			}
			if !rt.dropped {
				return rt, nil
			}
			rt.mu.Unlock()
		} else {
			m.mu.RUnlock()
		}
		if adopted || m.keyed == nil {
			return nil, fmt.Errorf("%w: %q", driver.ErrSequenceNotFound, name)
		}
		m.adopt(name)
	}
}

// nextValLocked serves one value. Caller holds rt.mu.
func (m *clusterSequenceManager) nextValLocked(rt *runtimeClusterSequence) (int64, error) {
	// Fast path: serve from pre-allocated durable block with zero I/O.
	if rt.blockRemaining > 0 {
		next, _, err := stepClusterSequenceValue(
			rt.meta.Name, rt.curValue, rt.meta.Increment,
			rt.meta.MinValue, rt.meta.MaxValue, rt.meta.Cycle,
		)
		if err != nil {
			return 0, err
		}
		rt.curValue = next
		rt.curCalled = true
		rt.blockRemaining--
		return next, nil
	}

	// Slow path: allocate a durable block of max(1, cache) values without
	// wrapping across a CYCLE boundary in one persisted range.
	var first int64
	if !rt.curCalled {
		first = rt.curValue
	} else {
		var err error
		first, _, err = stepClusterSequenceValue(
			rt.meta.Name, rt.curValue, rt.meta.Increment,
			rt.meta.MinValue, rt.meta.MaxValue, rt.meta.Cycle,
		)
		if err != nil {
			return 0, err
		}
	}

	batch := max(int64(1), rt.meta.Cache)
	var hwm int64
	var allocated int64
	if rt.meta.Increment > 0 {
		remaining := uint64(rt.meta.MaxValue) - uint64(first)
		step := uint64(rt.meta.Increment)
		maxSteps := remaining / step
		wantSteps := uint64(batch - 1)
		if wantSteps > maxSteps {
			wantSteps = maxSteps
		}
		hwm = int64(uint64(first) + wantSteps*step)
		allocated = int64(wantSteps) + 1
	} else {
		remaining := uint64(first) - uint64(rt.meta.MinValue)
		step := uint64(-(rt.meta.Increment + 1)) + 1
		maxSteps := remaining / step
		wantSteps := uint64(batch - 1)
		if wantSteps > maxSteps {
			wantSteps = maxSteps
		}
		hwm = int64(uint64(first) - wantSteps*step)
		allocated = int64(wantSteps) + 1
	}

	persistedRec := rt.meta
	persistedRec.LastValue = hwm
	persistedRec.IsCalled = true
	if err := m.persistUpsert(context.Background(), persistedRec); err != nil {
		return 0, err
	}
	rt.meta.LastValue = hwm
	rt.meta.IsCalled = true
	rt.curValue = first
	rt.curCalled = true
	rt.blockRemaining = allocated - 1
	return first, nil
}

func (m *clusterSequenceManager) SetVal(rawName string, value int64, isCalled bool) (int64, error) {
	if m == nil {
		return 0, fmt.Errorf("%w: %q", driver.ErrSequenceNotFound, rawName)
	}
	if err := m.durableFailure(); err != nil {
		return 0, err
	}
	name := normalizeClusterSequenceName(rawName)
	rt, err := m.lockRuntime(name)
	if err != nil {
		return 0, err
	}
	defer rt.mu.Unlock()
	for attempt := 0; ; attempt++ {
		v, err := m.setValLocked(rt, value, isCalled)
		if err == nil {
			return v, nil
		}
		stale := staleSequence(err)
		if stale == nil || attempt == maxSequenceRebases {
			return v, err
		}
		// setval is absolute: reapply it over the rebased record.
		rt.rebase(stale)
		if rt.dropped {
			return 0, fmt.Errorf("%w: %q", driver.ErrSequenceNotFound, name)
		}
	}
}

// setValLocked persists an absolute position. Caller holds rt.mu.
func (m *clusterSequenceManager) setValLocked(rt *runtimeClusterSequence, value int64, isCalled bool) (int64, error) {
	if value < rt.meta.MinValue || value > rt.meta.MaxValue {
		return 0, fmt.Errorf(
			"%w: setval: value %d is out of bounds for sequence %q (%d..%d)",
			driver.ErrSequenceValueOutOfRange, value, rt.meta.Name, rt.meta.MinValue, rt.meta.MaxValue,
		)
	}
	persistedRec := rt.meta
	persistedRec.LastValue = value
	persistedRec.IsCalled = isCalled
	if err := m.persistUpsert(context.Background(), persistedRec); err != nil {
		return 0, err
	}
	rt.meta.LastValue = value
	rt.meta.IsCalled = isCalled
	rt.curValue = value
	rt.curCalled = isCalled
	rt.blockRemaining = 0
	return value, nil
}

func (m *clusterSequenceManager) CurrVal(rawName string) (int64, error) {
	name := normalizeClusterSequenceName(rawName)
	if !m.Exists(name) {
		return 0, fmt.Errorf("%w: %q", driver.ErrSequenceNotFound, name)
	}
	return 0, fmt.Errorf("%w: currval of sequence %q is not yet defined in this session", driver.ErrSequenceStateNotInitialized, name)
}

func (m *clusterSequenceManager) LastVal() (int64, error) {
	return 0, fmt.Errorf("%w: lastval is not yet defined in this session", driver.ErrSequenceStateNotInitialized)
}

func (m *clusterSequenceManager) Exists(rawName string) bool {
	if m == nil {
		return false
	}
	rt, err := m.lockRuntime(normalizeClusterSequenceName(rawName))
	if err != nil {
		return false
	}
	rt.mu.Unlock()
	return true
}

func (m *clusterSequenceManager) ListSequences() ([]driver.SequenceInfo, error) {
	if m == nil {
		return nil, nil
	}
	if err := m.refreshKeyed(); err != nil {
		return nil, err
	}
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.loadErr != nil {
		return nil, m.loadErr
	}
	if err := m.durableFailure(); err != nil {
		return nil, err
	}
	if len(m.sequences) == 0 {
		return nil, nil
	}
	out := make([]driver.SequenceInfo, 0, len(m.sequences))
	for _, rt := range m.sequences {
		rt.mu.Lock()
		if !rt.dropped {
			out = append(out, driver.SequenceInfo{
				Name:      rt.meta.Name,
				DataType:  rt.meta.DataType,
				Start:     rt.meta.Start,
				MinValue:  rt.meta.MinValue,
				MaxValue:  rt.meta.MaxValue,
				Increment: rt.meta.Increment,
				Cycle:     rt.meta.Cycle,
				Cache:     rt.meta.Cache,
				HasLast:   rt.curCalled,
				LastValue: rt.curValue,
			})
		}
		rt.mu.Unlock()
	}
	slices.SortFunc(out, func(a, b driver.SequenceInfo) int {
		return strings.Compare(a.Name, b.Name)
	})
	return out, nil
}

// clusterSequenceSession tracks per-session currval() and lastval() state for
// one PostgreSQL client connection on the cluster endpoint.
type clusterSequenceSession struct {
	mu      sync.Mutex
	mgr     *clusterSequenceManager
	session *postgresSession
	currval map[string]int64
	hasLast bool
	lastval int64
}

var _ driver.ClusterIdentitySource = (*clusterSequenceSession)(nil)

// ClusterIdentityGenerator returns the ID generator that SERIAL and
// IDENTITY columns draw from, so session-scoped evaluation keeps them on
// the same allocator as autocommit writes.
func (s *clusterSequenceSession) ClusterIdentityGenerator() *driver.ClusterIDGenerator {
	if s == nil || s.session == nil || s.session.backend == nil || s.session.backend.Executor == nil {
		return nil
	}
	return s.session.backend.Executor.clusterIDGen()
}

func (s *clusterSequenceSession) NextVal(rawName string) (int64, error) {
	if s == nil || s.mgr == nil {
		return 0, fmt.Errorf("%w: %q", driver.ErrSequenceNotFound, rawName)
	}
	if s.session != nil {
		if err := s.session.requireCapability(serviceauthz.CapabilityDataWrite); err != nil {
			return 0, err
		}
	}
	name := normalizeClusterSequenceName(rawName)
	var (
		val int64
		err error
	)
	if s.session != nil && s.session.txDDL != nil {
		if sv, handled, sErr := s.session.txDDL.nextShadowSequenceValue(name); handled {
			if sErr != nil {
				return 0, sErr
			}
			val = sv
		} else {
			val, err = s.mgr.NextVal(name)
		}
	} else {
		val, err = s.mgr.NextVal(name)
	}
	if err != nil {
		return 0, err
	}
	s.mu.Lock()
	if s.currval == nil {
		s.currval = make(map[string]int64, 4)
	}
	s.currval[name] = val
	s.hasLast = true
	s.lastval = val
	s.mu.Unlock()
	return val, nil
}

func (s *clusterSequenceSession) CurrVal(rawName string) (int64, error) {
	name := normalizeClusterSequenceName(rawName)
	if s == nil || s.mgr == nil {
		return 0, fmt.Errorf("%w: %q", driver.ErrSequenceNotFound, name)
	}
	exists := false
	if s.session != nil && s.session.txDDL != nil {
		if ex, handled := s.session.txDDL.shadowSequenceExists(name); handled {
			exists = ex
		} else {
			exists = s.mgr.Exists(name)
		}
	} else {
		exists = s.mgr.Exists(name)
	}
	if !exists {
		return 0, fmt.Errorf("%w: %q", driver.ErrSequenceNotFound, name)
	}
	s.mu.Lock()
	val, ok := s.currval[name]
	s.mu.Unlock()
	if !ok {
		return 0, fmt.Errorf("%w: currval of sequence %q is not yet defined in this session", driver.ErrSequenceStateNotInitialized, name)
	}
	return val, nil
}

func (s *clusterSequenceSession) SetVal(rawName string, value int64, isCalled bool) (int64, error) {
	if s == nil || s.mgr == nil {
		return 0, fmt.Errorf("%w: %q", driver.ErrSequenceNotFound, rawName)
	}
	if s.session != nil {
		if err := s.session.requireCapability(serviceauthz.CapabilityDataWrite); err != nil {
			return 0, err
		}
	}
	name := normalizeClusterSequenceName(rawName)
	var (
		val int64
		err error
	)
	if s.session != nil && s.session.txDDL != nil {
		if sv, handled, sErr := s.session.txDDL.setShadowSequenceValue(name, value, isCalled); handled {
			if sErr != nil {
				return 0, sErr
			}
			val = sv
		} else {
			val, err = s.mgr.SetVal(name, value, isCalled)
		}
	} else {
		val, err = s.mgr.SetVal(name, value, isCalled)
	}
	if err != nil {
		return 0, err
	}
	if isCalled {
		s.mu.Lock()
		if s.currval == nil {
			s.currval = make(map[string]int64, 4)
		}
		s.currval[name] = val
		s.hasLast = true
		s.lastval = val
		s.mu.Unlock()
	}
	return val, nil
}

func (s *clusterSequenceSession) LastVal() (int64, error) {
	if s == nil {
		return 0, fmt.Errorf("%w: lastval is not yet defined in this session", driver.ErrSequenceStateNotInitialized)
	}
	s.mu.Lock()
	hasLast := s.hasLast
	lastval := s.lastval
	s.mu.Unlock()
	if !hasLast {
		return 0, fmt.Errorf("%w: lastval is not yet defined in this session", driver.ErrSequenceStateNotInitialized)
	}
	return lastval, nil
}

func normalizeClusterSequenceName(raw string) string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return ""
	}
	if idx := strings.IndexByte(s, '.'); idx > 0 {
		schema := unquoteSequenceIdent(strings.TrimSpace(s[:idx]))
		if strings.EqualFold(schema, "public") {
			s = strings.TrimSpace(s[idx+1:])
		}
	}
	return unquoteSequenceIdent(s)
}

func unquoteSequenceIdent(s string) string {
	if len(s) >= 2 && s[0] == '"' && s[len(s)-1] == '"' {
		return strings.ReplaceAll(s[1:len(s)-1], `""`, `"`)
	}
	return s
}

// rewriteInfoSchemaSequencesSQL rewrites unqualified or double-quoted
// information_schema.sequences references outside string literals and comments
// to pg_catalog.information_schema_sequences so the SQL parser routes them
// through the live cluster virtual catalog instead of falling back to the
// ephemeral pgwire shim.
func rewriteInfoSchemaSequencesSQL(sql string) (string, bool) {
	if len(sql) < len("information_schema.sequences") {
		return sql, false
	}
	if !strings.Contains(strings.ToLower(sql), "information_schema") {
		return sql, false
	}
	const replacement = "pg_catalog.information_schema_sequences"
	n := len(sql)
	var b strings.Builder
	lastCopied := 0
	changed := false

	readIdentToken := func(pos int) (ident string, end int, ok bool) {
		if pos >= n {
			return "", pos, false
		}
		if sql[pos] == '"' {
			i := pos + 1
			var unescaped []byte
			start := i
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
					if unescaped != nil {
						return string(unescaped), i + 1, true
					}
					return sql[start:i], i + 1, true
				}
				if unescaped != nil {
					unescaped = append(unescaped, sql[i])
				}
				i++
			}
			return "", pos, false
		}
		if isIdentByte(sql[pos]) {
			i := pos + 1
			for i < n && isIdentByte(sql[i]) {
				i++
			}
			return sql[pos:i], i, true
		}
		return "", pos, false
	}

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
		if c == '"' || isIdentByte(c) {
			if i > 0 && (isIdentByte(sql[i-1]) || sql[i-1] == '.') {
				_, end, ok := readIdentToken(i)
				if ok {
					i = end
					continue
				}
				i++
				continue
			}
			schema, afterSchema, ok := readIdentToken(i)
			if !ok {
				i++
				continue
			}
			if strings.EqualFold(schema, "information_schema") {
				j := afterSchema
				for j < n && (sql[j] == ' ' || sql[j] == '\t' || sql[j] == '\n' || sql[j] == '\r') {
					j++
				}
				if j < n && sql[j] == '.' {
					j++
					for j < n && (sql[j] == ' ' || sql[j] == '\t' || sql[j] == '\n' || sql[j] == '\r') {
						j++
					}
					rel, afterRel, relOK := readIdentToken(j)
					if relOK && strings.EqualFold(rel, "sequences") && (afterRel >= n || !isIdentByte(sql[afterRel])) {
						if !changed {
							b.Grow(len(sql) + 16)
							changed = true
						}
						b.WriteString(sql[lastCopied:i])
						b.WriteString(replacement)
						lastCopied = afterRel
						i = afterRel
						continue
					}
				}
			}
			i = afterSchema
			continue
		}
		i++
	}
	if !changed {
		return sql, false
	}
	b.WriteString(sql[lastCopied:])
	return b.String(), true
}

// sequenceStaleError reports that a keyed record changed under this gateway.
// It carries the fresh record so the caller can rebase its runtime state.
type sequenceStaleError struct {
	fresh ClusterSequenceRecord
	found bool
}

func (e *sequenceStaleError) Error() string { return ErrSequenceStoreConflict.Error() }
func (e *sequenceStaleError) Unwrap() []error {
	return []error{ErrSequenceStoreConflict, driver.ErrTransactionConflict}
}

// swapKeyedLocked performs one compare-and-swap against the record this
// gateway last observed. An ambiguous store error leaves m.persisted as it
// was: if the write did apply, the next swap fails and rebases above it, so
// no reserved value can be handed out twice. Caller holds persistMu.
func (m *clusterSequenceManager) swapKeyedLocked(ctx context.Context, name string, prior, next *ClusterSequenceRecord) error {
	stored, applied, err := m.keyed.SwapSequence(ctx, name, prior, next)
	if err != nil {
		return err
	}
	if applied {
		if next == nil {
			delete(m.persisted, name)
		} else {
			m.persisted[name] = stored
		}
		return nil
	}
	fresh, found, err := m.keyed.LoadSequence(ctx, name)
	if err != nil {
		return err
	}
	if found {
		m.persisted[name] = fresh
	} else {
		delete(m.persisted, name)
	}
	return &sequenceStaleError{fresh: fresh, found: found}
}

// rebase adopts a fresh keyed record. Caller holds rt.mu.
func (rt *runtimeClusterSequence) rebase(stale *sequenceStaleError) {
	rt.blockRemaining = 0
	if !stale.found {
		rt.dropped = true
		return
	}
	rt.meta = stale.fresh
	rt.curValue = stale.fresh.LastValue
	rt.curCalled = stale.fresh.IsCalled
}

// adopt loads a sequence another gateway created. Only keyed stores share
// records between gateways; others keep the process-local map.
func (m *clusterSequenceManager) adopt(name string) {
	if m.keyed == nil || name == "" {
		return
	}
	m.mu.RLock()
	rt, ok := m.sequences[name]
	if ok {
		rt.mu.Lock()
		ok = !rt.dropped
		rt.mu.Unlock()
	}
	m.mu.RUnlock()
	if ok {
		return
	}
	rec, found, err := m.keyed.LoadSequence(context.Background(), name)
	if err != nil || !found {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if rt, ok := m.sequences[name]; ok {
		rt.mu.Lock()
		dropped := rt.dropped
		rt.mu.Unlock()
		if !dropped {
			return
		}
	}
	m.persistMu.Lock()
	m.persisted[name] = rec
	m.persistMu.Unlock()
	m.sequences[name] = &runtimeClusterSequence{meta: rec, curValue: rec.LastValue, curCalled: rec.IsCalled}
}

// refreshKeyed adopts every listed sequence before a catalog listing.
func (m *clusterSequenceManager) refreshKeyed() error {
	if m.keyed == nil {
		return nil
	}
	recs, err := m.keyed.ListSequences(context.Background())
	if err != nil {
		return err
	}
	for _, rec := range recs {
		m.adopt(rec.Name)
	}
	return nil
}

// liveLocked reports a live runtime sequence. Caller holds m.mu.
func (m *clusterSequenceManager) liveLocked(name string) bool {
	rt, ok := m.sequences[name]
	if !ok {
		return false
	}
	rt.mu.Lock()
	defer rt.mu.Unlock()
	return !rt.dropped
}

// staleSequence keeps errors.As off the cached path, where its target would
// escape to the heap on every call.
func staleSequence(err error) *sequenceStaleError {
	var stale *sequenceStaleError
	if errors.As(err, &stale) {
		return stale
	}
	return nil
}

// lazySessionSequences is the session's sequence provider for one
// statement; it opens the session's sequence state only when an expression
// first draws a sequence.
type lazySessionSequences struct{ session *postgresSession }

var _ query.SequenceProvider = (*lazySessionSequences)(nil)

func (l *lazySessionSequences) provider() (*clusterSequenceSession, error) {
	if l == nil || l.session == nil {
		return nil, driver.ErrSequenceNotFound
	}
	seq := l.session.sequenceSession()
	if seq == nil {
		return nil, driver.ErrSequenceNotFound
	}
	return seq, nil
}

func (l *lazySessionSequences) NextVal(name string) (int64, error) {
	seq, err := l.provider()
	if err != nil {
		return 0, fmt.Errorf("%w: %q", err, name)
	}
	return seq.NextVal(name)
}

func (l *lazySessionSequences) CurrVal(name string) (int64, error) {
	seq, err := l.provider()
	if err != nil {
		return 0, fmt.Errorf("%w: %q", err, name)
	}
	return seq.CurrVal(name)
}

func (l *lazySessionSequences) SetVal(name string, value int64, isCalled bool) (int64, error) {
	seq, err := l.provider()
	if err != nil {
		return 0, fmt.Errorf("%w: %q", err, name)
	}
	return seq.SetVal(name, value, isCalled)
}

func (l *lazySessionSequences) LastVal() (int64, error) {
	seq, err := l.provider()
	if err != nil {
		return 0, err
	}
	return seq.LastVal()
}

var _ driver.ClusterIdentitySource = (*lazySessionSequences)(nil)

// ClusterIdentityGenerator lets SERIAL and IDENTITY columns draw from the
// cluster ID generator without opening the session's sequence state.
func (l *lazySessionSequences) ClusterIdentityGenerator() *driver.ClusterIDGenerator {
	if l == nil || l.session == nil || l.session.backend == nil || l.session.backend.Executor == nil {
		return nil
	}
	return l.session.backend.Executor.clusterIDGen()
}
