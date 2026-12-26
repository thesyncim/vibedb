package gateway

import (
	"bytes"
	cryptorand "crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/storeio"
	queryplanner "github.com/thesyncim/vibedb/planner"
	vibejson "github.com/thesyncim/vibejson"
)

// toPersisted renders s in the on-disk form with every collection in a
// deterministic order.
func toPersisted(s *Snapshot) persistedCatalog {
	pc := persistedCatalog{
		Version:        catalogVersion,
		Generation:     s.generation,
		Lineage:        &persistedCatalogLineage{IndexIDHighWater: s.indexIDHighWater},
		Distributions:  make([]persistedDistribution, 0, len(s.config.Distributions)),
		Placements:     make([]persistedPlacement, 0, len(s.config.Placements)),
		Manifests:      make([]persistedManifest, 0, len(s.config.Manifests)),
		Endpoints:      make([]persistedEndpoint, 0, len(s.endpoints)),
		Extensions:     s.persistedExtensions(),
		RBAC:           s.rbac.persisted(),
		PropertyGraphs: s.persistedPropertyGraphs(),
		Objects:        s.persistedObjects(),
	}
	pc.Lineage.ShardGenerationHighWaters = make([]uint64, len(s.shardGenerationHighWaters))
	for i := range s.shardGenerationHighWaters {
		pc.Lineage.ShardGenerationHighWaters[i] = uint64(s.shardGenerationHighWaters[i])
	}
	for _, d := range s.config.Distributions {
		pc.Distributions = append(pc.Distributions, persistedDistribution{
			Name: string(d.Name), Arity: d.Arity, MapperVersion: uint32(d.MapperVersion),
			BucketBits: d.BucketBits,
		})
	}
	for _, p := range s.config.Placements {
		pc.Placements = append(pc.Placements, persistedPlacement{
			Table: p.Table, Distribution: string(p.Distribution), Columns: p.Columns,
			Colocated: p.Colocated, TenantPath: p.TenantPath, AffinityGroup: p.AffinityGroup,
		})
	}
	if len(s.plannerIndexes) > 0 {
		pc.Indexes = make([]persistedIndex, 0, len(s.plannerIndexes))
	}
	for tableOrdinal := range s.plannerIndexSpans {
		table := s.config.Placements[s.planner[tableOrdinal].placement].Table
		span := s.plannerIndexSpans[tableOrdinal]
		for i := uint32(0); i < span.count; i++ {
			ordinal := span.first + i
			metadata := s.indexMetadata(table, ordinal)
			paths := make([]string, metadata.PathCount)
			copy(paths, metadata.Paths[:metadata.PathCount])
			locators := make([]string, metadata.LocatorCount)
			copy(locators, metadata.LocatorPaths[:metadata.LocatorCount])
			relation := ""
			var primaryPaths []string
			if metadata.Global() {
				relation = metadata.Relation
				program, _ := s.globalIndexPointerProgram(ordinal)
				primaryPaths = program.primaryPaths(metadata.LocatorPaths[:metadata.LocatorCount])
			}
			pc.Indexes = append(pc.Indexes, persistedIndex{
				IndexID: metadata.IndexID, Incarnation: metadata.Incarnation,
				Table: metadata.Table, Name: metadata.Name, Relation: relation,
				Paths: paths, LocatorPaths: locators, PrimaryPaths: primaryPaths,
				Flags: metadata.Flags, Lifecycle: metadata.Lifecycle,
			})
		}
	}
	pc.Statistics = s.statistics.Descriptors()
	pc.ReplicatedShards = persistedReplicatedDescriptors(s.replicatedDescriptors())
	pc.ReplicatedTables = persistedReplicatedTableProfiles(s.replicatedTableProfiles())
	pc.TableRetirement = persistedReplicatedTableRetirementFromSnapshot(s)
	if len(pc.ReplicatedTables) > 0 && len(s.replicatedTableDeclarations) > 0 {
		if len(s.replicatedTableDeclarations) > 8 {
			var declByTable bytemap.Table[string]
			declByTable.Reserve(len(s.replicatedTableDeclarations))
			for _, declaration := range s.replicatedTableDeclarations {
				declByTable.PutString(declaration.declaration.Table, declaration.declaration.CreateTable)
			}
			for i := range pc.ReplicatedTables {
				if createTable, ok := declByTable.GetString(pc.ReplicatedTables[i].Table); ok {
					pc.ReplicatedTables[i].CreateTable = createTable
				}
			}
		} else {
			for i := range pc.ReplicatedTables {
				for _, declaration := range s.replicatedTableDeclarations {
					if pc.ReplicatedTables[i].Table == declaration.declaration.Table {
						pc.ReplicatedTables[i].CreateTable = declaration.declaration.CreateTable
					}
				}
			}
		}
	}
	pc.RequestLedger = persistedDurableRequestLedgerTopologyFromSnapshot(s)
	for _, m := range s.config.Manifests {
		pm := persistedManifest{
			Distribution: string(m.Distribution()),
			Version:      uint64(m.Version()),
			Shards:       make([]persistedShard, 0, m.ShardCount()),
		}
		for i := 0; i < m.ShardCount(); i++ {
			shard, _ := m.ShardInfo(i)
			ps := persistedShard{
				ID:         string(shard.ID),
				Generation: uint64(shard.AllocationGeneration),
				Start:      hex.EncodeToString(shard.Range.Start[:]),
				EndMax:     shard.Range.End.Max,
				Epoch:      uint64(shard.Epoch),
				Leaders:    make([]string, 0, len(shard.Leaders)),
			}
			if !shard.Range.End.Max {
				ps.End = hex.EncodeToString(shard.Range.End.Point[:])
			}
			for _, ep := range shard.Leaders {
				ps.Leaders = append(ps.Leaders, string(ep))
			}
			pm.Shards = append(pm.Shards, ps)
		}
		pc.Manifests = append(pc.Manifests, pm)
	}
	ids := make([]string, 0, len(s.endpoints))
	for id := range s.endpoints {
		ids = append(ids, string(id))
	}
	slices.Sort(ids)
	for _, id := range ids {
		pc.Endpoints = append(pc.Endpoints, persistedEndpoint{ID: id, Address: s.endpoints[distribution.EndpointID(id)]})
	}
	return pc
}

// SaveSnapshot durably publishes s to path with a crash-safe, monotonic recipe:
// encode and bound the size, acquire the catalog's cross-process writer lease,
// validate that the durable generation and index incarnations advance, write a
// sibling temporary file, fsync it, rename it over the destination, then fsync
// the directory. A failure before the rename leaves the previous catalog intact
// and removes the temporary file. The lease makes the compare-and-rename one
// indivisible publication, so concurrent successful writers cannot roll the
// durable authority backward.
// Platforms without a proven atomic replace plus directory durability return
// ErrCatalogDurabilityUnsupported before creating a lease or temporary file.
// The serialization proof covers cooperating publishers using this API; an
// administrator must not unlink or replace the persistent .lock entry while
// catalog publication is live.
func SaveSnapshot(path string, s *Snapshot) error {
	return saveSnapshot(path, s, nil, nil)
}

// SaveSnapshotAfter durably publishes s only when the catalog currently on
// disk has exactly expectedGeneration. The comparison executes while holding
// the same cross-process writer lease as the atomic replacement, so a
// successful return proves the transition was applied to the topology it was
// planned from. An absent durable catalog is generation zero.
func SaveSnapshotAfter(path string, expectedGeneration uint64, s *Snapshot) error {
	return saveSnapshot(path, s, &expectedGeneration, nil)
}

// SaveSnapshotAfterWithReceipt durably publishes s and returns the receipt
// required to authorize destructive post-publication cleanup.
func SaveSnapshotAfterWithReceipt(path string, expectedGeneration uint64, s *Snapshot) (DurableCatalogPublication, error) {
	var receipt DurableCatalogPublication
	if err := saveSnapshot(path, s, &expectedGeneration, &receipt); err != nil {
		return DurableCatalogPublication{}, err
	}
	return receipt, nil
}

func saveSnapshot(path string, s *Snapshot, expectedGeneration *uint64, receipt *DurableCatalogPublication) (err error) {
	if err := validateDurableRequestLedgerCatalogPresence(s); err != nil {
		return err
	}
	if s == nil {
		return errors.New("gateway: SaveSnapshot requires a non-nil snapshot")
	}
	if !catalogDurabilitySupported() {
		return ErrCatalogDurabilityUnsupported
	}
	root, base, err := openCatalogRoot(path)
	if err != nil {
		return err
	}
	publishErr := saveSnapshotAtRootAfter(root, base, s, expectedGeneration, receipt)
	closeErr := root.Close()
	if closeErr == nil {
		return publishErr
	}
	if publishErr == nil || errors.Is(publishErr, ErrCatalogPublishOutcomeUnknown) {
		return errors.Join(publishErr, ErrCatalogPublishOutcomeUnknown, closeErr)
	}
	return errors.Join(publishErr, closeErr)
}

func saveSnapshotAtRoot(root *os.Root, base string, s *Snapshot) (err error) {
	return saveSnapshotAtRootAfter(root, base, s, nil, nil)
}

func saveSnapshotAtRootAfter(
	root *os.Root,
	base string,
	s *Snapshot,
	expectedGeneration *uint64,
	receipt *DurableCatalogPublication,
) (err error) {
	if root == nil || base == "" || s == nil {
		return errors.New("gateway: invalid pinned catalog publication")
	}
	ok := false
	lockFile, err := openCatalogRootFile(root, base+".lock", os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		return err
	}
	lockInfo, err := lockFile.Stat()
	if err != nil {
		_ = lockFile.Close()
		return err
	}
	if err := storeio.LockWriter(lockFile); err != nil {
		_ = lockFile.Close()
		if errors.Is(err, storeio.ErrWriterLocked) {
			return fmt.Errorf("%w: %v", ErrCatalogWriterLocked, err)
		}
		return err
	}
	defer func() {
		cleanupErr := errors.Join(storeio.UnlockWriter(lockFile), lockFile.Close())
		if cleanupErr == nil {
			return
		}
		if ok {
			err = errors.Join(err, ErrCatalogPublishOutcomeUnknown, cleanupErr)
		} else {
			err = errors.Join(err, cleanupErr)
		}
	}()
	if err := verifyCatalogEntryUnchanged(root, base+".lock", lockInfo); err != nil {
		return err
	}

	current, currentEntry, currentFile, loadErr := loadSnapshotAt(root, base)
	defer func() {
		if currentFile != nil {
			err = errors.Join(err, currentFile.Close())
		}
	}()
	var nextState *Snapshot
	switch {
	case loadErr == nil:
		if expectedGeneration != nil && current.generation != *expectedGeneration {
			return fmt.Errorf(
				"%w: expected=%d durable=%d",
				ErrCatalogGenerationMismatch, *expectedGeneration, current.generation,
			)
		}
		if s.generation <= current.generation {
			return fmt.Errorf(
				"%w: proposed=%d durable=%d",
				ErrCatalogGenerationNotNewer, s.generation, current.generation,
			)
		}
		currentState, stateErr := initialCatalogState(current)
		if stateErr != nil {
			return stateErr
		}
		nextState, err = advanceCatalogState(currentState, s)
		if err != nil {
			return err
		}
	case !errors.Is(loadErr, os.ErrNotExist):
		return loadErr
	default:
		if expectedGeneration != nil && *expectedGeneration != 0 {
			return fmt.Errorf(
				"%w: expected=%d durable=0",
				ErrCatalogGenerationMismatch, *expectedGeneration,
			)
		}
		nextState, err = initialCatalogState(s)
		if err != nil {
			return err
		}
	}

	persisted := toPersisted(nextState)
	compact, err := marshalPersistedCatalog(&persisted)
	if err != nil {
		return err
	}
	raw, err := vibejson.AppendIndent(nil, compact, "", "  ")
	if err != nil {
		return err
	}
	if len(raw) > maxCatalogBytes {
		return fmt.Errorf("%w: encoded catalog is %d bytes, maximum is %d",
			ErrCatalogTooLarge, len(raw), maxCatalogBytes)
	}
	tmp, tmpName, err := createCatalogTemp(root, base)
	if err != nil {
		return err
	}
	tmpOpen := true
	defer func() {
		var cleanupErr error
		if tmpOpen {
			cleanupErr = tmp.Close()
		}
		if !ok {
			if removeErr := root.Remove(tmpName); removeErr != nil &&
				!errors.Is(removeErr, os.ErrNotExist) {
				cleanupErr = errors.Join(cleanupErr, removeErr)
			}
		}
		if cleanupErr != nil {
			if ok {
				err = errors.Join(err, ErrCatalogPublishOutcomeUnknown, cleanupErr)
			} else {
				err = errors.Join(err, cleanupErr)
			}
		}
	}()
	if err := tmp.Chmod(0o600); err != nil {
		return err
	}
	if _, err := tmp.Write(raw); err != nil {
		return err
	}
	if err := tmp.Sync(); err != nil {
		return err
	}
	tmpInfo, err := tmp.Stat()
	if err != nil {
		return err
	}
	if err := verifyCatalogEntryUnchanged(root, base+".lock", lockInfo); err != nil {
		return err
	}
	if err := verifyCatalogEntryUnchanged(root, base, currentEntry); err != nil {
		return err
	}
	if err := verifyCatalogEntryUnchanged(root, tmpName, tmpInfo); err != nil {
		return err
	}
	if err := replaceCatalogEntry(root, tmpName, base); err != nil {
		return err
	}
	ok = true
	tmpCloseErr := tmp.Close()
	tmpOpen = false
	var currentCloseErr error
	if currentFile != nil {
		currentCloseErr = currentFile.Close()
		currentFile = nil
	}
	syncErr := fsyncCatalogRoot(root)
	postPublishErr := errors.Join(tmpCloseErr, currentCloseErr, syncErr)
	if postPublishErr != nil {
		return errors.Join(ErrCatalogPublishOutcomeUnknown, postPublishErr)
	}
	if receipt != nil {
		*receipt = DurableCatalogPublication{snapshot: s, generation: s.Generation(), published: nextState, imageDigest: sha256.Sum256(raw)}
	}
	return nil
}

// LoadSnapshot reads and validates the catalog persisted at path, returning the
// same immutable snapshot generation SaveSnapshot wrote. The read is size-bounded
// and every manifest is re-validated through NewManifest, so a corrupt or
// inconsistent file fails closed rather than routing.
func LoadSnapshot(path string) (*Snapshot, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	return loadSnapshotFile(file, path)
}

// AppendSnapshotDocument appends the canonical compact vibejson image used by
// the replicated catalog relation. It carries the same validated fields and
// lineage as the durable file format without whitespace or a second schema.
func AppendSnapshotDocument(dst []byte, snapshot *Snapshot) ([]byte, error) {
	return appendSnapshotDocumentBounded(dst, snapshot, maxCatalogBytes)
}

// appendSnapshotDocumentBounded applies a stricter caller-owned value budget
// before growing dst. The replicated catalog uses this to account for its
// outer /id envelope within the smaller mutation-value ceiling, while the file
// catalog retains maxCatalogBytes.
func appendSnapshotDocumentBounded(
	dst []byte,
	snapshot *Snapshot,
	maximum int,
) ([]byte, error) {
	if snapshot == nil {
		return dst, ErrInvalidCatalog
	}
	if err := validateDurableRequestLedgerCatalogPresence(snapshot); err != nil {
		return dst, err
	}
	if maximum <= 0 || maximum > maxCatalogBytes {
		return dst, ErrCatalogTooLarge
	}
	state, err := initialCatalogState(snapshot)
	if err != nil {
		return dst, err
	}
	persisted := toPersisted(state)
	compact, err := marshalPersistedCatalog(&persisted)
	if err != nil {
		return dst, err
	}
	if len(compact) > maximum {
		return dst, ErrCatalogTooLarge
	}
	start := len(dst)
	dst, err = vibejson.AppendCanonicalize(dst, compact)
	if err != nil || len(dst)-start > maximum {
		return dst[:start], errors.Join(err, ErrCatalogTooLarge)
	}
	return dst, nil
}

// OpenSnapshotDocument validates one bounded replicated catalog image and
// reconstructs the same immutable Snapshot accepted by LoadSnapshot.
func OpenSnapshotDocument(raw []byte) (*Snapshot, error) {
	if len(raw) == 0 || len(raw) > maxCatalogBytes {
		return nil, ErrCatalogTooLarge
	}
	snapshot, err := decodeSnapshotBytes(raw)
	if err != nil {
		return nil, err
	}
	canonical, err := AppendSnapshotDocument(nil, snapshot)
	if err != nil || !bytes.Equal(raw, canonical) {
		return nil, errors.Join(err, ErrInvalidCatalog)
	}
	return snapshot, nil
}

// loadSnapshotFile consumes file on every return path.
func loadSnapshotFile(file *os.File, label string) (*Snapshot, error) {
	snapshot, err := decodeSnapshotFile(file, label)
	return snapshot, errors.Join(err, file.Close())
}

func decodeSnapshotFile(file *os.File, label string) (*Snapshot, error) {
	info, err := file.Stat()
	if err != nil {
		return nil, err
	}
	if info.Size() > maxCatalogBytes {
		return nil, fmt.Errorf("%w: %s is %d bytes, maximum is %d",
			ErrCatalogTooLarge, label, info.Size(), maxCatalogBytes)
	}
	raw, err := io.ReadAll(io.LimitReader(file, maxCatalogBytes+1))
	if err != nil {
		return nil, err
	}
	if len(raw) > maxCatalogBytes {
		return nil, fmt.Errorf("%w: %s grew beyond %d bytes while it was read",
			ErrCatalogTooLarge, label, maxCatalogBytes)
	}
	return decodeSnapshotBytes(raw)
}

func decodeSnapshotBytes(raw []byte) (*Snapshot, error) {
	var pc persistedCatalog
	if err := vibejson.Unmarshal(raw, &pc); err != nil {
		return nil, err
	}
	if pc.Version != catalogVersion {
		return nil, &CatalogError{Reason: fmt.Sprintf("unsupported catalog version %d", pc.Version)}
	}
	config, endpoints, indexes, statistics, err := pc.toConfig()
	if err != nil {
		return nil, err
	}
	replicated, err := pc.replicatedDescriptors()
	if err != nil {
		return nil, err
	}
	replicatedTables, err := pc.replicatedTableProfiles()
	if err != nil {
		return nil, err
	}
	snapshot, err := NewSnapshotWithReplicatedTableMetadata(
		config, endpoints, pc.Generation, indexes, statistics, replicated, replicatedTables,
		pc.replicatedTableDeclarations(),
	)
	if err != nil {
		return nil, err
	}
	if err := snapshot.attachPersistedReplicatedTableRetirement(pc.TableRetirement); err != nil {
		return nil, err
	}
	if err := snapshot.attachPersistedDurableRequestLedgerTopology(pc.RequestLedger); err != nil {
		return nil, err
	}
	if err := validateDurableRequestLedgerCatalogPresence(snapshot); err != nil {
		return nil, err
	}
	if pc.Lineage == nil {
		return nil, &CatalogError{Reason: "catalog lineage fence is missing"}
	}
	if snapshot.extensions, err = newCatalogExtensions(pc.Extensions); err != nil {
		return nil, err
	}
	if snapshot.rbac, err = newCatalogRBACRef(pc.RBAC); err != nil {
		return nil, err
	}
	if snapshot.propertyGraphs, err = newCatalogPropertyGraphs(pc.PropertyGraphs); err != nil {
		return nil, err
	}
	if snapshot.objects, err = newCatalogObjects(pc.Objects); err != nil {
		return nil, err
	}
	snapshot.catalogLineagePresent = true
	snapshot.indexIDHighWater = pc.Lineage.IndexIDHighWater
	snapshot.shardGenerationHighWaters = make(
		[]distribution.ShardAllocationGeneration, len(pc.Lineage.ShardGenerationHighWaters),
	)
	for i := range pc.Lineage.ShardGenerationHighWaters {
		snapshot.shardGenerationHighWaters[i] = distribution.ShardAllocationGeneration(
			pc.Lineage.ShardGenerationHighWaters[i],
		)
	}
	state, err := initialCatalogState(snapshot)
	if err != nil {
		return nil, err
	}
	return state, nil
}

func openCatalogRoot(path string) (*os.Root, string, error) {
	if path == "" {
		return nil, "", errors.New("gateway: catalog path is empty")
	}
	absolute, err := filepath.Abs(path)
	if err != nil {
		return nil, "", err
	}
	base := filepath.Base(absolute)
	if base == "." || base == string(filepath.Separator) || base == "" {
		return nil, "", errors.New("gateway: catalog path has no file name")
	}
	dir, err := filepath.EvalSymlinks(filepath.Dir(absolute))
	if err != nil {
		return nil, "", err
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		return nil, "", err
	}
	return root, base, nil
}

// openCatalogRootFile opens one regular non-symlink root entry and proves that
// the descriptor is still the entry observed after open. For O_CREATE callers,
// a pre-existing entry is also compared against the descriptor.
func openCatalogRootFile(root *os.Root, name string, flag int, perm os.FileMode) (*os.File, error) {
	attempts := 1
	if flag&os.O_CREATE != 0 {
		// os.Root deliberately fails closed when an absent final component
		// appears during its open walk. Concurrent first publishers can cause
		// that benign race on the shared lease entry, so repeat the complete
		// before/descriptor/after proof rather than weakening it.
		attempts = 100
	}
	for attempt := 0; attempt < attempts; attempt++ {
		before, beforeErr := root.Lstat(name)
		if beforeErr != nil && !errors.Is(beforeErr, os.ErrNotExist) {
			return nil, beforeErr
		}
		if beforeErr == nil && !before.Mode().IsRegular() {
			return nil, &CatalogError{Reason: fmt.Sprintf("catalog entry %q is not a regular non-symlink file", name)}
		}
		file, err := root.OpenFile(name, flag, perm)
		if err != nil {
			if flag&os.O_CREATE != 0 && errors.Is(err, os.ErrNotExist) {
				continue
			}
			return nil, err
		}
		fileInfo, fileErr := file.Stat()
		after, afterErr := root.Lstat(name)
		stable := fileErr == nil && afterErr == nil && fileInfo.Mode().IsRegular() &&
			after.Mode().IsRegular() && os.SameFile(fileInfo, after)
		if beforeErr == nil {
			stable = stable && os.SameFile(before, after)
		}
		if stable {
			return file, nil
		}
		_ = file.Close()
		if fileErr != nil {
			return nil, fileErr
		}
		if flag&os.O_CREATE != 0 && errors.Is(afterErr, os.ErrNotExist) {
			continue
		}
		if afterErr != nil {
			return nil, afterErr
		}
		return nil, &CatalogError{Reason: fmt.Sprintf("catalog entry %q changed while opening", name)}
	}
	return nil, &CatalogError{Reason: fmt.Sprintf("catalog entry %q did not stabilize while opening", name)}
}

func loadSnapshotAt(root *os.Root, name string) (*Snapshot, os.FileInfo, *os.File, error) {
	before, err := root.Lstat(name)
	if err != nil {
		return nil, nil, nil, err
	}
	if !before.Mode().IsRegular() {
		return nil, nil, nil, &CatalogError{Reason: "catalog is not a regular non-symlink file"}
	}
	file, err := openCatalogRootFile(root, name, os.O_RDONLY, 0)
	if err != nil {
		return nil, nil, nil, err
	}
	opened, err := file.Stat()
	if err != nil {
		_ = file.Close()
		return nil, nil, nil, err
	}
	if !os.SameFile(before, opened) {
		_ = file.Close()
		return nil, nil, nil, &CatalogError{Reason: "catalog changed while opening"}
	}
	snapshot, err := decodeSnapshotFile(file, name)
	if err != nil {
		return nil, nil, nil, errors.Join(err, file.Close())
	}
	return snapshot, before, file, nil
}

func createCatalogTemp(root *os.Root, base string) (*os.File, string, error) {
	var nonce [16]byte
	for attempts := 0; attempts < 100; attempts++ {
		if _, err := cryptorand.Read(nonce[:]); err != nil {
			return nil, "", err
		}
		name := "." + base + ".tmp-" + hex.EncodeToString(nonce[:])
		file, err := root.OpenFile(name, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
		if err == nil {
			return file, name, nil
		}
		if !errors.Is(err, os.ErrExist) {
			return nil, "", err
		}
	}
	return nil, "", errors.New("gateway: could not allocate a unique catalog temporary file")
}

func verifyCatalogEntryUnchanged(root *os.Root, name string, expected os.FileInfo) error {
	current, err := root.Lstat(name)
	if expected == nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		if err != nil {
			return err
		}
		return &CatalogError{Reason: "catalog appeared outside the active writer lease"}
	}
	if err != nil {
		return err
	}
	if !current.Mode().IsRegular() || !os.SameFile(expected, current) {
		return &CatalogError{Reason: "catalog changed outside the active writer lease"}
	}
	return nil
}

// toConfig reconstructs the routing configuration and endpoint membership from
// the on-disk form, validating every manifest through NewManifest.
func (pc persistedCatalog) toConfig() (distribution.ClusterConfig, map[distribution.EndpointID]string, []IndexDescriptor, []queryplanner.TableStatistics, error) {
	config := distribution.ClusterConfig{
		Distributions: make([]distribution.DistributionSpec, 0, len(pc.Distributions)),
		Placements:    make([]distribution.TablePlacement, 0, len(pc.Placements)),
		Manifests:     make([]*distribution.Manifest, 0, len(pc.Manifests)),
	}
	for _, d := range pc.Distributions {
		config.Distributions = append(config.Distributions, distribution.DistributionSpec{
			Name:          distribution.DistributionName(d.Name),
			Arity:         d.Arity,
			MapperVersion: distribution.MapperVersion(d.MapperVersion),
			BucketBits:    d.BucketBits,
		})
	}
	for _, p := range pc.Placements {
		config.Placements = append(config.Placements, distribution.TablePlacement{
			Table:         p.Table,
			Distribution:  distribution.DistributionName(p.Distribution),
			Columns:       slices.Clone(p.Columns),
			Colocated:     p.Colocated,
			TenantPath:    p.TenantPath,
			AffinityGroup: p.AffinityGroup,
		})
	}
	for _, pm := range pc.Manifests {
		shards := make([]distribution.Shard, len(pm.Shards))
		for i, ps := range pm.Shards {
			shard, err := ps.toShard()
			if err != nil {
				return config, nil, nil, nil, err
			}
			shards[i] = shard
		}
		m, err := distribution.NewManifest(
			distribution.DistributionName(pm.Distribution),
			distribution.RoutingVersion(pm.Version),
			shards,
		)
		if err != nil {
			return config, nil, nil, nil, err
		}
		config.Manifests = append(config.Manifests, m)
	}
	endpoints := make(map[distribution.EndpointID]string, len(pc.Endpoints))
	for _, e := range pc.Endpoints {
		if e.ID == "" {
			return config, nil, nil, nil, &CatalogError{Reason: "endpoint has an empty id"}
		}
		if _, dup := endpoints[distribution.EndpointID(e.ID)]; dup {
			return config, nil, nil, nil, &CatalogError{Reason: "duplicate endpoint id " + e.ID}
		}
		endpoints[distribution.EndpointID(e.ID)] = e.Address
	}
	indexes := make([]IndexDescriptor, len(pc.Indexes))
	for i := range pc.Indexes {
		index := &pc.Indexes[i]
		indexes[i] = IndexDescriptor{
			IndexID: index.IndexID, Incarnation: index.Incarnation,
			Table: index.Table, Name: index.Name, Relation: index.Relation,
			Paths: slices.Clone(index.Paths), LocatorPaths: slices.Clone(index.LocatorPaths),
			PrimaryPaths: slices.Clone(index.PrimaryPaths),
			Flags:        index.Flags, Lifecycle: index.Lifecycle,
		}
	}
	return config, endpoints, indexes, slices.Clone(pc.Statistics), nil
}

// toShard reconstructs one manifest shard, decoding its big-endian hex keyspace
// bounds.
func (ps persistedShard) toShard() (distribution.Shard, error) {
	start, err := decodePoint(ps.Start)
	if err != nil {
		return distribution.Shard{}, &CatalogError{Reason: "shard " + ps.ID + " start: " + err.Error()}
	}
	end := distribution.KeyspaceEnd{Max: ps.EndMax}
	if !ps.EndMax {
		point, err := decodePoint(ps.End)
		if err != nil {
			return distribution.Shard{}, &CatalogError{Reason: "shard " + ps.ID + " end: " + err.Error()}
		}
		end.Point = point
	}
	leaders := make([]distribution.EndpointID, len(ps.Leaders))
	for i, ep := range ps.Leaders {
		leaders[i] = distribution.EndpointID(ep)
	}
	return distribution.Shard{
		ID:                   distribution.ShardID(ps.ID),
		AllocationGeneration: distribution.ShardAllocationGeneration(ps.Generation),
		Range:                distribution.KeyRange{Start: start, End: end},
		Leaders:              leaders,
		Epoch:                distribution.OwnershipEpoch(ps.Epoch),
	}, nil
}

// decodePoint parses a big-endian hex keyspace point of exactly KeyspaceWidth
// bytes without heap allocation.
func decodePoint(s string) (distribution.KeyspacePoint, error) {
	var p distribution.KeyspacePoint
	if len(s)&1 != 0 {
		return p, hex.ErrLength
	}
	if len(s) != distribution.KeyspaceWidth*2 {
		return p, fmt.Errorf("keyspace point is %d bytes, want %d", len(s)/2, distribution.KeyspaceWidth)
	}
	for i := range distribution.KeyspaceWidth {
		hi, ok := decodeHexNibble(s[i*2])
		if !ok {
			return p, hex.InvalidByteError(s[i*2])
		}
		lo, ok := decodeHexNibble(s[i*2+1])
		if !ok {
			return p, hex.InvalidByteError(s[i*2+1])
		}
		p[i] = (hi << 4) | lo
	}
	return p, nil
}

func decodeHexNibble(b byte) (byte, bool) {
	switch {
	case '0' <= b && b <= '9':
		return b - '0', true
	case 'a' <= b && b <= 'f':
		return b - 'a' + 10, true
	case 'A' <= b && b <= 'F':
		return b - 'A' + 10, true
	default:
		return 0, false
	}
}
