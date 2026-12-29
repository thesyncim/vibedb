package repldriver

import (
	"bytes"
	"errors"
	"io"
	"sync"

	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/store/durable"
	pb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

// ValidateAndCloneProjectionRows verifies that projection rows are ordered,
// non-empty, individually within replication limits, and collectively within
// maxDocuments/maxBytes, returning an owned clone.
func ValidateAndCloneProjectionRows(
	relationCount int,
	maxDocuments int,
	maxBytes int64,
	rows []replicatedstate.ProjectionRow,
) ([]replicatedstate.ProjectionRow, error) {
	if relationCount != 1 || len(rows) == 0 || maxDocuments <= 0 || maxBytes <= 0 || uint64(len(rows)) > uint64(maxDocuments) {
		return nil, ErrRestoreStageProof
	}
	var total uint64
	for i, row := range rows {
		if len(row.Key) == 0 || len(row.Key) > replication.MaxMutationKeyBytes ||
			len(row.Value) == 0 || len(row.Value) > replication.MaxMutationValueBytes ||
			(i > 0 && bytes.Compare(rows[i-1].Key, row.Key) >= 0) {
			return nil, ErrRestoreStageProof
		}
		width := uint64(len(row.Key)) + uint64(len(row.Value))
		if width > uint64(maxBytes)-total {
			return nil, ErrRestoreStageProof
		}
		total += width
	}
	owned := make([]replicatedstate.ProjectionRow, len(rows))
	for i, row := range rows {
		owned[i] = replicatedstate.ProjectionRow{Key: bytes.Clone(row.Key), Value: bytes.Clone(row.Value)}
	}
	return owned, nil
}

// RestorePrefixMatchesSource reports whether a persisted verifier cursor
// matches the immutable identity of the expected source artifact manifest.
func RestorePrefixMatchesSource(cursor *replicatedstate.SnapshotArtifactCursor, source replicatedstate.SnapshotArtifactManifest) bool {
	if cursor == nil {
		return false
	}
	prefix := cursor.PrefixManifest()
	if prefix.HeaderDigest != source.HeaderDigest || prefix.Bundle != source.Bundle ||
		prefix.RelationManifestDigest != source.RelationManifestDigest ||
		!bytes.Equal(prefix.UserTable, source.UserTable) || len(prefix.Relations) != len(source.Relations) {
		return false
	}
	for i := range prefix.Relations {
		if prefix.Relations[i].Relation != source.Relations[i].Relation ||
			prefix.Relations[i].Kind != source.Relations[i].Kind ||
			!bytes.Equal(prefix.Relations[i].Table, source.Relations[i].Table) {
			return false
		}
	}
	return true
}

// RestoreApplyRows writes one authenticated snapshot chunk into collection,
// splitting across write batches when durable.ErrBatchTooLarge is encountered.
func RestoreApplyRows(collection *durable.Table, rows replicatedstate.SnapshotArtifactRows) error {
	iterator := rows.Iterator()
	remaining := rows.Len()
	var key, value []byte
	pending := false
	for pending || remaining != 0 {
		added := 0
		err := collection.Update(func(batch *durable.WriteBatch) error {
			for pending || remaining != 0 {
				if !pending {
					var ok bool
					key, value, ok = iterator.Next()
					if !ok {
						break
					}
					pending = true
					remaining--
				}
				if err := batch.Put(key, value); err != nil {
					if errors.Is(err, durable.ErrBatchTooLarge) && added != 0 {
						return nil
					}
					return err
				}
				pending = false
				added++
			}
			return nil
		})
		if err != nil {
			return err
		}
		if added == 0 {
			return ErrRestoreStageProof
		}
	}
	return nil
}

// RestoreProjectionPrefix reports whether collection contains only exact
// matches for a subset of rows.
func RestoreProjectionPrefix(collection *durable.Table, rows []replicatedstate.ProjectionRow) bool {
	var foundRows uint64
	for _, row := range rows {
		value, found, err := collection.AppendDocument(nil, row.Key)
		if err != nil || (found && !bytes.Equal(value, row.Value)) {
			return false
		}
		if found {
			foundRows++
		}
	}
	return collection.Len() == foundRows
}

// RestoreStage manages the non-serving import/activate/close lifecycle of one
// destination restore artifact.
type RestoreStage struct {
	mu sync.Mutex

	host         RestoreStageHost
	spec         RestoreActivationSpec
	source       replicatedstate.SnapshotArtifactManifest
	cursor       *replicatedstate.SnapshotArtifactCursor
	payload      []byte
	cursorBuffer []byte
	complete     bool
	closed       bool
	activation   SnapshotActivationResult
	projection   []replicatedstate.ProjectionRow
}

// NewRestoreStage constructs a RestoreStage bound to host and spec.
func NewRestoreStage(
	host RestoreStageHost,
	spec RestoreActivationSpec,
	source replicatedstate.SnapshotArtifactManifest,
	cursor *replicatedstate.SnapshotArtifactCursor,
	projection []replicatedstate.ProjectionRow,
) *RestoreStage {
	return &RestoreStage{
		host:       host,
		spec:       spec,
		source:     source.Clone(),
		cursor:     cursor,
		projection: projection,
		payload:    make([]byte, 0, replicatedstate.DefaultSnapshotArtifactChunkBytes),
	}
}

// Offset returns the next exact source byte required by Receive.
func (s *RestoreStage) Offset() uint64 {
	if s == nil {
		return 0
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.cursor == nil {
		return 0
	}
	return s.cursor.Offset()
}

// Receive authenticates the source range at Offset, applies only user
// relation rows, and persists a cursor after each fully durable chunk.
func (s *RestoreStage) Receive(r io.Reader, persist replicatedstate.SnapshotCursorPersistence) (
	replicatedstate.SnapshotArtifactManifest, error,
) {
	if s == nil || r == nil || persist == nil {
		return replicatedstate.SnapshotArtifactManifest{}, ErrRestoreStageClosed
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return replicatedstate.SnapshotArtifactManifest{}, ErrRestoreStageClosed
	}
	if s.complete {
		return s.source.Clone(), nil
	}
	manifest, cursor, err := replicatedstate.ContinueSnapshotArtifact(
		r, s.cursor, replicatedstate.SnapshotArtifactCallbacks{
			PayloadBuffer: s.payload,
			Rows: func(_ replicatedstate.SnapshotArtifactCheckpoint, rows replicatedstate.SnapshotArtifactRows) error {
				if s.projection != nil || rows.Table() != replicatedstate.SnapshotArtifactUser {
					return nil
				}
				collection, lookupErr := s.relationTable(int(rows.Relation()))
				if lookupErr != nil {
					return lookupErr
				}
				return RestoreApplyRows(collection, rows)
			},
			Chunk: func(_ replicatedstate.SnapshotArtifactCheckpoint, next *replicatedstate.SnapshotArtifactCursor) error {
				encoded, encodeErr := replicatedstate.AppendSnapshotArtifactCursor(s.cursorBuffer[:0], next)
				if encodeErr != nil {
					return encodeErr
				}
				s.cursorBuffer = encoded
				return persist(encoded)
			},
		},
	)
	if cursor != nil {
		s.cursor = cursor
	}
	if err != nil {
		return replicatedstate.SnapshotArtifactManifest{}, err
	}
	if manifest.Digest != s.source.Digest || !EqualSnapshotImage(manifest, s.source) {
		return replicatedstate.SnapshotArtifactManifest{}, ErrRestoreStageProof
	}
	s.complete = true
	return manifest.Clone(), nil
}

func (s *RestoreStage) relationTable(relation int) (*durable.Table, error) {
	ordinal := 0
	if s.spec.RelationCount > 1 {
		if relation == 0 {
			return nil, ErrRestoreStageProof
		}
		ordinal = relation - 1
	} else if relation != 0 {
		return nil, ErrRestoreStageProof
	}
	if ordinal < 0 || ordinal >= len(s.spec.Relations) {
		return nil, ErrRestoreStageProof
	}
	collection := s.host.RelationTable(s.spec.Relations[ordinal].Table)
	if collection == nil {
		return nil, ErrRestoreStageProof
	}
	return collection, nil
}

// Activate audits the imported relation image, synthesizes destination-owned
// state at cut, certifies it with a fresh checkpoint group, and commits the
// resulting non-serving apply claim via RestoreStageHost.
func (s *RestoreStage) Activate(
	staticBootstrap *pb.Snapshot,
	cut replicatedstate.StagedSnapshotCut,
	artifactOptions replicatedstate.SnapshotArtifactOptions,
) (SnapshotActivationResult, error) {
	if s == nil {
		return SnapshotActivationResult{}, ErrRestoreStageClosed
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed && s.activation.Claim != nil {
		return CloneSnapshotActivationResult(s.activation), nil
	}
	if s.closed || !s.complete || s.host == nil {
		return SnapshotActivationResult{}, ErrRestoreStageClosed
	}
	s.host.ConnectorLock()
	defer s.host.ConnectorUnlock()
	s.host.DriverLock()
	defer s.host.DriverUnlock()
	if !s.host.ActiveForActivate() {
		return SnapshotActivationResult{}, ErrRestoreStageClosed
	}
	claim, relations, members, machineOptions, err := s.host.PrepareActivation(s.spec)
	if err != nil {
		return SnapshotActivationResult{}, errors.Join(ErrRestoreStageProof, err)
	}
	if s.projection != nil {
		userTable := s.host.UserTable()
		if !RestoreProjectionPrefix(userTable, s.projection) {
			return SnapshotActivationResult{}, ErrRestoreStageProof
		}
		for _, row := range s.projection {
			if !s.host.ValidateProjectionRow(relations[0].Target.Validator, row.Key, row.Value) {
				return SnapshotActivationResult{}, ErrRestoreStageProof
			}
			if err := userTable.Update(func(batch *durable.WriteBatch) error { return batch.Put(row.Key, row.Value) }); err != nil {
				return SnapshotActivationResult{}, err
			}
		}
	}
	systemTarget := replicatedstate.TableTarget{
		Table:      s.host.ApplyTable(),
		Validation: replicatedstate.ValidationOpaqueBinary,
		Limits:     s.spec.SystemLimits,
	}
	txnLog := s.host.TxnLog()
	var prepared *replicatedstate.StagedSnapshotPreparation
	if len(relations) == 1 {
		prepared, err = replicatedstate.PrepareStagedSnapshot(
			s.spec.Binding, staticBootstrap,
			systemTarget,
			replicatedstate.UserTable{
				Name: relations[0].Name, Target: relations[0].Target,
				LocalIndexes: relations[0].LocalIndexes,
			},
			txnLog, machineOptions, cut, artifactOptions,
		)
	} else {
		prepared, err = replicatedstate.PrepareStagedSnapshotBundle(
			s.spec.Binding, staticBootstrap,
			systemTarget, relations, txnLog, machineOptions, cut, artifactOptions,
		)
	}
	if err != nil {
		return SnapshotActivationResult{}, errors.Join(ErrRestoreStageProof, err)
	}
	seedEnvelope := prepared.AppendSeedEnvelope(nil)
	seedKey := prepared.AppendSeedKey(nil)
	seedImages := make([]durable.CheckpointGroupSeedImage, len(members))
	for i := range members {
		seedImages[i] = durable.CheckpointGroupSeedImage{
			Table:      members[i].Table,
			Generation: members[i].Table.Generation(),
		}
	}
	seed := durable.CheckpointGroupSeed{
		Applied: prepared.AppliedIndex(), Member: prepared.SeedMember(),
		Envelope: seedEnvelope, Images: seedImages,
	}
	group := s.host.CheckpointGroup()
	if group == nil {
		group, err = durable.NewSeededCheckpointGroup(
			txnLog, members, seed, durable.CheckpointGroupOptions{WALBacked: true, WALBackedAdoptExisting: true},
		)
		if err != nil {
			return SnapshotActivationResult{}, errors.Join(ErrRestoreStageProof, err)
		}
		s.host.SetCheckpointGroup(group)
	}
	if !group.Owns(members) {
		return SnapshotActivationResult{}, ErrRestoreStageProof
	}
	if group.SeedActivationPending() {
		if err := group.Seed(seed, members[0], s.spec.TxnLimits, seedKey); err != nil {
			return SnapshotActivationResult{}, errors.Join(ErrRestoreStageProof, err)
		}
	}
	machineOptions.CheckpointGroup = group
	machine, snapshotBase, manifest, err := prepared.Finish(group)
	if err != nil {
		return SnapshotActivationResult{}, errors.Join(ErrRestoreStageProof, err)
	}
	publication, err := machine.InstallSnapshot(snapshotBase)
	if err != nil || publication.Applied != cut.Applied {
		return SnapshotActivationResult{}, errors.Join(ErrRestoreStageProof, err)
	}
	certificate, err := replicatedstate.OpenSnapshotBase(snapshotBase)
	if err != nil || !proto.Equal(certificate.StaticBootstrap, staticBootstrap) {
		return SnapshotActivationResult{}, errors.Join(ErrRestoreStageProof, err)
	}
	s.host.CommitActivation(claim, machine, certificate.Digest)
	result := SnapshotActivationResult{
		Claim:            claim,
		SnapshotBase:     snapshotBase,
		ArtifactManifest: manifest,
	}
	s.activation = CloneSnapshotActivationResult(result)
	s.closed = true
	return CloneSnapshotActivationResult(result), nil
}

// Close releases an unactivated restore owner.
func (s *RestoreStage) Close() error {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	if s.host == nil {
		s.closed = true
		return nil
	}
	s.host.ConnectorLock()
	s.host.DriverLock()
	if !s.host.ActiveForClose() {
		s.host.DriverUnlock()
		s.host.ConnectorUnlock()
		return ErrRestoreStageClosed
	}
	s.host.ClearClaim()
	s.closed = true
	s.host.DriverUnlock()
	s.host.ConnectorUnlock()
	return s.host.Release()
}
