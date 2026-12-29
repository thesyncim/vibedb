package driver

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"hash"
	"os"
	"time"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
	"github.com/thesyncim/vibedb/pkg/storeio"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibemem/memlife"
)

// Core standalone defaults and sentinel errors for optional cluster bindings.
// Zero cluster packages are imported here; clusterdriver registers its
// implementation via RegisterClusterSeam.
var (
	errNoReplBuild = errors.New("vibedb: replication support is disabled in standalone core")

	ErrShardStoreUnbound                    = errors.New("vibedb: SQL catalog is not initialized as a shard store")
	ErrShardStoreIdentityMismatch           = errors.New("vibedb: shard store identity mismatch")
	ErrDirectWriteFenced                    = errors.New("vibedb: direct writes are fenced")
	ErrReplicatedShardStoreUnbound          = errors.New("vibedb: SQL catalog is not initialized as a replicated shard store")
	ErrReplicatedShardStoreIdentityMismatch = errors.New("vibedb: replicated shard store identity mismatch")
	ErrReplicatedShardStoreProfile          = errors.New("vibedb: unsupported replicated shard store profile")
	ErrReplicatedApplyUninitialized         = errors.New("vibedb: replicated apply state is not initialized")
	ErrReplicatedApplyMismatch              = errors.New("vibedb: replicated apply state mismatch")
	ErrReplicatedChildStageBusy             = errors.New("vibedb: replicated child stage is busy")
	ErrReplicatedSnapshotStageProof         = errors.New("vibedb: replicated snapshot stage proof mismatch")
	ErrDistributedTransactionConflict       = errors.New("vibedb: distributed transaction conflict")
	errReplicatedConflictProgram            = errors.New("vibedb: invalid replicated conflict program")
)

const (
	maxReplicatedStoreJSONBytes        = 4096
	ReplicatedChildSchemaMaxBytes      = 64 << 10
	ReplicatedUserRecoveryJournalBytes = 16 << 20
	replicatedMaxDistinctMutations     = 1024
	replicatedMaxBatchBytes            = 4 << 20
	distributedTransactionMember       = ""
)

type shardStoreOpenMode uint8

const (
	shardStoreOpenGeneric shardStoreOpenMode = iota
	shardStoreOpenInitialize
	shardStoreOpenExisting
	shardStoreOpenReplicatedExisting
	shardStoreOpenReplicatedSettlement
	shardStoreOpenReplicatedApplyExisting
	shardStoreOpenReplicatedApplySettlement
	shardStoreOpenReplicatedSchemaTransition
	shardStoreOpenReplicatedChildStageResume
	shardStoreOpenReplicatedSnapshotTarget
)

type shardStoreOpenPolicy struct {
	rawPolicy                   *OpenPolicy
	mode                        shardStoreOpenMode
	expected                    ShardStoreBinding
	expectedIdentity            ShardStoreIdentity
	expectedReplicated          ReplicatedShardStoreIdentity
	expectedReplicatedLogID     [16]byte
	expectedReplicatedUserTable string
	expectedReplicatedApply     replicatedApplyIdentityStub
	expectedReplicatedOptions   ReplicatedOpenOptions
	persistIdentity             func(*database) (bool, error)
	openOptions                 ReplicatedOpenOptions
	localOpenContext            context.Context
	schemaTransition            []byte
	schemaMembershipSelected    bool
	schemaMembership            durable.CheckpointMembershipWitness
	schemaCheckpointAuthority   [32]byte
	schemaAuthorization         [32]byte
	schemaCatalogCAS            [32]byte
	schemaSourceRecovery        any
}

type ShardStoreBinding struct {
	Distribution         string
	Shard                string
	AllocationGeneration uint64
}

type ShardStoreIdentity struct {
	Distribution         string
	Shard                string
	AllocationGeneration uint64
	LogID                [16]byte
}

func (i ShardStoreIdentity) Binding() ShardStoreBinding {
	return ShardStoreBinding{
		Distribution:         i.Distribution,
		Shard:                i.Shard,
		AllocationGeneration: i.AllocationGeneration,
	}
}

type ShardStoreFence struct {
	OwnershipEpoch uint64 `json:"ownership_epoch"`
	RoutingVersion uint64 `json:"routing_version"`
}

type ShardStoreError struct {
	Op       string
	Path     string
	Expected ShardStoreBinding
	Actual   ShardStoreIdentity
	Err      error
}

func (e *ShardStoreError) Error() string {
	if e == nil {
		return "vibedb: shard store error"
	}
	return fmt.Sprintf("vibedb: shard store %s %s: %v", e.Op, e.Path, e.Err)
}

func (e *ShardStoreError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Err
}

type ShardStoreServingClaim struct{}

type replicatedStoreSidecars struct {
	TransactionMarkerBytes uint64
}

type replicatedRelationIdentityStub struct {
	Table   string
	Storage string
}

type replicatedStoreBindingStub struct {
	Distribution string
	Shard        string
}

type ReplicatedShardStoreIdentity struct {
	Binding         replicatedStoreBindingStub
	LogID           [16]byte
	UserTable       string
	UserStorage     string
	UserPrimaryKeys []string
	RelationCount   uint16
	Relations       []replicatedRelationIdentityStub
	Sidecars        replicatedStoreSidecars
}

func (r ReplicatedShardStoreIdentity) Equal(other ReplicatedShardStoreIdentity) bool {
	return false
}

type replicatedPlacementStub struct {
	ShardKeys []string
}

type replicatedApplyMeta struct {
	Storage        string
	CaptureStorage string
	Placement      replicatedPlacementStub
	Sidecars       replicatedStoreSidecars
}

type replicatedApplyIdentityStub struct{}

func (replicatedApplyIdentityStub) Equal(replicatedApplyIdentityStub) bool { return false }

func (*replicatedApplyMeta) identity() replicatedApplyIdentityStub {
	return replicatedApplyIdentityStub{}
}

type replicatedAddedRelation struct {
	Name    string
	Storage string
}

type ReplicatedOpenRelation struct {
	Name    string
	Storage string
	File    interface{ Close() error }
	Table   *durable.Table
}

type ReplicatedApply struct{}
type ReplicatedChildStage struct{}
type ReplicatedSnapshotStage struct{}
type ReplicatedRestoreStage struct{}
type ReplicatedOpenOptions struct {
	WriterLockContext  context.Context
	WriterLockDeadline time.Time
}

func (o ReplicatedOpenOptions) lockWriter(file *os.File) error {
	return storeio.LockWriterUntil(file, o.WriterLockContext, o.WriterLockDeadline)
}

func lockReplicatedWriter(o ReplicatedOpenOptions, file *os.File) error {
	return o.lockWriter(file)
}

type distributedTargetCommit struct {
	id           [16]byte
	revision     uint64
	rowsAffected int64
	documentBuf  [128]byte
	document     []byte
}

type noReplVibeStub struct{}

func (noReplVibeStub) MarshalVibeJSON(w vibejson.TrustedAppender) vibejson.TrustedAppender {
	return w.RawUnchecked(`{}`)
}
func (noReplVibeStub) UnmarshalVibeJSON(c vibejson.DecodeCursor) (vibejson.DecodeCursor, error) {
	return c, errNoReplBuild
}

type shardStoreIdentityVibe struct {
	noReplVibeStub
	ShardStoreIdentity
}

type shardStoreFenceVibe struct {
	noReplVibeStub
	ShardStoreFence
}

func decodeShardStoreIdentityVibe(*vibejson.DecodeCursor, *ShardStoreIdentity) error {
	return errNoReplBuild
}
func decodeShardStoreFenceVibe(*vibejson.DecodeCursor, *ShardStoreFence) error {
	return errNoReplBuild
}

type replicatedStoreIdentityVibe struct {
	noReplVibeStub
	identity ReplicatedShardStoreIdentity
}

type replicatedApplyMetaVibe struct {
	noReplVibeStub
	meta replicatedApplyMeta
}

// ReplicatedStorageSpec carries the resolved file paths and durable table
// options for a replicated apply table and its optional transition-capture table.
type ReplicatedStorageSpec struct {
	ApplyPath      string
	ApplyOptions   durable.Options
	CapturePath    string
	CaptureOptions durable.Options
}

// ReplicatedRelationOpenSpec carries the name, resolved path, and durable
// options for one added relation listed in the replicated relation directory.
type ReplicatedRelationOpenSpec struct {
	Name    string
	Path    string
	Options durable.Options
}

// replicatedStorageSeam is an optional interface implemented by ClusterSeam
// providers (such as clusterdriver) so standalone sql/driver can resolve,
// open, validate, and protect replicated apply/capture/relation storage without
// importing cluster packages.
type replicatedStorageSeam interface {
	ActiveApplySpec(dataDir string, c CatalogHost) (ReplicatedStorageSpec, bool, error)
	ReservedApplySpec(dataDir string, c CatalogHost) (ReplicatedStorageSpec, bool, error)
	ReadAddedRelations(dataDir string) ([]ReplicatedRelationOpenSpec, error)
	ValidateApplyTable(c CatalogHost, table *durable.Table) error
	AddSchemaStageProtection(dataDir string, add func(path, owner string)) error
}

func currentReplicatedStorageSeam() replicatedStorageSeam {
	if seam := currentClusterSeam(); seam != nil {
		if rs, ok := seam.(replicatedStorageSeam); ok {
			return rs
		}
	}
	return nil
}

func (d *database) activeReplicatedApplySpec() (ReplicatedStorageSpec, bool, error) {
	if rs := currentReplicatedStorageSeam(); rs != nil {
		return rs.ActiveApplySpec(d.dataDir, d.catalog.catalogHost())
	}
	return ReplicatedStorageSpec{}, false, nil
}

func replicatedTransactionMarkerBytes(raw []byte) uint64 {
	var parsed struct {
		Sidecars struct {
			TransactionMarkerBytes uint64 `json:"transaction_marker_bytes"`
		} `json:"sidecars"`
	}
	if len(raw) == 0 || vibejson.Unmarshal(raw, &parsed) != nil {
		return 0
	}
	return parsed.Sidecars.TransactionMarkerBytes
}

type distributedTxnSeam interface {
	DistributedTransactionMember() string
	DistributedTransactionStatePath(DriverHost) string
	DistributedTransactionStateOptions() durable.Options
	ValidateDistributedTransactionStateTable(*durable.Table) error
	ValidateReplicatedUserTableName(string) error
}

func currentDistributedTxnSeam() distributedTxnSeam {
	if seam := currentClusterSeam(); seam != nil {
		if ds, ok := seam.(distributedTxnSeam); ok {
			return ds
		}
	}
	return nil
}

func distributedTransactionMemberName() string {
	if ds := currentDistributedTxnSeam(); ds != nil {
		return ds.DistributedTransactionMember()
	}
	return distributedTransactionMember
}

func (d *database) distributedTransactionStatePath() string {
	if d == nil {
		return ""
	}
	if ds := currentDistributedTxnSeam(); ds != nil {
		return ds.DistributedTransactionStatePath(databaseHost{d: d})
	}
	return ""
}

type distributedTargetCheckSeam interface {
	CheckDistributedTarget(id [16]byte, revision uint64, table *durable.Table) (rowsAffected int64, alreadyApplied bool, err error)
}

func (t *tx) checkDistributedTargetLocked() error {
	commit := t.distributedTarget
	if commit == nil {
		return nil
	}
	if ds := currentDistributedTxnSeam(); ds != nil {
		if checker, ok := ds.(distributedTargetCheckSeam); ok {
			rows, alreadyApplied, err := checker.CheckDistributedTarget(commit.id, commit.revision, t.conn.db.getDistributedTxnTable())
			if alreadyApplied {
				commit.rowsAffected = rows
			}
			return err
		}
	}
	return nil
}

type pointExecutionSeam interface {
	QueryPointExecution(stmt StmtHost, point any, ctx context.Context, args []any, primaryPaths, candidateKeys [][]byte) (*PointRows, error)
}

func (s *stmt) queryPointExecution(ctx context.Context, args []any, primaryPaths, candidateKeys [][]byte) (*rows, error) {
	if pe := s.conn.pointExecution(); pe != nil {
		if seam, ok := currentClusterSeam().(pointExecutionSeam); ok {
			return seam.QueryPointExecution(stmtHost{s: s}, pe, ctx, args, primaryPaths, candidateKeys)
		}
	}
	return nil, ErrReplicatedReadReuseUnsupported
}

func validateShardStoreIdentity(ShardStoreIdentity) error { return errNoReplBuild }
func validateShardStoreFence(ShardStoreFence) error       { return errNoReplBuild }

func validateReplicatedCatalog(c catalogFile) error {
	if codec := currentClusterCodec(); codec != nil {
		return codec.ValidateCatalogExtensions(c.catalogHost())
	}
	if c.hasAnyClusterMetadata() {
		return errNoReplBuild
	}
	return nil
}

func (d *database) validateReplicatedCatalog() error {
	if d == nil {
		return nil
	}
	return validateReplicatedCatalog(d.catalog)
}

func validateReplicatedUserTableName(name string) error {
	if ds := currentDistributedTxnSeam(); ds != nil {
		return ds.ValidateReplicatedUserTableName(name)
	}
	return errNoReplBuild
}
func (*replicatedApplyMeta) matchesOptions(ReplicatedShardStoreIdentity, ReplicatedOpenOptions) bool {
	return false
}
func randomShardStoreIdentity(ShardStoreBinding) (ShardStoreIdentity, error) {
	return ShardStoreIdentity{}, errNoReplBuild
}
func distributedTransactionStateOptions() durable.Options {
	if ds := currentDistributedTxnSeam(); ds != nil {
		return ds.DistributedTransactionStateOptions()
	}
	return durable.Options{}
}
func validateDistributedTransactionStateTable(collection *durable.Table) error {
	if ds := currentDistributedTxnSeam(); ds != nil {
		return ds.ValidateDistributedTransactionStateTable(collection)
	}
	return errNoReplBuild
}
func decodeReplicatedStoreIdentityVibe(*vibejson.DecodeCursor, *ReplicatedShardStoreIdentity) error {
	return errNoReplBuild
}
func decodeReplicatedApplyMetaVibe(*vibejson.DecodeCursor, *replicatedApplyMeta) error {
	return errNoReplBuild
}

func setReadPreparationCancellation(parser *sqlast.Parser, ctx context.Context, cancel *query.CancelFlag) {
	if ctx.Done() == nil && cancel == nil {
		return
	}
	parser.SetCancellationCheck(func() error {
		if err := contextCheckpoint(ctx); err != nil {
			return err
		}
		if cancel != nil && cancel.Canceled() {
			return query.ErrCanceled
		}
		return nil
	})
}

type relationDigestScratch struct {
	hash.Hash
	fields [sha256.Size]byte
}

func (s *relationDigestScratch) writeName(name string) {
	binary.LittleEndian.PutUint32(s.fields[:4], uint32(len(name)))
	_, _ = s.Write(s.fields[:4])
	s.writeRaw(name)
}

func (s *relationDigestScratch) writeRaw(text string) {
	for len(text) > 0 {
		n := copy(s.fields[:], text)
		_, _ = s.Write(s.fields[:n])
		text = text[n:]
	}
}

func (s *relationDigestScratch) writeText(text string) {
	s.writeName(text)
}

func (s *relationDigestScratch) finish() [sha256.Size]byte {
	var out [sha256.Size]byte
	copy(out[:], s.Sum(s.fields[:0]))
	relationDigestPool.Put(s)
	return out
}

var relationDigestPool = memlife.NewPool[relationDigestScratch](func() *relationDigestScratch {
	return &relationDigestScratch{Hash: sha256.New()}
}, func(h *relationDigestScratch) bool {
	h.Reset()
	clear(h.fields[:])
	return true
})

func (m *schemaMeta) replicatedDigest() [sha256.Size]byte {
	if seam := currentClusterSeam(); seam != nil {
		if sd, ok := seam.(interface{ SchemaDigest(*SchemaMeta) [32]byte }); ok {
			return sd.SchemaDigest(m)
		}
	}
	return [sha256.Size]byte{}
}
