//go:build norepl

package driver

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"hash"
	"os"
	"sync"
	"time"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/query"
	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store/durable"
	vibejson "github.com/thesyncim/vibejson"
)

// Standalone norepl builds intentionally omit Raft, replicatedstate, protobuf,
// rangesplit, requestledger, distributedtxn, and schemachange. Any attempt to
// open or decode replicated shard metadata fails closed with errNoReplBuild.

var (
	errNoReplBuild = errors.New("vibedb: replication support is disabled in norepl builds")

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
	schemaSourceRecovery        *driverSourceRecovery
}

type ShardStoreBinding struct {
	Distribution         distribution.DistributionName
	Shard                distribution.ShardID
	AllocationGeneration distribution.ShardAllocationGeneration
}

type ShardStoreIdentity struct {
	Distribution         distribution.DistributionName
	Shard                distribution.ShardID
	AllocationGeneration distribution.ShardAllocationGeneration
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
	OwnershipEpoch distribution.OwnershipEpoch `json:"ownership_epoch"`
	RoutingVersion distribution.RoutingVersion `json:"routing_version"`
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
	SystemLimits   struct{}
	CaptureLimits  struct{}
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

func (*replicatedAddedRelation) durableOptions() durable.Options { return durable.Options{} }

type replicatedOpenRelation struct {
	entry replicatedAddedRelation
	file  interface{ Close() error }
	table *durable.Table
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

type replicatedPointExecution struct{}

type distributedTargetCommit struct {
	id       [32]byte
	document []byte
}

type replicatedStoreIdentityVibe struct {
	identity ReplicatedShardStoreIdentity
}

func (v replicatedStoreIdentityVibe) MarshalVibeJSON(w vibejson.TrustedAppender) vibejson.TrustedAppender {
	return w.RawUnchecked(`{}`)
}

type replicatedApplyMetaVibe struct {
	meta replicatedApplyMeta
}

func (v replicatedApplyMetaVibe) MarshalVibeJSON(w vibejson.TrustedAppender) vibejson.TrustedAppender {
	return w.RawUnchecked(`{}`)
}

func (d *database) replicatedApplyPath(*replicatedApplyMeta) string   { return "" }
func (d *database) replicatedCapturePath(*replicatedApplyMeta) string { return "" }
func (d *database) replicatedRelationPath(string) string              { return "" }
func (d *database) distributedTransactionStatePath() string           { return "" }
func (t *tx) checkDistributedTargetLocked() error                     { return nil }
func (s *stmt) queryPointExecution(context.Context, []any, [][]byte, [][]byte) (*rows, error) {
	return nil, errNoReplBuild
}

func validateShardStoreIdentity(ShardStoreIdentity) error { return errNoReplBuild }
func validateShardStoreFence(ShardStoreFence) error       { return errNoReplBuild }
func validateReplicatedCatalog(c catalogFile) error {
	if c.ReplicatedShardStore != nil || c.ReplicatedApply != nil || c.ReplicatedChildApply != nil || c.ShardStore != nil || c.ShardStoreFence != nil {
		return errNoReplBuild
	}
	return nil
}
func validateOpenedReplicatedCatalog(d *database) error {
	if d != nil && (d.catalog.ReplicatedShardStore != nil || d.catalog.ReplicatedApply != nil || d.catalog.ReplicatedChildApply != nil) {
		return errNoReplBuild
	}
	return nil
}
func validateReplicatedApplyMeta(*replicatedApplyMeta, *ReplicatedShardStoreIdentity) error {
	return errNoReplBuild
}
func validateReplicatedUserTableName(string) error { return errNoReplBuild }
func replicatedApplyMetaMatchesOptions(*replicatedApplyMeta, ReplicatedShardStoreIdentity, ReplicatedOpenOptions) bool {
	return false
}
func randomShardStoreIdentity(ShardStoreBinding) (ShardStoreIdentity, error) {
	return ShardStoreIdentity{}, errNoReplBuild
}
func addReplicatedSchemaStageProtection(string, map[string]string) error { return nil }
func distributedTransactionStateOptions() durable.Options                { return durable.Options{} }
func replicatedApplyDurableOptions(struct{}) durable.Options             { return durable.Options{} }
func replicatedCaptureDurableOptions(struct{}) durable.Options           { return durable.Options{} }
func readReplicatedRelationDirectory(string) ([]replicatedAddedRelation, error) {
	return nil, errNoReplBuild
}
func validateDistributedTransactionStateTable(*durable.Table) error { return errNoReplBuild }
func validateReplicatedApplyTable(*durable.Table, struct{}, replicatedStoreSidecars) error {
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
func appendReplicatedHexString(w vibejson.TrustedAppender, _ []byte) vibejson.TrustedAppender {
	return w.RawUnchecked(`""`)
}
func decodeReplicatedLowerHex(*vibejson.DecodeCursor, []byte, string, string) error {
	return errNoReplBuild
}
func requireReplicatedFields(uint64, []string, string) error { return errNoReplBuild }
func checkReplicatedValueByteBound(*vibejson.DecodeCursor, int, string) error {
	return errNoReplBuild
}
func decodeReplicatedStoreIdentityVibe(*vibejson.DecodeCursor, *ReplicatedShardStoreIdentity) error {
	return errNoReplBuild
}
func decodeReplicatedApplyMetaVibe(*vibejson.DecodeCursor, *replicatedApplyMeta) error {
	return errNoReplBuild
}
func decodeConflictConstant([]byte) (sqlast.Operand, error) {
	return sqlast.Operand{}, errNoReplBuild
}

type relationDigestScratch struct {
	hash.Hash
	fields [sha256.Size]byte
}

func (s *relationDigestScratch) writeName(name string) {
	var lenBuf [4]byte
	binary.LittleEndian.PutUint32(lenBuf[:], uint32(len(name)))
	_, _ = s.Write(lenBuf[:])
	_, _ = s.Write([]byte(name))
}

func (s *relationDigestScratch) writeText(text string) {
	s.writeName(text)
}

func (s *relationDigestScratch) finish() [sha256.Size]byte {
	var out [sha256.Size]byte
	copy(out[:], s.Sum(nil))
	s.Reset()
	return out
}

var relationDigestPool = sync.Pool{New: func() any { return &relationDigestScratch{Hash: sha256.New()} }}

func replicatedSchemaDigest(*schemaMeta) [sha256.Size]byte {
	return [sha256.Size]byte{}
}
