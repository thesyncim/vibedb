package kubeoperator

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strconv"

	"github.com/thesyncim/vibedb/clusterdriver"
	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/clusterrestore"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/restoreservice"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson"
	pb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

const (
	// RestoreTemplateMaxBytes bounds the canonical operator schema template.
	RestoreTemplateMaxBytes = 1 << 20
	restoreReceiptMaxBytes  = 4 << 20
)

type RestoreGroupConfig struct {
	Root      string
	Template  []byte
	Operation clusterrestore.Operation
	Ordinal   uint32
	Artifact  io.Reader
}

type RestoreGroupResult struct {
	Witness clusterrestore.RootWitness
}

type restoreSchemaSet struct {
	Format  uint16              `json:"format"`
	Groups  []restoreSchemaSlot `json:"groups"`
	Catalog []byte              `json:"catalog"`
	Policy  []byte              `json:"policy"`
}

type restoreSchemaSlot struct {
	Ordinal uint32                `json:"ordinal"`
	Schema  restoreSchemaTemplate `json:"schema"`
}

type restoreSchemaTemplate struct {
	Format               uint16                       `json:"format"`
	Distribution         string                       `json:"distribution"`
	Shard                string                       `json:"shard"`
	AllocationGeneration uint64                       `json:"allocation_generation"`
	BaseTable            string                       `json:"base_table"`
	DDL                  []string                     `json:"ddl"`
	GlobalIndexes        []restoreGlobalIndexTemplate `json:"global_indexes"`
	Apply                bootstrapApply               `json:"apply"`
	projection           []replicatedstate.ProjectionRow
	relationDigest       [32]byte
	logicalSchemaDigest  [32]byte
}

type restoreGlobalIndexTemplate struct {
	Relation      uint16 `json:"relation"`
	Table         string `json:"table"`
	IndexID       uint64 `json:"index_id"`
	Incarnation   uint64 `json:"incarnation"`
	LocatorCount  uint8  `json:"locator_count"`
	Unique        bool   `json:"unique"`
	KeyEncoding   uint8  `json:"key_encoding"`
	KeyArity      uint8  `json:"key_arity"`
	TupleVersion  uint32 `json:"tuple_version"`
	MapperVersion uint32 `json:"mapper_version"`
	BucketBits    uint8  `json:"bucket_bits"`
}

// RestoredReplicaState is the durable non-serving handoff consumed by the
// shard-side adopter. SnapshotBase contains only fresh target authority and the
// sanitized relation image certified by the restore operation.
type RestoredReplicaState struct {
	Identity        clusterdriver.ReplicatedShardStoreIdentity
	Apply           clusterdriver.ReplicatedApplyIdentity
	SnapshotBase    *pb.Snapshot
	OperationDigest [sha256.Size]byte
	GroupOrdinal    uint32
	ReplicaOrdinal  uint8
	Targets         [3]RestoredReplicaTarget
}

type RestoredReplicaTarget struct {
	Member          uint64
	Node            [16]byte
	Store           [16]byte
	NodeIncarnation uint64
}

// OpenRestoredReplicaState authenticates the canonical allocation and
// activation receipts retained beside one restored member.vdb.
func OpenRestoredReplicaState(root string) (RestoredReplicaState, error) {
	_, _, state, _, err := openRestoredReplicaArtifacts(root)
	return state, err
}

func openRestoredReplicaArtifacts(root string) (
	allocation restoreReplicaAllocation, receipt restoreReplicaReceipt, state RestoredReplicaState, rawReceiptDigest [sha256.Size]byte, err error,
) {
	if !validBootstrapStateDirectory(root) {
		return allocation, receipt, state, rawReceiptDigest, ErrBootstrap
	}
	found, err := readRestoreVibe(filepath.Join(root, "allocation.vibejson"), &allocation)
	if err != nil || !found || allocation.Format != 1 || len(allocation.Operation) != 64 ||
		len(allocation.LogID) != 32 || len(allocation.UserStorage) != sha256.Size*2 {
		return allocation, receipt, state, rawReceiptDigest, errors.Join(ErrBootstrap, err)
	}
	raw, err := readBoundedFile(filepath.Join(root, "activation.vibejson"), restoreReceiptMaxBytes, true, false, ErrBootstrap)
	if err != nil {
		return allocation, receipt, state, rawReceiptDigest, errors.Join(ErrBootstrap, err)
	}
	rawReceiptDigest = sha256.Sum256(raw)
	if err = unmarshalCanonicalVibe(raw, &receipt); err != nil || !restoreReceiptMatchesAllocation(receipt, allocation) {
		return allocation, receipt, state, rawReceiptDigest, errors.Join(ErrBootstrap, err)
	}
	var logID [16]byte
	if decodeRestoreHex(logID[:], allocation.LogID) != nil || receipt.Identity.LogID != logID {
		return allocation, receipt, state, rawReceiptDigest, ErrBootstrap
	}
	var snapshot pb.Snapshot
	if err := proto.Unmarshal(receipt.SnapshotBase, &snapshot); err != nil {
		return allocation, receipt, state, rawReceiptDigest, errors.Join(ErrBootstrap, err)
	}
	if _, err := replicatedstate.OpenSnapshotBase(&snapshot); err != nil {
		return allocation, receipt, state, rawReceiptDigest, errors.Join(ErrBootstrap, err)
	}
	var operation [sha256.Size]byte
	if decodeRestoreHex(operation[:], receipt.Operation) != nil ||
		allocation.UserStorage != restoreStorageIdentity(operation, allocation.GroupOrdinal, allocation.ReplicaOrdinal) {
		return allocation, receipt, state, rawReceiptDigest, ErrBootstrap
	}
	var targets [3]RestoredReplicaTarget
	for index, target := range receipt.Targets {
		if decodeRestoreHex(targets[index].Node[:], target.Node) != nil ||
			decodeRestoreHex(targets[index].Store[:], target.Store) != nil || target.Member == 0 || target.NodeIncarnation == 0 {
			return allocation, receipt, state, rawReceiptDigest, ErrBootstrap
		}
		targets[index].Member, targets[index].NodeIncarnation = target.Member, target.NodeIncarnation
	}
	state = RestoredReplicaState{Identity: receipt.Identity, Apply: receipt.Apply, SnapshotBase: &snapshot,
		OperationDigest: operation, GroupOrdinal: receipt.GroupOrdinal, ReplicaOrdinal: receipt.Replica,
		Targets: targets}
	return allocation, receipt, state, rawReceiptDigest, nil
}

func restoreReceiptMatchesAllocation(receipt restoreReplicaReceipt, allocation restoreReplicaAllocation) bool {
	return receipt.Format == 1 && receipt.Operation == allocation.Operation &&
		receipt.GroupOrdinal == allocation.GroupOrdinal && receipt.Replica == allocation.ReplicaOrdinal &&
		len(receipt.RootDigest) == sha256.Size*2 && receipt.Apply.Format == clusterdriver.ReplicatedApplyFormat &&
		receipt.Apply.Storage != ""
}

// RestoreGroup imports one certified artifact into three fresh non-serving SQL
// roots. Template is the explicit canonical target-schema projection; its
// digest must be Operation.TargetCatalogDigest. Ordered DDL and relation
// descriptors are explicit; no schema or index definition is inferred.
func RestoreGroup(ctx context.Context, config RestoreGroupConfig) (RestoreGroupResult, error) {
	if ctx == nil || config.Artifact == nil || !validBootstrapStateDirectory(config.Root) ||
		len(config.Template) == 0 || len(config.Template) > RestoreTemplateMaxBytes ||
		sha256.Sum256(config.Template) != config.Operation.TargetCatalogDigest {
		return RestoreGroupResult{}, ErrBootstrap
	}
	operationRaw, err := clusterrestore.AppendOperation(nil, config.Operation)
	if err != nil {
		return RestoreGroupResult{}, err
	}
	sealed, err := clusterrestore.OpenOperation(operationRaw)
	if err != nil || sealed.Digest != config.Operation.Digest {
		return RestoreGroupResult{}, ErrBootstrap
	}
	set, snapshot, projection, err := openValidatedRestoreSchemaSet(config.Template, config.Operation, config.Ordinal)
	if err != nil {
		return RestoreGroupResult{}, err
	}
	template := set.Groups[config.Ordinal].Schema
	if config.Ordinal == config.Operation.CatalogOrdinal {
		template.projection = projection
	}
	template.relationDigest, template.logicalSchemaDigest, err = resolvePlannedSchemaDigests(snapshot, template)
	if err != nil {
		return RestoreGroupResult{}, err
	}
	if result, found, err := recoverSealedRestoreGroup(ctx, config, template); found || err != nil {
		return result, err
	}
	staging := filepath.Join(config.Root, "staging")
	if err := os.MkdirAll(staging, 0o700); err != nil {
		return RestoreGroupResult{}, err
	}
	if !validBootstrapStateDirectory(staging) {
		return RestoreGroupResult{}, ErrBootstrap
	}
	factory := &restoreReplicaFactory{root: config.Root, template: template,
		templateDigest: config.Operation.TargetCatalogDigest}
	witness, err := (restoreservice.GroupInstaller{
		Root: staging, Factory: factory,
	}).Install(ctx, config.Operation, config.Ordinal, config.Artifact)
	if err != nil {
		return RestoreGroupResult{}, err
	}
	if err := sealRestoreGroup(config, witness); err != nil {
		return RestoreGroupResult{}, err
	}
	return RestoreGroupResult{Witness: witness}, nil
}

// ValidateRestoreSchemaSet checks one canonical, operation-bound schema-set
// projection. Every source group has exactly one dense ordinal, allowing
// catalog, ledger, and user groups to retain different explicit schemas.
func ValidateRestoreSchemaSet(raw []byte, operation clusterrestore.Operation, ordinal uint32) error {
	_, _, _, err := openValidatedRestoreSchemaSet(raw, operation, ordinal)
	return err
}

func unmarshalCanonicalVibe[T any](raw []byte, dst *T) error {
	if err := vibejson.Unmarshal[T](raw, dst); err != nil {
		return errors.Join(ErrBootstrap, err)
	}
	canonical, err := vibejson.Marshal[T](dst)
	if err != nil || !bytes.Equal(canonical, raw) {
		return errors.Join(ErrBootstrap, err)
	}
	return nil
}

func validRestoreTemplate(t restoreSchemaTemplate) bool {
	if t.Format != 1 || t.Distribution == "" || t.Shard == "" || t.AllocationGeneration == 0 ||
		t.BaseTable == "" || len(t.DDL) == 0 || t.Apply.MaxSessions == 0 ||
		t.Apply.RetryWindow == 0 || t.Apply.MaxTables == 0 ||
		t.Apply.MaxDocuments == 0 || t.Apply.MaxBytes == 0 || len(t.Apply.ShardKeys) == 0 {
		return false
	}
	for index, ddl := range t.DDL {
		if ddl == "" || index > int(^uint16(0)) {
			return false
		}
	}
	for index, relation := range t.GlobalIndexes {
		if relation.Relation != uint16(index+2) || relation.Table == "" || relation.IndexID == 0 ||
			relation.Incarnation == 0 || relation.LocatorCount == 0 || relation.KeyEncoding == 0 ||
			relation.KeyArity == 0 || relation.TupleVersion == 0 || relation.MapperVersion == 0 || relation.BucketBits == 0 {
			return false
		}
	}
	return true
}

func (f *restoreReplicaFactory) manifestMatchesTemplate(manifest replicatedstate.SnapshotArtifactManifest) bool {
	bundle := len(f.template.GlobalIndexes) != 0
	if manifest.Bundle != bundle {
		return false
	}
	if !bundle {
		return len(manifest.Relations) == 0 && manifest.RelationManifestDigest == ([sha256.Size]byte{})
	}
	if len(manifest.Relations) != len(f.template.GlobalIndexes)+1 ||
		manifest.RelationManifestDigest == ([sha256.Size]byte{}) {
		return false
	}
	for index, relation := range manifest.Relations {
		if relation.Relation != replication.RelationID(index+1) {
			return false
		}
		if index == 0 {
			if relation.Kind != replicatedstate.RelationJSON || string(relation.Table) != f.template.BaseTable {
				return false
			}
		} else if relation.Kind != replicatedstate.RelationGlobalIndex ||
			string(relation.Table) != f.template.GlobalIndexes[index-1].Table {
			return false
		}
	}
	return true
}

func (f *restoreReplicaFactory) globalRelations() []clusterdriver.ReplicatedGlobalIndexRelation {
	result := make([]clusterdriver.ReplicatedGlobalIndexRelation, len(f.template.GlobalIndexes))
	for index, relation := range f.template.GlobalIndexes {
		result[index] = clusterdriver.ReplicatedGlobalIndexRelation{
			Relation: relation.Relation, Table: relation.Table, IndexID: relation.IndexID,
			Incarnation: relation.Incarnation, LocatorCount: relation.LocatorCount, Unique: relation.Unique,
			KeyEncoding: clusterdriver.ReplicatedRelationKeyEncoding(relation.KeyEncoding), KeyArity: relation.KeyArity,
			TupleVersion:  distribution.TupleVersion(relation.TupleVersion),
			MapperVersion: distribution.MapperVersion(relation.MapperVersion), BucketBits: relation.BucketBits,
		}
	}
	return result
}

type restoreReplicaAllocation struct {
	Format         uint16 `json:"format"`
	Operation      string `json:"operation"`
	GroupOrdinal   uint32 `json:"group_ordinal"`
	ReplicaOrdinal uint8  `json:"replica_ordinal"`
	LogID          string `json:"log_id"`
	UserStorage    string `json:"user_storage"`
}

type restoreReplicaReceipt struct {
	Format          uint16                                     `json:"format"`
	Operation       string                                     `json:"operation"`
	GroupOrdinal    uint32                                     `json:"group_ordinal"`
	Replica         uint8                                      `json:"replica"`
	Identity        clusterdriver.ReplicatedShardStoreIdentity `json:"identity"`
	Apply           clusterdriver.ReplicatedApplyIdentity      `json:"apply"`
	Targets         [3]restoreReplicaTarget                    `json:"targets"`
	SnapshotBase    []byte                                     `json:"snapshot_base"`
	RootDigest      string                                     `json:"root_digest"`
	MachineManifest [32]byte                                   `json:"machine_manifest"`
}

type restoreReplicaTarget struct {
	Member          uint64 `json:"member"`
	Node            string `json:"node"`
	Store           string `json:"store"`
	NodeIncarnation uint64 `json:"node_incarnation"`
}

type restoreReplicaFactory struct {
	root           string
	template       restoreSchemaTemplate
	templateDigest [sha256.Size]byte
}

func (f *restoreReplicaFactory) OpenReplica(
	ctx context.Context, operation clusterrestore.Operation, group uint32, replica uint8,
	manifest replicatedstate.SnapshotArtifactManifest,
) (restoreservice.ReplicaRoot, error) {
	if cause := context.Cause(ctx); cause != nil {
		return restoreservice.ReplicaRoot{}, cause
	}
	if f == nil || int(group) >= len(operation.Targets) || replica >= 3 ||
		string(manifest.UserTable) != f.template.BaseTable || !f.manifestMatchesTemplate(manifest) ||
		operation.TargetCatalogDigest != f.templateDigest ||
		operation.Certificate.Groups[group].RelationManifestDigest != manifest.RelationManifestDigest {
		return restoreservice.ReplicaRoot{}, ErrBootstrap
	}
	if (group == operation.CatalogOrdinal) != (f.template.projection != nil) {
		return restoreservice.ReplicaRoot{}, ErrBootstrap
	}
	directory := filepath.Join(restoreGroupDirectory(f.root, group), "replica-"+strconv.Itoa(int(replica+1)))
	if err := os.MkdirAll(directory, 0o700); err != nil {
		return restoreservice.ReplicaRoot{}, err
	}
	if !validBootstrapStateDirectory(directory) {
		return restoreservice.ReplicaRoot{}, ErrBootstrap
	}
	path := filepath.Join(directory, "member.vdb")
	binding, err := f.binding(operation, group, replica)
	if err != nil {
		return restoreservice.ReplicaRoot{}, err
	}
	allocationPath, receiptPath := filepath.Join(directory, "allocation.vibejson"), filepath.Join(directory, "activation.vibejson")
	options, err := restoreApplyOptions(f.template.Apply)
	if err != nil {
		return restoreservice.ReplicaRoot{}, err
	}
	allocation, database, identity, err := f.openOrCreateRoot(path, allocationPath, operation, group, replica, binding)
	if err != nil {
		return restoreservice.ReplicaRoot{}, err
	}
	logical, err := clusterdriver.ReplicatedRelationManifestDigest(identity)
	if err != nil || logical != f.template.logicalSchemaDigest {
		_ = database.Close()
		return restoreservice.ReplicaRoot{}, errors.Join(ErrBootstrap, err)
	}
	if manifest.Bundle || f.template.relationDigest != ([32]byte{}) {
		digest, digestErr := database.ReplicatedRelationManifestForBinding(identity, options.Placement, identity.Binding)
		if digestErr != nil || f.template.relationDigest != ([32]byte{}) && digest != f.template.relationDigest {
			_ = database.Close()
			return restoreservice.ReplicaRoot{}, errors.Join(ErrBootstrap, digestErr)
		}
	}
	receipt, committed, err := readRestoreReceipt(receiptPath, operation, group, replica)
	if err != nil {
		_ = database.Close()
		return restoreservice.ReplicaRoot{}, err
	}
	if committed {
		if err = database.Close(); err != nil {
			return restoreservice.ReplicaRoot{}, err
		}
		var applyIdentity clusterdriver.ReplicatedApplyIdentity
		database, applyIdentity, err = clusterdriver.OpenReplicatedShardStoreWithApplyForSettlement(path, identity, options)
		if err != nil || !applyIdentity.Equal(receipt.Apply) {
			if database != nil {
				_ = database.Close()
			}
			return restoreservice.ReplicaRoot{}, errors.Join(ErrBootstrap, err)
		}
	}
	bootstrap := restoreRF3Bootstrap(operation, group, f.templateDigest)
	root := restoreservice.ReplicaRoot{
		Database: database, Identity: identity, ApplyOptions: options, Bootstrap: bootstrap,
		Projection: f.template.projection,
	}
	root.Recover = func(ctx context.Context, source replicatedstate.SnapshotArtifactManifest) (
		clusterdriver.ReplicatedChildActivation, [sha256.Size]byte, bool, error,
	) {
		return recoverRestoreReplica(ctx, receiptPath, database, identity, options, bootstrap,
			operation, group, replica, source, f.template.projection)
	}
	root.Commit = func(ctx context.Context, activation clusterdriver.ReplicatedChildActivation) ([sha256.Size]byte, error) {
		digest, commitErr := commitRestoreReplica(ctx, receiptPath, allocation, identity, activation, operation, group, replica)
		if commitErr == nil {
			commitErr = errors.Join(activation.Apply.Close(), database.Close())
		}
		return digest, commitErr
	}
	return root, nil
}

func (f *restoreReplicaFactory) binding(
	operation clusterrestore.Operation, group uint32, replica uint8,
) (clusterdriver.ReplicatedShardStoreBinding, error) {
	target, local := operation.Targets[group], operation.Targets[group].Replicas[replica]
	cut := operation.Certificate.Groups[group]
	if cut.SchemaGeneration == 0 || operation.PolicyGeneration == 0 {
		return clusterdriver.ReplicatedShardStoreBinding{}, ErrBootstrap
	}
	return clusterdriver.ReplicatedShardStoreBinding{
		ClusterID: target.Group.ClusterID, ClusterIncarnation: target.Group.ClusterIncarnation,
		TopologyRecoveryEpoch: target.Group.TopologyRecoveryEpoch,
		Distribution:          f.template.Distribution, Shard: f.template.Shard,
		AllocationGeneration: f.template.AllocationGeneration,
		ShardIncarnation:     target.Group.ShardIncarnation, GroupID: target.Group.GroupID,
		MemberID: local.Member, StoreID: local.Store,
		Authority: clusterdriver.ReplicatedAuthorityProfile{
			ActivePolicyGeneration: operation.PolicyGeneration, ProtectionEpoch: 1,
			OwnershipEpoch: 1, SchemaGeneration: cut.SchemaGeneration,
			RoutingVersion: 1, RouteGeneration: 1,
		},
	}, nil
}

func (f *restoreReplicaFactory) openOrCreateRoot(
	path, allocationPath string, operation clusterrestore.Operation, group uint32, replica uint8,
	binding clusterdriver.ReplicatedShardStoreBinding,
) (restoreReplicaAllocation, *sqldriver.Database, clusterdriver.ReplicatedShardStoreIdentity, error) {
	allocation, found, err := readRestoreAllocation(allocationPath, operation, group, replica)
	if err != nil {
		return allocation, nil, clusterdriver.ReplicatedShardStoreIdentity{}, err
	}
	shardBinding := clusterdriver.ShardStoreBinding{
		Distribution:         distribution.DistributionName(binding.Distribution),
		Shard:                distribution.ShardID(binding.Shard),
		AllocationGeneration: distribution.ShardAllocationGeneration(binding.AllocationGeneration),
	}
	if found {
		var logID [16]byte
		if decodeRestoreHex(logID[:], allocation.LogID) != nil {
			return allocation, nil, clusterdriver.ReplicatedShardStoreIdentity{}, ErrBootstrap
		}
		if database, identity, settleErr := clusterdriver.OpenReplicatedShardStoreForSettlement(
			path, binding, logID, f.template.BaseTable,
		); settleErr == nil {
			return allocation, database, identity, nil
		}
	}
	database, err := clusterdriver.OpenShardStore(path, shardBinding)
	if err != nil {
		if !errors.Is(err, clusterdriver.ErrShardStoreUnbound) {
			return allocation, nil, clusterdriver.ReplicatedShardStoreIdentity{}, err
		}
		database, err = clusterdriver.InitializeShardStore(path, shardBinding)
		if err != nil {
			return allocation, nil, clusterdriver.ReplicatedShardStoreIdentity{}, err
		}
		if err = executeRestoreDDLs(database, f.template.DDL); err != nil {
			_ = database.Close()
			return allocation, nil, clusterdriver.ReplicatedShardStoreIdentity{}, err
		}
	}
	local, err := database.ShardStoreIdentity()
	if err != nil {
		_ = database.Close()
		return allocation, nil, clusterdriver.ReplicatedShardStoreIdentity{}, err
	}
	if !found {
		storage := restoreStorageIdentity(operation.Digest, group, replica)
		allocation = restoreReplicaAllocation{Format: 1, Operation: hex.EncodeToString(operation.Digest[:]),
			GroupOrdinal: group, ReplicaOrdinal: replica, LogID: hex.EncodeToString(local.LogID[:]), UserStorage: storage}
		if err := writeRestoreVibe(allocationPath, &allocation); err != nil {
			_ = database.Close()
			return allocation, nil, clusterdriver.ReplicatedShardStoreIdentity{}, err
		}
	}
	var identity clusterdriver.ReplicatedShardStoreIdentity
	if len(f.template.GlobalIndexes) == 0 {
		identity, err = database.BindReplicatedShardStoreStorageIdentity(binding, f.template.BaseTable, allocation.UserStorage)
	} else {
		identity, err = database.BindReplicatedShardStoreBundle(binding, f.template.BaseTable, f.globalRelations())
	}
	if err != nil {
		_ = database.Close()
		return allocation, nil, identity, err
	}
	return allocation, database, identity, nil
}

func executeRestoreDDLs(database *sqldriver.Database, ddls []string) error {
	session, err := database.NewSession(context.Background())
	if err != nil {
		return err
	}
	for _, ddl := range ddls {
		statement, prepareErr := session.Prepare(context.Background(), ddl)
		if prepareErr == nil {
			_, prepareErr = statement.Exec(context.Background(), nil)
		}
		if statement != nil {
			prepareErr = errors.Join(prepareErr, statement.Close())
		}
		if prepareErr != nil {
			return errors.Join(prepareErr, session.Close())
		}
	}
	return session.Close()
}

func restoreApplyOptions(in bootstrapApply) (clusterdriver.ReplicatedApplyOptions, error) {
	options := clusterdriver.ReplicatedApplyOptions{
		MaxSessions: in.MaxSessions, RetryWindow: in.RetryWindow,
		TxnLimits: durable.TxnLimits{MaxTables: in.MaxTables, MaxDocuments: in.MaxDocuments, MaxBytes: in.MaxBytes},
		Placement: clusterdriver.ReplicatedPlacementProfile{
			Format:    clusterdriver.ReplicatedPlacementProfileFormat,
			ShardKeys: append([]string(nil), in.ShardKeys...), TupleVersion: distribution.CurrentTupleVersion,
			MapperVersion: distribution.NativeMapperVersion,
			Range:         distribution.KeyRange{End: distribution.KeyspaceEnd{Max: true}},
		},
		RequestLedgerCapacityBytes:       in.RequestLedgerCapacityBytes,
		RequestLedgerCleanupReserveBytes: in.RequestLedgerCleanupReserveBytes,
	}
	for _, field := range [...]struct {
		raw string
		dst *[sha256.Size]byte
	}{
		{in.RequestLedgerRangeStart, &options.RequestLedgerRangeStart},
		{in.RequestLedgerRangeEnd, &options.RequestLedgerRangeEnd},
		{in.RequestLedgerRangeIdentity, &options.RequestLedgerRangeIdentity},
	} {
		if field.raw != "" && decodeRestoreHex(field.dst[:], field.raw) != nil {
			return clusterdriver.ReplicatedApplyOptions{}, ErrBootstrap
		}
	}
	return options, nil
}

func restoreRF3Bootstrap(operation clusterrestore.Operation, group uint32, template [sha256.Size]byte) *pb.Snapshot {
	index, term := uint64(1), uint64(1)
	data := make([]byte, 0, len(restoreBootstrapMagic)+32+4+32)
	data = append(data, restoreBootstrapMagic[:]...)
	data = append(data, operation.Digest[:]...)
	data = binary.BigEndian.AppendUint32(data, group)
	data = append(data, template[:]...)
	return &pb.Snapshot{Data: data, Metadata: &pb.SnapshotMetadata{
		Index: &index, Term: &term, ConfState: &pb.ConfState{Voters: []uint64{1, 2, 3}},
	}}
}

func recoverRestoreReplica(
	ctx context.Context, receiptPath string, database *sqldriver.Database, identity clusterdriver.ReplicatedShardStoreIdentity,
	options clusterdriver.ReplicatedApplyOptions, bootstrap *pb.Snapshot,
	operation clusterrestore.Operation, group uint32, replica uint8,
	source replicatedstate.SnapshotArtifactManifest,
	projection []replicatedstate.ProjectionRow,
) (clusterdriver.ReplicatedChildActivation, [sha256.Size]byte, bool, error) {
	if cause := context.Cause(ctx); cause != nil {
		return clusterdriver.ReplicatedChildActivation{}, [sha256.Size]byte{}, false, cause
	}
	receipt, found, err := readRestoreReceipt(receiptPath, operation, group, replica)
	if err != nil || !found {
		return clusterdriver.ReplicatedChildActivation{}, [sha256.Size]byte{}, false, err
	}
	var snapshot pb.Snapshot
	if err = proto.Unmarshal(receipt.SnapshotBase, &snapshot); err != nil {
		return clusterdriver.ReplicatedChildActivation{}, [sha256.Size]byte{}, false, err
	}
	certificate, err := replicatedstate.OpenSnapshotBase(&snapshot)
	if err != nil {
		return clusterdriver.ReplicatedChildActivation{}, [sha256.Size]byte{}, false, err
	}
	if certificate.Manifest.State.Applied != source.State.Applied || certificate.Manifest.State.LastTerm != source.State.LastTerm {
		return clusterdriver.ReplicatedChildActivation{}, [sha256.Size]byte{}, false, ErrBootstrap
	}
	// The group installer verifies the unchanged data image once against the
	// complete source artifact in the fresh validation domain. Source and target
	// image hashes cannot be compared directly when routing authority changed.
	if projection != nil {
		expectedImage, imageErr := replicatedstate.ProjectionImageDigest(identity.UserTable, receipt.Apply.ValidationDigest, projection)
		if imageErr != nil || certificate.Manifest.ImageDigest != expectedImage {
			return clusterdriver.ReplicatedChildActivation{}, [sha256.Size]byte{}, false, errors.Join(ErrBootstrap, imageErr)
		}
	}
	activation, resumed, err := database.ResumeReplicatedSnapshotActivation(identity, certificate.Manifest, bootstrap, options)
	if err != nil || !resumed {
		_ = database.Close()
		return clusterdriver.ReplicatedChildActivation{}, [sha256.Size]byte{}, false, errors.Join(ErrBootstrap, err)
	}
	if err = errors.Join(activation.Apply.Close(), database.Close()); err != nil {
		return clusterdriver.ReplicatedChildActivation{}, [sha256.Size]byte{}, false, err
	}
	var digest [sha256.Size]byte
	if err := decodeRestoreHex(digest[:], receipt.RootDigest); err != nil {
		return clusterdriver.ReplicatedChildActivation{}, [sha256.Size]byte{}, false, err
	}
	return activation, digest, true, nil
}

func commitRestoreReplica(
	ctx context.Context, receiptPath string, allocation restoreReplicaAllocation,
	identity clusterdriver.ReplicatedShardStoreIdentity,
	activation clusterdriver.ReplicatedChildActivation, operation clusterrestore.Operation,
	group uint32, replica uint8,
) ([sha256.Size]byte, error) {
	if cause := context.Cause(ctx); cause != nil {
		return [sha256.Size]byte{}, cause
	}
	if activation.Apply == nil || activation.SnapshotBase == nil {
		return [sha256.Size]byte{}, ErrBootstrap
	}
	base, err := proto.MarshalOptions{Deterministic: true}.Marshal(activation.SnapshotBase)
	if err != nil {
		return [sha256.Size]byte{}, err
	}
	digest := restoreRootDigest(allocation, base, operation, group, replica)
	profile, err := activation.Apply.CapacityQualificationProfile()
	if err != nil {
		return [32]byte{}, err
	}
	receipt := restoreReplicaReceipt{Format: 1, Operation: hex.EncodeToString(operation.Digest[:]),
		GroupOrdinal: group, Replica: replica, Identity: identity, Apply: activation.ApplyIdentity,
		SnapshotBase: base, RootDigest: hex.EncodeToString(digest[:]), MachineManifest: profile.RelationManifestDigest}
	for index, target := range operation.Targets[group].Replicas {
		receipt.Targets[index] = restoreReplicaTarget{Member: target.Member,
			Node: hex.EncodeToString(target.Node[:]), Store: hex.EncodeToString(target.Store[:]),
			NodeIncarnation: target.NodeIncarnation}
	}
	if err := writeRestoreVibe(receiptPath, &receipt); err != nil {
		return [sha256.Size]byte{}, err
	}
	return digest, nil
}

func restoreDigestWithGroup(domain string, operation [sha256.Size]byte, group uint32, replica uint8, parts ...[]byte) [sha256.Size]byte {
	h := sha256.New()
	h.Write([]byte(domain))
	h.Write(operation[:])
	var buf [5]byte
	h.Write(append(binary.BigEndian.AppendUint32(buf[:0], group), replica))
	for _, p := range parts {
		h.Write(p)
	}
	var digest [sha256.Size]byte
	copy(digest[:], h.Sum(nil))
	return digest
}

func restoreRootDigest(allocation restoreReplicaAllocation, snapshot []byte, operation clusterrestore.Operation, group uint32, replica uint8) [sha256.Size]byte {
	return restoreDigestWithGroup("vibedb/kubeoperator/restore-root/format-1\x00", operation.Digest, group, replica,
		[]byte(allocation.LogID), []byte(allocation.UserStorage), snapshot)
}

func validRestoreHeader(format uint16, opHex string, group, wantGroup uint32, replica, wantReplica uint8, op clusterrestore.Operation) bool {
	return format == 1 && opHex == hex.EncodeToString(op.Digest[:]) && group == wantGroup && replica == wantReplica
}

func readRestoreAllocation(path string, operation clusterrestore.Operation, group uint32, replica uint8) (restoreReplicaAllocation, bool, error) {
	var value restoreReplicaAllocation
	found, err := readRestoreVibe(path, &value)
	if err != nil || !found {
		return value, found, err
	}
	if !validRestoreHeader(value.Format, value.Operation, value.GroupOrdinal, group, value.ReplicaOrdinal, replica, operation) ||
		value.UserStorage != restoreStorageIdentity(operation.Digest, group, replica) {
		return value, false, ErrBootstrap
	}
	return value, true, nil
}

func readRestoreReceipt(path string, operation clusterrestore.Operation, group uint32, replica uint8) (restoreReplicaReceipt, bool, error) {
	var value restoreReplicaReceipt
	found, err := readRestoreVibe(path, &value)
	if err != nil || !found {
		return value, found, err
	}
	if !validRestoreHeader(value.Format, value.Operation, value.GroupOrdinal, group, value.Replica, replica, operation) || len(value.RootDigest) != 64 {
		return value, false, ErrBootstrap
	}
	return value, true, nil
}

func readRestoreVibe[T any](path string, destination *T) (bool, error) {
	raw, err := readBoundedFile(path, restoreReceiptMaxBytes, true, false, ErrBootstrap)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, errors.Join(ErrBootstrap, err)
	}
	if err := unmarshalCanonicalVibe[T](raw, destination); err != nil {
		return false, err
	}
	return true, nil
}

func writeRestoreVibe[T any](path string, value *T) error {
	raw, err := vibejson.Marshal[T](value)
	if err != nil {
		return err
	}
	temporary := path + ".tmp"
	if err := writeSyncedFile(temporary, raw, 0o600, os.O_WRONLY|os.O_CREATE|os.O_TRUNC); err != nil {
		return err
	}
	if err = os.Rename(temporary, path); err != nil {
		return err
	}
	return syncDirectory(filepath.Dir(path))
}

func restoreStorageIdentity(operation [sha256.Size]byte, group uint32, replica uint8) string {
	d := restoreDigestWithGroup("vibedb/kubeoperator/restore-storage/format-1\x00", operation, group, replica)
	return hex.EncodeToString(d[:])
}

func decodeRestoreHex(destination []byte, raw string) error {
	decoded, err := hex.DecodeString(raw)
	if err != nil || len(decoded) != len(destination) {
		return ErrBootstrap
	}
	copy(destination, decoded)
	return nil
}
