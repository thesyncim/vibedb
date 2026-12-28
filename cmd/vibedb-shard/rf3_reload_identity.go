package main

import (
	"slices"

	"github.com/thesyncim/vibedb/internal/raftstore"
)

// Reload admits changes to the group suffix only. Compare the persisted
// process configuration and the selected first group, ignoring the manifest
// digest and CLI-only settings such as PITR, observability and RuntimeOps.
// The caller has already checked read authority and development mode.
func (m *rf3Manifest) sameProcessConfig(next rf3Manifest, first, nextFirst rf3ManifestGroup) bool {
	a, b := m.SplitControl, next.SplitControl
	a.ChildRegistry, b.ChildRegistry = first.ChildRegistry, nextFirst.ChildRegistry
	return equalRF3Optional(m.NodeLog, next.NodeLog) && m.NodeIncarnation == next.NodeIncarnation &&
		m.Listeners == next.Listeners && m.TLS.equal(next.TLS) && (m.TLS.PeerKeys == nil) == (next.TLS.PeerKeys == nil) &&
		m.AuthorizationPolicy == next.AuthorizationPolicy && m.ReplicaControl == next.ReplicaControl &&
		slices.Equal(m.GatewaySeeds, next.GatewaySeeds) && slices.Equal(m.CanonicalSourceSeeds, next.CanonicalSourceSeeds) &&
		equalRF3Optional(m.CatalogGenesis, next.CatalogGenesis) && m.Gateway.samePersistedConfig(next.Gateway) &&
		a.JournalPath == b.JournalPath && a.MaxRecords == b.MaxRecords && a.MaxFileBytes == b.MaxFileBytes &&
		a.operationLimit() == b.operationLimit() && equalRF3List(a.Grants, b.Grants) && first.equal(nextFirst)
}

func equalRF3Optional[T comparable](a, b *T) bool {
	return a == b || a != nil && b != nil && *a == *b
}

// Retained group lists preserve presence as well as order.
func equalRF3List[T comparable](a, b []T) bool {
	return (a == nil) == (b == nil) && slices.Equal(a, b)
}

func (a *rf3ManifestGroup) equal(b rf3ManifestGroup) bool {
	return a.WAL.Path == b.WAL.Path && a.WAL.KeyID == b.WAL.KeyID && a.WAL.KeyMaterialPath == b.WAL.KeyMaterialPath &&
		equalRF3WALOptions(a.WAL.Options, b.WAL.Options) && a.SQL == b.SQL && a.Route == b.Route &&
		a.Members == b.Members && a.MemberCount == b.MemberCount && equalRF3Optional(a.EnrolledTarget, b.EnrolledTarget) &&
		a.ChildRegistry.equal(b.ChildRegistry)
}

// These are all the persisted bounds. The store's private fault injectors
// are never configurable from a serving manifest.
func equalRF3WALOptions(a, b raftstore.Options) bool {
	return a.MaxFileBytes == b.MaxFileBytes && a.MaxRecordBytes == b.MaxRecordBytes &&
		a.MaxRecords == b.MaxRecords && a.MaxEntries == b.MaxEntries && a.MaxLiveBytes == b.MaxLiveBytes
}

func (a *rf3ManifestSplitChildRegistry) equal(b rf3ManifestSplitChildRegistry) bool {
	return a.Root == b.Root && a.MaxOperations == b.MaxOperations && a.StageCheckpointBytes == b.StageCheckpointBytes &&
		a.Table == b.Table && a.CreateTable == b.CreateTable && equalRF3List(a.SchemaStatements, b.SchemaStatements) &&
		equalRF3List(a.GlobalIndexes, b.GlobalIndexes) && a.WAL.KeyID == b.WAL.KeyID && a.WAL.KeyMaterialPath == b.WAL.KeyMaterialPath &&
		equalRF3WALOptions(a.WAL.Options, b.WAL.Options) && a.Apply.equal(b.Apply) &&
		a.StaticBootstrapPath == b.StaticBootstrapPath && a.ReplicaSetVersion == b.ReplicaSetVersion &&
		a.Members == b.Members && a.MemberCount == b.MemberCount
}

func (a *rf3ManifestSplitChildApply) equal(b rf3ManifestSplitChildApply) bool {
	return a.MaxSessions == b.MaxSessions &&
		a.RetryWindow == b.RetryWindow &&
		a.TxnLimits == b.TxnLimits &&
		a.RequestLedgerCapacityBytes == b.RequestLedgerCapacityBytes &&
		a.RequestLedgerCleanupReserveBytes == b.RequestLedgerCleanupReserveBytes &&
		a.RequestLedgerRangeStart == b.RequestLedgerRangeStart &&
		a.RequestLedgerRangeEnd == b.RequestLedgerRangeEnd &&
		a.RequestLedgerRangeIdentity == b.RequestLedgerRangeIdentity &&
		a.Format == b.Format &&
		equalRF3List(a.ShardKeys, b.ShardKeys) &&
		a.TupleVersion == b.TupleVersion &&
		a.MapperVersion == b.MapperVersion
}

func (a *rf3ManifestGateway) samePersistedConfig(b *rf3ManifestGateway) bool {
	if a == nil || b == nil {
		return a == b
	}
	return a.CatalogPath == b.CatalogPath &&
		a.CatalogRouteSeedPath == b.CatalogRouteSeedPath &&
		a.CatalogBootstrapIfMissing == b.CatalogBootstrapIfMissing &&
		a.CatalogRelation == b.CatalogRelation &&
		a.CatalogAttempts == b.CatalogAttempts &&
		a.CatalogAttemptTimeoutMillis == b.CatalogAttemptTimeoutMillis &&
		a.CatalogSessionLeaseMillis == b.CatalogSessionLeaseMillis &&
		a.CatalogSessionJournal == b.CatalogSessionJournal &&
		a.CatalogClientID == b.CatalogClientID &&
		a.CatalogRetryHome == b.CatalogRetryHome &&
		a.DurableAckKeyPath == b.DurableAckKeyPath &&
		a.ListenAddress == b.ListenAddress &&
		a.PGListenAddress == b.PGListenAddress &&
		a.PGDDLSocket == b.PGDDLSocket &&
		a.TLS.equal(b.TLS) && (a.TLS.PeerKeys == nil) == (b.TLS.PeerKeys == nil) &&
		a.TLSHandshakeTimeoutMillis == b.TLSHandshakeTimeoutMillis &&
		a.AuthorizationPolicy == b.AuthorizationPolicy &&
		equalRF3List(a.ShardPeers, b.ShardPeers) &&
		a.MaxConnections == b.MaxConnections &&
		a.MaxHandshakes == b.MaxHandshakes &&
		a.MaxShardConnections == b.MaxShardConnections &&
		a.MaxShardHandshakes == b.MaxShardHandshakes &&
		a.MaxNativeReadConcurrency == b.MaxNativeReadConcurrency &&
		a.MaxNativeReadBytes == b.MaxNativeReadBytes &&
		a.MaxNativeScatterConcurrency == b.MaxNativeScatterConcurrency &&
		equalRF3List(a.TableCatalogs, b.TableCatalogs) &&
		a.TableCatalogsPath == b.TableCatalogsPath &&
		a.HotShardCapacityPath == b.HotShardCapacityPath &&
		a.HotShardIntervalMillis == b.HotShardIntervalMillis &&
		a.ReplicaControlManifestPath == b.ReplicaControlManifestPath &&
		a.ControlParticipantOnly == b.ControlParticipantOnly &&
		a.DDLOwnerAddress == b.DDLOwnerAddress &&
		a.DDLOwnerNode == b.DDLOwnerNode &&
		a.BackupRepositoryPath == b.BackupRepositoryPath &&
		a.BackupMaxBackups == b.BackupMaxBackups &&
		a.BackupMaxArtifacts == b.BackupMaxArtifacts &&
		a.BackupMaxArtifactBytes == b.BackupMaxArtifactBytes &&
		a.BackupMaxDiskBytes == b.BackupMaxDiskBytes &&
		a.ControllerIntervalMillis == b.ControllerIntervalMillis &&
		a.SchemaRolloutPlan == b.SchemaRolloutPlan &&
		a.SchemaRolloutOnce == b.SchemaRolloutOnce &&
		a.InitialNodeDirectoryPath == b.InitialNodeDirectoryPath
}
