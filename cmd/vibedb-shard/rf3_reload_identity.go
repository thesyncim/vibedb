package main

import (
	"reflect"

	"github.com/thesyncim/vibedb/internal/raftstore"
)

// Reload admits changes to the group suffix only. Compare the persisted
// process configuration and the selected first group, ignoring the manifest
// digest and CLI-only settings such as PITR, observability and RuntimeOps.
// The caller has already checked read authority and development mode.
func (a *rf3ManifestGateway) samePersistedConfig(b *rf3ManifestGateway) bool {
	if a == nil || b == nil {
		return a == b
	}
	x, y := *a, *b
	x.RuntimeOps, y.RuntimeOps = rf3ServeNodeRuntimeOps{}, rf3ServeNodeRuntimeOps{}
	return reflect.DeepEqual(x, y)
}

func (m *rf3Manifest) sameProcessConfig(next rf3Manifest, first, nextFirst rf3ManifestGroup) bool {
	a, b := m.SplitControl, next.SplitControl
	a.ChildRegistry, b.ChildRegistry = first.ChildRegistry, nextFirst.ChildRegistry
	return reflect.DeepEqual(m.NodeLog, next.NodeLog) && m.NodeIncarnation == next.NodeIncarnation &&
		m.Listeners == next.Listeners && reflect.DeepEqual(m.TLS, next.TLS) &&
		m.AuthorizationPolicy == next.AuthorizationPolicy && m.ReplicaControl == next.ReplicaControl &&
		reflect.DeepEqual(m.GatewaySeeds, next.GatewaySeeds) &&
		reflect.DeepEqual(m.CanonicalSourceSeeds, next.CanonicalSourceSeeds) &&
		reflect.DeepEqual(m.CatalogGenesis, next.CatalogGenesis) &&
		m.Gateway.samePersistedConfig(next.Gateway) &&
		a.JournalPath == b.JournalPath && a.MaxRecords == b.MaxRecords && a.MaxFileBytes == b.MaxFileBytes &&
		a.operationLimit() == b.operationLimit() && reflect.DeepEqual(a.Grants, b.Grants) &&
		first.equal(nextFirst)
}

func (a *rf3ManifestGroup) equal(b rf3ManifestGroup) bool {
	return a.WAL.Path == b.WAL.Path && a.WAL.KeyID == b.WAL.KeyID && a.WAL.KeyMaterialPath == b.WAL.KeyMaterialPath &&
		equalRF3WALOptions(a.WAL.Options, b.WAL.Options) && a.SQL == b.SQL && a.Route == b.Route &&
		a.Members == b.Members && a.MemberCount == b.MemberCount &&
		reflect.DeepEqual(a.EnrolledTarget, b.EnrolledTarget) &&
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
		a.Table == b.Table && a.CreateTable == b.CreateTable &&
		reflect.DeepEqual(a.SchemaStatements, b.SchemaStatements) &&
		reflect.DeepEqual(a.GlobalIndexes, b.GlobalIndexes) &&
		a.WAL.KeyID == b.WAL.KeyID && a.WAL.KeyMaterialPath == b.WAL.KeyMaterialPath &&
		equalRF3WALOptions(a.WAL.Options, b.WAL.Options) &&
		reflect.DeepEqual(a.Apply, b.Apply) &&
		a.StaticBootstrapPath == b.StaticBootstrapPath && a.ReplicaSetVersion == b.ReplicaSetVersion &&
		a.Members == b.Members && a.MemberCount == b.MemberCount
}
