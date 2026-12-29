package clusterdriver

import (
	"github.com/thesyncim/vibedb/internal/repldriver/replread"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
)

func (a *ReplicatedApply) readReuseKey(
	relation replread.RelationID,
	primaryPaths [][]byte,
	text string,
	parameterTypes []sqldriver.ParamType,
	manifest [32]byte,
) (replicatedReadReuseKey, error) {
	key, err := replread.BuildPointReuseKey(
		replReadKeyHost{a: a}, relation, primaryPaths, text,
		sqldriver.ReplicatedReadReuseMaxSQL, len(parameterTypes), sqldriver.ReplicatedReadReuseMaxParams, manifest,
	)
	if err != nil {
		return replicatedReadReuseKey{}, err
	}
	return reuseKeyFromReplRead(key, parameterTypes), nil
}

func (a *ReplicatedApply) readReuseDataKey(
	text string, parameterTypes []sqldriver.ParamType, manifest [32]byte,
) (replicatedReadReuseKey, error) {
	key, err := replread.BuildDataReuseKey(replReadKeyHost{a: a}, text, manifest)
	if err != nil {
		return replicatedReadReuseKey{}, err
	}
	return reuseKeyFromReplRead(key, parameterTypes), nil
}

func reuseKeyFromReplRead(k replread.ReuseKey, parameterTypes []sqldriver.ParamType) replicatedReadReuseKey {
	token, _ := k.LayoutToken.(*sqldriver.LayoutToken)
	return replicatedReadReuseKey{
		sql:              k.SQL,
		paramTypes:       parameterTypes,
		relation:         k.Relation,
		primaryPaths:     k.PrimaryPaths,
		primaryPathCount: k.PrimaryPathCount,
		schemaGeneration: k.SchemaGeneration,
		allocationGen:    k.AllocationGen,
		layoutToken:      token,
		manifestDigest:   k.ManifestDigest,
	}
}

func (k replicatedReadReuseKey) toReplRead() replread.ReuseKey {
	return replread.ReuseKey{
		SQL:              k.sql,
		Relation:         k.relation,
		PrimaryPaths:     k.primaryPaths,
		PrimaryPathCount: k.primaryPathCount,
		SchemaGeneration: k.schemaGeneration,
		AllocationGen:    k.allocationGen,
		LayoutToken:      k.layoutToken,
		ManifestDigest:   k.manifestDigest,
	}
}

// validateReadReuseKey checks the physical relation proved by the prepared statement.
func (a *ReplicatedApply) validateReadReuseKey(
	key replicatedReadReuseKey, prepared *sqldriver.Prepared,
) error {
	if key.layoutToken == nil {
		return sqldriver.ErrReplicatedReadReuseUnsupported
	}
	connToken, table, ok := sqldriver.PreparedLayoutToken(prepared, a.database)
	if !ok {
		return sqldriver.ErrReplicatedReadReuseUnsupported
	}
	if connToken == nil {
		return sqldriver.ErrReplicatedReadReuseUnsupported
	}
	if err := replread.ValidateReuseKey(
		replReadKeyHost{a: a},
		key.toReplRead(),
		table,
		connToken,
	); err != nil {
		return err
	}
	if !sqldriver.PreparedPrimaryKeyPathsMatch(prepared, key.primaryPaths[:key.primaryPathCount]) {
		return sqldriver.ErrReplicatedReadReuseUnsupported
	}
	return nil
}

func cutFenceDigest(cut *replread.DataReadCut) [32]byte {
	return replread.CutFenceDigest(cut)
}

var _ = replread.KeyspaceWidth
