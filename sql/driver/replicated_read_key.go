//go:build !norepl

package driver

import (
	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/repldriver/replread"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
)

func (a *ReplicatedApply) readReuseKey(
	relation replication.RelationID,
	primaryPaths [][]byte,
	text string,
	parameterTypes []ParamType,
	manifest [32]byte,
) (replicatedReadReuseKey, error) {
	key, err := replread.BuildPointReuseKey(
		replReadKeyHost{a: a}, relation, primaryPaths, text,
		replicatedReadReuseMaxSQL, len(parameterTypes), replicatedReadReuseMaxParams, manifest,
	)
	if err != nil {
		return replicatedReadReuseKey{}, err
	}
	return reuseKeyFromReplRead(key, parameterTypes), nil
}

func (a *ReplicatedApply) readReuseDataKey(
	text string, parameterTypes []ParamType, manifest [32]byte,
) (replicatedReadReuseKey, error) {
	key, err := replread.BuildDataReuseKey(replReadKeyHost{a: a}, text, manifest)
	if err != nil {
		return replicatedReadReuseKey{}, err
	}
	return reuseKeyFromReplRead(key, parameterTypes), nil
}

func reuseKeyFromReplRead(k replread.ReuseKey, parameterTypes []ParamType) replicatedReadReuseKey {
	token, _ := k.LayoutToken.(*catalogLayoutIdentity)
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
	key replicatedReadReuseKey, prepared *Prepared,
) error {
	if prepared == nil || prepared.statement == nil || prepared.statement.query == nil ||
		prepared.session == nil || prepared.session.conn == nil {
		return ErrReplicatedReadReuseUnsupported
	}
	connection := prepared.session.conn
	if connection.db != a.database || key.layoutToken == nil {
		return ErrReplicatedReadReuseUnsupported
	}
	var connToken *catalogLayoutIdentity
	if connection.pointExecution() != nil {
		connToken = connection.pointExecution().layoutToken()
	} else if connection.tx != nil {
		connToken = connection.tx.layoutEpoch.identityToken()
	} else {
		return ErrReplicatedReadReuseUnsupported
	}
	if err := replread.ValidateReuseKey(
		replReadKeyHost{a: a},
		key.toReplRead(),
		prepared.statement.query.Table(),
		connToken,
	); err != nil {
		return err
	}
	if !prepared.statement.preparedReadPrimaryKeyPathsMatch(key.primaryPaths[:key.primaryPathCount]) {
		return ErrReplicatedReadReuseUnsupported
	}
	return nil
}

func cutFenceDigest(cut *replicatedstate.DataReadCut) [32]byte {
	return replread.CutFenceDigest(cut)
}

var _ = distribution.KeyspaceWidth
