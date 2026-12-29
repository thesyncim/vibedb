package main

import (
	"math"
	"path/filepath"

	"github.com/thesyncim/vibedb/cmd/internal/rf3spec"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibejson"
)

// rf3CatalogGenesisConfig is the physical-only, closed provisioning lane
// carried beside the optional embedded gateway. Its sidecar is produced by
// cluster preparation after the catalog and initial node directory exist;
// runtime validates that witness before allowing the private initializer to
// use the route.
type rf3CatalogGenesisConfig rf3spec.CatalogGenesisConfig

func parseRF3ManifestCatalogGenesis(node vibejson.Node) (*rf3CatalogGenesisConfig, error) {
	result, err := decodeCanonicalRF3[rf3CatalogGenesisConfig](node.Raw().Bytes())
	if err != nil || !validRF3CatalogGenesisConfig(result) {
		return nil, errInvalidRF3Manifest
	}
	return &result, nil
}

func validRF3CatalogGenesisConfig(config rf3CatalogGenesisConfig) bool {
	paths := [...]string{config.PlanPath, config.CatalogPath, config.InitialNodeDirectoryPath, config.SessionJournal}
	for _, path := range paths {
		if path == "" || !filepath.IsAbs(path) || filepath.Clean(path) != path {
			return false
		}
	}
	if config.PlanPath == config.CatalogPath || config.PlanPath == config.InitialNodeDirectoryPath ||
		config.PlanPath == config.SessionJournal || config.CatalogPath == config.InitialNodeDirectoryPath ||
		config.CatalogPath == config.SessionJournal || config.InitialNodeDirectoryPath == config.SessionJournal ||
		config.ClientID == "" || config.RetryHome == "" || config.Distribution == "" || config.Shard == "" ||
		config.TopologyRecoveryEpoch == 0 || config.AllocationGeneration == 0 || config.MemberID == 0 ||
		config.NodeIncarnation == 0 || config.Relation == 0 || config.Relation > math.MaxUint16 {
		return false
	}
	for _, value := range []string{config.ClusterID, config.ClusterIncarnation, config.ShardIncarnation, config.GroupID, config.StoreID, config.NodeID} {
		if !validRF3FixedHex(value, 16) {
			return false
		}
	}
	return validRF3FixedHex(config.ClientID, 16) && validRF3FixedHex(config.RetryHome, 8)
}

func validRF3FixedHex(value string, bytesCount int) bool {
	var buf [32]byte
	return bytesCount <= len(buf) && decodeRF3FixedHex(value, buf[:bytesCount], false)
}

func (config rf3CatalogGenesisConfig) nodeID() (rafttransport.NodeID, bool) {
	var result rafttransport.NodeID
	if !decodeRF3FixedHex(config.NodeID, result[:], false) {
		return result, false
	}
	return result, true
}
