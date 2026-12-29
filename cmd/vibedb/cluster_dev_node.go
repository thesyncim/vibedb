//go:build !norepl

package main

import (
	"crypto/sha256"
	"path/filepath"

	"github.com/thesyncim/vibedb/internal/nodecontrol"
	"github.com/thesyncim/vibedb/internal/raftstore"
	"github.com/thesyncim/vibejson"
)

// Canonical command-boundary types match the shard's fresh node preparation
// grammar. The shared geometry is independent from legacy per-range WAL bounds.
type devNodeLogManifest struct {
	Format          uint16                     `json:"format"`
	Path            string                     `json:"path"`
	KeyID           string                     `json:"key_id"`
	KeyMaterialPath string                     `json:"key_material_path"`
	Options         raftstore.NodeStoreOptions `json:"options"`
}

type devPrepareNodeManifest struct {
	Root                 string                             `json:"root"`
	NodeLog              devNodeLogManifest                 `json:"node_log"`
	Gateway              *devGatewayConfig                  `json:"gateway,omitempty"`
	CatalogGenesis       *devCatalogGenesisConfig           `json:"catalog_genesis,omitempty"`
	GatewaySeeds         []nodecontrol.BootstrapGatewaySeed `json:"bootstrap_gateway_seeds,omitempty"`
	CanonicalSourceSeeds []nodecontrol.BootstrapGatewaySeed `json:"canonical_source_seeds,omitempty"`
	Groups               []devPrepareManifest               `json:"groups"`
}

func prepareDevNode(binary, memberPreparation string) error {
	raw, err := readDevFile(memberPreparation, 1<<20)
	if err != nil {
		return err
	}
	var group devPrepareManifest
	if err := vibejson.Unmarshal(raw, &group); err != nil {
		return err
	}
	if group.DevelopmentOnly || filepath.Base(group.Root) != "group-0" {
		return errDevCluster
	}
	root := filepath.Dir(group.Root)
	node := devPrepareNodeManifest{Root: root, NodeLog: devNodeLogManifest{Format: 1, Path: filepath.Join(root, "node-log"), KeyID: group.WAL.KeyID, KeyMaterialPath: group.WAL.KeyMaterialPath, Options: raftstore.NodeStoreOptions{MaxGroups: 64}}, Groups: []devPrepareManifest{group}}
	raw, err = vibejson.Marshal(&node)
	if err != nil {
		return err
	}
	path := memberPreparation + ".node"
	if err := writeDevFileOnce(path, raw); err != nil {
		return err
	}
	return runDevCommand(binary, "prepare-node-rf3", "-manifest", path)
}

// A fresh promotion can reuse the immutable typed plan until the
// supervisor exits. Check the persisted bytes on each read. A resumed
// supervisor has no cached plans and decodes the retained file.
type devPhysicalPlan struct {
	digest [32]byte
	input  devPrepareNodeManifest
}

func (n devPhysicalNode) readPlan() (devPrepareNodeManifest, error) {
	var input devPrepareNodeManifest
	root := filepath.Dir(n.ServeManifest)
	raw, err := readDevFile(root+".prepare-node.vibejson", 4<<20)
	if err != nil {
		return input, err
	}
	if n.freshPlan != nil {
		if n.freshPlan.digest != sha256.Sum256(raw) {
			return input, errDevCluster
		}
		input = n.freshPlan.input
	} else if err = vibejson.Unmarshal(raw, &input); err != nil {
		return input, err
	}
	if input.Root != root {
		return input, errDevCluster
	}
	return input, nil
}

// Resolve by exact group root since ordinals depend on placement.
func (cluster devClusterManifest) readDevPhysicalGroup(root string) (devPrepareManifest, error) {
	var zero devPrepareManifest
	if !filepath.IsAbs(root) {
		return zero, errDevCluster
	}
	parent := filepath.Dir(root)
	for _, node := range cluster.NodeManifests {
		if filepath.Dir(node.ServeManifest) != parent {
			continue
		}
		input, err := node.readPlan()
		if err != nil {
			return zero, err
		}
		var found *devPrepareManifest
		for i := range input.Groups {
			if input.Groups[i].Root == root {
				if found != nil {
					return zero, errDevCluster
				}
				found = &input.Groups[i]
			}
		}
		if found == nil {
			return zero, errDevCluster
		}
		return *found, nil
	}
	return zero, errDevCluster
}
