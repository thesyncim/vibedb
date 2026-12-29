//go:build !norepl

package main

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/replication"
)

// A fragment or a bundle is evidence that the table has already been
// published. readDevFile rejects empty files, so nil means absent. Any
// other read error must stop recovery before it can discard a plan.
type devTableArtifacts struct {
	path, bundlePath string
	fragment, bundle []byte
}

func readDevTableArtifacts(root string, table devTableProvision) (devTableArtifacts, error) {
	stem := table.artifactStem()
	files := devTableArtifacts{
		path:       filepath.Join(root, stem+"-catalog.vibejson"),
		bundlePath: filepath.Join(root, stem+devTableProvisionBundleSuffix),
	}
	var err error
	files.fragment, err = readDevFile(files.path, 4<<20)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return devTableArtifacts{}, err
	}
	files.bundle, err = readDevFile(files.bundlePath, 4<<20)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return devTableArtifacts{}, err
	}
	return files, nil
}

func (files *devTableArtifacts) catalog(table string) ([]byte, error) {
	if files.bundle == nil {
		return files.fragment, nil
	}
	raw, _, err := gateway.OpenReplicatedTableProvisionBundle(files.bundle)
	if err != nil {
		return nil, err
	}
	if files.fragment != nil && !bytes.Equal(files.fragment, raw) {
		return nil, fmt.Errorf("%w: table %q bundle does not match its immutable catalog fragment", errDevCluster, table)
	}
	return raw, nil
}

// publishDataTable reconciles one shared data-member table. Validate both
// proofs before restoring a missing fragment or updating the aggregate catalog.
func (files *devTableArtifacts) publishDataTable(root string, table devTableProvision,
	members []devClusterMember, group raftmember.GroupKey, nested bool,
) error {
	raw, err := files.catalog(table.Table)
	if err != nil {
		return err
	}
	retained := raw != nil
	if retained {
		addition, err := gateway.OpenReplicatedTableProvision(raw)
		if err != nil {
			return err
		}
		declarations, descriptors := addition.ReplicatedTableDeclarations(), addition.ReplicatedShardDescriptors()
		if len(declarations) != 1 || declarations[0].CreateTable != table.CreateTable ||
			len(descriptors) != 1 || descriptors[0].Group != group {
			return errDevCluster
		}
		if files.bundle != nil {
			if err := validateDevPhysicalTableSplitSource(root, files.bundle, table, members, group, nested); err != nil {
				return err
			}
		}
	} else {
		// Reuse the data nodes' endpoint names and topology for every group.
		endpoints := make(map[distribution.EndpointID]string)
		dist := table.distribution()
		route, err := inspectDevPreparedRoute(endpoints, "data", distribution.DistributionName(dist), "all",
			table.Table, table.PrimaryKeys, group, replication.Digest{}, true, members)
		if err != nil {
			return err
		}
		proof := devPhysicalTableProof{route: route, endpoints: endpoints}
		declared := table
		declared.Distribution = dist
		raw, err = proof.provision(declared, group)
		if err != nil {
			return err
		}
	}
	if files.fragment == nil {
		if err := writeDevFileOnce(files.path, raw); err != nil {
			return err
		}
	}
	if err := replaceDevFile(filepath.Join(root, "table-"+table.Table+"-catalog.vibejson"), raw); err != nil {
		return err
	}
	if files.bundle != nil {
		return nil
	}
	required := table.ProvisionBundleFormat == gateway.ReplicatedTableProvisionBundleFormat
	if retained && required {
		return fmt.Errorf("%w: table %q requires its split-source bundle", errDevCluster, table.Table)
	}

	// Fragment-only inventories may be upgraded when a split source is
	// available. New plans already require one before publication.
	table.ProvisionBundleFormat = gateway.ReplicatedTableProvisionBundleFormat
	source, err := buildDevPhysicalTableSplitSource(root, table, members, group, retained, nested)
	if err != nil {
		if required {
			return err
		}
		return nil
	}
	bundle, err := gateway.AppendReplicatedTableProvisionBundle(nil, raw, source)
	if err != nil {
		return err
	}
	if err := writeDevFileOnce(files.bundlePath, bundle); err != nil {
		return err
	}
	files.bundle = bundle
	return nil
}
