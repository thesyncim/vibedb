package main

import (
	"errors"
	"math"
	"path/filepath"

	"github.com/thesyncim/vibedb/internal/replicaaction"
	"github.com/thesyncim/vibedb/internal/snapshottransfer"
	protocol "github.com/thesyncim/vibedb/shardcontrol"
	"github.com/thesyncim/vibejson"
)

func parseRF3ManifestSplitControl(node vibejson.Node, grouped bool) (rf3ManifestSplitControl, error) {
	fields, ok := node.ObjectIter()
	if !ok {
		return rf3ManifestSplitControl{}, errInvalidRF3Manifest
	}
	var result rf3ManifestSplitControl
	value, err := nextRF3Field(&fields, `"journal_path"`)
	if err != nil {
		return result, err
	}
	if result.JournalPath, err = rf3ManifestString(value, maxRF3ManifestStringBytes); err != nil ||
		!filepath.IsAbs(result.JournalPath) || filepath.Clean(result.JournalPath) != result.JournalPath {
		return rf3ManifestSplitControl{}, errInvalidRF3Manifest
	}
	value, err = nextRF3Field(&fields, `"max_records"`)
	if err != nil {
		return result, err
	}
	if result.MaxRecords, err = rf3ManifestPositiveInt(value); err != nil {
		return result, err
	}
	value, err = nextRF3Field(&fields, `"max_file_bytes"`)
	if err != nil {
		return result, err
	}
	if result.MaxFileBytes, err = rf3ManifestPositiveInt64(value); err != nil {
		return result, err
	}
	value, err = nextRF3Field(&fields, `"grants"`)
	if err != nil {
		return result, err
	}
	count, ok := value.ArrayLen()
	if !ok || count == 0 || count > protocol.AbsoluteMaxGrants {
		return rf3ManifestSplitControl{}, errInvalidRF3Manifest
	}
	grants, _ := value.ArrayIter()
	result.Grants = make([]protocol.ActionGrant, 0, count)
	for range count {
		grantNode, present := grants.Next()
		if !present {
			return rf3ManifestSplitControl{}, errInvalidRF3Manifest
		}
		grantFields, object := grantNode.ObjectIter()
		if !object {
			return rf3ManifestSplitControl{}, errInvalidRF3Manifest
		}
		nodeValue, fieldErr := nextRF3Field(&grantFields, `"node_id"`)
		if fieldErr != nil {
			return rf3ManifestSplitControl{}, fieldErr
		}
		nodeID, fieldErr := rf3ManifestNodeID(nodeValue)
		if fieldErr != nil {
			return rf3ManifestSplitControl{}, fieldErr
		}
		actionsValue, fieldErr := nextRF3Field(&grantFields, `"actions"`)
		if fieldErr != nil {
			return rf3ManifestSplitControl{}, fieldErr
		}
		actions, fieldErr := rf3ManifestPositiveUint64(actionsValue)
		if fieldErr != nil || actions > math.MaxUint16 {
			return rf3ManifestSplitControl{}, errInvalidRF3Manifest
		}
		if _, _, extra := grantFields.Next(); extra {
			return rf3ManifestSplitControl{}, errInvalidRF3Manifest
		}
		result.Grants = append(result.Grants, protocol.ActionGrant{Node: nodeID, Actions: uint16(actions)})
	}
	if _, extra := grants.Next(); extra {
		return rf3ManifestSplitControl{}, errInvalidRF3Manifest
	}
	if grouped {
		value, err = nextRF3Field(&fields, `"max_operations"`)
		if err != nil {
			return result, err
		}
		if result.MaxOperations, err = rf3ManifestPositiveInt(value); err != nil || result.MaxOperations > maxRF3SplitChildOperations {
			return result, errInvalidRF3Manifest
		}
	} else {
		value, err = nextRF3Field(&fields, `"child_registry"`)
		if err != nil {
			return result, err
		}
		if result.ChildRegistry, err = parseRF3ManifestSplitChildRegistry(value); err != nil {
			return result, err
		}
	}
	if _, _, extra := fields.Next(); extra {
		return rf3ManifestSplitControl{}, errInvalidRF3Manifest
	}
	if result.MaxRecords > 1<<20 || result.MaxFileBytes > 1<<40 ||
		result.MaxFileBytes < int64(protocol.MaxPayloadBytes) {
		return rf3ManifestSplitControl{}, errInvalidRF3Manifest
	}
	if _, err = protocol.NewAuthorizer(result.Grants); err != nil {
		return rf3ManifestSplitControl{}, errors.Join(errInvalidRF3Manifest, err)
	}
	return result, nil
}

func parseRF3ManifestReplicaControl(node vibejson.Node) (rf3ManifestReplicaControl, error) {
	fields, ok := node.ObjectIter()
	if !ok {
		return rf3ManifestReplicaControl{}, errInvalidRF3Manifest
	}
	var result rf3ManifestReplicaControl
	stringsOut := []*string{
		&result.ActionJournalPath, &result.SourceDataRoot,
		&result.SourceJournalPath, &result.SourceRepositoryPath,
	}
	stringNames := [...]string{
		`"action_journal_path"`, `"source_data_root"`,
		`"source_journal_path"`, `"source_repository_path"`,
	}
	value, err := nextRF3Field(&fields, stringNames[0])
	if err != nil {
		return result, err
	}
	if *stringsOut[0], err = rf3ManifestString(value, maxRF3ManifestStringBytes); err != nil {
		return result, err
	}
	value, err = nextRF3Field(&fields, `"max_action_records"`)
	if err != nil {
		return result, err
	}
	if result.MaxActionRecords, err = rf3ManifestPositiveInt(value); err != nil ||
		result.MaxActionRecords > replicaaction.AbsoluteMaxReplicaActionRecords {
		return rf3ManifestReplicaControl{}, errInvalidRF3Manifest
	}
	for index := 1; index < len(stringsOut); index++ {
		value, err = nextRF3Field(&fields, stringNames[index])
		if err != nil {
			return result, err
		}
		if *stringsOut[index], err = rf3ManifestString(value, maxRF3ManifestStringBytes); err != nil {
			return result, err
		}
		if index == 2 {
			value, err = nextRF3Field(&fields, `"max_source_records"`)
			if err != nil {
				return result, err
			}
			if result.MaxSourceRecords, err = rf3ManifestPositiveInt(value); err != nil ||
				result.MaxSourceRecords > snapshottransfer.AbsoluteMaxSourceRecords {
				return rf3ManifestReplicaControl{}, errInvalidRF3Manifest
			}
		}
	}
	positiveInts := []*int{&result.MaxSourceArtifacts, &result.MaxSourceConcurrent}
	positiveIntNames := [...]string{`"max_source_artifacts"`, `"max_source_concurrent"`}
	for index := range positiveInts {
		value, err = nextRF3Field(&fields, positiveIntNames[index])
		if err != nil {
			return result, err
		}
		if *positiveInts[index], err = rf3ManifestPositiveInt(value); err != nil {
			return result, err
		}
	}
	uint64Out := []*uint64{&result.MaxSourceArtifactBytes, &result.MaxSourceDiskBytes}
	uint64Names := [...]string{`"max_source_artifact_bytes"`, `"max_source_disk_bytes"`}
	for index := range uint64Out {
		value, err = nextRF3Field(&fields, uint64Names[index])
		if err != nil {
			return result, err
		}
		if *uint64Out[index], err = rf3ManifestPositiveUint64(value); err != nil {
			return result, err
		}
	}
	value, err = nextRF3Field(&fields, `"source_chunk_bytes"`)
	if err != nil {
		return result, err
	}
	chunk, err := rf3ManifestPositiveUint64(value)
	if err != nil || chunk > math.MaxUint32 {
		return rf3ManifestReplicaControl{}, errInvalidRF3Manifest
	}
	result.SourceChunkBytes = uint32(chunk)
	value, err = nextRF3Field(&fields, `"migration_budget"`)
	if err != nil {
		return result, err
	}
	if result.Migration, err = parseRF3ManifestMigrationBudget(value); err != nil {
		return rf3ManifestReplicaControl{}, err
	}
	if _, _, extra := fields.Next(); extra ||
		result.MaxSourceArtifacts > 4096 ||
		result.MaxSourceConcurrent > snapshottransfer.AbsoluteMaxSourceConcurrency ||
		result.SourceChunkBytes < snapshottransfer.MinChunkBytes ||
		result.SourceChunkBytes > snapshottransfer.AbsoluteMaxChunkBytes ||
		result.MaxSourceArtifactBytes == 0 ||
		result.MaxSourceDiskBytes < result.MaxSourceArtifactBytes {
		return rf3ManifestReplicaControl{}, errInvalidRF3Manifest
	}
	paths := [...]string{
		result.ActionJournalPath, result.SourceDataRoot,
		result.SourceJournalPath, result.SourceRepositoryPath,
	}
	for index, path := range paths {
		if !filepath.IsAbs(path) || filepath.Clean(path) != path {
			return rf3ManifestReplicaControl{}, errInvalidRF3Manifest
		}
		for prior := 0; prior < index; prior++ {
			if path == paths[prior] {
				return rf3ManifestReplicaControl{}, errInvalidRF3Manifest
			}
		}
	}
	return result, nil
}

func parseRF3ManifestMigrationBudget(node vibejson.Node) (rf3ManifestMigrationBudget, error) {
	fields, ok := node.ObjectIter()
	if !ok {
		return rf3ManifestMigrationBudget{}, errInvalidRF3Manifest
	}
	var result rf3ManifestMigrationBudget
	value, err := nextRF3Field(&fields, `"max_active"`)
	if err != nil {
		return result, err
	}
	if result.MaxActive, err = rf3ManifestPositiveInt(value); err != nil {
		return result, err
	}
	limits := []*rf3ManifestRateLimit{
		&result.CPU, &result.DiskRead, &result.DiskWrite,
		&result.NetworkSend, &result.NetworkReceive,
	}
	names := [...]string{`"cpu"`, `"disk_read"`, `"disk_write"`, `"network_send"`, `"network_receive"`}
	for index := range limits {
		value, err = nextRF3Field(&fields, names[index])
		if err != nil {
			return result, err
		}
		if *limits[index], err = parseRF3ManifestRateLimit(value); err != nil {
			return rf3ManifestMigrationBudget{}, err
		}
	}
	if _, _, extra := fields.Next(); extra || result.config().Validate() != nil {
		return rf3ManifestMigrationBudget{}, errInvalidRF3Manifest
	}
	return result, nil
}

func parseRF3ManifestRateLimit(node vibejson.Node) (rf3ManifestRateLimit, error) {
	fields, ok := node.ObjectIter()
	if !ok {
		return rf3ManifestRateLimit{}, errInvalidRF3Manifest
	}
	var result rf3ManifestRateLimit
	value, err := nextRF3Field(&fields, `"bytes_per_second"`)
	if err != nil {
		return result, err
	}
	if result.BytesPerSecond, err = rf3ManifestPositiveUint64(value); err != nil {
		return result, err
	}
	value, err = nextRF3Field(&fields, `"burst_bytes"`)
	if err != nil {
		return result, err
	}
	if result.BurstBytes, err = rf3ManifestPositiveUint64(value); err != nil {
		return result, err
	}
	if _, _, extra := fields.Next(); extra {
		return rf3ManifestRateLimit{}, errInvalidRF3Manifest
	}
	return result, nil
}
