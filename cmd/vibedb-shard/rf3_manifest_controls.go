package main

import (
	"errors"
	"math"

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
	o := newRF3Obj(&fields)
	r := rf3ManifestSplitControl{
		JournalPath:  o.absPath(`"journal_path"`, false),
		MaxRecords:   o.posInt(`"max_records"`),
		MaxFileBytes: o.posI64(`"max_file_bytes"`),
	}
	value := o.next(`"grants"`)
	if o.err != nil {
		return r, o.err
	}
	count, ok := value.ArrayLen()
	if !ok || count == 0 || count > protocol.AbsoluteMaxGrants {
		return rf3ManifestSplitControl{}, errInvalidRF3Manifest
	}
	grants, _ := value.ArrayIter()
	r.Grants = make([]protocol.ActionGrant, 0, count)
	for range count {
		grantNode, present := grants.Next()
		grantFields, object := grantNode.ObjectIter()
		if !present || !object {
			return rf3ManifestSplitControl{}, errInvalidRF3Manifest
		}
		go_ := newRF3Obj(&grantFields)
		nodeID := go_.nodeID(`"node_id"`)
		actions := go_.u64(`"actions"`, 1, math.MaxUint16)
		if err := go_.end(); err != nil {
			return rf3ManifestSplitControl{}, err
		}
		r.Grants = append(r.Grants, protocol.ActionGrant{Node: nodeID, Actions: uint16(actions)})
	}
	if _, extra := grants.Next(); extra {
		return rf3ManifestSplitControl{}, errInvalidRF3Manifest
	}
	if grouped {
		r.MaxOperations = int(o.u64(`"max_operations"`, 1, maxRF3SplitChildOperations))
	} else if v := o.next(`"child_registry"`); o.err == nil {
		r.ChildRegistry, o.err = parseRF3ManifestSplitChildRegistry(v)
	}
	if err := o.end(); err != nil {
		return r, err
	}
	if r.MaxRecords > 1<<20 || r.MaxFileBytes > 1<<40 || r.MaxFileBytes < int64(protocol.MaxPayloadBytes) {
		return rf3ManifestSplitControl{}, errInvalidRF3Manifest
	}
	if _, err := protocol.NewAuthorizer(r.Grants); err != nil {
		return rf3ManifestSplitControl{}, errors.Join(errInvalidRF3Manifest, err)
	}
	return r, nil
}

func parseRF3ManifestReplicaControl(node vibejson.Node) (rf3ManifestReplicaControl, error) {
	fields, ok := node.ObjectIter()
	if !ok {
		return rf3ManifestReplicaControl{}, errInvalidRF3Manifest
	}
	o := newRF3Obj(&fields)
	r := rf3ManifestReplicaControl{
		ActionJournalPath:      o.absPath(`"action_journal_path"`, false),
		MaxActionRecords:       int(o.u64(`"max_action_records"`, 1, replicaaction.AbsoluteMaxReplicaActionRecords)),
		SourceDataRoot:         o.absPath(`"source_data_root"`, false),
		SourceJournalPath:      o.absPath(`"source_journal_path"`, false),
		MaxSourceRecords:       int(o.u64(`"max_source_records"`, 1, snapshottransfer.AbsoluteMaxSourceRecords)),
		SourceRepositoryPath:   o.absPath(`"source_repository_path"`, false),
		MaxSourceArtifacts:     int(o.u64(`"max_source_artifacts"`, 1, 4096)),
		MaxSourceConcurrent:    int(o.u64(`"max_source_concurrent"`, 1, snapshottransfer.AbsoluteMaxSourceConcurrency)),
		MaxSourceArtifactBytes: o.posU64(`"max_source_artifact_bytes"`),
		MaxSourceDiskBytes:     o.posU64(`"max_source_disk_bytes"`),
		SourceChunkBytes:       uint32(o.u64(`"source_chunk_bytes"`, snapshottransfer.MinChunkBytes, snapshottransfer.AbsoluteMaxChunkBytes)),
	}
	if v := o.next(`"migration_budget"`); o.err == nil {
		r.Migration, o.err = parseRF3ManifestMigrationBudget(v)
	}
	if err := o.end(); err != nil || r.MaxSourceDiskBytes < r.MaxSourceArtifactBytes ||
		!distinctStrings(r.ActionJournalPath, r.SourceDataRoot, r.SourceJournalPath, r.SourceRepositoryPath) {
		return rf3ManifestReplicaControl{}, errInvalidRF3Manifest
	}
	return r, nil
}

func parseRF3ManifestMigrationBudget(node vibejson.Node) (rf3ManifestMigrationBudget, error) {
	fields, ok := node.ObjectIter()
	if !ok {
		return rf3ManifestMigrationBudget{}, errInvalidRF3Manifest
	}
	o := newRF3Obj(&fields)
	r := rf3ManifestMigrationBudget{MaxActive: o.posInt(`"max_active"`)}
	for _, item := range [...]struct {
		name string
		dst  *rf3ManifestRateLimit
	}{
		{`"cpu"`, &r.CPU}, {`"disk_read"`, &r.DiskRead}, {`"disk_write"`, &r.DiskWrite},
		{`"network_send"`, &r.NetworkSend}, {`"network_receive"`, &r.NetworkReceive},
	} {
		if v := o.next(item.name); o.err == nil {
			*item.dst, o.err = parseRF3ManifestRateLimit(v)
		}
	}
	if err := o.end(); err != nil || r.config().Validate() != nil {
		return rf3ManifestMigrationBudget{}, errInvalidRF3Manifest
	}
	return r, nil
}

func parseRF3ManifestRateLimit(node vibejson.Node) (rf3ManifestRateLimit, error) {
	fields, ok := node.ObjectIter()
	if !ok {
		return rf3ManifestRateLimit{}, errInvalidRF3Manifest
	}
	o := newRF3Obj(&fields)
	r := rf3ManifestRateLimit{
		BytesPerSecond: o.posU64(`"bytes_per_second"`),
		BurstBytes:     o.posU64(`"burst_bytes"`),
	}
	if err := o.end(); err != nil {
		return rf3ManifestRateLimit{}, err
	}
	return r, nil
}
