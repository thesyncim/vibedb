package replapply

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"path/filepath"
	"strings"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/dbimage"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/store/durable"
	pb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

// ApplyCheckpointMembers returns the exact dense ownership set used by apply,
// snapshot capture, receiver activation, and restart.
func ApplyCheckpointMembers(
	base StoreIdentity,
	applyTable *durable.Table,
	captureTable *durable.Table,
	relationTable func(name string) *durable.Table,
	addedRelations []OpenRelation,
	errMismatch error,
) ([]durable.NamedTable, error) {
	if applyTable == nil || base.RelationCount == 0 || len(base.Relations) != int(base.RelationCount) {
		return nil, errMismatch
	}
	capacity := int(base.RelationCount) + 1 + len(addedRelations)
	if captureTable != nil {
		capacity++
	}
	members := make([]durable.NamedTable, 0, capacity)
	members = append(members, durable.NamedTable{
		Name: replicatedstate.SystemTableName, Table: applyTable,
	})
	for ordinal := range base.Relations {
		relation := base.Relations[ordinal]
		table := relationTable(relation.Table)
		if table == nil {
			return nil, fmt.Errorf("%w: relation %q is unavailable", errMismatch, relation.Table)
		}
		members = append(members, durable.NamedTable{
			Name: relation.Table, Table: table,
		})
	}
	for i := range addedRelations {
		members = append(members, durable.NamedTable{
			Name: addedRelations[i].Entry.Name, Table: addedRelations[i].Table,
		})
	}
	if captureTable != nil {
		members = append(members, durable.NamedTable{
			Name:  replicatedstate.TransitionCaptureTableName,
			Table: captureTable,
		})
	}
	return members, nil
}

// ValidateCheckpointGroupOptions builds the CheckpointGroupOptions for apply open.
func BuildCheckpointGroupOptions(_ bool, bootstrapRows uint64, bootstrapTable *durable.Table) durable.CheckpointGroupOptions {
	opts := durable.CheckpointGroupOptions{
		WALBacked:              true,
		WALBackedAdoptExisting: true,
		OverlaySlotGeometry:    true,
	}
	if bootstrapRows != 0 {
		opts.BootstrapTable = bootstrapTable
	}
	return opts
}

// AppendAddedRelationBindings appends dynamic relations to a base relation slice.
func AppendAddedRelationBindings(
	baseRelations []replicatedstate.RelationTable,
	added []OpenRelation,
	owned distribution.KeyRange,
	errMismatch error,
) ([]replicatedstate.RelationTable, error) {
	for i := range added {
		slot := len(baseRelations) + 1
		if slot > replication.MaxRelationsPerBundle {
			return nil, errMismatch
		}
		baseRelations = append(baseRelations, added[i].RelationTable(uint16(slot), owned))
	}
	return baseRelations, nil
}

// ReadBootstrapTailFiles reads and validates the promotion supervisor's job,
// sql-identity, apply-identity, and node-bootstrap files for OpenBootstrapTail.
func ReadBootstrapTailFiles(
	root, member, table string,
	errMismatch error,
	decodeBase func(raw []byte) (string, uint16, error),
	decodeApply func(raw []byte) (ApplyIdentity, error),
) (rawBase []byte, id ApplyIdentity, snap *pb.Snapshot, err error) {
	j, e := dbimage.ReadJob(root)
	if e != nil || j.Phase != "prepared" || j.RaftTail || j.Online == "" ||
		!strings.HasPrefix(filepath.Clean(member), root+string(filepath.Separator)) {
		return nil, ApplyIdentity{}, nil, errors.Join(e, errMismatch)
	}
	read := func(name string) ([]byte, error) { return dbimage.ReadFile(filepath.Join(member, name), 1<<20) }
	rawBase, e = read("sql-identity.vibejson")
	if e != nil {
		return nil, ApplyIdentity{}, nil, e
	}
	userTable, relationCount, e := decodeBase(rawBase)
	if e != nil || userTable != table || relationCount != 1 {
		return nil, ApplyIdentity{}, nil, errors.Join(e, errMismatch)
	}
	rawApply, e := read("apply-identity.vibejson")
	if e != nil {
		return nil, ApplyIdentity{}, nil, e
	}
	id, e = decodeApply(rawApply)
	if e != nil {
		return nil, ApplyIdentity{}, nil, e
	}
	rawSnap, e := read("node-bootstrap.pb")
	if e != nil || len(rawSnap) > replicatedstate.MaxStaticBootstrapEnvelopeBytes {
		return nil, ApplyIdentity{}, nil, errors.Join(e, errMismatch)
	}
	var parsed pb.Snapshot
	if e = proto.Unmarshal(rawSnap, &parsed); e != nil {
		return nil, ApplyIdentity{}, nil, e
	}
	_ = sha256.Size
	return rawBase, id, &parsed, nil
}
