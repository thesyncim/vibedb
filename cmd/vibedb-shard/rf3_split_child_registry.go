package main

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"math"
	"path/filepath"
	"sync"

	"github.com/thesyncim/vibedb/autosplit"
	"github.com/thesyncim/vibedb/clusterdriver"
	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/raftstore"
	"github.com/thesyncim/vibedb/internal/rangesplit"
	"github.com/thesyncim/vibedb/internal/splitcontroller"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson"
)

const (
	maxRF3SplitChildOperations = 64
	maxRF3SplitChildDDLBytes   = 64 << 10
	maxRF3StageCheckpointBytes = 1 << 30
)

var errRF3SplitChildRegistryBound = errors.New("vibedb-shard: split child registry bound exceeded")

// rf3ManifestSplitChildRegistry is a bounded provisioning template, not a
// list of speculative operations. The replicated split intent supplies exact
// child identities; this template freezes the local schema, capacity, key,
// bootstrap, and RF3 enrollment used when one admitted operation receives a
// slot. Preparation creates only Root and StaticBootstrapPath.
type rf3ManifestSplitChildRegistry struct {
	Root                 string
	MaxOperations        int
	StageCheckpointBytes uint64
	Table                string
	CreateTable          string
	SchemaStatements     []string
	GlobalIndexes        []clusterdriver.ReplicatedGlobalIndexRelation
	WAL                  rf3ManifestSplitChildWAL
	Apply                rf3ManifestSplitChildApply
	StaticBootstrapPath  string
	ReplicaSetVersion    uint64
	Members              [rf3ManifestMembers]rf3ManifestMember
	MemberCount          uint8
}

type rf3ManifestSplitChildWAL struct {
	KeyID           string
	KeyMaterialPath string
	Options         raftstore.Options
}

type rf3ManifestSplitChildApply struct {
	MaxSessions                      uint64
	RetryWindow                      uint16
	TxnLimits                        durable.TxnLimits
	RequestLedgerCapacityBytes       uint64
	RequestLedgerCleanupReserveBytes uint64
	RequestLedgerRangeStart          [sha256.Size]byte
	RequestLedgerRangeEnd            [sha256.Size]byte
	RequestLedgerRangeIdentity       [sha256.Size]byte
	Format                           uint16
	ShardKeys                        []string
	TupleVersion                     distribution.TupleVersion
	MapperVersion                    distribution.MapperVersion
}

// rf3SplitChildPaths are the only local artifact names an admitted operation
// may use. Derivation is injective and contains no caller-controlled strings.
type rf3SplitChildPaths struct {
	Root     string
	Database string
	WAL      string
}

// rf3SplitChildPathRegistry is the fixed resident admission index for active
// split operations. Restart reconstructs it from the bounded replicated
// operation set; it never scans Root and never allocates a map proportional to
// historical operations.
type rf3SplitChildPathRegistry struct {
	mu       sync.Mutex
	template rf3ManifestSplitChildRegistry
	slots    [maxRF3SplitChildOperations][32]byte
}

func newRF3SplitChildPathRegistry(
	template rf3ManifestSplitChildRegistry,
) (*rf3SplitChildPathRegistry, error) {
	if template.MaxOperations <= 0 || template.MaxOperations > maxRF3SplitChildOperations {
		return nil, errInvalidRF3Manifest
	}
	if _, err := template.childPaths([32]byte{1}, 0); err != nil {
		return nil, err
	}
	return &rf3SplitChildPathRegistry{template: template}, nil
}

func (registry *rf3SplitChildPathRegistry) acquire(
	operation [32]byte,
	child uint8,
) (rf3SplitChildPaths, error) {
	if registry == nil || operation == ([32]byte{}) {
		return rf3SplitChildPaths{}, errInvalidRF3Manifest
	}
	registry.mu.Lock()
	defer registry.mu.Unlock()
	empty := -1
	for index := 0; index < registry.template.MaxOperations; index++ {
		if registry.slots[index] == operation {
			return registry.template.childPaths(operation, child)
		}
		if empty < 0 && registry.slots[index] == ([32]byte{}) {
			empty = index
		}
	}
	if empty < 0 {
		return rf3SplitChildPaths{}, errRF3SplitChildRegistryBound
	}
	paths, err := registry.template.childPaths(operation, child)
	if err != nil {
		return rf3SplitChildPaths{}, err
	}
	registry.slots[empty] = operation
	return paths, nil
}

func (registry *rf3SplitChildPathRegistry) release(operation [32]byte) bool {
	if registry == nil || operation == ([32]byte{}) {
		return false
	}
	registry.mu.Lock()
	defer registry.mu.Unlock()
	for index := 0; index < registry.template.MaxOperations; index++ {
		if registry.slots[index] == operation {
			registry.slots[index] = [32]byte{}
			return true
		}
	}
	return false
}

func (registry rf3ManifestSplitChildRegistry) childPaths(
	operation [32]byte,
	child uint8,
) (rf3SplitChildPaths, error) {
	if !filepath.IsAbs(registry.Root) || filepath.Clean(registry.Root) != registry.Root ||
		registry.Root == string(filepath.Separator) || operation == ([32]byte{}) ||
		child >= autosplit.MaxSplitChildren {
		return rf3SplitChildPaths{}, errInvalidRF3Manifest
	}
	root := splitcontroller.SplitChildRuntimeRoot(registry.Root, operation, child)
	return rf3SplitChildPaths{
		Root: root, Database: filepath.Join(root, "stage.vdb"), WAL: filepath.Join(root, "child.wal"),
	}, nil
}

func parseRF3ManifestSplitChildRegistry(node vibejson.Node) (rf3ManifestSplitChildRegistry, error) {
	fields, ok := node.ObjectIter()
	if !ok {
		return rf3ManifestSplitChildRegistry{}, errInvalidRF3Manifest
	}
	o := newRF3Obj(&fields)
	r := rf3ManifestSplitChildRegistry{
		Root:                 o.absPath(`"root"`, false),
		MaxOperations:        int(o.u64(`"max_operations"`, 1, maxRF3SplitChildOperations)),
		StageCheckpointBytes: o.u64(`"stage_checkpoint_bytes"`, rangesplit.MaxChildArtifactChunkBytes, maxRF3StageCheckpointBytes),
		Table:                o.str(`"table"`, maxRF3ManifestStringBytes),
	}
	if v := o.next(`"create_table"`); o.err == nil {
		r.CreateTable, o.err = rf3ManifestSQLText(v, maxRF3SplitChildDDLBytes)
	}
	if v, ok := o.take(`"schema_statements"`); ok {
		r.SchemaStatements, o.err = parseRF3ChildSchemaStatements(v, len(r.CreateTable))
	}
	if v, ok := o.take(`"global_indexes"`); ok {
		r.GlobalIndexes, o.err = parseRF3ChildGlobalIndexes(v)
	}
	if v := o.next(`"wal"`); o.err == nil {
		r.WAL, o.err = parseRF3ManifestSplitChildWAL(v)
	}
	if v := o.next(`"apply"`); o.err == nil {
		r.Apply, o.err = parseRF3ManifestSplitChildApply(v)
	}
	r.StaticBootstrapPath = o.absPath(`"static_bootstrap_path"`, false)
	r.ReplicaSetVersion = o.posU64(`"replica_set_version"`)
	if v := o.next(`"members"`); o.err == nil {
		r.Members, r.MemberCount, o.err = parseRF3ManifestMembers(v, true)
	}
	if err := o.end(); err != nil || r.StaticBootstrapPath != filepath.Join(r.Root, "static-bootstrap.pb") {
		return rf3ManifestSplitChildRegistry{}, errInvalidRF3Manifest
	}
	return r, nil
}

func parseRF3ManifestSplitChildWAL(node vibejson.Node) (rf3ManifestSplitChildWAL, error) {
	w, _, err := parseRF3WALFields(node, false)
	if err != nil {
		return rf3ManifestSplitChildWAL{}, err
	}
	return rf3ManifestSplitChildWAL{KeyID: w.KeyID, KeyMaterialPath: w.KeyMaterialPath, Options: w.Options}, nil
}

func parseRF3ManifestSplitChildApply(node vibejson.Node) (rf3ManifestSplitChildApply, error) {
	fields, ok := node.ObjectIter()
	if !ok {
		return rf3ManifestSplitChildApply{}, errInvalidRF3Manifest
	}
	o := newRF3Obj(&fields)
	r := rf3ManifestSplitChildApply{
		MaxSessions: o.posU64(`"max_sessions"`),
		RetryWindow: uint16(o.u64(`"retry_window"`, 1, math.MaxUint16)),
		TxnLimits: durable.TxnLimits{
			MaxTables:    o.posInt(`"max_collections"`),
			MaxDocuments: o.posInt(`"max_documents"`),
			MaxBytes:     o.posI64(`"max_bytes"`),
		},
		RequestLedgerCapacityBytes:       o.u64(`"request_ledger_capacity_bytes"`, 0, math.MaxUint64),
		RequestLedgerCleanupReserveBytes: o.u64(`"request_ledger_cleanup_reserve_bytes"`, 0, math.MaxUint64),
	}
	rangeStart := o.optStr(`"request_ledger_range_start"`, sha256.Size*2)
	rangeEnd := o.optStr(`"request_ledger_range_end"`, sha256.Size*2)
	rangeIdentity := o.optStr(`"request_ledger_range_identity"`, sha256.Size*2)
	format := o.u64(`"format"`, uint64(clusterdriver.ReplicatedPlacementProfileFormat), uint64(clusterdriver.ReplicatedPlacementProfileFormat))
	if v := o.next(`"shard_keys"`); o.err == nil {
		r.ShardKeys, o.err = parseRF3ShardKeys(v)
	}
	tuple := o.u64(`"tuple_version"`, uint64(distribution.CurrentTupleVersion), uint64(distribution.CurrentTupleVersion))
	mapper := o.u64(`"mapper_version"`, uint64(distribution.NativeMapperVersion), uint64(distribution.NativeMapperVersion))
	if err := o.end(); err != nil {
		return rf3ManifestSplitChildApply{}, err
	}
	ledgerEnabled := r.RequestLedgerCapacityBytes != 0 || r.RequestLedgerCleanupReserveBytes != 0 ||
		rangeStart != "" || rangeEnd != "" || rangeIdentity != ""
	if ledgerEnabled && (r.RequestLedgerCapacityBytes == 0 || r.RequestLedgerCapacityBytes > math.MaxInt64 ||
		r.RequestLedgerCleanupReserveBytes == 0 || r.RequestLedgerCleanupReserveBytes >= r.RequestLedgerCapacityBytes ||
		!decodeRF3FixedHex(rangeStart, r.RequestLedgerRangeStart[:], true) ||
		!decodeRF3FixedHex(rangeEnd, r.RequestLedgerRangeEnd[:], true) ||
		!decodeRF3FixedHex(rangeIdentity, r.RequestLedgerRangeIdentity[:], false) ||
		(r.RequestLedgerRangeEnd != ([sha256.Size]byte{}) && bytes.Compare(r.RequestLedgerRangeStart[:], r.RequestLedgerRangeEnd[:]) >= 0)) {
		return rf3ManifestSplitChildApply{}, errInvalidRF3Manifest
	}
	r.Format = uint16(format)
	r.TupleVersion = distribution.TupleVersion(tuple)
	r.MapperVersion = distribution.MapperVersion(mapper)
	return r, nil
}

func parseRF3ShardKeys(node vibejson.Node) ([]string, error) {
	count, ok := node.ArrayLen()
	if !ok || count < 1 || count > distribution.KeyspaceWidth {
		return nil, errInvalidRF3Manifest
	}
	keys := make([]string, 0, count)
	iter, _ := node.ArrayIter()
	for range count {
		elem, present := iter.Next()
		if !present {
			return nil, errInvalidRF3Manifest
		}
		key, err := rf3ManifestString(elem, maxRF3ManifestStringBytes)
		if err != nil {
			return nil, err
		}
		keys = append(keys, key)
	}
	return keys, nil
}

func validateRF3SplitChildRegistryRoster(
	registry rf3ManifestSplitChildRegistry,
	groups []rf3ManifestGroup,
) error {
	if len(groups) == 0 {
		return errInvalidRF3Manifest
	}
	for _, group := range groups {
		if group.MemberCount != registry.MemberCount {
			return errInvalidRF3Manifest
		}
		for index := range registry.MemberCount {
			if registry.Members[index] != group.Members[index] {
				return errInvalidRF3Manifest
			}
		}
	}
	return nil
}
