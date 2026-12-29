package replread

import (
	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibejson/x/byteview"
)

// ReuseKey identifies a reusable prepared replicated read slot.
type ReuseKey struct {
	SQL              string
	Relation         replication.RelationID
	PrimaryPaths     [distribution.KeyspaceWidth]string
	PrimaryPathCount uint8
	SchemaGeneration uint64
	AllocationGen    uint64
	LayoutToken      any
	ManifestDigest   [32]byte
}

// CutFenceDigest returns the relation manifest digest of cut, or zero when nil.
func CutFenceDigest(cut *replicatedstate.DataReadCut) [32]byte {
	if cut == nil {
		return [32]byte{}
	}
	return cut.Fence().RelationManifestDigest
}

// BuildPointReuseKey constructs and validates the reuse cache key for a point read.
func BuildPointReuseKey(
	host ReadKeyHost,
	relation replication.RelationID,
	primaryPaths [][]byte,
	text string,
	maxSQL int,
	paramCount int,
	maxParams int,
	manifest [32]byte,
) (ReuseKey, error) {
	errs := host.Errors()
	if !host.Valid() {
		return ReuseKey{}, errs.Closed
	}
	if len(text) == 0 || len(text) > maxSQL || paramCount > maxParams {
		return ReuseKey{}, errs.ReadReuseUnsupport
	}
	host.RLock()
	defer host.RUnlock()
	if err := host.CheckLocked(); err != nil {
		return ReuseKey{}, err
	}
	userTable, relCount, schemaGen, allocGen, layoutToken, ok := host.BaseStoreMeta()
	if !ok {
		if host.HasReplicatedShardStore() {
			return ReuseKey{}, errs.Mismatch
		}
		return ReuseKey{}, errs.ReadReuseUnsupport
	}
	if relation == 0 || layoutToken == nil {
		return ReuseKey{}, errs.ReadReuseUnsupport
	}
	relTable, relOK := host.RelationTableAt(uint16(relation))
	if !relOK || uint16(relation) > relCount || relTable != userTable {
		return ReuseKey{}, errs.ReadReuseUnsupport
	}
	if !host.PrimaryPathsMatchTable(primaryPaths, userTable) {
		return ReuseKey{}, errs.ReadReuseUnsupport
	}
	if manifest == ([32]byte{}) {
		var err error
		manifest, err = host.RelationManifestDigest()
		if err != nil {
			return ReuseKey{}, err
		}
	}
	key := ReuseKey{
		SQL:              text,
		Relation:         relation,
		PrimaryPathCount: uint8(len(primaryPaths)),
		SchemaGeneration: schemaGen,
		AllocationGen:    allocGen,
		LayoutToken:      layoutToken,
		ManifestDigest:   manifest,
	}
	for i := range primaryPaths {
		key.PrimaryPaths[i] = byteview.String(primaryPaths[i])
	}
	return key, nil
}

// BuildDataReuseKey constructs and validates the reuse cache key for a data-cut read.
func BuildDataReuseKey(
	host ReadKeyHost,
	text string,
	manifest [32]byte,
) (ReuseKey, error) {
	errs := host.Errors()
	if !host.Valid() {
		return ReuseKey{}, errs.Closed
	}
	host.RLock()
	defer host.RUnlock()
	if err := host.CheckLocked(); err != nil {
		return ReuseKey{}, err
	}
	userTable, relCount, schemaGen, allocGen, layoutToken, ok := host.BaseStoreMeta()
	if !ok || layoutToken == nil {
		return ReuseKey{}, errs.ReadReuseUnsupport
	}
	var relation replication.RelationID
	var keyPaths [distribution.KeyspaceWidth]string
	var keyPathCount uint8
	for ordinal := uint16(0); ordinal < relCount; ordinal++ {
		if relTable, exists := host.RelationTableAt(ordinal + 1); exists && relTable == userTable {
			relation = replication.RelationID(ordinal + 1)
			if pks, pkOK := host.TablePrimaryPaths(userTable); pkOK {
				keyPathCount = uint8(len(pks))
				copy(keyPaths[:], pks)
			}
			break
		}
	}
	if relation == 0 || keyPathCount == 0 {
		return ReuseKey{}, errs.ReadReuseUnsupport
	}
	if manifest == ([32]byte{}) {
		var err error
		manifest, err = host.RelationManifestDigest()
		if err != nil {
			return ReuseKey{}, err
		}
	}
	return ReuseKey{
		SQL:              text,
		Relation:         relation,
		PrimaryPaths:     keyPaths,
		PrimaryPathCount: keyPathCount,
		SchemaGeneration: schemaGen,
		AllocationGen:    allocGen,
		LayoutToken:      layoutToken,
		ManifestDigest:   manifest,
	}, nil
}

// ValidateReuseKey checks that the live store identity and prepared statement
// table still match the key captured before preparation or lookup.
func ValidateReuseKey(
	host ReadKeyHost,
	key ReuseKey,
	stmtTable string,
	connLayoutToken any,
) error {
	errs := host.Errors()
	if key.LayoutToken == nil || connLayoutToken != key.LayoutToken {
		return errs.ReadReuseUnsupport
	}
	host.RLock()
	defer host.RUnlock()
	if err := host.CheckLocked(); err != nil {
		return err
	}
	userTable, relCount, schemaGen, allocGen, layoutToken, ok := host.BaseStoreMeta()
	if !ok || layoutToken != key.LayoutToken ||
		schemaGen != key.SchemaGeneration ||
		allocGen != key.AllocationGen ||
		key.Relation == 0 || uint16(key.Relation) > relCount {
		return errs.ReadReuseUnsupport
	}
	relTable, relOK := host.RelationTableAt(uint16(key.Relation))
	if !relOK || relTable != userTable || stmtTable != userTable {
		return errs.ReadReuseUnsupport
	}
	return nil
}
