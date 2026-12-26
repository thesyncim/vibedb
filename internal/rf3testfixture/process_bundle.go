package rf3testfixture

import (
	"bytes"
	"errors"
	"path/filepath"
	"strconv"

	"github.com/thesyncim/vibedb/internal/nodecontrol"
	"github.com/thesyncim/vibedb/internal/raftstore"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	vibejson "github.com/thesyncim/vibejson"
)

var ErrProcessManifestBundle = errors.New("rf3 process fixture: invalid manifest bundle")

// maxProcessManifestBundleBytes matches the shipped serve-rf3 manifest read
// bound. Composition rejects oversized input before indexing it and also caps
// the aggregate source retained while constructing one canonical bundle.
const maxProcessManifestBundleBytes = 4 << 20

var processManifestCommonFields = [...]string{
	"listeners",
	"tls",
	"authorization_policy",
	"replica_control",
	"split_control",
}

// ProcessNodeLogManifest is the physical-node portion of the managed RF3
// manifest. It is kept in the fixture package so external-process tests and
// operator compositions use the same canonical node-log grammar as
// prepare-node-rf3 without importing command-private types.
type ProcessNodeLogManifest struct {
	Format          uint16                     `json:"format"`
	Path            string                     `json:"path"`
	KeyID           string                     `json:"key_id"`
	WrappedKey      string                     `json:"wrapped_key,omitempty"`
	KeyMaterialPath string                     `json:"key_material_path"`
	Options         raftstore.NodeStoreOptions `json:"options"`
}

// ProcessNodeMetadata carries the immutable physical identity that must
// survive singleton-group composition. CatalogGenesis is an already
// canonical JSON object because its command-owned type lives in
// cmd/vibedb-shard; the composition helper validates and places it at the
// exact grammar position rather than decoding it into a second type.
type ProcessNodeMetadata struct {
	NodeLog              ProcessNodeLogManifest
	NodeIncarnation      uint64
	GatewaySeeds         []nodecontrol.BootstrapGatewaySeed
	CanonicalSourceSeeds []nodecontrol.BootstrapGatewaySeed
	CatalogGenesis       []byte
}

// CombineProcessManifestsWithNodeMetadata composes prepared singleton groups
// and prefixes the complete physical-node identity. The physical node log,
// incarnation, and authenticated source pins are common to every group;
// catalog genesis is inserted after split_control, where the serve-rf3 parser
// requires it. This is the fixture-side counterpart of prepare-node-rf3's
// atomic physical publication and deliberately has no catalog bootstrap
// fallback.
func CombineProcessManifestsWithNodeMetadata(
	metadata ProcessNodeMetadata, documents ...[]byte,
) ([]byte, error) {
	if err := validateProcessNodeMetadata(metadata); err != nil {
		return nil, err
	}
	bundle, err := CombineProcessManifests(documents...)
	if err != nil {
		return nil, err
	}
	nodeLog, err := vibejson.Marshal(&metadata.NodeLog)
	if err != nil {
		return nil, errors.Join(ErrProcessManifestBundle, err)
	}
	prefix := make([]byte, 0, len(bundle)+len(nodeLog)+512)
	prefix = append(prefix, `{"node_log":`...)
	prefix = append(prefix, nodeLog...)
	prefix = append(prefix, `,"node_incarnation":`...)
	prefix = strconv.AppendUint(prefix, metadata.NodeIncarnation, 10)
	prefix = append(prefix, ',')
	if len(bundle) < 2 || bundle[0] != '{' {
		return nil, ErrProcessManifestBundle
	}
	prefix = append(prefix, bundle[1:]...)
	var seeds []byte
	if len(metadata.GatewaySeeds) != 0 {
		encoded, marshalErr := vibejson.Marshal(&metadata.GatewaySeeds)
		if marshalErr != nil {
			return nil, errors.Join(ErrProcessManifestBundle, marshalErr)
		}
		seeds = append(seeds, `,"bootstrap_gateway_seeds":`...)
		seeds = append(seeds, encoded...)
	}
	if len(metadata.CanonicalSourceSeeds) != 0 {
		encoded, marshalErr := vibejson.Marshal(&metadata.CanonicalSourceSeeds)
		if marshalErr != nil {
			return nil, errors.Join(ErrProcessManifestBundle, marshalErr)
		}
		seeds = append(seeds, `,"canonical_source_seeds":`...)
		seeds = append(seeds, encoded...)
	}
	if len(seeds) != 0 {
		position := bytes.Index(prefix, []byte(`,"replica_control":`))
		if position < 0 {
			return nil, ErrProcessManifestBundle
		}
		inserted := make([]byte, 0, len(prefix)+len(seeds))
		inserted = append(inserted, prefix[:position]...)
		inserted = append(inserted, seeds...)
		inserted = append(inserted, prefix[position:]...)
		prefix = inserted
	}
	if len(metadata.CatalogGenesis) == 0 {
		return prefix, nil
	}
	position := bytes.Index(prefix, []byte(`,"groups":`))
	if position < 0 {
		return nil, ErrProcessManifestBundle
	}
	result := make([]byte, 0, len(prefix)+len(metadata.CatalogGenesis)+20)
	result = append(result, prefix[:position]...)
	result = append(result, `,"catalog_genesis":`...)
	result = append(result, metadata.CatalogGenesis...)
	result = append(result, prefix[position:]...)
	if len(result) > maxProcessManifestBundleBytes {
		return nil, ErrProcessManifestBundle
	}
	return result, nil
}

// CombineManagedProcessManifests composes singleton groups and prefixes the
// physical-node identity the serve-rf3 parser requires for a grouped
// manifest. The node-log path is unique to root so group WAL key material
// can stay distinct; callers that actually serve must still create that log.
func CombineManagedProcessManifests(root string, documents ...[]byte) ([]byte, error) {
	if root == "" {
		return nil, ErrProcessManifestBundle
	}
	if !filepath.IsAbs(root) {
		abs, err := filepath.Abs(root)
		if err != nil {
			return nil, errors.Join(ErrProcessManifestBundle, err)
		}
		root = abs
	}
	root = filepath.Clean(root)
	if root == "/" {
		return nil, ErrProcessManifestBundle
	}
	return CombineProcessManifestsWithNodeMetadata(ProcessNodeMetadata{
		NodeLog: ProcessNodeLogManifest{
			Format: 1, Path: filepath.Join(root, "node-log"), KeyID: "managed-node-key",
			KeyMaterialPath: filepath.Join(root, "node-key-material"),
			Options:         raftstore.NodeStoreOptions{MaxGroups: 64},
		},
		NodeIncarnation: 1,
	}, documents...)
}

func validateBootstrapGatewaySeeds(seeds []nodecontrol.BootstrapGatewaySeed) error {
	if len(seeds) > nodecontrol.MaxBootstrapGatewaySeeds {
		return errors.New("bounded gateway seeds exceeded")
	}
	seen := make(map[rafttransport.NodeID]struct{}, len(seeds))
	for _, seed := range seeds {
		if !seed.Valid() {
			return errors.New("invalid gateway seed")
		}
		if _, found := seen[seed.NodeID]; found {
			return errors.New("duplicate gateway seed")
		}
		seen[seed.NodeID] = struct{}{}
	}
	return nil
}

func validateProcessNodeMetadata(metadata ProcessNodeMetadata) error {
	log := metadata.NodeLog
	if log.Format != 1 || log.KeyID == "" || metadata.NodeIncarnation == 0 ||
		!filepath.IsAbs(log.Path) || filepath.Clean(log.Path) != log.Path ||
		!filepath.IsAbs(log.KeyMaterialPath) || filepath.Clean(log.KeyMaterialPath) != log.KeyMaterialPath ||
		log.Path == "/" || log.KeyMaterialPath == "/" || log.Path == log.KeyMaterialPath {
		return ErrProcessManifestBundle
	}
	for _, seeds := range [][]nodecontrol.BootstrapGatewaySeed{metadata.GatewaySeeds, metadata.CanonicalSourceSeeds} {
		if err := validateBootstrapGatewaySeeds(seeds); err != nil {
			return ErrProcessManifestBundle
		}
	}
	if len(metadata.CatalogGenesis) != 0 {
		document, err := vibejson.Parse(metadata.CatalogGenesis)
		if err != nil {
			return errors.Join(ErrProcessManifestBundle, err)
		}
		if _, ok := document.Object(); !ok {
			return ErrProcessManifestBundle
		}
		canonical, err := document.MarshalJSON()
		if err != nil || !bytes.Equal(canonical, metadata.CatalogGenesis) {
			return errors.Join(ErrProcessManifestBundle, err)
		}
	}
	return nil
}

// CombineProcessManifests composes independently prepared singleton groups
// into the strict serve-rf3 multi-group grammar. The common listener, TLS,
// authorization, and control journal/grants must be byte-identical after
// vibejson canonicalization. Every group retains its exact split-child schema
// and apply template alongside its WAL, SQL, route, and membership state.
func CombineProcessManifests(documents ...[]byte) ([]byte, error) {
	if len(documents) < 2 || len(documents) > 64 {
		return nil, ErrProcessManifestBundle
	}
	totalBytes := 0
	for _, document := range documents {
		if len(document) == 0 || len(document) > maxProcessManifestBundleBytes ||
			totalBytes > maxProcessManifestBundleBytes-len(document) {
			return nil, ErrProcessManifestBundle
		}
		totalBytes += len(document)
	}
	groups := make([]processManifestFields, len(documents))
	var common processManifestFields
	var maxOperations uint64
	for index, document := range documents {
		fields, err := openProcessManifestFields(document)
		if err != nil {
			return nil, err
		}
		shared, registry, bound, err := splitProcessControl(fields.get(mfSplitControl))
		if err != nil {
			return nil, err
		}
		fields.set(mfSplitControl, shared)
		fields.set(mfChildRegistry, registry)
		if bound > maxOperations {
			maxOperations = bound
		}
		if index == 0 {
			common = fields.commonOnly()
		} else if !common.sameCommon(fields) {
			return nil, ErrProcessManifestBundle
		}
		groups[index] = fields.groupOnly()
	}
	// One process-wide operation budget, not the sum of all group budgets.
	baseShared := common.get(mfSplitControl)
	mergedShared := make([]byte, 0, len(baseShared)+32)
	mergedShared = append(mergedShared, baseShared[:len(baseShared)-1]...)
	mergedShared = append(mergedShared, `,"max_operations":`...)
	mergedShared = strconv.AppendUint(mergedShared, maxOperations, 10)
	mergedShared = append(mergedShared, '}')

	var output bytes.Buffer
	writer := vibejson.NewWriter(&output)
	if err := writer.BeginObject(); err != nil {
		return nil, err
	}
	for _, id := range processManifestCommonIDs {
		if err := writer.Key(processManifestFieldNames[id]); err != nil {
			return nil, err
		}
		value := common.get(id)
		if id == mfSplitControl {
			value = mergedShared
		}
		if err := writer.RawUnchecked(value); err != nil {
			return nil, err
		}
	}
	if err := writer.Key("groups"); err != nil {
		return nil, err
	}
	if err := writer.BeginArray(); err != nil {
		return nil, err
	}
	for _, group := range groups {
		if err := writer.BeginObject(); err != nil {
			return nil, err
		}
		for _, id := range processManifestGroupIDs {
			if !group.has(id) {
				continue
			}
			if err := writer.Key(processManifestFieldNames[id]); err != nil {
				return nil, err
			}
			if err := writer.RawUnchecked(group.get(id)); err != nil {
				return nil, err
			}
		}
		if err := writer.EndObject(); err != nil {
			return nil, err
		}
	}
	if err := writer.EndArray(); err != nil {
		return nil, err
	}
	if err := writer.EndObject(); err != nil {
		return nil, err
	}
	if err := writer.Flush(); err != nil {
		return nil, err
	}
	if output.Len() == 0 || output.Len() > maxProcessManifestBundleBytes {
		return nil, ErrProcessManifestBundle
	}
	return output.Bytes(), nil
}

type processManifestFieldID uint8

const (
	mfListeners processManifestFieldID = iota
	mfTLS
	mfAuthorizationPolicy
	mfReplicaControl
	mfSplitControl
	mfWAL
	mfSQL
	mfRoute
	mfChildRegistry
	mfMembers
	mfEnrolledTarget
	mfCount
)

const (
	processManifestCommonMask uint16 = (1 << mfListeners) | (1 << mfTLS) |
		(1 << mfAuthorizationPolicy) | (1 << mfReplicaControl) | (1 << mfSplitControl)
	processManifestGroupMask uint16 = (1 << mfWAL) | (1 << mfSQL) | (1 << mfRoute) |
		(1 << mfChildRegistry) | (1 << mfMembers) | (1 << mfEnrolledTarget)
)

var processManifestFieldNames = [mfCount]string{
	mfListeners:           "listeners",
	mfTLS:                 "tls",
	mfAuthorizationPolicy: "authorization_policy",
	mfReplicaControl:      "replica_control",
	mfSplitControl:        "split_control",
	mfWAL:                 "wal",
	mfSQL:                 "sql",
	mfRoute:               "route",
	mfChildRegistry:       "child_registry",
	mfMembers:             "members",
	mfEnrolledTarget:      "enrolled_target",
}

var processManifestCommonIDs = [...]processManifestFieldID{
	mfListeners,
	mfTLS,
	mfAuthorizationPolicy,
	mfReplicaControl,
	mfSplitControl,
}

var processManifestGroupIDs = [...]processManifestFieldID{
	mfWAL,
	mfSQL,
	mfRoute,
	mfChildRegistry,
	mfMembers,
	mfEnrolledTarget,
}

func lookupProcessManifestField(name string) (processManifestFieldID, bool) {
	switch name {
	case "listeners":
		return mfListeners, true
	case "tls":
		return mfTLS, true
	case "authorization_policy":
		return mfAuthorizationPolicy, true
	case "replica_control":
		return mfReplicaControl, true
	case "split_control":
		return mfSplitControl, true
	case "wal":
		return mfWAL, true
	case "sql":
		return mfSQL, true
	case "route":
		return mfRoute, true
	case "members":
		return mfMembers, true
	case "enrolled_target":
		return mfEnrolledTarget, true
	default:
		// child_registry is accepted only nested under singleton split_control.
		return 0, false
	}
}

type processManifestFields struct {
	slab    []byte
	offs    [mfCount]uint32
	lens    [mfCount]uint32
	present uint16
}

func (fields *processManifestFields) has(id processManifestFieldID) bool {
	return fields.present&(uint16(1)<<id) != 0
}

func (fields *processManifestFields) get(id processManifestFieldID) []byte {
	if !fields.has(id) {
		return nil
	}
	off := fields.offs[id]
	end := off + fields.lens[id]
	return fields.slab[off:end:end]
}

func (fields *processManifestFields) set(id processManifestFieldID, raw []byte) {
	off := uint32(len(fields.slab))
	fields.slab = append(fields.slab, raw...)
	fields.offs[id] = off
	fields.lens[id] = uint32(len(raw))
	fields.present |= uint16(1) << id
}

func splitProcessControl(raw []byte) (shared, registry []byte, maxOperations uint64, err error) {
	parsed, parseErr := vibejson.Parse(raw)
	if parseErr != nil {
		return nil, nil, 0, errors.Join(ErrProcessManifestBundle, parseErr)
	}
	members, ok := parsed.Object()
	if !ok || len(members) != 5 {
		return nil, nil, 0, ErrProcessManifestBundle
	}
	names := [...]string{"journal_path", "max_records", "max_file_bytes", "grants", "child_registry"}
	var (
		slab []byte
		offs [5]uint32
		lens [5]uint32
		seen uint8
	)
	for _, member := range members {
		idx := -1
		switch member.Key {
		case "journal_path":
			idx = 0
		case "max_records":
			idx = 1
		case "max_file_bytes":
			idx = 2
		case "grants":
			idx = 3
		case "child_registry":
			idx = 4
		}
		if idx < 0 || seen&(uint8(1)<<idx) != 0 {
			return nil, nil, 0, ErrProcessManifestBundle
		}
		encoded, marshalErr := member.Value.MarshalJSON()
		if marshalErr != nil {
			return nil, nil, 0, errors.Join(ErrProcessManifestBundle, marshalErr)
		}
		offs[idx] = uint32(len(slab))
		lens[idx] = uint32(len(encoded))
		slab = append(slab, encoded...)
		seen |= uint8(1) << idx
	}
	child, _ := parsed.Get("child_registry")
	bound, _ := child.Get("max_operations")
	maxOperations, ok = bound.Uint64()
	if !ok || maxOperations == 0 || maxOperations > 64 {
		return nil, nil, 0, ErrProcessManifestBundle
	}
	shared = append(shared, '{')
	for index, name := range names[:4] {
		if index != 0 {
			shared = append(shared, ',')
		}
		shared = append(shared, '"')
		shared = append(shared, name...)
		shared = append(shared, '"', ':')
		off := offs[index]
		shared = append(shared, slab[off:off+lens[index]]...)
	}
	shared = append(shared, '}')
	regOff := offs[4]
	return shared, slab[regOff : regOff+lens[4] : regOff+lens[4]], maxOperations, nil
}

func openProcessManifestFields(document []byte) (processManifestFields, error) {
	parsed, err := vibejson.Parse(document)
	if err != nil {
		return processManifestFields{}, errors.Join(ErrProcessManifestBundle, err)
	}
	members, ok := parsed.Object()
	if !ok {
		return processManifestFields{}, ErrProcessManifestBundle
	}
	fields := processManifestFields{slab: make([]byte, 0, len(document))}
	for _, member := range members {
		id, allowed := lookupProcessManifestField(member.Key)
		if !allowed || fields.has(id) {
			return processManifestFields{}, ErrProcessManifestBundle
		}
		raw, marshalErr := member.Value.MarshalJSON()
		if marshalErr != nil {
			return processManifestFields{}, errors.Join(ErrProcessManifestBundle, marshalErr)
		}
		fields.set(id, raw)
	}
	for _, id := range processManifestCommonIDs {
		if len(fields.get(id)) == 0 {
			return processManifestFields{}, ErrProcessManifestBundle
		}
	}
	for _, id := range [...]processManifestFieldID{mfWAL, mfSQL, mfRoute, mfMembers} {
		if len(fields.get(id)) == 0 {
			return processManifestFields{}, ErrProcessManifestBundle
		}
	}
	return fields, nil
}

func (fields processManifestFields) commonOnly() processManifestFields {
	fields.present &= processManifestCommonMask
	return fields
}

func (fields processManifestFields) groupOnly() processManifestFields {
	fields.present &= processManifestGroupMask
	return fields
}

func (fields processManifestFields) sameCommon(other processManifestFields) bool {
	for _, id := range processManifestCommonIDs {
		if !bytes.Equal(fields.get(id), other.get(id)) {
			return false
		}
	}
	return true
}
