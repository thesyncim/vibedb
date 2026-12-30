package driver

import (
	"encoding/json"
	"fmt"

	"github.com/thesyncim/vibejson"
)

// catalogHost adapts *catalogFile to CatalogHost.
type catalogHost struct {
	c *catalogFile
}

func (c *catalogFile) catalogHost() CatalogHost {
	return catalogHost{c: c}
}

func (h catalogHost) ExtensionRaw(key string) json.RawMessage {
	if h.c == nil {
		return nil
	}
	return h.c.clusterExtensionRaw(key)
}

func (h catalogHost) SetExtensionRaw(key string, raw json.RawMessage) {
	if h.c == nil {
		return
	}
	h.c.setClusterExtensionRaw(key, raw)
}

func (h catalogHost) HasClusterBinding() bool {
	return h.c != nil && h.c.hasAnyClusterMetadata()
}

func (h catalogHost) HasShardStore() bool           { return h.c.hasShardStore() }
func (h catalogHost) HasShardStoreFence() bool      { return h.c.hasShardStoreFence() }
func (h catalogHost) HasReplicatedShardStore() bool { return h.c.hasReplicatedShardStore() }
func (h catalogHost) HasReplicatedApply() bool      { return h.c.hasReplicatedApply() }
func (h catalogHost) HasReplicatedChildApply() bool {
	return h.c != nil && len(h.c.replicatedChildApplyRaw) != 0
}

func (h catalogHost) FormatVersion() string {
	if h.c == nil {
		return ""
	}
	return h.c.FormatVersion
}

func (h catalogHost) SetFormatVersion(version string) {
	if h.c == nil {
		return
	}
	h.c.FormatVersion = version
}

func (h catalogHost) TableCount() int {
	if h.c == nil {
		return 0
	}
	return h.c.Tables.len()
}

func (h catalogHost) ViewCount() int {
	if h.c == nil {
		return 0
	}
	return h.c.Views.len()
}

func (h catalogHost) TableMeta(name string) (*tableMeta, bool) {
	if h.c == nil {
		return nil, false
	}
	return h.c.Tables.find(name)
}

func (h catalogHost) SetTableMeta(name string, meta *tableMeta) {
	if h.c == nil {
		return
	}
	h.c.Tables.set(name, meta)
}

func (h catalogHost) RemoveTableMeta(name string) {
	if h.c == nil {
		return
	}
	h.c.Tables.remove(name)
}

func (h catalogHost) GetShardStore() *ShardStoreIdentity { return h.c.getShardStore() }
func (h catalogHost) GetShardStoreErr() (*ShardStoreIdentity, error) {
	return h.c.getShardStoreErr()
}
func (h catalogHost) SetShardStore(v *ShardStoreIdentity) { h.c.setShardStore(v) }
func (h catalogHost) GetShardStoreFence() *ShardStoreFence {
	return h.c.getShardStoreFence()
}
func (h catalogHost) SetShardStoreFence(v *ShardStoreFence) { h.c.setShardStoreFence(v) }
func (h catalogHost) GetReplicatedShardStore() *ReplicatedShardStoreIdentity {
	return h.c.getReplicatedShardStore()
}
func (h catalogHost) GetReplicatedShardStoreErr() (*ReplicatedShardStoreIdentity, error) {
	return h.c.getReplicatedShardStoreErr()
}
func (h catalogHost) SetReplicatedShardStore(v *ReplicatedShardStoreIdentity) {
	h.c.setReplicatedShardStore(v)
}
func (h catalogHost) GetReplicatedApply() *replicatedApplyMeta { return h.c.getReplicatedApply() }
func (h catalogHost) GetReplicatedApplyErr() (*replicatedApplyMeta, error) {
	return h.c.getReplicatedApplyErr()
}
func (h catalogHost) SetReplicatedApply(v *replicatedApplyMeta) { h.c.setReplicatedApply(v) }
func (h catalogHost) GetReplicatedChildApply() *replicatedApplyMeta {
	return h.c.getReplicatedChildApply()
}
func (h catalogHost) GetReplicatedChildApplyErr() (*replicatedApplyMeta, error) {
	return h.c.getReplicatedChildApplyErr()
}
func (h catalogHost) SetReplicatedChildApply(v *replicatedApplyMeta) {
	h.c.setReplicatedChildApply(v)
}

func (h catalogHost) LookupTableMeta(name string) (TableMetaHost, bool) {
	meta, ok := h.TableMeta(name)
	if !ok {
		return nil, false
	}
	return tableMetaHost{m: meta}, true
}

func (h catalogHost) EnsureObjectMaps() {
	if h.c == nil {
		return
	}
	h.c.ensureObjectMaps()
}

type tableMetaHost struct {
	m *tableMeta
}

func (h tableMetaHost) PrimaryKeyPaths() []string {
	if h.m == nil {
		return nil
	}
	return h.m.primaryKeyPaths()
}

func (h tableMetaHost) Indexes() []IndexMetaView {
	if h.m == nil || len(h.m.Indexes) == 0 {
		return nil
	}
	out := make([]IndexMetaView, len(h.m.Indexes))
	for i, idx := range h.m.Indexes {
		out[i] = IndexMetaView{Name: idx.Name, Paths: idx.Paths, Method: idx.Method, Unique: idx.Unique}
	}
	return out
}

func (h tableMetaHost) HasChecks() bool   { return h.m != nil && len(h.m.Checks) != 0 }
func (h tableMetaHost) HasTriggers() bool { return h.m != nil && len(h.m.Triggers) != 0 }
func (h tableMetaHost) IsColumnar() bool  { return h.m != nil && h.m.Columnar }
func (h tableMetaHost) ReplicatedDigest() [32]byte {
	if h.m == nil {
		return [32]byte{}
	}
	return h.m.replicatedDigest()
}

// migrateFormatOnOpen delegates to the registered ClusterSeam, falling back
// to standalone v1.0 -> v1.1 validation when no seam is registered.
func (c *catalogFile) migrateFormatOnOpen() (int, error) {
	if seam := currentClusterSeam(); seam != nil {
		return seam.MigrateCatalogFormat(c.catalogHost())
	}
	if c == nil {
		return 0, fmt.Errorf("vibedb: nil catalog")
	}
	steps := 0
	switch c.FormatVersion {
	case "", "1.0":
		steps = 1
	case "1.1":
	default:
		return 0, fmt.Errorf("invalid catalog format_version %q", c.FormatVersion)
	}
	if steps > 0 {
		c.ensureObjectMaps()
		if !c.hasReplicatedShardStore() && !c.hasShardStore() {
			c.FormatVersion = "1.1"
		}
	}
	return steps, nil
}

func (c *catalogFile) clusterExtSlot(key string) *json.RawMessage {
	if c == nil {
		return nil
	}
	switch key {
	case clusterExtShardStore:
		return &c.shardStoreRaw
	case clusterExtShardStoreFence:
		return &c.shardStoreFenceRaw
	case clusterExtReplicatedShardStore:
		return &c.replicatedShardStoreRaw
	case clusterExtReplicatedApply:
		return &c.replicatedApplyRaw
	case clusterExtReplicatedChildApply:
		return &c.replicatedChildApplyRaw
	default:
		return nil
	}
}

func (c *catalogFile) clusterExtensionRaw(key string) json.RawMessage {
	if slot := c.clusterExtSlot(key); slot != nil {
		return *slot
	}
	return nil
}

func (c *catalogFile) setClusterExtensionRaw(key string, raw json.RawMessage) {
	if slot := c.clusterExtSlot(key); slot != nil {
		*slot = raw
	}
}

func (c *catalogFile) hasAnyClusterMetadata() bool {
	if c == nil {
		return false
	}
	return len(c.shardStoreRaw) != 0 || len(c.shardStoreFenceRaw) != 0 ||
		len(c.replicatedShardStoreRaw) != 0 || len(c.replicatedApplyRaw) != 0 ||
		len(c.replicatedChildApplyRaw) != 0
}

func (c *catalogFile) hasShardStore() bool {
	return c != nil && len(c.shardStoreRaw) != 0
}

func (c *catalogFile) hasShardStoreFence() bool {
	return c != nil && len(c.shardStoreFenceRaw) != 0
}

func (c *catalogFile) hasReplicatedShardStore() bool {
	return c != nil && len(c.replicatedShardStoreRaw) != 0
}

func (c *catalogFile) hasReplicatedApply() bool {
	return c != nil && len(c.replicatedApplyRaw) != 0
}

// malformedClusterExtSentinel marks an opaque slot that was assigned an
// invalid or unencodable metadata value so fail-closed validators reject it
// instead of silently treating the slot as absent.
var malformedClusterExtSentinel = json.RawMessage(`{invalid}`)

func decodeClusterExt[Wire, Out any](raw json.RawMessage, convert func(Wire) Out) (*Out, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	var decoded Wire
	if err := vibejson.Unmarshal(raw, &decoded); err != nil {
		return nil, err
	}
	v := convert(decoded)
	return &v, nil
}

func decodeClusterExtOrNil[Out any](fn func() (*Out, error)) *Out {
	v, err := fn()
	if err != nil {
		return nil
	}
	return v
}

func encodeClusterExt[In, Wire any](c *catalogFile, slot *json.RawMessage, v *In, valid func(*In) bool, convert func(In) Wire) {
	if c == nil {
		return
	}
	if v == nil {
		*slot = nil
		return
	}
	if valid != nil && !valid(v) {
		*slot = malformedClusterExtSentinel
		return
	}
	encoded := convert(*v)
	raw, err := vibejson.Marshal(&encoded)
	if err != nil {
		*slot = malformedClusterExtSentinel
		return
	}
	*slot = raw
}

// Unexported catalogFile seam accessors backed exclusively by the five opaque
// json.RawMessage extension slots on catalogFile.
func (c *catalogFile) getShardStoreErr() (*ShardStoreIdentity, error) {
	return decodeClusterExt(c.clusterExtensionRaw(clusterExtShardStore), func(d shardStoreIdentityVibe) ShardStoreIdentity { return d.ShardStoreIdentity })
}
func (c *catalogFile) getShardStore() *ShardStoreIdentity {
	return decodeClusterExtOrNil(c.getShardStoreErr)
}
func (c *catalogFile) setShardStore(v *ShardStoreIdentity) {
	encodeClusterExt(c, &c.shardStoreRaw, v, nil, func(s ShardStoreIdentity) shardStoreIdentityVibe {
		return shardStoreIdentityVibe{ShardStoreIdentity: s}
	})
}

func (c *catalogFile) getShardStoreFenceErr() (*ShardStoreFence, error) {
	return decodeClusterExt(c.clusterExtensionRaw(clusterExtShardStoreFence), func(d shardStoreFenceVibe) ShardStoreFence { return d.ShardStoreFence })
}
func (c *catalogFile) getShardStoreFence() *ShardStoreFence {
	return decodeClusterExtOrNil(c.getShardStoreFenceErr)
}
func (c *catalogFile) setShardStoreFence(v *ShardStoreFence) {
	encodeClusterExt(c, &c.shardStoreFenceRaw, v, nil, func(s ShardStoreFence) shardStoreFenceVibe { return shardStoreFenceVibe{ShardStoreFence: s} })
}

func (c *catalogFile) getReplicatedShardStoreErr() (*ReplicatedShardStoreIdentity, error) {
	return decodeClusterExt(c.clusterExtensionRaw(clusterExtReplicatedShardStore), func(d replicatedStoreIdentityVibe) ReplicatedShardStoreIdentity { return d.identity })
}
func (c *catalogFile) getReplicatedShardStore() *ReplicatedShardStoreIdentity {
	return decodeClusterExtOrNil(c.getReplicatedShardStoreErr)
}
func (c *catalogFile) setReplicatedShardStore(v *ReplicatedShardStoreIdentity) {
	encodeClusterExt(c, &c.replicatedShardStoreRaw, v,
		func(s *ReplicatedShardStoreIdentity) bool { return int(s.RelationCount) == len(s.Relations) },
		func(s ReplicatedShardStoreIdentity) replicatedStoreIdentityVibe {
			return replicatedStoreIdentityVibe{identity: s}
		})
}

func (c *catalogFile) decodeReplicatedApply(key string) (*replicatedApplyMeta, error) {
	return decodeClusterExt(c.clusterExtensionRaw(key), func(d replicatedApplyMetaVibe) replicatedApplyMeta { return d.meta })
}
func (c *catalogFile) encodeReplicatedApply(slot *json.RawMessage, v *replicatedApplyMeta) {
	encodeClusterExt(c, slot, v, nil, func(m replicatedApplyMeta) replicatedApplyMetaVibe { return replicatedApplyMetaVibe{meta: m} })
}
func (c *catalogFile) getReplicatedApplyErr() (*replicatedApplyMeta, error) {
	return c.decodeReplicatedApply(clusterExtReplicatedApply)
}
func (c *catalogFile) getReplicatedApply() *replicatedApplyMeta {
	return decodeClusterExtOrNil(c.getReplicatedApplyErr)
}
func (c *catalogFile) setReplicatedApply(v *replicatedApplyMeta) {
	c.encodeReplicatedApply(&c.replicatedApplyRaw, v)
}
func (c *catalogFile) getReplicatedChildApplyErr() (*replicatedApplyMeta, error) {
	return c.decodeReplicatedApply(clusterExtReplicatedChildApply)
}
func (c *catalogFile) getReplicatedChildApply() *replicatedApplyMeta {
	return decodeClusterExtOrNil(c.getReplicatedChildApplyErr)
}
func (c *catalogFile) setReplicatedChildApply(v *replicatedApplyMeta) {
	c.encodeReplicatedApply(&c.replicatedChildApplyRaw, v)
}

// CatalogHost exposes the CatalogHost view of c.
func (c *catalogFile) CatalogHost() CatalogHost { return c.catalogHost() }

// Exported catalogFile extension accessors for clusterdriver staging and validation paths.
func (c *catalogFile) GetShardStore() *ShardStoreIdentity { return c.getShardStore() }
func (c *catalogFile) GetShardStoreErr() (*ShardStoreIdentity, error) {
	return c.getShardStoreErr()
}
func (c *catalogFile) SetShardStore(v *ShardStoreIdentity) { c.setShardStore(v) }
func (c *catalogFile) HasShardStoreFence() bool            { return c.hasShardStoreFence() }
func (c *catalogFile) GetShardStoreFence() *ShardStoreFence {
	return c.getShardStoreFence()
}
func (c *catalogFile) SetShardStoreFence(v *ShardStoreFence) { c.setShardStoreFence(v) }
func (c *catalogFile) GetReplicatedShardStore() *ReplicatedShardStoreIdentity {
	return c.getReplicatedShardStore()
}
func (c *catalogFile) GetReplicatedShardStoreErr() (*ReplicatedShardStoreIdentity, error) {
	return c.getReplicatedShardStoreErr()
}
func (c *catalogFile) SetReplicatedShardStore(v *ReplicatedShardStoreIdentity) {
	c.setReplicatedShardStore(v)
}
func (c *catalogFile) HasReplicatedApply() bool { return c.hasReplicatedApply() }
func (c *catalogFile) GetReplicatedApply() *replicatedApplyMeta {
	return c.getReplicatedApply()
}
func (c *catalogFile) GetReplicatedApplyErr() (*replicatedApplyMeta, error) {
	return c.getReplicatedApplyErr()
}
func (c *catalogFile) SetReplicatedApply(v *replicatedApplyMeta) { c.setReplicatedApply(v) }
func (c *catalogFile) GetReplicatedChildApply() *replicatedApplyMeta {
	return c.getReplicatedChildApply()
}
func (c *catalogFile) GetReplicatedChildApplyErr() (*replicatedApplyMeta, error) {
	return c.getReplicatedChildApplyErr()
}
func (c *catalogFile) SetReplicatedChildApply(v *replicatedApplyMeta) {
	c.setReplicatedChildApply(v)
}
