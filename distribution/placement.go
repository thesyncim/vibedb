package distribution

import (
	"strconv"
	"strings"

	"github.com/thesyncim/vibedb/internal/bytemap"
)

// DistributionSpec is the immutable identity of a logical keyspace: its name,
// the shard-key column count (arity), and the frozen mapper revision routing it.
type DistributionSpec struct {
	Name          DistributionName
	Arity         int
	MapperVersion MapperVersion
	// BucketBits is the high-bit width of the virtual bucket space. Zero selects
	// DefaultVirtualBucketBits; an explicit value is immutable placement identity.
	BucketBits uint8
}

// EffectiveBucketBits returns the virtual-bucket width used by the mapper.
func (s DistributionSpec) EffectiveBucketBits() uint8 {
	if s.BucketBits == 0 {
		return DefaultVirtualBucketBits
	}
	return s.BucketBits
}

// TablePlacement binds a table to a distribution over an ordered shard-key
// column list. Columns are canonical JSON-pointer spellings ("/tenant_id") in
// significant order, matching the driver's column identity.
type TablePlacement struct {
	Table        string
	Distribution DistributionName
	Columns      []string
	// TenantPath marks a tenant-scoped table. It must be one placement column,
	// but never the only column: tenant identity cannot be the physical shard key.
	TenantPath string
	// AffinityGroup explicitly names tables intended to share placement tuples
	// for colocated joins and transactions. Empty retains the distribution-wide
	// legacy colocation contract.
	AffinityGroup string
	// Colocated marks a hidden global-index relation that shares a distribution
	// (and shard boundaries) with its base table while hashing its own 1..8
	// indexed columns independent of the base distribution's arity.
	Colocated bool
}

// ClusterConfig is the static placement metadata a local cluster facade
// consumes: the distributions it routes, the tables placed on them, and one
// immutable manifest per distribution. It is pure data with no catalog
// persistence, validated by Validate.
type ClusterConfig struct {
	Distributions []DistributionSpec
	Placements    []TablePlacement
	Manifests     []*Manifest
}

// Validate reports the first way the configuration is internally inconsistent as
// a *PlacementError (matching ErrInvalidPlacement): a distribution has an empty
// or duplicate name or an arity outside 1..KeyspaceWidth; a table placement is
// empty, duplicated, references an unknown distribution, or lists a column count
// that disagrees with the distribution's arity, or has an empty or repeated
// column; a manifest routes an unknown distribution, more than one manifest
// routes the same distribution, or a distribution has no manifest. It is pure
// metadata validation and does not check the unique-key locality invariant,
// which needs the catalog.
func (c ClusterConfig) Validate() error {
	const smallLimit = 16
	useSpecs := len(c.Distributions) > smallLimit
	var specsIdx bytemap.Table[uint32]
	if useSpecs {
		specsIdx.Reserve(len(c.Distributions))
	}
	lookupSpec := func(name DistributionName) (DistributionSpec, int, bool) {
		if useSpecs {
			if idx, ok := specsIdx.GetString(string(name)); ok {
				return c.Distributions[idx], int(idx), true
			}
			return DistributionSpec{}, -1, false
		}
		for i := range c.Distributions {
			if c.Distributions[i].Name == name {
				return c.Distributions[i], i, true
			}
		}
		return DistributionSpec{}, -1, false
	}
	for i, spec := range c.Distributions {
		if spec.Name == "" {
			return &PlacementError{Reason: "distribution has an empty name"}
		}
		if useSpecs {
			if specsIdx.HasString(string(spec.Name)) {
				return &PlacementError{Reason: "duplicate distribution " + string(spec.Name)}
			}
		} else {
			for j := 0; j < i; j++ {
				if c.Distributions[j].Name == spec.Name {
					return &PlacementError{Reason: "duplicate distribution " + string(spec.Name)}
				}
			}
		}
		if spec.Arity < 1 || spec.Arity > KeyspaceWidth {
			return &PlacementError{Reason: "distribution " + string(spec.Name) + " has arity " + strconv.Itoa(spec.Arity) + " outside 1.." + strconv.Itoa(KeyspaceWidth)}
		}
		if bits := spec.BucketBits; bits != 0 && !ValidVirtualBucketBits(bits) {
			return &PlacementError{Reason: "distribution " + string(spec.Name) + " has virtual bucket bits " + strconv.Itoa(int(bits)) + " outside " + strconv.Itoa(int(MinVirtualBucketBits)) + ".." + strconv.Itoa(int(MaxVirtualBucketBits))}
		}
		if useSpecs {
			specsIdx.PutString(string(spec.Name), uint32(i))
		}
	}

	useManifests := len(c.Manifests) > smallLimit
	var manifestsSet bytemap.Set
	if useManifests {
		manifestsSet.Reserve(len(c.Manifests))
	}
	for i, m := range c.Manifests {
		if m == nil {
			return &PlacementError{Reason: "manifest is nil"}
		}
		d := m.Distribution()
		spec, _, ok := lookupSpec(d)
		if !ok {
			return &PlacementError{Reason: "manifest routes unknown distribution " + string(d)}
		}
		if useManifests {
			if manifestsSet.HasString(string(d)) {
				return &PlacementError{Reason: "more than one manifest for distribution " + string(d)}
			}
		} else {
			for j := 0; j < i; j++ {
				if c.Manifests[j].Distribution() == d {
					return &PlacementError{Reason: "more than one manifest for distribution " + string(d)}
				}
			}
		}
		// Explicit bucket metadata requires physical ownership boundaries to be
		// whole-bucket boundaries. Zero-valued metadata remains loadable while
		// being interpreted by the mapper with the current default.
		if spec.BucketBits != 0 {
			for j := 0; j < m.ShardCount(); j++ {
				shard, _ := m.ShardMetadataAt(j)
				if !VirtualBucketBoundary(shard.Range.Start, spec.BucketBits) {
					return &PlacementError{Reason: "distribution " + string(d) + " shard " + string(shard.ID) + " starts inside a virtual bucket"}
				}
				if !shard.Range.End.Max && !VirtualBucketBoundary(shard.Range.End.Point, spec.BucketBits) {
					return &PlacementError{Reason: "distribution " + string(d) + " shard " + string(shard.ID) + " ends inside a virtual bucket"}
				}
			}
		}
		if useManifests {
			manifestsSet.AddString(string(d))
		}
	}
	for _, spec := range c.Distributions {
		found := false
		if useManifests {
			found = manifestsSet.HasString(string(spec.Name))
		} else {
			for i := range c.Manifests {
				if c.Manifests[i].Distribution() == spec.Name {
					found = true
					break
				}
			}
		}
		if !found {
			return &PlacementError{Reason: "distribution " + string(spec.Name) + " has no manifest"}
		}
	}

	useTables := len(c.Placements) > smallLimit
	var tablesSet bytemap.Set
	if useTables {
		tablesSet.Reserve(len(c.Placements))
	}
	type affinityIdentity struct {
		distIdx       int32
		tenantOrdinal int32
	}
	type affinityEntry struct {
		group    string
		identity affinityIdentity
	}
	var inlineAffinity [8]affinityEntry
	inlineAffinityN := 0
	var affinityIdx bytemap.Table[uint32]
	var affinityVals []affinityIdentity
	useAffinity := false
	for i, p := range c.Placements {
		if p.Table == "" {
			return &PlacementError{Reason: "table placement has an empty table name"}
		}
		if useTables {
			if !tablesSet.AddString(p.Table) {
				return &PlacementError{Reason: "more than one placement for table " + p.Table}
			}
		} else {
			for j := 0; j < i; j++ {
				if c.Placements[j].Table == p.Table {
					return &PlacementError{Reason: "more than one placement for table " + p.Table}
				}
			}
		}
		spec, specIdx, ok := lookupSpec(p.Distribution)
		if !ok {
			return &PlacementError{Reason: "table " + p.Table + " references unknown distribution " + string(p.Distribution)}
		}
		if p.Colocated {
			if len(p.Columns) < 1 || len(p.Columns) > KeyspaceWidth {
				return &PlacementError{Reason: "colocated table " + p.Table + " has " + strconv.Itoa(len(p.Columns)) + " shard-key columns outside 1.." + strconv.Itoa(KeyspaceWidth)}
			}
		} else if len(p.Columns) != spec.Arity {
			return &PlacementError{Reason: "table " + p.Table + " has " + strconv.Itoa(len(p.Columns)) + " shard-key columns but distribution " + string(spec.Name) + " has arity " + strconv.Itoa(spec.Arity)}
		}
		tenantOrdinal := -1
		for ordinal, col := range p.Columns {
			if col == "" {
				return &PlacementError{Reason: "table " + p.Table + " has an empty shard-key column"}
			}
			for j := 0; j < ordinal; j++ {
				if p.Columns[j] == col {
					return &PlacementError{Reason: "table " + p.Table + " repeats shard-key column " + col}
				}
			}
			if col == p.TenantPath {
				tenantOrdinal = ordinal
			}
		}
		if p.TenantPath != "" {
			if tenantOrdinal < 0 {
				return &PlacementError{Reason: "table " + p.Table + " tenant path is not part of its placement tuple"}
			}
			if len(p.Columns) < 2 {
				return &PlacementError{Reason: "table " + p.Table + " uses tenant identity as its complete physical shard key"}
			}
		}
		if p.AffinityGroup != "" {
			if len(p.AffinityGroup) > 128 || strings.TrimSpace(p.AffinityGroup) != p.AffinityGroup || strings.IndexByte(p.AffinityGroup, 0) >= 0 {
				return &PlacementError{Reason: "table " + p.Table + " has an invalid affinity group"}
			}
			identity := affinityIdentity{distIdx: int32(specIdx), tenantOrdinal: int32(tenantOrdinal)}
			if useAffinity {
				if slot, exists := affinityIdx.GetString(p.AffinityGroup); exists {
					if affinityVals[slot] != identity {
						return &PlacementError{Reason: "affinity group " + p.AffinityGroup + " has inconsistent distribution or tenant ordinal"}
					}
				} else {
					affinityIdx.PutString(p.AffinityGroup, uint32(len(affinityVals)))
					affinityVals = append(affinityVals, identity)
				}
			} else {
				matched := false
				for j := 0; j < inlineAffinityN; j++ {
					if inlineAffinity[j].group == p.AffinityGroup {
						if inlineAffinity[j].identity != identity {
							return &PlacementError{Reason: "affinity group " + p.AffinityGroup + " has inconsistent distribution or tenant ordinal"}
						}
						matched = true
						break
					}
				}
				if !matched {
					if inlineAffinityN < len(inlineAffinity) {
						inlineAffinity[inlineAffinityN] = affinityEntry{group: p.AffinityGroup, identity: identity}
						inlineAffinityN++
					} else {
						useAffinity = true
						affinityIdx.Reserve(len(inlineAffinity) * 2)
						affinityVals = make([]affinityIdentity, 0, len(inlineAffinity)*2)
						for j := 0; j < inlineAffinityN; j++ {
							affinityIdx.PutString(inlineAffinity[j].group, uint32(len(affinityVals)))
							affinityVals = append(affinityVals, inlineAffinity[j].identity)
						}
						affinityIdx.PutString(p.AffinityGroup, uint32(len(affinityVals)))
						affinityVals = append(affinityVals, identity)
					}
				}
			}
		}
	}
	return nil
}

// Spec returns the distribution spec named name and reports whether it exists.
func (c ClusterConfig) Spec(name DistributionName) (DistributionSpec, bool) {
	for _, spec := range c.Distributions {
		if spec.Name == name {
			return spec, true
		}
	}
	return DistributionSpec{}, false
}

// Placement returns the placement for table and reports whether it exists.
func (c ClusterConfig) Placement(table string) (TablePlacement, bool) {
	for _, p := range c.Placements {
		if p.Table == table {
			return p, true
		}
	}
	return TablePlacement{}, false
}

// Manifest returns the manifest routing distribution name and reports whether it
// exists.
func (c ClusterConfig) Manifest(name DistributionName) (*Manifest, bool) {
	for _, m := range c.Manifests {
		if m.Distribution() == name {
			return m, true
		}
	}
	return nil, false
}
