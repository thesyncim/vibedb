package vitessroute

// Frozen mapping revisions for this compatibility profile. A mapper version is
// placement identity; it must not change without a regenerated differential
// proof against a newly pinned upstream release.
const (
	// XXHashMapperVersion is the frozen revision of the xxhash mapping.
	XXHashMapperVersion MapperVersion = 1
	// MultiColMapperVersion is the frozen revision of the multicol mapping.
	MultiColMapperVersion MapperVersion = 1
)

// XXHashMapper is a Mapper reproducing the Vitess xxhash Vindex
// over the fixed 8-byte keyspace. It has arity 1 and supports only the full
// single-column key, mapping it to one keyspace point.
type XXHashMapper struct{}

// Compile-time proof that XXHashMapper satisfies the distribution contract.
var _ Mapper = (*XXHashMapper)(nil)

// NewXXHashMapper returns an xxhash mapper.
func NewXXHashMapper() *XXHashMapper { return &XXHashMapper{} }

// Arity reports the single shard-key column of a full xxhash key.
func (*XXHashMapper) Arity() int { return 1 }

// SupportedPrefixes reports that only the full single-column key is mappable.
func (*XXHashMapper) SupportedPrefixes() PrefixSet {
	return NewPrefixSet(1)
}

// Version reports the frozen xxhash mapping revision.
func (*XXHashMapper) Version() MapperVersion { return XXHashMapperVersion }

// Admits reports whether values form an acceptable prefix of length prefixLen.
// It returns ErrIncompleteShardKey on a length mismatch, a *MapperError
// (matching ErrUnsupportedMapper) for any length other than one, and a
// *ShardValueError (matching ErrInvalidShardValue) for a value the upstream
// input serialization rejects.
func (*XXHashMapper) Admits(prefixLen int, values []Scalar) error {
	if len(values) != prefixLen {
		return ErrIncompleteShardKey
	}
	if prefixLen != 1 {
		return &MapperError{Reason: "xxhash mapper supports only a single-column full key"}
	}
	return validateVindexScalar(values[0])
}

// MapPrefix maps the full single-column key to its keyspace point. It validates
// the prefix itself, so it is safe to call without a preceding Admits.
func (*XXHashMapper) MapPrefix(values []Scalar) (DestinationSet, error) {
	if len(values) != 1 {
		if len(values) < 1 {
			return DestinationSet{}, ErrIncompleteShardKey
		}
		return DestinationSet{}, &MapperError{Reason: "xxhash mapper supports only a single-column full key"}
	}
	p, err := xxhashPoint(values[0])
	if err != nil {
		return DestinationSet{}, err
	}
	return DestinationSet{Points: []KeyspacePoint{p}}, nil
}

// MultiColMapper is a Mapper reproducing the Vitess multicol Vindex
// over the fixed 8-byte keyspace with xxhash sub-vindexes. Its arity is the
// configured column count; it supports every leading prefix length 1..arity. A
// full key maps to one point; a shorter leading prefix maps to a keyspace range.
type MultiColMapper struct {
	columnBytes [KeyspaceWidth]uint8
	arity       uint8
	prefixes    PrefixSet
}

// Compile-time proof that MultiColMapper satisfies the distribution contract.
var _ Mapper = (*MultiColMapper)(nil)

// NewMultiColMapper builds a multicol mapper over the given per-column byte
// widths, one xxhash sub-vindex per column. The widths must number between one
// and eight and total exactly the 8-byte keyspace width with every column
// between one and eight bytes; otherwise it returns a *ConfigError (matching
// ErrUnsupportedVSchema). The slice is copied and never retained.
func NewMultiColMapper(columnBytes []int) (*MultiColMapper, error) {
	if len(columnBytes) < 1 || len(columnBytes) > KeyspaceWidth {
		return nil, &ConfigError{Reason: "multicol requires between 1 and 8 columns"}
	}
	var widths [KeyspaceWidth]uint8
	var lengths [KeyspaceWidth]int
	total := 0
	for i, w := range columnBytes {
		if w < 1 || w > KeyspaceWidth {
			return nil, &ConfigError{Reason: "each multicol column must be between 1 and 8 bytes"}
		}
		widths[i] = uint8(w)
		lengths[i] = i + 1
		total += w
	}
	if total != KeyspaceWidth {
		return nil, &ConfigError{Reason: "multicol column_bytes must total exactly 8 bytes"}
	}
	return &MultiColMapper{
		columnBytes: widths,
		arity:       uint8(len(columnBytes)),
		prefixes:    NewPrefixSet(lengths[:len(columnBytes)]...),
	}, nil
}

// Arity reports the configured multicol column count.
func (m *MultiColMapper) Arity() int { return int(m.arity) }

// SupportedPrefixes reports the supported leading prefix lengths, 1..Arity.
func (m *MultiColMapper) SupportedPrefixes() PrefixSet { return m.prefixes }

// Version reports the frozen multicol mapping revision.
func (*MultiColMapper) Version() MapperVersion { return MultiColMapperVersion }

// Admits reports whether values form an acceptable leading prefix of length
// prefixLen. It returns ErrIncompleteShardKey on a length mismatch, a
// *MapperError (matching ErrUnsupportedMapper) for an unsupported length, and a
// *ShardValueError (matching ErrInvalidShardValue) for a rejected value.
func (m *MultiColMapper) Admits(prefixLen int, values []Scalar) error {
	if len(values) != prefixLen {
		return ErrIncompleteShardKey
	}
	if !m.prefixes.Contains(prefixLen) {
		return &MapperError{Reason: "unsupported prefix length"}
	}
	for i := range values {
		if err := validateVindexScalar(values[i]); err != nil {
			return err
		}
	}
	return nil
}

// MapPrefix maps a supported leading prefix to its destinations: a full key to
// one point, a shorter leading prefix to a range. It validates the prefix
// itself, so it is safe to call without a preceding Admits.
func (m *MultiColMapper) MapPrefix(values []Scalar) (DestinationSet, error) {
	if len(values) < 1 {
		return DestinationSet{}, ErrIncompleteShardKey
	}
	if !m.prefixes.Contains(len(values)) {
		return DestinationSet{}, &MapperError{Reason: "unsupported prefix length"}
	}
	return mapMultiCol(m.columnBytes[:m.arity], values)
}
