package replapply

import (
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"strings"
	"unicode/utf8"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson"
)

const (
	maxCanonicalJSONStringExpansion = 6
	maxShardStoreIdentityJSONBytes  = 2*(maxCanonicalJSONStringExpansion*MaxCatalogTableNameBytes+2) + 256
	maxShardStoreFenceJSONBytes     = 256
)

// ShardStoreBinding is the topology-owned part of one local shard store's
// immutable identity.
type ShardStoreBinding struct {
	Distribution         distribution.DistributionName
	Shard                distribution.ShardID
	AllocationGeneration distribution.ShardAllocationGeneration
}

// ShardStoreIdentity is the write-once identity persisted in a shard SQL catalog.
type ShardStoreIdentity struct {
	Distribution         distribution.DistributionName
	Shard                distribution.ShardID
	AllocationGeneration distribution.ShardAllocationGeneration
	LogID                [16]byte
}

// ShardStoreFence is the durable local serving high-water for one immutable
// ShardStoreIdentity.
type ShardStoreFence struct {
	OwnershipEpoch distribution.OwnershipEpoch `json:"ownership_epoch"`
	RoutingVersion distribution.RoutingVersion `json:"routing_version"`
}

// Binding returns the topology-owned coordinates of identity.
func (i ShardStoreIdentity) Binding() ShardStoreBinding {
	return ShardStoreBinding{
		Distribution:         i.Distribution,
		Shard:                i.Shard,
		AllocationGeneration: i.AllocationGeneration,
	}
}

// ShardStoreError retains structured expected and durable identities while
// supporting errors.Is through Err.
type ShardStoreError struct {
	Op       string
	Path     string
	Expected ShardStoreBinding
	Actual   ShardStoreIdentity
	Err      error
}

func (e *ShardStoreError) Error() string {
	if e == nil {
		return "vibedb: shard store error"
	}
	prefix := "vibedb: shard store"
	if e.Op != "" {
		prefix += " " + e.Op
	}
	if e.Path != "" {
		prefix += " " + e.Path
	}
	if e.Err != nil && e.Err.Error() == "vibedb: SQL catalog is not initialized as a shard store" {
		return prefix + ": " + e.Err.Error()
	}
	return fmt.Sprintf(
		"%s: expected distribution=%q shard=%q allocation-generation=%d; "+
			"catalog has distribution=%q shard=%q allocation-generation=%d log-id=%x: %v",
		prefix,
		e.Expected.Distribution, e.Expected.Shard, e.Expected.AllocationGeneration,
		e.Actual.Distribution, e.Actual.Shard, e.Actual.AllocationGeneration,
		e.Actual.LogID, e.Err,
	)
}

// Unwrap exposes the underlying sentinel error.
func (e *ShardStoreError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Err
}

// ShardStoreFenceError reports a zero or regressed local serving coordinate.
type ShardStoreFenceError struct {
	Op        string
	Path      string
	Requested ShardStoreFence
	Durable   ShardStoreFence
	Err       error
}

func (e *ShardStoreFenceError) Error() string {
	if e == nil {
		return "vibedb: shard store serving fence error"
	}
	prefix := "vibedb: shard store serving fence"
	if e.Op != "" {
		prefix += " " + e.Op
	}
	if e.Path != "" {
		prefix += " " + e.Path
	}
	return fmt.Sprintf(
		"%s: requested ownership-epoch=%d routing-version=%d; "+
			"durable high-water ownership-epoch=%d routing-version=%d: %v",
		prefix,
		e.Requested.OwnershipEpoch, e.Requested.RoutingVersion,
		e.Durable.OwnershipEpoch, e.Durable.RoutingVersion,
		e.Err,
	)
}

// Unwrap exposes the typed distribution coordinate error.
func (e *ShardStoreFenceError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Err
}

// ValidateShardStoreBinding checks that binding coordinates are valid.
func ValidateShardStoreBinding(binding ShardStoreBinding) error {
	if binding.Distribution == "" || binding.Shard == "" || binding.AllocationGeneration == 0 {
		return fmt.Errorf(
			"vibedb: shard store binding requires a non-empty distribution and shard with a nonzero allocation generation",
		)
	}
	if !utf8.ValidString(string(binding.Distribution)) ||
		!utf8.ValidString(string(binding.Shard)) {
		return errors.New("vibedb: shard store binding names must be valid UTF-8")
	}
	if len(binding.Distribution) > MaxCatalogTableNameBytes ||
		len(binding.Shard) > MaxCatalogTableNameBytes {
		return fmt.Errorf(
			"vibedb: shard store binding names exceed the %d-byte catalog limit",
			MaxCatalogTableNameBytes,
		)
	}
	return nil
}

// ValidateShardStoreIdentity validates binding and non-zero LogID.
func ValidateShardStoreIdentity(identity ShardStoreIdentity) error {
	if err := ValidateShardStoreBinding(identity.Binding()); err != nil {
		return err
	}
	if identity.LogID == ([16]byte{}) {
		return errors.New("vibedb: shard store identity has a zero log id")
	}
	return nil
}

// ValidateShardStoreFence validates non-zero fence coordinates.
func ValidateShardStoreFence(fence ShardStoreFence) error {
	if fence.OwnershipEpoch == 0 {
		return &ShardStoreFenceError{
			Op: "validate", Requested: fence,
			Err: distribution.ErrOwnershipEpoch,
		}
	}
	if fence.RoutingVersion == 0 {
		return &ShardStoreFenceError{
			Op: "validate", Requested: fence,
			Err: distribution.ErrRoutingVersion,
		}
	}
	return nil
}

// OwnedShardStoreBinding returns a copy of binding with cloned strings.
func OwnedShardStoreBinding(binding ShardStoreBinding) ShardStoreBinding {
	return ShardStoreBinding{
		Distribution:         distribution.DistributionName(strings.Clone(string(binding.Distribution))),
		Shard:                distribution.ShardID(strings.Clone(string(binding.Shard))),
		AllocationGeneration: binding.AllocationGeneration,
	}
}

// RandomShardStoreIdentity mints a new ShardStoreIdentity with a crypto/rand LogID.
func RandomShardStoreIdentity(binding ShardStoreBinding) (ShardStoreIdentity, error) {
	binding = OwnedShardStoreBinding(binding)
	identity := ShardStoreIdentity{
		Distribution:         binding.Distribution,
		Shard:                binding.Shard,
		AllocationGeneration: binding.AllocationGeneration,
	}
	for identity.LogID == ([16]byte{}) {
		if _, err := io.ReadFull(rand.Reader, identity.LogID[:]); err != nil {
			return ShardStoreIdentity{}, fmt.Errorf("vibedb: generate shard store log id: %w", err)
		}
	}
	return identity, nil
}

// ClaimShardStoreServing durably advances the store's local serving high-water
// and installs the sole live in-process serving claim via host.
func ClaimShardStoreServing(
	host ShardStoreHost,
	expected ShardStoreBinding,
	fence ShardStoreFence,
	persist func() (bool, error),
) error {
	if err := ValidateShardStoreBinding(expected); err != nil {
		return err
	}
	if err := ValidateShardStoreFence(fence); err != nil {
		return err
	}
	expected = OwnedShardStoreBinding(expected)
	errs := host.Errors()
	if ok, err := host.ConnectorReady(); !ok {
		return err
	}
	host.Lock()
	defer host.Unlock()
	if host.Closed() {
		return errs.DatabaseClosed
	}
	if host.HasReplicatedShardStore() {
		return fmt.Errorf(
			"vibedb: claim local shard serving for replicated root %s: %w",
			host.Path(), errs.DirectWriteFenced,
		)
	}
	shardStore, ok := host.ShardStore()
	if !ok || shardStore == nil {
		return &ShardStoreError{
			Op: "claim serving", Path: host.Path(), Expected: expected,
			Err: errs.ShardStoreUnbound,
		}
	}
	identity := *shardStore
	if identity.Binding() != expected {
		return &ShardStoreError{
			Op: "claim serving", Path: host.Path(), Expected: expected,
			Actual: identity, Err: errs.ShardStoreIdentityMismatch,
		}
	}
	durableFence, _ := host.ShardStoreFence()
	if fence.OwnershipEpoch < durableFence.OwnershipEpoch {
		return &ShardStoreFenceError{
			Op: "claim", Path: host.Path(), Requested: fence, Durable: durableFence,
			Err: distribution.ErrOwnershipEpoch,
		}
	}
	if fence.RoutingVersion < durableFence.RoutingVersion {
		return &ShardStoreFenceError{
			Op: "claim", Path: host.Path(), Requested: fence, Durable: durableFence,
			Err: distribution.ErrRoutingVersion,
		}
	}
	if host.HasServingClaim() {
		return fmt.Errorf(
			"vibedb: claim shard store serving for %s: %w",
			host.Path(), errs.ShardStoreServingClaimed,
		)
	}
	if err := host.SettleCatalogLocked(); err != nil {
		return fmt.Errorf("vibedb: settle shard store serving fence: %w", err)
	}
	if fence != durableFence {
		previousFence, hadPrevious := host.ShardStoreFence()
		previousPending := host.CatalogWritePending()
		claimedFence := fence
		host.SetShardStoreFence(&claimedFence)
		host.SetCatalogWritePending(true)
		published, err := host.PersistCatalogLocked(persist)
		if err == nil && !published {
			err = errors.New("catalog persistence returned without publication")
		}
		if err != nil {
			if !published && !errors.Is(err, durable.ErrCommitOutcomeUnknown) {
				if hadPrevious {
					prev := previousFence
					host.SetShardStoreFence(&prev)
				} else {
					host.SetShardStoreFence(nil)
				}
				host.SetCatalogWritePending(previousPending)
			} else if !published {
				host.SetCatalogWritePending(true)
			}
			return fmt.Errorf("vibedb: publish shard store serving fence: %w", err)
		}
	}
	host.InstallServingClaim(identity, fence)
	return nil
}

type shardStoreIdentityVibe ShardStoreIdentity
type shardStoreFenceVibe ShardStoreFence

var (
	shardStoreIdentityFields = vibejson.MakeFieldSet("distribution", "shard", "allocation_generation", "log_id")
	shardStoreFenceFields    = vibejson.MakeFieldSet("ownership_epoch", "routing_version")
)

func (i *shardStoreIdentityVibe) MarshalVibeJSON(w vibejson.TrustedAppender) vibejson.TrustedAppender {
	v := ShardStoreIdentity(*i)
	w = w.RawUnchecked(`{"distribution":`).String(string(v.Distribution)).RawUnchecked(`,"shard":`).String(string(v.Shard)).RawUnchecked(`,"allocation_generation":`).Uint(uint64(v.AllocationGeneration)).RawUnchecked(`,"log_id":`)
	w = AppendHexString(w, v.LogID[:])
	return w.RawByteUnchecked('}')
}

func (i *shardStoreIdentityVibe) UnmarshalVibeJSON(c vibejson.DecodeCursor) (vibejson.DecodeCursor, error) {
	if err := c.BeginObject("shard store identity"); err != nil {
		return c, errors.New("vibedb: SQL catalog shard store identity must be a JSON object")
	}
	var decoded ShardStoreIdentity
	var seen uint64
	for first := true; ; first = false {
		name, ok, err := c.NextField(first)
		if err != nil {
			return c, err
		}
		if !ok {
			break
		}
		index, known := shardStoreIdentityFields.Lookup(name, true)
		if !known {
			return c, fmt.Errorf("vibedb: shard store identity contains unknown member %q", name)
		}
		if err := MarkCatalogField(&seen, index, "shard store identity", name); err != nil {
			return c, err
		}
		switch index {
		case 0:
			var s string
			err = c.String(&s)
			decoded.Distribution = distribution.DistributionName(strings.Clone(s))
		case 1:
			var s string
			err = c.String(&s)
			decoded.Shard = distribution.ShardID(strings.Clone(s))
		case 2:
			err = c.Uint(&decoded.AllocationGeneration)
		case 3:
			err = DecodeLowerHex(&c, decoded.LogID[:],
				"vibedb: shard store log id must contain exactly 128 bits of lowercase hexadecimal",
				"vibedb: shard store log id",
			)
		}
		if err != nil {
			return c, err
		}
	}
	for index, name := range [...]string{"distribution", "shard", "allocation_generation", "log_id"} {
		if seen&(uint64(1)<<index) == 0 {
			return c, fmt.Errorf("vibedb: shard store identity is missing member %q", name)
		}
	}
	if err := ValidateShardStoreIdentity(decoded); err != nil {
		return c, err
	}
	*i = shardStoreIdentityVibe(decoded)
	return c, nil
}

func (f *shardStoreFenceVibe) MarshalVibeJSON(w vibejson.TrustedAppender) vibejson.TrustedAppender {
	v := ShardStoreFence(*f)
	w = w.RawUnchecked(`{"ownership_epoch":`).Uint(uint64(v.OwnershipEpoch))
	w = w.RawUnchecked(`,"routing_version":`).Uint(uint64(v.RoutingVersion))
	return w.RawByteUnchecked('}')
}

func (f *shardStoreFenceVibe) UnmarshalVibeJSON(c vibejson.DecodeCursor) (vibejson.DecodeCursor, error) {
	if err := c.BeginObject("shard store fence"); err != nil {
		return c, errors.New("vibedb: SQL catalog shard store fence must be a JSON object")
	}
	var decoded ShardStoreFence
	var seen uint64
	for first := true; ; first = false {
		name, ok, err := c.NextField(first)
		if err != nil {
			return c, err
		}
		if !ok {
			break
		}
		index, known := shardStoreFenceFields.Lookup(name, true)
		if !known {
			return c, fmt.Errorf("vibedb: shard store fence contains unknown member %q", name)
		}
		if err := MarkCatalogField(&seen, index, "shard store fence", name); err != nil {
			return c, err
		}
		switch index {
		case 0:
			err = c.Uint(&decoded.OwnershipEpoch)
		case 1:
			err = c.Uint(&decoded.RoutingVersion)
		}
		if err != nil {
			return c, err
		}
	}
	for index, name := range [...]string{"ownership_epoch", "routing_version"} {
		if seen&(uint64(1)<<index) == 0 {
			return c, fmt.Errorf("vibedb: shard store fence is missing member %q", name)
		}
	}
	if err := ValidateShardStoreFence(decoded); err != nil {
		return c, err
	}
	*f = shardStoreFenceVibe(decoded)
	return c, nil
}

// MarshalJSON encodes ShardStoreIdentity in strict canonical catalog grammar.
func (i ShardStoreIdentity) MarshalJSON() ([]byte, error) {
	if err := ValidateShardStoreIdentity(i); err != nil {
		return nil, err
	}
	encoded := shardStoreIdentityVibe(i)
	return vibejson.Marshal(&encoded)
}

// UnmarshalJSON decodes ShardStoreIdentity in strict canonical catalog grammar.
func (i *ShardStoreIdentity) UnmarshalJSON(data []byte) error {
	if len(data) > maxShardStoreIdentityJSONBytes {
		return errors.New("vibedb: shard store identity exceeds its byte bound")
	}
	var decoded shardStoreIdentityVibe
	if err := vibejson.Unmarshal(data, &decoded); err != nil {
		return err
	}
	*i = ShardStoreIdentity(decoded)
	return nil
}

// MarshalJSON encodes ShardStoreFence in strict canonical catalog grammar.
func (f ShardStoreFence) MarshalJSON() ([]byte, error) {
	if err := ValidateShardStoreFence(f); err != nil {
		return nil, err
	}
	encoded := shardStoreFenceVibe(f)
	return vibejson.Marshal(&encoded)
}

// UnmarshalJSON decodes ShardStoreFence in strict canonical catalog grammar.
func (f *ShardStoreFence) UnmarshalJSON(data []byte) error {
	if len(data) > maxShardStoreFenceJSONBytes {
		return errors.New("vibedb: shard store fence exceeds its byte bound")
	}
	var decoded shardStoreFenceVibe
	if err := vibejson.Unmarshal(data, &decoded); err != nil {
		return err
	}
	*f = ShardStoreFence(decoded)
	return nil
}
