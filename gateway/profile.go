package gateway

import (
	"time"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/shardservice"
)

const (
	// DefaultReadStaleness is the staleness bound a ReadStale profile carries
	// when it names none.
	DefaultReadStaleness = 3 * time.Second
	// MinReadStaleness is the smallest ReadStale bound a follower is expected
	// to serve: an active group's replicated closure runs about one
	// replication round and apply behind its leader's clock, and the leader's
	// clock may run up to the maximum offset ahead of this gateway's. A
	// smaller bound would almost always fall back to the leader.
	MinReadStaleness = raftservice.ClosedTimestampApplyAllowance + hlc.DefaultMaxOffset
)

// ErrReadStaleness reports a ReadStale profile whose staleness bound is below
// MinReadStaleness, or whose cut cannot be represented.
var ErrReadStaleness = sqlStateError{code: "22023", msg: "gateway: ReadStale staleness is below the servable minimum"}

// The operational profiles that layer a workload class over the core
// distribution.RouteAdmission contract. The router itself carries no workload
// class; a gateway maps each class onto an admission policy and the concurrency,
// deadline, and result caps that bound its fan-out.

// OperationClass names the operational profile a query runs under. It selects an
// admission policy and a set of caps; it never appears on the wire.
type OperationClass uint8

const (
	// ClassInteractive is the default profile: targeted-only routes, bounded
	// concurrency, and tight caps and deadlines. An all-shard scatter is refused.
	ClassInteractive OperationClass = iota
	// ClassBatch permits explicitly bounded scatter with higher concurrency and
	// larger caps.
	ClassBatch
	// ClassAdmin permits explicitly bounded scatter under separate, wider quotas
	// for maintenance work.
	ClassAdmin
)

// String renders the class name for diagnostics.
func (c OperationClass) String() string {
	switch c {
	case ClassInteractive:
		return "Interactive"
	case ClassBatch:
		return "Batch"
	case ClassAdmin:
		return "Admin"
	default:
		return "Invalid"
	}
}

// Profile is the admission policy and the fan-out caps one operational class
// runs under. Every cap is finite: a zero row/byte cap or deadline means the
// gateway applies its own conservative default rather than an unbounded value,
// so a zero-value profile fails closed.
type Profile struct {
	// Policy is the routing admission and limit contract handed to the router.
	Policy distribution.RoutePolicy
	// ReadPolicy is the consistency contract the class's standalone reads
	// carry. ReadStrong (the zero value) serves from the leader; ReadStale
	// serves closed-timestamp follower reads; ReadFollower serves linearizable
	// follower reads through a per-read leader barrier on RF3 routes; a
	// single-copy transport fails it closed (without a barrier floor the
	// request is not encodable, and a single-copy shard refuses the policy).
	// Writes, and every read issued on behalf
	// of a write, use mutationReadPolicy instead.
	ReadPolicy shardservice.ReadPolicy
	// Staleness bounds a ReadStale read: the gateway mints one cut
	// T = now - Staleness shared by every target of the read, and a replica
	// serves its applied state once its closed timestamp has reached T. The
	// result is at least as fresh as T, within Staleness plus the maximum
	// clock offset; it is not a snapshot at T, and the targets of a multi-group
	// read are independent per-group cuts. Zero selects DefaultReadStaleness;
	// a nonzero value below MinReadStaleness is refused. Other policies ignore
	// it.
	Staleness time.Duration

	// MaxConcurrency caps concurrent in-flight shard requests during a scatter.
	MaxConcurrency int

	// MaxAggregateRows and MaxAggregateBytes cap the rows and result bytes the
	// gateway buffers across every shard of one operation. MaxAggregateBytes
	// also caps retained grouped-finalization state and its completed output.
	MaxAggregateRows  uint64
	MaxAggregateBytes uint64
	// WorkMemBytes and TempFileLimitBytes carry the session's work_mem and
	// temp_file_limit to shard cursors: zero selects the shard default, -1
	// lifts the bound.
	WorkMemBytes       int64
	TempFileLimitBytes int64

	// MaxWorkerAggregateBytes caps grouped state on each reducer worker. It is
	// independent of the coordinator output cap; zero inherits MaxAggregateBytes.
	MaxWorkerAggregateBytes uint64

	// PerShardRows and PerShardBytes are pushed to each shard as its MaxRows and
	// MaxResultBytes, bounding the work one shard performs.
	PerShardRows  uint64
	PerShardBytes uint64

	// MaxTransactionMutations and MaxTransactionBytes independently bound one
	// atomic write before any target is staged. Bytes count the exact
	// canonical mutation batches retained across targets; mutations count
	// their statements. MaxConcurrency remains the in-flight target bound.
	MaxTransactionMutations uint64
	MaxTransactionBytes     uint64

	// GlobalDeadline bounds the whole operation; PerShardDeadline bounds one shard
	// request and is also carried as the shard's execution budget.
	GlobalDeadline   time.Duration
	PerShardDeadline time.Duration
}

// leaseBound is how long shard state that outlives a lost gateway may live:
// a read fence or an exchange mailbox. It is the operation deadline, but
// never more than the default one, so a statement without a deadline cannot
// leave state behind for longer.
func (p Profile) leaseBound() time.Duration {
	if p.GlobalDeadline <= 0 || p.GlobalDeadline > defaultGlobalDeadline {
		return defaultGlobalDeadline
	}
	return p.GlobalDeadline
}

// mutationReadPolicy is the policy carried by writes and by the reads a write
// issues internally (index maintenance, recovery, backfill). ReadFollower is a
// standalone-read contract only: a write and its reads always go to the
// leader, so it is carried there as ReadStrong. Every other policy is
// unchanged.
func (p Profile) mutationReadPolicy() shardservice.ReadPolicy {
	if p.ReadPolicy == shardservice.ReadFollower {
		return shardservice.ReadStrong
	}
	return p.ReadPolicy
}

// Conservative fan-out defaults. They are bounded, never unlimited, so an
// unset cap fails closed rather than admitting an unbounded read.
const (
	defaultMaxConcurrency       = 8
	defaultMaxAggregateRows     = 1 << 20
	defaultMaxAggregateBytes    = 256 << 20
	defaultPerShardRows         = 1 << 20
	defaultPerShardBytes        = 128 << 20
	defaultTransactionMutations = 1 << 20
	defaultTransactionBytes     = 256 << 20
	defaultGlobalDeadline       = 30 * time.Second
	defaultPerShardDeadline     = 15 * time.Second
)

// withDefaults returns the profile with every non-positive cap replaced by its
// conservative default, so a partially specified profile is still bounded.
func (p Profile) withDefaults() Profile {
	if p.MaxConcurrency <= 0 {
		p.MaxConcurrency = defaultMaxConcurrency
	}
	if p.MaxAggregateRows == 0 {
		p.MaxAggregateRows = defaultMaxAggregateRows
	}
	if p.MaxAggregateBytes == 0 {
		p.MaxAggregateBytes = defaultMaxAggregateBytes
	}
	if p.MaxWorkerAggregateBytes == 0 {
		p.MaxWorkerAggregateBytes = p.MaxAggregateBytes
	}
	if p.PerShardRows == 0 {
		p.PerShardRows = defaultPerShardRows
	}
	if p.PerShardBytes == 0 {
		p.PerShardBytes = defaultPerShardBytes
	}
	if p.MaxTransactionMutations == 0 {
		p.MaxTransactionMutations = defaultTransactionMutations
	}
	if p.MaxTransactionBytes == 0 {
		p.MaxTransactionBytes = defaultTransactionBytes
	}
	if p.GlobalDeadline <= 0 {
		p.GlobalDeadline = defaultGlobalDeadline
	}
	if p.PerShardDeadline <= 0 {
		p.PerShardDeadline = defaultPerShardDeadline
	}
	if p.Staleness == 0 {
		p.Staleness = DefaultReadStaleness
	}
	return p
}

// ValidateReadStaleness refuses a ReadStale profile whose bound could never
// be served from a follower. NewExecutor applies defaults first, so only an
// explicitly configured too-small (or negative) bound fails.
func (p Profile) ValidateReadStaleness() error {
	if p.ReadPolicy == shardservice.ReadStale && p.Staleness < MinReadStaleness {
		return ErrReadStaleness
	}
	return nil
}

// staleReadCut mints the one ReadStale cut shared by every target of a read:
// now - Staleness, raised to an explicit caller cut that is fresher, so a
// session's causal cut is never weakened.
func (p Profile) staleReadCut(clock *hlc.Clock, requested hlc.Timestamp) (hlc.Timestamp, error) {
	if err := p.ValidateReadStaleness(); err != nil {
		return hlc.Timestamp{}, err
	}
	now := clock.Now()
	if now.WallTime <= int64(p.Staleness) {
		return hlc.Timestamp{}, ErrReadStaleness
	}
	cut := hlc.Timestamp{WallTime: now.WallTime - int64(p.Staleness)}
	if cut.Less(requested) {
		cut = requested
	}
	return cut, nil
}

// DefaultProfiles returns the built-in profile for every operational class:
// interactive is targeted-only, batch and admin permit explicitly bounded
// scatter under progressively wider concurrency and result quotas.
func DefaultProfiles() map[OperationClass]Profile {
	return map[OperationClass]Profile{
		ClassInteractive: {
			Policy:                  distribution.NewRoutePolicy(distribution.AdmissionTargetedOnly, distribution.RouteLimits{}),
			MaxConcurrency:          32,
			MaxAggregateRows:        50_000,
			MaxAggregateBytes:       16 << 20,
			PerShardRows:            50_000,
			PerShardBytes:           16 << 20,
			MaxTransactionMutations: 50_000,
			MaxTransactionBytes:     16 << 20,
			GlobalDeadline:          5 * time.Second,
			PerShardDeadline:        2 * time.Second,
		},
		ClassBatch: {
			Policy:                  distribution.NewRoutePolicy(distribution.AdmissionAllowScatter, distribution.RouteLimits{}),
			MaxConcurrency:          16,
			MaxAggregateRows:        1_000_000,
			MaxAggregateBytes:       256 << 20,
			PerShardRows:            500_000,
			PerShardBytes:           128 << 20,
			MaxTransactionMutations: 1_000_000,
			MaxTransactionBytes:     256 << 20,
			GlobalDeadline:          60 * time.Second,
			PerShardDeadline:        30 * time.Second,
		},
		ClassAdmin: {
			Policy:                  distribution.NewRoutePolicy(distribution.AdmissionAllowScatter, distribution.RouteLimits{}),
			MaxConcurrency:          32,
			MaxAggregateRows:        10_000_000,
			MaxAggregateBytes:       1 << 30,
			PerShardRows:            5_000_000,
			PerShardBytes:           512 << 20,
			MaxTransactionMutations: 10_000_000,
			MaxTransactionBytes:     1 << 30,
			GlobalDeadline:          5 * time.Minute,
			PerShardDeadline:        2 * time.Minute,
		},
	}
}
