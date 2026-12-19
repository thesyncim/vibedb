package resourceguard

import "math"

// SpaceIntent is what a schema change does to disk usage once it settles.
// Admission refuses only consuming changes at the hard reserve, so an
// operator can always free space with DDL and finish or abort jobs that were
// admitted before the disk filled.
type SpaceIntent uint8

const (
	// SpaceConsuming changes add or rewrite stored data, or free nothing:
	// CREATE TABLE, CREATE INDEX, ALTER TABLE ADD COLUMN / SET TYPE /
	// ADD CONSTRAINT, and metadata-only ALTERs such as RENAME. It is the
	// zero value so an unclassified change is refused, never admitted.
	SpaceConsuming SpaceIntent = iota
	// SpaceFreeing changes shrink stored data once their predecessor is
	// reclaimed: DROP TABLE, DROP INDEX, TRUNCATE, and ALTER TABLE whose
	// every action is DROP COLUMN or DROP CONSTRAINT. Their transient
	// rewrite is what the hard reserve's emergency headroom is kept for.
	SpaceFreeing
	// SpaceCleanup is a later phase of an already admitted change: resume,
	// prepare, commit, activation, drain, and discard or abort of a build.
	SpaceCleanup
)

// String returns the stable label for intent.
func (intent SpaceIntent) String() string {
	switch intent {
	case SpaceFreeing:
		return "freeing"
	case SpaceCleanup:
		return "cleanup"
	default:
		return "consuming"
	}
}

// AdmitSchemaChange admits a schema change with intent against the disk tier
// that refuses user data writes: a consuming change is refused with the same
// retryable SQLSTATE 53100 error as INSERT at the hard reserve (or below a
// legacy free-byte floor). Freeing and cleanup changes are always admitted.
//
// Call it only before the change's first durable effect (its RPC entry or
// proposal admission), never while applying a replicated entry: refusing at
// apply would diverge replicas.
func (g *Guard) AdmitSchemaChange(intent SpaceIntent) error {
	if g == nil || intent != SpaceConsuming {
		return nil
	}
	if g.diskGuard != nil {
		return g.admitDiskGuardWrite(WriteClassUser)
	}
	return g.admitDiskFloor()
}

// Node disk guard defaults shared by serve-node/serve-rf3 and the development
// supervisor, which admits CREATE TABLE against the same thresholds.
const (
	DefaultNodeDiskSoftPressurePct = 85
	DefaultNodeDiskHardReservePct  = 92
	DefaultNodeDiskMinFreeBytes    = uint64(256 << 20)
)

// NodeDiskSpaceOptions converts used-space percentages (for example 85% soft
// / 92% hard) and a hard free-byte floor into DiskSpaceOptions over paths.
// softMinFreeBytes zero defaults to twice the hard floor. It reports false
// when every threshold is disabled or there is nothing to monitor.
func NodeDiskSpaceOptions(paths []string, softUsedPct, hardUsedPct int, minFreeBytes, softMinFreeBytes uint64) (DiskSpaceOptions, bool) {
	var softReservePct, hardReservePct uint8
	if softUsedPct > 0 && softUsedPct < 100 {
		softReservePct = uint8(100 - softUsedPct)
	}
	if hardUsedPct > 0 && hardUsedPct < 100 {
		hardReservePct = uint8(100 - hardUsedPct)
	}
	if softMinFreeBytes == 0 && minFreeBytes > 0 {
		if minFreeBytes > math.MaxUint64/2 {
			softMinFreeBytes = math.MaxUint64
		} else {
			softMinFreeBytes = minFreeBytes * 2
		}
	}
	if len(paths) == 0 || minFreeBytes == 0 && softMinFreeBytes == 0 && hardReservePct == 0 && softReservePct == 0 {
		return DiskSpaceOptions{}, false
	}
	return DiskSpaceOptions{
		Paths:              paths,
		HardReserveBytes:   minFreeBytes,
		SoftReserveBytes:   softMinFreeBytes,
		HardReservePercent: hardReservePct,
		SoftReservePercent: softReservePct,
	}, true
}
