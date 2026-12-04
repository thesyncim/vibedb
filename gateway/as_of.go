package gateway

import (
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/shardservice"
	sqlast "github.com/thesyncim/vibedb/sql"
)

const defaultFollowerReadStaleness = 4800 * time.Millisecond

// applyAsOfSystemTime translates a parsed `AS OF SYSTEM TIME` clause into an
// explicit HLC ReadCut and ReadStale profile bound. Invalid literals or
// timestamps too far in the future fail closed with ErrReadStaleness (22023).
func applyAsOfSystemTime(
	asOf *sqlast.AsOfSystemTime,
	clock *hlc.Clock,
	q *Query,
	profile *Profile,
) error {
	if asOf == nil {
		return nil
	}
	now := clock.Now()
	if asOf.FollowerRead {
		staleness := defaultFollowerReadStaleness
		if profile.Staleness >= MinReadStaleness {
			staleness = profile.Staleness
		}
		if now.WallTime <= int64(staleness) {
			return ErrReadStaleness
		}
		profile.ReadPolicy = shardservice.ReadStale
		profile.Staleness = staleness
		q.ReadCut = hlc.Timestamp{WallTime: now.WallTime - int64(staleness)}
		q.ReadCutPinned = true
		q.ReadAsOf = true
		return nil
	}
	raw := strings.TrimSpace(asOf.Raw)
	if raw == "" {
		return fmt.Errorf("%w: empty AS OF SYSTEM TIME expression", ErrReadStaleness)
	}
	// 1. Relative negative duration (e.g. '-5s', '-500ms', '-1m').
	if strings.HasPrefix(raw, "-") {
		d, err := time.ParseDuration(raw)
		if err != nil || d >= 0 {
			return fmt.Errorf("%w: invalid relative AS OF SYSTEM TIME %q", ErrReadStaleness, raw)
		}
		staleness := -d
		if staleness < MinReadStaleness || now.WallTime <= int64(staleness) {
			return fmt.Errorf("%w: relative AS OF SYSTEM TIME %q below minimum staleness", ErrReadStaleness, raw)
		}
		profile.ReadPolicy = shardservice.ReadStale
		profile.Staleness = staleness
		q.ReadCut = hlc.Timestamp{WallTime: now.WallTime - int64(staleness)}
		q.ReadCutPinned = true
		q.ReadAsOf = true
		return nil
	}
	// 2. Absolute RFC3339 / RFC3339Nano timestamp.
	var targetNS int64
	if ts, err := time.Parse(time.RFC3339Nano, raw); err == nil {
		targetNS = ts.UnixNano()
	} else if ns, err := strconv.ParseInt(raw, 10, 64); err == nil && ns > 0 {
		// 3. Epoch nanosecond integer.
		targetNS = ns
	} else {
		return fmt.Errorf("%w: invalid AS OF SYSTEM TIME %q", ErrReadStaleness, raw)
	}
	if targetNS <= 0 {
		return fmt.Errorf("%w: non-positive AS OF SYSTEM TIME %q", ErrReadStaleness, raw)
	}
	if targetNS > now.WallTime+int64(hlc.DefaultMaxOffset) {
		return fmt.Errorf("%w: AS OF SYSTEM TIME %q is too far in the future", ErrReadStaleness, raw)
	}
	target := hlc.Timestamp{WallTime: targetNS}
	if targetNS < now.WallTime {
		staleness := time.Duration(now.WallTime - targetNS)
		if staleness >= MinReadStaleness {
			profile.ReadPolicy = shardservice.ReadStale
			profile.Staleness = staleness
			q.ReadCut = target
			q.ReadCutPinned = true
			q.ReadAsOf = true
			return nil
		}
	}
	// Within MinReadStaleness of now (or slightly ahead within clock offset):
	// stamp ReadCut cleanly under the caller's policy without weakening reads.
	q.ReadCut = target
	q.ReadCutPinned = true
	q.ReadAsOf = true
	return nil
}
