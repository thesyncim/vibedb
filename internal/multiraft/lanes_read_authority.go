package multiraft

import (
	"bytes"
	"slices"

	"github.com/thesyncim/vibedb/internal/raftauthority"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftmodel"
)

// TryValidateReadAuthorityToken is the opt-in concurrent validation edge used
// by raftservice's immutable serving permit. On warm reads it validates against
// an immutable atomic snapshot with zero mutex acquisitions and zero
// allocations; cold, busy, or mutating lanes fall back to the lane lock.
func (lane *ExecutionLane) TryValidateReadAuthorityToken(
	key raftmember.GroupKey,
	memberID, nodeIncarnation, term uint64,
	token raftauthority.AuthorityToken,
) (bool, error) {
	if err := lane.accepts(key); err != nil {
		return false, err
	}
	if lane.set.state.Load() != executionLanesOpen {
		return true, ErrHostClosed
	}
	entry := &lane.set.lanes[lane.index]
	if snap := entry.readAuthoritySnap.Load(); snap != nil {
		if snap.closed {
			return true, ErrHostClosed
		}
		if slot := snap.lookupSlot(key); slot != nil {
			if item := slot.Load(); item != nil && item.validatable {
				if item.memberID != memberID || item.sourceOwner.Group != key ||
					item.sourceOwner.MemberID != memberID || item.sourceOwner.NodeIncarnation != nodeIncarnation {
					return true, raftmodel.ErrNotLeader
				}
				if item.status.MemberID != memberID || item.status.LeaderID != memberID || item.status.Term != term {
					return true, raftmodel.ErrNotLeader
				}
				if token.Group != raftauthorityGroup(key) || token.Term != term ||
					token.Holder != memberID || token.HolderIncarnation != nodeIncarnation {
					return true, raftauthority.ErrObservationStale
				}
				if token != item.token && (!item.hasSecondToken || token != item.secondToken) {
					return true, raftauthority.ErrObservationStale
				}
				now, nowErr := item.clock.Now()
				// Re-verify the per-group slot pointer and lane state after
				// sampling the clock so a concurrent TransferLeader,
				// QuiesceSQLGeneration, Remove, Close, or step-down that
				// invalidated this group's slot cannot race past validation.
				if slot.Load() == item && lane.set.state.Load() == executionLanesOpen {
					if nowErr != nil {
						return true, nowErr
					}
					if now >= token.ExpiresAt {
						return true, raftauthority.ErrRoundExpired
					}
					return true, nil
				}
			}
		}
	}
	if entry.mu.TryRLock() {
		if lane.set.state.Load() != executionLanesOpen || entry.host == nil {
			entry.counters.calls.Add(1)
			entry.counters.rejected.Add(1)
			entry.mu.RUnlock()
			return true, ErrHostClosed
		}
		handled, err := entry.host.tryValidateReadAuthorityTokenReadOnly(
			key, memberID, nodeIncarnation, term, token,
		)
		if handled {
			entry.counters.calls.Add(1)
			if err != nil {
				entry.counters.rejected.Add(1)
			}
			entry.mu.RUnlock()
			return true, err
		}
		entry.mu.RUnlock()
	}
	if !entry.mu.TryLock() {
		return false, nil
	}
	defer entry.mu.Unlock()
	entry.counters.calls.Add(1)
	if lane.set.state.Load() != executionLanesOpen || entry.host == nil {
		entry.invalidateAllReadAuthorityLocked()
		entry.counters.rejected.Add(1)
		return true, ErrHostClosed
	}
	err := entry.host.tryValidateReadAuthorityToken(
		key, memberID, nodeIncarnation, term, token,
	)
	if err != nil {
		entry.invalidateReadAuthorityGroupLocked(key)
		entry.counters.rejected.Add(1)
	} else {
		entry.refreshReadAuthorityGroupLocked(key)
	}
	return true, err
}

// TryReadPointAdmission is the lock-free warm point-read admission edge. On
// warm reads it loads an immutable atomic authority snapshot with zero mutex
// acquisitions and zero allocations. Cold, renewal-due, or busy lanes fall
// back to the lane lock (and return attempted=false if the lane is busy).
func (lane *ExecutionLane) TryReadPointAdmission(
	key raftmember.GroupKey,
	expected raftmember.RuntimeIdentity,
	term uint64,
	authorize func(raftmember.RuntimeIdentity, raftmember.RuntimeStatus, raftauthority.AuthorityToken) bool,
) (attempted, admitted, authorized bool, result PointReadAdmission, err error) {
	if err := lane.accepts(key); err != nil {
		return false, false, false, PointReadAdmission{}, err
	}
	if lane.set.state.Load() != executionLanesOpen {
		return true, false, false, PointReadAdmission{}, ErrHostClosed
	}
	entry := &lane.set.lanes[lane.index]
	if snap := entry.readAuthoritySnap.Load(); snap != nil {
		if snap.closed {
			return true, false, false, PointReadAdmission{}, ErrHostClosed
		}
		if slot := snap.lookupSlot(key); slot != nil {
			if item := slot.Load(); item != nil {
				if item.identity != expected || item.memberID != expected.MemberID {
					return true, false, false, PointReadAdmission{}, raftmodel.ErrNotLeader
				}
				if item.status.MemberID != expected.MemberID || item.status.LeaderID != expected.MemberID ||
					item.status.Term != term {
					return true, false, false, PointReadAdmission{Identity: item.identity, Status: item.status}, raftmodel.ErrNotLeader
				}
				if item.admissible {
					now, nowErr := item.clock.Now()
					// On clock fault (nowErr != nil) or concurrent invalidation,
					// fall through to the locked path so this group's slot is
					// invalidated and the caller falls back cleanly to the
					// serialized Owner / ReadIndex path (matching tryReadPointAdmission).
					if nowErr == nil && now < item.renewAt &&
						slot.Load() == item &&
						lane.set.state.Load() == executionLanesOpen {
						result = PointReadAdmission{Identity: item.identity, Status: item.status, Token: item.token}
						if authorize != nil {
							okAuth := authorize(item.identity, item.status, item.token)
							if slot.Load() == item && lane.set.state.Load() == executionLanesOpen {
								return true, true, okAuth, result, nil
							}
						} else {
							return true, true, true, result, nil
						}
					}
				}
			}
		}
	}
	if !entry.mu.TryLock() {
		return false, false, false, PointReadAdmission{}, nil
	}
	defer entry.mu.Unlock()
	entry.invalidateReadAuthorityGroupLocked(key)
	entry.counters.calls.Add(1)
	if lane.set.state.Load() != executionLanesOpen || entry.host == nil {
		entry.invalidateAllReadAuthorityLocked()
		entry.counters.rejected.Add(1)
		return true, false, false, PointReadAdmission{}, ErrHostClosed
	}
	admitted, authorized, result, err = entry.host.tryReadPointAdmission(
		key, expected, term, authorize,
	)
	if err != nil {
		entry.counters.rejected.Add(1)
	} else if admitted {
		entry.refreshReadAuthorityGroupLocked(key)
	}
	return true, admitted, authorized, result, err
}

func (set *ExecutionLanes) StartReadAuthorityRound(key raftmember.GroupKey) error {
	return set.withGroup(key, func(host *Host) error {
		return host.StartReadAuthorityRound(key)
	})
}

func (set *ExecutionLanes) EnsureReadAuthorityRound(key raftmember.GroupKey) error {
	return set.withGroup(key, func(host *Host) error {
		return host.EnsureReadAuthorityRound(key)
	})
}

// ReadAuthorityRoundMetrics returns one detached aggregate over all execution
// lanes. Each lane is sampled under its owner lock, so a diagnostic cut never
// races a Runtime mutation or retains any group state.
func (set *ExecutionLanes) ReadAuthorityRoundMetrics() raftmember.ReadAuthorityRoundMetrics {
	if set == nil {
		return raftmember.ReadAuthorityRoundMetrics{}
	}
	var total raftmember.ReadAuthorityRoundMetrics
	for index := range set.lanes {
		lane := &set.lanes[index]
		lane.mu.Lock()
		metrics := lane.host.ReadAuthorityRoundMetrics()
		lane.mu.Unlock()
		total.RoundsStarted += metrics.RoundsStarted
		total.RequestsCreated += metrics.RequestsCreated
		total.GrantsAccepted += metrics.GrantsAccepted
	}
	return total
}

// ReadAuthorityEvidence returns detached per-group authority records. Every
// Host is sampled while its lane.mu is held, so a snapshot cannot race a
// Runtime mutation. Records are sorted by complete GroupKey identity to make
// SIGUSR1 output stable even when groups are distributed across lanes.
func (set *ExecutionLanes) ReadAuthorityEvidence() []raftmember.ReadAuthorityEvidence {
	if set == nil {
		return nil
	}
	var result []raftmember.ReadAuthorityEvidence
	for index := range set.lanes {
		lane := &set.lanes[index]
		lane.mu.Lock()
		if set.state.Load() == executionLanesOpen {
			result = append(result, lane.host.ReadAuthorityEvidence()...)
		}
		lane.mu.Unlock()
	}
	if len(result) > 1 {
		slices.SortFunc(result, func(left, right raftmember.ReadAuthorityEvidence) int {
			return compareAuthorityGroupKeys(left.Identity.Group, right.Identity.Group)
		})
	}
	return result
}

func compareAuthorityGroupKeys(left, right raftmember.GroupKey) int {
	if comparison := bytes.Compare(left.ClusterID[:], right.ClusterID[:]); comparison != 0 {
		return comparison
	}
	if comparison := bytes.Compare(left.ClusterIncarnation[:], right.ClusterIncarnation[:]); comparison != 0 {
		return comparison
	}
	if left.TopologyRecoveryEpoch < right.TopologyRecoveryEpoch {
		return -1
	}
	if left.TopologyRecoveryEpoch > right.TopologyRecoveryEpoch {
		return 1
	}
	if comparison := bytes.Compare(left.ShardIncarnation[:], right.ShardIncarnation[:]); comparison != 0 {
		return comparison
	}
	if comparison := bytes.Compare(left.GroupID[:], right.GroupID[:]); comparison != 0 {
		return comparison
	}
	return 0
}

func (set *ExecutionLanes) ReadAuthorityToken(
	key raftmember.GroupKey,
) (raftauthority.AuthorityToken, error) {
	lane, err := set.lockGroup(key)
	if err != nil {
		return raftauthority.AuthorityToken{}, err
	}
	defer lane.mu.Unlock()
	token, err := lane.host.ReadAuthorityToken(key)
	if err != nil {
		lane.invalidateReadAuthorityGroupLocked(key)
		lane.counters.rejected.Add(1)
	}
	return token, err
}

func (set *ExecutionLanes) ValidateReadAuthorityToken(
	key raftmember.GroupKey, token raftauthority.AuthorityToken,
) error {
	lane, err := set.lockGroup(key)
	if err != nil {
		return err
	}
	defer lane.mu.Unlock()
	err = lane.host.ValidateReadAuthorityToken(key, token)
	if err != nil {
		lane.invalidateReadAuthorityGroupLocked(key)
		lane.counters.rejected.Add(1)
	}
	return err
}
