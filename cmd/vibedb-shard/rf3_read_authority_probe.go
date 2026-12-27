package main

import (
	"bytes"
	"context"
	"errors"
	"net"
	"slices"
	"sync"
	"time"

	"github.com/thesyncim/vibedb/internal/raftauthority"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/shardservice"
)

type rf3FallbackMonotonicClock struct {
	origin time.Time
}

func (c rf3FallbackMonotonicClock) Now() (time.Duration, error) {
	return time.Since(c.origin), nil
}

func (cache *rf3ReadAuthorityIncarnationCache) elapsedNow() (time.Duration, error) {
	if cache == nil {
		return 0, errRF3ReadAuthority
	}
	clock := cache.clock
	if clock == nil {
		cache.defaultClockOnce.Do(func() {
			clock, err := newRF3ReadAuthorityClock()
			if errors.Is(err, raftauthority.ErrClockUnavailable) {
				// Direct struct-literal unit tests on non-Linux hosts leave
				// cache.clock nil; production construction in
				// newRF3ReadAuthorityCache strictly requires a qualified
				// CLOCK_BOOTTIME CheckedClock and fails closed if unavailable.
				clock = raftauthority.NewCheckedClock(rf3FallbackMonotonicClock{origin: time.Now()})
				err = nil
			}
			cache.defaultClock, cache.defaultClockErr = clock, err
		})
		if cache.defaultClockErr != nil {
			return 0, cache.defaultClockErr
		}
		clock = cache.defaultClock
	}
	return clock.Now()
}

func (cache *rf3ReadAuthorityIncarnationCache) putValueLocked(
	key rf3ReadAuthorityCacheKey, incarnation uint64, seen time.Duration,
) {
	if incarnation == 0 {
		return
	}
	if cache.values == nil {
		cache.values = make(map[rf3ReadAuthorityCacheKey]rf3ReadAuthorityCacheValue)
	}
	prior, exists := cache.values[key]
	if exists && incarnation < prior.incarnation {
		return
	}
	cache.values[key] = rf3ReadAuthorityCacheValue{incarnation: incarnation, seen: seen}
}

// putProbe is the only production path that publishes a remote incarnation.
// The target must still be the exact registration captured before dialing.
func (cache *rf3ReadAuthorityIncarnationCache) putProbe(
	target rf3ReadAuthorityProbeTarget, incarnation uint64,
) bool {
	if cache == nil || incarnation == 0 {
		return false
	}
	now, err := cache.elapsedNow()
	if err != nil {
		return false
	}
	cache.mu.Lock()
	defer cache.mu.Unlock()
	if cache.closed {
		return false
	}
	current, ok := cache.targets[rf3ReadAuthorityGroupMember{group: target.key.group, member: target.key.member}]
	if !ok || current != target {
		return false
	}
	cache.putValueLocked(target.key, incarnation, now)
	cache.publishEntriesLocked()
	return true
}

func (cache *rf3ReadAuthorityIncarnationCache) Lookup(group raftmember.GroupKey, member uint64) (uint64, bool, error) {
	if cache == nil || member == 0 {
		return 0, false, nil
	}
	var value rf3ReadAuthorityCacheValue
	var ok bool
	if snap := cache.snap.Load(); snap != nil {
		if snap.closed {
			return 0, false, nil
		}
		value, ok = snap.entries[rf3ReadAuthorityGroupMember{group: group, member: member}]
	} else {
		cache.mu.RLock()
		if cache.closed {
			cache.mu.RUnlock()
			return 0, false, nil
		}
		lookupKey := rf3ReadAuthorityGroupMember{group: group, member: member}
		target, found := cache.targets[lookupKey]
		value = cache.values[target.key]
		ok = found
		cache.mu.RUnlock()
	}
	if !ok || value.incarnation == 0 {
		return 0, false, nil
	}
	now, err := cache.elapsedNow()
	if err != nil {
		return 0, false, err
	}
	age := now - value.seen
	if age < 0 || age > cache.ttl {
		return 0, false, nil
	}
	return value.incarnation, true, nil
}

func (cache *rf3ReadAuthorityIncarnationCache) connection(target rf3ReadAuthorityProbeTarget) *rf3ReadAuthorityProbeConnection {
	cache.mu.Lock()
	defer cache.mu.Unlock()
	if cache.closed {
		return nil
	}
	current, found := cache.targets[rf3ReadAuthorityGroupMember{group: target.key.group, member: target.key.member}]
	if !found || current != target {
		return nil
	}
	if cache.connections == nil {
		cache.connections = make(map[rafttransport.NodeID]*rf3ReadAuthorityProbeConnection)
	}
	entry := cache.connections[target.key.node]
	if entry != nil && entry.address != target.address {
		// One authenticated connection is shared per physical peer. A manifest
		// that gives the same NodeID two native endpoints is ambiguous; keep the
		// cache miss path safe instead of retargeting an existing TLS session.
		return nil
	}
	if entry == nil {
		entry = &rf3ReadAuthorityProbeConnection{address: target.address}
		cache.connections[target.key.node] = entry
	}
	return entry
}

func (cache *rf3ReadAuthorityIncarnationCache) probeResult(
	ctx context.Context,
	target rf3ReadAuthorityProbeTarget,
) rf3ReadAuthorityProbeResult {
	entry := cache.connection(target)
	if entry == nil {
		return rf3ReadAuthorityProbeTransportFailure
	}
	entry.mu.Lock()
	defer entry.mu.Unlock()
	probeTimeout := rf3ReadAuthorityProbeTimeout
	if cache.probeTimeout > 0 {
		probeTimeout = cache.probeTimeout
	}
	if entry.conn == nil {
		dialer := net.Dialer{Timeout: probeTimeout}
		raw, err := dialer.DialContext(ctx, "tcp", target.address)
		if err != nil {
			return rf3ReadAuthorityProbeTransportFailure
		}
		deadline := func() time.Time { return time.Now().Add(probeTimeout) }
		entry.conn, err = cache.profile.Client(ctx, raw, target.key.node, rafttransport.TrafficShardNative, deadline)
		if err != nil {
			_ = raw.Close()
			entry.conn = nil
			return rf3ReadAuthorityProbeTransportFailure
		}
	}
	response, err := entry.encoder.RoundTripReplicated(ctx, entry.conn, &shardservice.ReplicatedRequest{
		Operation: shardservice.ReplicatedProbe, Authority: cache.authority,
		Capability: serviceauthz.CapabilityDataRead,
		Fence:      shardservice.ReplicatedFence{Group: target.key.group, AllocationGeneration: target.allocation, Command: target.command},
	})
	if err != nil || response == nil {
		_ = entry.conn.Close()
		entry.conn = nil
		return rf3ReadAuthorityProbeTransportFailure
	}
	if response.Kind == shardservice.ReplicatedRefusal {
		if response.HasState && response.State.Fence.Group != target.key.group {
			_ = entry.conn.Close()
			entry.conn = nil
			return rf3ReadAuthorityProbeTransportFailure
		}
		// A refusal is an authenticated answer for this group. Keep the
		// per-node TLS session and let refresh continue with other groups.
		return rf3ReadAuthorityProbeGroupRefused
	}
	if response.Kind != shardservice.ReplicatedHandshake || !response.HasState ||
		response.State.Fence.Group != target.key.group ||
		response.State.Fence.AllocationGeneration != target.allocation ||
		response.State.Fence.MemberID != target.key.member ||
		response.State.Fence.StoreID != target.key.store || response.State.Fence.NodeIncarnation == 0 {
		_ = entry.conn.Close()
		entry.conn = nil
		return rf3ReadAuthorityProbeTransportFailure
	}
	// A response may race retirement and same-key recreation. Never publish
	// through the mutable group/member lookup in that case.
	if !cache.putProbe(target, response.State.Fence.NodeIncarnation) {
		// The authenticated exchange itself succeeded. Treat the now-stale
		// target as completed work so one retired group cannot stop refresh for
		// other groups sharing this physical peer.
		return rf3ReadAuthorityProbeSuccess
	}
	return rf3ReadAuthorityProbeSuccess
}

func (cache *rf3ReadAuthorityIncarnationCache) rotatePeerTargets(
	node rafttransport.NodeID,
	targets []rf3ReadAuthorityProbeTarget,
) []rf3ReadAuthorityProbeTarget {
	if len(targets) <= 1 {
		return targets
	}
	cache.mu.Lock()
	if cache.cursors == nil {
		cache.cursors = make(map[rafttransport.NodeID]uint32)
	}
	start := int(cache.cursors[node] % uint32(len(targets)))
	if _, found := cache.cursors[node]; !found && len(cache.cursors) >= rf3ReadAuthorityCacheEntries {
		// The target map is already bounded. If the cursor map ever reaches
		// that same bound, keep refresh safe and bounded even for malformed
		// callers that bypass newRF3ReadAuthorityCache.
		start = 0
	} else {
		cache.cursors[node] = uint32(start+1) % uint32(len(targets))
	}
	cache.mu.Unlock()
	rotated := make([]rf3ReadAuthorityProbeTarget, len(targets))
	copy(rotated, targets[start:])
	copy(rotated[len(targets)-start:], targets[:start])
	return rotated
}

func (cache *rf3ReadAuthorityIncarnationCache) refresh(ctx context.Context) {
	cache.mu.RLock()
	targets := make([]rf3ReadAuthorityProbeTarget, 0, len(cache.targets))
	for _, target := range cache.targets {
		targets = append(targets, target)
	}
	cache.mu.RUnlock()
	slices.SortFunc(targets, func(a, b rf3ReadAuthorityProbeTarget) int {
		if a.key.node != b.key.node {
			return bytes.Compare(a.key.node[:], b.key.node[:])
		}
		for _, groups := range [][2][16]byte{
			{a.key.group.ClusterID, b.key.group.ClusterID},
			{a.key.group.ClusterIncarnation, b.key.group.ClusterIncarnation},
			{a.key.group.ShardIncarnation, b.key.group.ShardIncarnation},
			{a.key.group.GroupID, b.key.group.GroupID},
		} {
			if comparison := bytes.Compare(groups[0][:], groups[1][:]); comparison != 0 {
				return comparison
			}
		}
		if a.key.group.TopologyRecoveryEpoch != b.key.group.TopologyRecoveryEpoch {
			if a.key.group.TopologyRecoveryEpoch < b.key.group.TopologyRecoveryEpoch {
				return -1
			}
			return 1
		}
		if a.key.member < b.key.member {
			return -1
		}
		if a.key.member > b.key.member {
			return 1
		}
		return 0
	})
	peerTargets := make(map[rafttransport.NodeID][]rf3ReadAuthorityProbeTarget)
	peerOrder := make([]rafttransport.NodeID, 0)
	for _, target := range targets {
		node := target.key.node
		if _, found := peerTargets[node]; !found {
			peerOrder = append(peerOrder, node)
		}
		peerTargets[node] = append(peerTargets[node], target)
	}
	slices.SortFunc(peerOrder, func(a, b rafttransport.NodeID) int { return bytes.Compare(a[:], b[:]) })
	work := make(chan rafttransport.NodeID)
	workers := min(rf3ReadAuthorityRefreshWorkers, len(peerOrder))
	var wait sync.WaitGroup
	wait.Add(workers)
	for range workers {
		go func() {
			defer wait.Done()
			for node := range work {
				peerTargetsForRefresh := cache.rotatePeerTargets(node, peerTargets[node])
				probeTimeout := rf3ReadAuthorityProbeTimeout
				if cache.probeTimeout > 0 {
					probeTimeout = cache.probeTimeout
				}
				peerCtx, cancel := context.WithTimeout(ctx, probeTimeout)
				refusedGroups := make(map[raftmember.GroupKey]struct{})
			probeTargets:
				for _, target := range peerTargetsForRefresh {
					if _, refused := refusedGroups[target.key.group]; refused {
						continue
					}
					switch cache.probeTargetResult(peerCtx, target) {
					case rf3ReadAuthorityProbeSuccess:
					case rf3ReadAuthorityProbeGroupRefused:
						refusedGroups[target.key.group] = struct{}{}
					case rf3ReadAuthorityProbeTransportFailure:
						break probeTargets
					}
					if peerCtx.Err() != nil {
						break
					}
				}
				cancel()
			}
		}()
	}
send:
	for _, node := range peerOrder {
		select {
		case work <- node:
		case <-ctx.Done():
			break send
		}
	}
	close(work)
	wait.Wait()
}

func (cache *rf3ReadAuthorityIncarnationCache) Start(parent context.Context) {
	if cache == nil || parent == nil || cache.done != nil {
		return
	}
	cache.ctx, cache.cancel = context.WithCancel(parent)
	cache.done = make(chan struct{})
	go func() {
		defer close(cache.done)
		cache.refresh(cache.ctx)
		ticker := time.NewTicker(2 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-cache.ctx.Done():
				return
			case <-ticker.C:
				cache.refresh(cache.ctx)
			}
		}
	}()
}

func (cache *rf3ReadAuthorityIncarnationCache) Close() error {
	if cache == nil {
		return nil
	}
	cache.mu.Lock()
	if cache.closed {
		cache.mu.Unlock()
		return nil
	}
	cache.closed = true
	cache.snap.Store(&rf3ReadAuthoritySnapshot{closed: true})
	cancel, done := cache.cancel, cache.done
	cache.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	if done != nil {
		<-done
	}
	cache.mu.Lock()
	connections := make([]*rf3ReadAuthorityProbeConnection, 0, len(cache.connections))
	for _, entry := range cache.connections {
		connections = append(connections, entry)
	}
	cache.mu.Unlock()
	for _, entry := range connections {
		entry.mu.Lock()
		if entry.conn != nil {
			_ = entry.conn.Close()
			entry.conn = nil
		}
		entry.mu.Unlock()
	}
	return nil
}
