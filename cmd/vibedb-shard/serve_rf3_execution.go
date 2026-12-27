package main

import (
	"errors"
	"fmt"
	"net"
	"os"

	"github.com/thesyncim/vibedb/internal/multiraft"
	"github.com/thesyncim/vibedb/internal/raftmember"
	"github.com/thesyncim/vibedb/internal/raftserve"
	"github.com/thesyncim/vibedb/internal/raftservice"
	"github.com/thesyncim/vibedb/internal/rafttransport"
	"google.golang.org/protobuf/proto"
)

// The slices are parallel in manifest order. Until the execution lanes
// accept a runtime, its SQL and log handles belong to startup.
type rf3StartupGroups struct {
	runtimes        []*raftmember.Runtime
	identities      []raftmember.RuntimeIdentity
	commands        []raftservice.CommandFence
	readSources     []raftservice.ReadSource
	recoverySources []raftservice.TransactionRecoverySource
}

func closeRF3Runtimes(runtimes []*raftmember.Runtime, cause error) error {
	for _, runtime := range runtimes {
		cause = errors.Join(cause, runtime.Close())
	}
	return cause
}

// adoptRF3Runtimes consumes the prepared groups even on failure. An adoption
// can return a runtime together with an error. That runtime already owns the
// current group's resources, so only the unadopted suffix may be closed as
// prepared groups.
func adoptRF3Runtimes(prepared []preparedRF3Group) (rf3StartupGroups, error) {
	groups := rf3StartupGroups{
		runtimes:        make([]*raftmember.Runtime, 0, len(prepared)),
		identities:      make([]raftmember.RuntimeIdentity, len(prepared)),
		commands:        make([]raftservice.CommandFence, len(prepared)),
		readSources:     make([]raftservice.ReadSource, len(prepared)),
		recoverySources: make([]raftservice.TransactionRecoverySource, len(prepared)),
	}
	for i := range prepared {
		item := &prepared[i]
		runtime, err := item.adoptRuntime()
		if err != nil {
			remaining := prepared[i:]
			if runtime != nil {
				err = errors.Join(err, runtime.Close())
				remaining = prepared[i+1:]
			}
			return rf3StartupGroups{}, errors.Join(closeRF3Runtimes(groups.runtimes, err), closePreparedRF3Groups(remaining, nil))
		}
		groups.runtimes = append(groups.runtimes, runtime)
		publication, err := runtime.Publication()
		if err != nil || publication.ReplicaSetVersion != item.publication.ReplicaSetVersion ||
			!proto.Equal(publication.ConfState, item.publication.ConfState) {
			err = errors.Join(fmt.Errorf("%w: group %d publication changed during adoption", errRF3Serving, i), err)
			return rf3StartupGroups{}, errors.Join(closeRF3Runtimes(groups.runtimes, err), closePreparedRF3Groups(prepared[i+1:], nil))
		}
		identity := runtime.Identity()
		command, err := currentRF3CommandFence(item.apply, identity, publication)
		if err != nil {
			err = fmt.Errorf("%w: group %d current command fence: %v", errRF3Serving, i, err)
			return rf3StartupGroups{}, errors.Join(closeRF3Runtimes(groups.runtimes, err), closePreparedRF3Groups(prepared[i+1:], nil))
		}
		groups.identities[i], groups.commands[i] = identity, command
		groups.readSources[i], groups.recoverySources[i] = item.apply, item.apply
	}
	return groups, nil
}

type rf3Execution struct {
	peer     *raftservice.AuthenticatedExecutionPeerRuntime
	lanes    *multiraft.ExecutionLanes
	registry *raftserve.Registry
	progress *raftservice.ProgressMetrics
	pulse    chan struct{}
}

// newRF3Execution transfers runtimes to the lanes one at a time. On success
// the peer must run even if a later service fails to open.
func newRF3Execution(groups *rf3StartupGroups, executionLaneCount int,
	transportRegistry *rafttransport.StaticRegistry, profile *rafttransport.PeerTLS,
	peerListener net.Listener, remoteNodes []rafttransport.NodeID, deadline rafttransport.DeadlineFunc,
) (rf3Execution, error) {
	servingLimits := rf3RegistryLimitsForGroups(max(1, len(groups.runtimes)))
	// Only fixed group-table capacity grows ahead of enrollment. Proposal,
	// waiter and completion byte arenas retain the shared startup budget.
	servingLimits.MaxGroups = maxRF3ManifestGroups
	servingRegistry, err := raftserve.NewRegistry(servingLimits)
	if err != nil {
		return rf3Execution{}, closeRF3Runtimes(groups.runtimes, err)
	}
	lanes, err := servingRegistry.NewExecutionLanes(executionLaneCount, rf3HostLimitsForGroups(maxRF3ManifestGroups))
	if err != nil {
		return rf3Execution{}, errors.Join(closeRF3Runtimes(groups.runtimes, err), servingRegistry.Close())
	}
	entryClock := newRF3EntryClock()
	if err := lanes.BindEntryClock(entryClock); err != nil {
		return rf3Execution{}, errors.Join(closeRF3Runtimes(groups.runtimes, err), lanes.Close(), servingRegistry.Close())
	}
	for index, runtime := range groups.runtimes {
		if err := lanes.Add(runtime); err != nil {
			// Failed Add leaves this runtime and the remaining suffix owned
			// here; Close on the lanes retires only the adopted prefix.
			err = closeRF3Runtimes(groups.runtimes[index:], err)
			return rf3Execution{}, errors.Join(err, lanes.Close(), servingRegistry.Close())
		}
	}

	pulse := make(chan struct{}, 1)
	progressMetrics := &raftservice.ProgressMetrics{Leaders: new(raftservice.LeaderWatch)}
	progressMetrics.ProposalFailure = func(group raftmember.GroupKey, reason raftservice.ProposalFailureReason) {
		fmt.Fprintf(os.Stderr, "RF3 proposal admission refused group=%x reason=%s\n", group.GroupID, reason)
	}
	progressMetrics.LeaderTransferSettled = func(report raftservice.LeaderTransferReport) {
		fmt.Fprintf(os.Stderr, "RF3 leader transfer group=%x from=%d to=%d term=%d result=%s pending_ticks=%d admission=%s settlement=%s\n",
			report.Group.GroupID, report.From, report.To, report.Term, report.Result, report.PendingTicks,
			report.Admission, report.Settlement)
	}
	if len(groups.identities) != 0 {
		if err := progressMetrics.ConfigureGroups(groups.identities); err != nil {
			return rf3Execution{}, errors.Join(err, lanes.Close(), servingRegistry.Close())
		}
	}
	peer, err := raftservice.NewAuthenticatedExecutionPeerRuntime(raftservice.AuthenticatedExecutionPeerOptions{
		Registry: transportRegistry, TLS: profile, Dial: rf3RegistryPeerDialer(transportRegistry), Listener: peerListener,
		HandshakeDeadline: deadline, MaxInboundStreams: rf3MaxInboundStreams(len(remoteNodes)),
		TickInterval: rf3TickInterval,
		Execution: raftservice.ExecutionOptions{
			Registry: servingRegistry, Lanes: lanes,
			Members:                    groups.identities,
			CommandFences:              groups.commands,
			ReadSources:                groups.readSources,
			TransactionRecoverySources: groups.recoverySources,
			Pulse:                      pulse,
			Limits:                     rf3OwnerLimits(),
			ProgressMetrics:            progressMetrics,
		},
		Transport: rf3TransportOptions(remoteNodes, deadline),
		Receiver: rafttransport.OrdinaryReceiverOptions{
			ReadDeadline:       deadline,
			RetainedFrameBytes: rafttransport.DefaultRetainedFrameBytes,
		},
	})
	if err != nil {
		return rf3Execution{}, errors.Join(err, lanes.Close(), servingRegistry.Close())
	}
	return rf3Execution{peer: peer, lanes: lanes, registry: servingRegistry, progress: progressMetrics, pulse: pulse}, nil
}
