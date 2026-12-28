package raftservice

import (
	"errors"
	"testing"

	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
)

type stubAsOfSource struct {
	readAuthorityPointSource
	armed       bool
	floor       hlc.Timestamp
	asOfCalls   int
	dataCalls   int
	asOfErr     error
	capturedAt  hlc.Timestamp
	capturedMin uint64
}

func (s *stubAsOfSource) DataReadCutInto(ids []replication.RelationID, minApplied uint64, dst *replicatedstate.DataReadCut) error {
	s.dataCalls++
	return ErrServingFence
}

func (s *stubAsOfSource) AsOfFloor() (hlc.Timestamp, bool) {
	return s.floor, s.armed
}

func (s *stubAsOfSource) DataReadCutAsOfInto(
	ids []replication.RelationID, at hlc.Timestamp, minApplied uint64, dst *replicatedstate.AsOfReadCut,
) error {
	s.asOfCalls++
	s.capturedAt = at
	s.capturedMin = minApplied
	if s.asOfErr != nil {
		return s.asOfErr
	}
	return ErrServingFence
}

func TestFollowerAsOfRequestValidation(t *testing.T) {
	fixture := newReadAuthorityOwnerFixture(t)
	defer fixture.close()

	var cut LinearizableDataReadCut
	// AsOf with empty ReadCut is invalid.
	if err := fixture.owner.ReadFollowerDataInto(t.Context(), FollowerDataReadRequest{
		Fence:      fixture.fence,
		Capability: serviceauthz.CapabilityDataRead,
		AsOf:       true,
	}, &cut); !errors.Is(err, ErrInvalidOwner) {
		t.Fatalf("AsOf with empty ReadCut = %v, want ErrInvalidOwner", err)
	}
	// AsOf combined with AppliedFloor is invalid.
	if err := fixture.owner.ReadFollowerDataInto(t.Context(), FollowerDataReadRequest{
		Fence:          fixture.fence,
		Capability:     serviceauthz.CapabilityDataRead,
		MinimumApplied: 1,
		AppliedFloor:   true,
		AsOf:           true,
	}, &cut); !errors.Is(err, ErrInvalidOwner) {
		t.Fatalf("AsOf with AppliedFloor = %v, want ErrInvalidOwner", err)
	}
}

func TestFollowerReadAsOfFailsClosedWhenHistoryUnavailable(t *testing.T) {
	fixture := newReadAuthorityOwnerFixture(t)
	defer fixture.close()

	closed := hlc.Timestamp{WallTime: 1000, Logical: 1}
	src := &stubAsOfSource{
		armed:   true,
		floor:   closed.Next(),
		asOfErr: &replicatedstate.AsOfHistoryUnavailableError{Requested: closed, Floor: closed.Next()},
	}
	fixture.host.mu.Lock()
	fixture.host.status.CommitClock = closed.Next()
	fixture.host.status.ClosedTimestamp = closed
	fixture.host.mu.Unlock()
	member, _ := fixture.owner.members.get(fixture.group)
	member.read = src
	fixture.owner.members.put(fixture.group, member)

	var cut LinearizableDataReadCut
	err := fixture.owner.ReadFollowerDataInto(t.Context(), FollowerDataReadRequest{
		Fence:      fixture.fence,
		Capability: serviceauthz.CapabilityDataRead,
		ReadCut:    closed,
		AsOf:       true,
	}, &cut)
	var unavail *replicatedstate.AsOfHistoryUnavailableError
	if !errors.As(err, &unavail) {
		t.Fatalf("strict AsOf below floor = %v, want *AsOfHistoryUnavailableError", err)
	}
	if src.asOfCalls != 1 || src.dataCalls != 0 {
		t.Fatalf("calls asOf=%d data=%d, want 1/0", src.asOfCalls, src.dataCalls)
	}
}
