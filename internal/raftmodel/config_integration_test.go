package raftmodel_test

import (
	"testing"

	"github.com/thesyncim/vibedb/internal/raftmodel"
	"github.com/thesyncim/vibedb/internal/replication"
)

func TestProposalAdmissionMatchesCommandEnvelopeAndHardGroupBound(t *testing.T) {
	if raftmodel.MaxProposalCommandBytes != replication.MaxCommandBytes ||
		raftmodel.MaxProposalCommandBytes+raftmodel.MaxEntryStampBytes != raftmodel.MaxProposalBytes {
		t.Fatalf("proposed command bytes %d differ from command envelope %d", raftmodel.MaxProposalCommandBytes, replication.MaxCommandBytes)
	}
	if raftmodel.MaxProposalBytes > raftmodel.MaxUncommittedEntriesSize {
		t.Fatalf("one proposal %d exceeds hard uncommitted bound %d", raftmodel.MaxProposalBytes, raftmodel.MaxUncommittedEntriesSize)
	}
	if raftmodel.MaxProposalBytes <= raftmodel.MaxSizePerMsg ||
		raftmodel.MaxProposalBytes <= raftmodel.MaxCommittedSizePerReady ||
		raftmodel.MaxProposalBytes <= raftmodel.MaxInflightBytes {
		t.Fatal("test no longer exercises documented soft-target overshoot")
	}
}
