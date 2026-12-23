package raft_test

import (
	"io"
	"log"
	"testing"

	core "github.com/thesyncim/vibedb/internal/raftcore"
	upstream "go.etcd.io/raft/v3"
	pb "go.etcd.io/raft/v3/raftpb"
)

func newBenchRF3Node(tb testing.TB, id uint64, async bool) (*core.RawNode, *upstream.MemoryStorage) {
	tb.Helper()
	st := upstream.NewMemoryStorage()
	cs := &pb.ConfState{Voters: []uint64{1, 2, 3}}
	if err := st.ApplySnapshot(&pb.Snapshot{
		Metadata: &pb.SnapshotMetadata{
			Term:      new(uint64(1)),
			Index:     new(uint64(1)),
			ConfState: cs,
		},
	}); err != nil {
		tb.Fatal(err)
	}
	if err := st.SetHardState(&pb.HardState{Term: new(uint64(1)), Commit: new(uint64(1))}); err != nil {
		tb.Fatal(err)
	}
	cfg := &core.Config{
		ID:                 id,
		Storage:            st,
		Applied:            1,
		HeartbeatTick:      1,
		ElectionTick:       10,
		MaxInflightMsgs:    64,
		MaxSizePerMsg:      1 << 20,
		AsyncStorageWrites: async,
		Logger:             &upstream.DefaultLogger{Logger: log.New(io.Discard, "", 0)},
	}
	rn, err := core.NewRawNode(cfg)
	if err != nil {
		tb.Fatal(err)
	}
	return rn, st
}

func electBenchLeader(tb testing.TB) (*core.RawNode, *upstream.MemoryStorage) {
	tb.Helper()
	rn, st := newBenchRF3Node(tb, 1, false)
	if err := rn.Campaign(); err != nil {
		tb.Fatal(err)
	}
	drainSync := func() {
		for rn.HasReady() {
			rd := rn.Ready()
			if rd.HardState != nil {
				if err := st.SetHardState(rd.HardState); err != nil {
					tb.Fatal(err)
				}
			}
			if len(rd.Entries) > 0 {
				if err := st.Append(rd.Entries); err != nil {
					tb.Fatal(err)
				}
			}
			rn.Advance(rd)
		}
	}
	drainSync()
	if err := rn.Step(&pb.Message{Type: pb.MsgVoteResp.Enum(), From: new(uint64(2)), To: new(uint64(1)), Term: new(uint64(2))}); err != nil {
		tb.Fatal(err)
	}
	drainSync()
	if err := rn.Step(&pb.Message{Type: pb.MsgAppResp.Enum(), From: new(uint64(2)), To: new(uint64(1)), Term: new(uint64(2)), Index: new(uint64(2))}); err != nil {
		tb.Fatal(err)
	}
	drainSync()
	if err := rn.Step(&pb.Message{Type: pb.MsgAppResp.Enum(), From: new(uint64(3)), To: new(uint64(1)), Term: new(uint64(2)), Index: new(uint64(2))}); err != nil {
		tb.Fatal(err)
	}
	drainSync()
	return rn, st
}

func electBenchAsyncLeader(tb testing.TB) (*core.RawNode, *upstream.MemoryStorage) {
	tb.Helper()
	rn, st := newBenchRF3Node(tb, 1, true)
	if err := rn.Campaign(); err != nil {
		tb.Fatal(err)
	}
	drainAsync := func() {
		for rn.HasReady() {
			rd := rn.Ready()
			if rd.HardState != nil {
				if err := st.SetHardState(rd.HardState); err != nil {
					tb.Fatal(err)
				}
			}
			if len(rd.Entries) > 0 {
				if err := st.Append(rd.Entries); err != nil {
					tb.Fatal(err)
				}
			}
			for _, m := range rd.Messages {
				if core.IsLocalMsgTarget(m.GetTo()) {
					for _, resp := range m.Responses {
						if resp.GetTo() == 1 {
							if err := rn.Step(resp); err != nil {
								tb.Fatal(err)
							}
						}
					}
				}
				rn.ReleaseHeartbeat(m)
			}
			rn.ReleaseSlices(rd.Messages, rd.ReadStates)
		}
	}
	drainAsync()
	if err := rn.Step(&pb.Message{Type: pb.MsgVoteResp.Enum(), From: new(uint64(2)), To: new(uint64(1)), Term: new(uint64(2))}); err != nil {
		tb.Fatal(err)
	}
	drainAsync()
	if err := rn.Step(&pb.Message{Type: pb.MsgAppResp.Enum(), From: new(uint64(2)), To: new(uint64(1)), Term: new(uint64(2)), Index: new(uint64(2))}); err != nil {
		tb.Fatal(err)
	}
	drainAsync()
	if err := rn.Step(&pb.Message{Type: pb.MsgAppResp.Enum(), From: new(uint64(3)), To: new(uint64(1)), Term: new(uint64(2)), Index: new(uint64(2))}); err != nil {
		tb.Fatal(err)
	}
	drainAsync()
	return rn, st
}

func TestRaftCoreRF3HeartbeatZeroAllocs(t *testing.T) {
	rn, _ := electBenchAsyncLeader(t)
	// Warm up heartbeat slots and Ready slice reuse.
	for range 4 {
		rn.Tick()
		rd := rn.Ready()
		for _, m := range rd.Messages {
			rn.ReleaseHeartbeat(m)
		}
		rn.ReleaseSlices(rd.Messages, rd.ReadStates)
	}
	allocs := testing.AllocsPerRun(200, func() {
		rn.Tick()
		rd := rn.Ready()
		for _, m := range rd.Messages {
			rn.ReleaseHeartbeat(m)
		}
		rn.ReleaseSlices(rd.Messages, rd.ReadStates)
	})
	if allocs != 0 {
		t.Fatalf("RF3 async leader heartbeat round allocs = %v, want 0", allocs)
	}
}

func TestRaftCoreRF3FollowerAppendSyncZeroAllocs(t *testing.T) {
	rn, st := newBenchRF3Node(t, 2, false)
	payload := []byte("write-payload-bytes-0123456789abcdef")
	appType, entType := pb.MsgApp, pb.EntryNormal
	from1, to2, term2 := uint64(1), uint64(2), uint64(2)
	var prevIdx, logTerm, commit, entIdx uint64 = 1, 1, 1, 2
	e0 := pb.Entry{Term: new(term2), Index: new(entIdx), Type: &entType, Data: payload}
	msg := pb.Message{Type: &appType, From: &from1, To: &to2, Term: &term2, Index: &prevIdx, LogTerm: &logTerm, Commit: &commit, Entries: []*pb.Entry{&e0}}
	if err := rn.Step(&msg); err != nil {
		t.Fatal(err)
	}
	rd := rn.Ready()
	if rd.HardState != nil {
		_ = st.SetHardState(rd.HardState)
	}
	if len(rd.Entries) > 0 {
		_ = st.Append(rd.Entries)
	}
	rn.Advance(rd)
	logTerm = 2
	var ents [2]pb.Entry
	var terms, idxs [2]uint64
	var msgEnts [1]*pb.Entry
	msg.Entries = msgEnts[:]
	var slot int
	round := func() {
		prevIdx = entIdx
		entIdx++
		commit = prevIdx
		slot ^= 1
		terms[slot], idxs[slot] = term2, entIdx
		ents[slot] = pb.Entry{Term: &terms[slot], Index: &idxs[slot], Type: &entType, Data: payload}
		msgEnts[0] = &ents[slot]
		if err := rn.Step(&msg); err != nil {
			t.Fatal(err)
		}
		rd := rn.Ready()
		if rd.HardState != nil {
			_ = st.SetHardState(rd.HardState)
		}
		if len(rd.Entries) > 0 {
			_ = st.Append(rd.Entries)
		}
		rn.Advance(rd)
	}
	for range 4 {
		round()
	}
	if allocs := testing.AllocsPerRun(200, round); allocs != 0 {
		t.Fatalf("RF3 sync follower append round allocs = %v, want 0", allocs)
	}
}

func TestRaftCoreRF3LeaderProposeCommitSyncAllocBudget(t *testing.T) {
	rn, st := electBenchLeader(t)
	payload := []byte("write-payload-bytes-0123456789abcdef")
	ackType := pb.MsgAppResp
	from2, to1, term2, idx := uint64(2), uint64(1), uint64(2), uint64(2)
	ackMsg := pb.Message{Type: &ackType, From: &from2, To: &to1, Term: &term2, Index: &idx}
	round := func() {
		idx++
		if err := rn.Propose(payload); err != nil {
			t.Fatal(err)
		}
		rd := rn.Ready()
		if len(rd.Entries) > 0 {
			_ = st.Append(rd.Entries)
		}
		rn.Advance(rd)
		if err := rn.Step(&ackMsg); err != nil {
			t.Fatal(err)
		}
		rd = rn.Ready()
		if rd.HardState != nil {
			_ = st.SetHardState(rd.HardState)
		}
		rn.Advance(rd)
	}
	for range 4 {
		round()
	}
	// Only the single immutable entryInlineSlab retained by MemoryStorage allocates.
	if allocs := testing.AllocsPerRun(200, round); allocs != 1 {
		t.Fatalf("RF3 sync leader propose+commit round allocs = %v, want 1", allocs)
	}
}

func BenchmarkRaftCoreRF3(b *testing.B) {
	payload := []byte("write-payload-bytes-0123456789abcdef")

	b.Run("leader_propose_commit_sync", func(b *testing.B) {
		rn, st := electBenchLeader(b)
		var ackMsg pb.Message
		ackType := pb.MsgAppResp
		from2, to1, term2, idx := uint64(2), uint64(1), uint64(2), uint64(2)
		ackMsg = pb.Message{Type: &ackType, From: &from2, To: &to1, Term: &term2, Index: &idx}
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			idx++
			if err := rn.Propose(payload); err != nil {
				b.Fatal(err)
			}
			rd := rn.Ready()
			if len(rd.Entries) > 0 {
				_ = st.Append(rd.Entries)
			}
			rn.Advance(rd)
			if err := rn.Step(&ackMsg); err != nil {
				b.Fatal(err)
			}
			rd = rn.Ready()
			if rd.HardState != nil {
				_ = st.SetHardState(rd.HardState)
			}
			rn.Advance(rd)
		}
	})

	b.Run("follower_append_sync", func(b *testing.B) {
		rn, st := newBenchRF3Node(b, 2, false)
		appType, entType := pb.MsgApp, pb.EntryNormal
		from1, to2, term2 := uint64(1), uint64(2), uint64(2)
		var prevIdx, logTerm, commit, entIdx uint64 = 1, 1, 1, 2
		// Prime term 2 with a distinct entry.
		e0 := pb.Entry{Term: new(term2), Index: new(entIdx), Type: &entType, Data: payload}
		msg := pb.Message{Type: &appType, From: &from1, To: &to2, Term: &term2, Index: &prevIdx, LogTerm: &logTerm, Commit: &commit, Entries: []*pb.Entry{&e0}}
		if err := rn.Step(&msg); err != nil {
			b.Fatal(err)
		}
		rd := rn.Ready()
		if rd.HardState != nil {
			_ = st.SetHardState(rd.HardState)
		}
		if len(rd.Entries) > 0 {
			_ = st.Append(rd.Entries)
		}
		rn.Advance(rd)
		logTerm = 2
		// Rotate two entry slots (simulating transport decode buffer reuse after Advance).
		var ents [2]pb.Entry
		var terms [2]uint64
		var idxs [2]uint64
		var msgEnts [1]*pb.Entry
		msg.Entries = msgEnts[:]
		var slot int
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			prevIdx = entIdx
			entIdx++
			commit = prevIdx
			slot ^= 1
			terms[slot], idxs[slot] = term2, entIdx
			ents[slot] = pb.Entry{Term: &terms[slot], Index: &idxs[slot], Type: &entType, Data: payload}
			msgEnts[0] = &ents[slot]
			if err := rn.Step(&msg); err != nil {
				b.Fatal(err)
			}
			rd := rn.Ready()
			if rd.HardState != nil {
				_ = st.SetHardState(rd.HardState)
			}
			if len(rd.Entries) > 0 {
				_ = st.Append(rd.Entries)
			}
			rn.Advance(rd)
		}
	})

	b.Run("leader_heartbeat_async", func(b *testing.B) {
		rn, _ := electBenchAsyncLeader(b)
		b.ReportAllocs()
		b.ResetTimer()
		for b.Loop() {
			rn.Tick()
			rd := rn.Ready()
			for _, m := range rd.Messages {
				rn.ReleaseHeartbeat(m)
			}
			rn.ReleaseSlices(rd.Messages, rd.ReadStates)
		}
	})
}
