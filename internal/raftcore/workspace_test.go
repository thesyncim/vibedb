package raft_test

import (
	"bytes"
	"io"
	"log"
	"reflect"
	"testing"

	core "github.com/thesyncim/vibedb/internal/raftcore"
	upstream "go.etcd.io/raft/v3"
	pb "go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
)

type raw interface {
	Campaign() error
	HasReady() bool
	Ready() upstream.Ready
	Advance(upstream.Ready)
	ReadIndex([]byte)
	Step(*pb.Message) error
}

// Compare each Ready with the pinned module. Include a read before the
// leader's first commit, overlapping rounds, delayed acks and a term change.
func TestReadIndexParity(t *testing.T) {
	for _, async := range []bool{false, true} {
		var nodes [2]raw
		var stores [2]*upstream.MemoryStorage
		for i := range nodes {
			st := upstream.NewMemoryStorage()
			stores[i] = st
			if err := st.ApplySnapshot(&pb.Snapshot{Metadata: &pb.SnapshotMetadata{Term: new(uint64(1)), Index: new(uint64(1)), ConfState: &pb.ConfState{Voters: []uint64{1, 2, 3}}}}); err != nil {
				t.Fatal(err)
			}
			if err := st.SetHardState(&pb.HardState{Term: new(uint64(1)), Commit: new(uint64(1))}); err != nil {
				t.Fatal(err)
			}
			cfg := upstream.Config{ID: 1, Storage: st, Applied: 1, HeartbeatTick: 1, ElectionTick: 10, MaxInflightMsgs: 16, MaxSizePerMsg: 1 << 20, AsyncStorageWrites: async, Logger: &upstream.DefaultLogger{Logger: log.New(io.Discard, "", 0)}}
			var err error
			if i == 0 {
				nodes[i], err = upstream.NewRawNode(&cfg)
			} else {
				nodes[i], err = core.NewRawNode((*core.Config)(&cfg))
			}
			if err != nil {
				t.Fatal(err)
			}
			if err = nodes[i].Campaign(); err != nil {
				t.Fatal(err)
			}
		}
		reads := 0
		step := func(m *pb.Message) {
			for _, n := range nodes {
				if err := n.Step(proto.Clone(m).(*pb.Message)); err != nil {
					t.Fatal(err)
				}
			}
		}
		drain := func() []byte {
			var ctx []byte
			for nodes[0].HasReady() || nodes[1].HasReady() {
				if nodes[0].HasReady() != nodes[1].HasReady() {
					t.Fatal("different Ready availability")
				}
				a, b := nodes[0].Ready(), nodes[1].Ready()
				if !proto.Equal(a.HardState, b.HardState) || !reflect.DeepEqual(a.SoftState, b.SoftState) || a.MustSync != b.MustSync || !reflect.DeepEqual(a.ReadStates, b.ReadStates) || len(a.Messages) != len(b.Messages) || len(a.Entries) != len(b.Entries) || len(a.CommittedEntries) != len(b.CommittedEntries) {
					t.Fatalf("Ready mismatch %+v %+v", a, b)
				}
				for i, e := range a.Entries {
					if !proto.Equal(e, b.Entries[i]) {
						t.Fatal("different entries")
					}
				}
				for i, e := range a.CommittedEntries {
					if !proto.Equal(e, b.CommittedEntries[i]) {
						t.Fatal("different committed entries")
					}
				}
				reads += len(a.ReadStates)
				for i, m := range a.Messages {
					if !proto.Equal(m, b.Messages[i]) {
						t.Fatalf("message mismatch %v %v", m, b.Messages[i])
					}
					if m.GetType() == pb.MsgHeartbeat {
						ctx = bytes.Clone(m.Context)
					}
				}
				for i, rd := range []upstream.Ready{a, b} {
					if rd.HardState != nil {
						if err := stores[i].SetHardState(rd.HardState); err != nil {
							t.Fatal(err)
						}
					}
					if err := stores[i].Append(rd.Entries); err != nil {
						t.Fatal(err)
					}
					if !async {
						nodes[i].Advance(rd)
						continue
					}
					for _, m := range rd.Messages {
						if upstream.IsLocalMsgTarget(m.GetTo()) {
							for _, resp := range m.Responses {
								if resp.GetTo() == 1 {
									if err := nodes[i].Step(resp); err != nil {
										t.Fatal(err)
									}
								}
							}
						}
					}
				}
				if async {
					opt := nodes[1].(*core.RawNode)
					for _, m := range b.Messages {
						opt.ReleaseHeartbeat(m)
					}
					opt.ReleaseSlices(b.Messages, b.ReadStates)
				}
			}
			return ctx
		}
		msg := func(kind pb.MessageType, term uint64) *pb.Message {
			return &pb.Message{Type: kind.Enum(), From: new(uint64(2)), To: new(uint64(1)), Term: &term}
		}
		drain()
		step(msg(pb.MsgVoteResp, 2))
		drain()
		read := func(s string) {
			for _, n := range nodes {
				n.ReadIndex([]byte(s))
			}
		}
		read("before commit")
		drain()
		app := msg(pb.MsgAppResp, 2)
		app.Index = new(uint64(2))
		step(app)
		first := drain()
		ack := msg(pb.MsgHeartbeatResp, 2)
		ack.Context = first
		step(ack)
		drain()
		for range 4 {
			read("one")
			read("two")
			next := drain()
			step(ack)
			drain()
			ack.Context = next
			step(ack)
			drain()
		}
		if reads != 9 {
			t.Fatalf("confirmed %d reads", reads)
		}
		read("lost")
		drain()
		beat := msg(pb.MsgHeartbeat, 3)
		beat.Context = []byte("12345678")
		step(beat)
		drain()
		if reads != 9 {
			t.Fatal("read survived term change")
		}
	}
}
