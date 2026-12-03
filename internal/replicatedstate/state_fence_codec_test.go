package replicatedstate

import (
	"bytes"
	"encoding/binary"
	"errors"
	"math"
	"testing"

	"github.com/thesyncim/vibedb/internal/hlc"
)

func fenceCodecState() State {
	state := codecState()
	state.Applied = 10
	state.LastKind = RecordNormal
	state.CommitClock = hlc.Timestamp{WallTime: 1, Logical: 1}
	state.SessionCount = 1
	state.SessionSlotCount = 4
	state.AuthorityBindingCount = 1
	return state
}

func TestStateFenceRoundTripAndCompactGeometry(t *testing.T) {
	for _, tc := range []struct {
		name string
		set  func(*State)
	}{
		{"origin_only", func(s *State) { s.FenceOriginDigest[0] = 1 }},
		{"current_fence", func(s *State) { s.FenceOriginDigest[0], s.FenceApplied = 1, 10 }},
		{"history", func(s *State) {
			s.FenceOriginDigest[0], s.FenceApplied = 1, 7
			s.HistoricalFenceCount, s.HistoricalFenceSlots = 2, 3
		}},
		{"unfenced_only", func(s *State) { s.UnfencedSessionSlots = 4 }},
		{"combined", func(s *State) {
			s.FenceOriginDigest[0], s.FenceApplied = 1, 7
			s.HistoricalFenceCount, s.HistoricalFenceSlots, s.UnfencedSessionSlots = 2, 3, 1
			s.RelationPlacementDigest[0] = 9
			s.RequestLedgerRows, s.RequestLedgerResidentBytes = 1, 100
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			state := fenceCodecState()
			tc.set(&state)
			encoded, err := AppendState(nil, state)
			if err != nil {
				t.Fatal(err)
			}
			if got := binary.LittleEndian.Uint16(encoded[12:14]); got != stateFenceHeaderBytes {
				t.Fatalf("header = %d, want %d", got, stateFenceHeaderBytes)
			}
			if !bytes.Equal(encoded[552:584], state.FenceOriginDigest[:]) {
				t.Fatal("incorrect fence origin bytes")
			}
			for i, want := range []uint64{state.FenceApplied, state.HistoricalFenceCount,
				state.HistoricalFenceSlots, state.UnfencedSessionSlots} {
				if got := binary.LittleEndian.Uint64(encoded[584+i*8 : 592+i*8]); got != want {
					t.Fatalf("fence field %d = %d, want %d", i, got, want)
				}
			}
			decoded, err := OpenState(encoded)
			if err != nil || !equalState(decoded, state) {
				t.Fatalf("round trip state = %+v, err = %v", decoded, err)
			}
			reencoded, err := AppendState(nil, decoded)
			if err != nil || !bytes.Equal(encoded, reencoded) {
				t.Fatalf("noncanonical round trip: %v", err)
			}
		})
	}

	for _, placement := range []bool{false, true} {
		state := fenceCodecState()
		wantHeader := stateHeaderBytes
		if placement {
			state.RelationPlacementDigest[0] = 1
			wantHeader = stateRelationPlacementHeaderBytes
		}
		encoded, err := AppendState(nil, state)
		if err != nil {
			t.Fatal(err)
		}
		if got := binary.LittleEndian.Uint16(encoded[12:14]); int(got) != wantHeader {
			t.Fatalf("zero fence header = %d, want %d", got, wantHeader)
		}
		decoded, err := OpenState(encoded)
		if err != nil || !equalState(decoded, state) || stateHasFence(decoded) {
			t.Fatalf("zero fence round trip = %+v, err = %v", decoded, err)
		}
	}
}

func TestStateFenceRejectsInvalidCounters(t *testing.T) {
	valid := fenceCodecState()
	valid.FenceOriginDigest[0], valid.FenceApplied = 1, 7
	valid.HistoricalFenceCount, valid.HistoricalFenceSlots, valid.UnfencedSessionSlots = 2, 3, 1
	encoded, err := AppendState(nil, valid)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name   string
		offset int
		value  uint64
		set    func(*State)
	}{
		{"future_applied", 584, 11, func(s *State) { s.FenceApplied = 11 }},
		{"history_without_applied", 584, 0, func(s *State) { s.FenceApplied = 0 }},
		{"count_exceeds_slots", 592, 4, func(s *State) { s.HistoricalFenceCount = 4 }},
		{"history_exceeds_total", 600, 5, func(s *State) { s.HistoricalFenceSlots = 5 }},
		{"combined_exceeds_total", 608, 2, func(s *State) { s.UnfencedSessionSlots = 2 }},
		{"history_overflow", 600, math.MaxUint64, func(s *State) { s.HistoricalFenceSlots = math.MaxUint64 }},
		{"unfenced_overflow", 608, math.MaxUint64, func(s *State) { s.UnfencedSessionSlots = math.MaxUint64 }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			invalid := valid
			tc.set(&invalid)
			dst := []byte("prefix")
			got, err := AppendState(dst, invalid)
			if !errors.Is(err, ErrStateCorrupt) || !bytes.Equal(got, dst) {
				t.Fatalf("invalid encode = %x, %v", got, err)
			}
			bad := bytes.Clone(encoded)
			binary.LittleEndian.PutUint64(bad[tc.offset:tc.offset+8], tc.value)
			sealRecord(bad, stateChecksumDomain)
			if _, err := OpenState(bad); !errors.Is(err, ErrStateCorrupt) {
				t.Fatalf("invalid decode = %v", err)
			}
		})
	}
	for _, history := range []bool{false, true} {
		invalid := valid
		invalid.FenceOriginDigest = [32]byte{}
		if !history {
			invalid.HistoricalFenceCount, invalid.HistoricalFenceSlots = 0, 0
		}
		if _, err := AppendState(nil, invalid); !errors.Is(err, ErrStateCorrupt) {
			t.Fatalf("missing origin (history %t) encode error = %v", history, err)
		}
		bad := bytes.Clone(encoded)
		clear(bad[552:584])
		if !history {
			clear(bad[592:608])
		}
		sealRecord(bad, stateChecksumDomain)
		if _, err := OpenState(bad); !errors.Is(err, ErrStateCorrupt) {
			t.Fatalf("missing origin (history %t) decode error = %v", history, err)
		}
	}
}

func TestStateFenceRejectsMalformedExtension(t *testing.T) {
	state := fenceCodecState()
	state.FenceOriginDigest[0] = 1
	// A preceding populated extension must not make an empty fence extension
	// canonical: the shorter relation-placement envelope is its unique encoding.
	state.RelationPlacementDigest[0] = 1
	encoded, err := AppendState(nil, state)
	if err != nil {
		t.Fatal(err)
	}
	empty := bytes.Clone(encoded)
	clear(empty[552:616])
	sealRecord(empty, stateChecksumDomain)
	if _, err := OpenState(empty); !errors.Is(err, ErrStateCorrupt) {
		t.Fatalf("empty fence extension error = %v", err)
	}
	for n := 0; n < len(encoded); n++ {
		if _, err := OpenState(encoded[:n]); !errors.Is(err, ErrStateCorrupt) {
			t.Fatalf("truncated length %d error = %v", n, err)
		}
	}
	for _, header := range []uint16{537, 599, 601} {
		bad := bytes.Clone(encoded)
		binary.LittleEndian.PutUint16(bad[12:14], header)
		sealRecord(bad, stateChecksumDomain)
		if _, err := OpenState(bad); !errors.Is(err, ErrStateCorrupt) {
			t.Fatalf("unknown header %d error = %v", header, err)
		}
	}
}

func TestStateFenceDoesNotAddCodecAllocations(t *testing.T) {
	base := fenceCodecState()
	fenced := base
	fenced.FenceOriginDigest[0], fenced.FenceApplied = 1, 7
	fenced.HistoricalFenceCount, fenced.HistoricalFenceSlots, fenced.UnfencedSessionSlots = 2, 3, 1
	measure := func(state State) (float64, float64) {
		buf := make([]byte, 0, MaxStateEnvelopeBytes)
		encode := testing.AllocsPerRun(100, func() {
			var err error
			buf, err = AppendState(buf[:0], state)
			if err != nil {
				t.Fatal(err)
			}
		})
		decode := testing.AllocsPerRun(100, func() {
			if _, err := OpenState(buf); err != nil {
				t.Fatal(err)
			}
		})
		return encode, decode
	}
	baseEncode, baseDecode := measure(base)
	fenceEncode, fenceDecode := measure(fenced)
	if fenceEncode != baseEncode || fenceDecode != baseDecode {
		t.Fatalf("fence allocations encode/decode = %g/%g, baseline = %g/%g",
			fenceEncode, fenceDecode, baseEncode, baseDecode)
	}
}

func TestStateFenceSystemRowCount(t *testing.T) {
	state := fenceCodecState()
	base, ok := stateSystemRowCount(state)
	if !ok {
		t.Fatal("invalid base row count")
	}
	state.HistoricalFenceCount = 2
	state.HistoricalFenceSlots = 3
	state.UnfencedSessionSlots = 1
	if got, ok := stateSystemRowCount(state); !ok || got != base+2 {
		t.Fatalf("historical row count = %d, %t, want %d, true", got, ok, base+2)
	}
	// Exercise arithmetic independently of the stricter envelope bounds.
	state.HistoricalFenceCount = math.MaxUint64 - base
	if got, ok := stateSystemRowCount(state); !ok || got != math.MaxUint64 {
		t.Fatalf("maximum row count = %d, %t", got, ok)
	}
	state.HistoricalFenceCount++
	if _, ok := stateSystemRowCount(state); ok {
		t.Fatal("accepted overflowing historical row count")
	}
}

func TestStateTransitionRefusalRoundTripAndBound(t *testing.T) {
	state := fenceCodecState()
	state.FenceOriginDigest[0], state.FenceApplied = 1, 7
	state.TransitionRefusal = TransitionRefusal{
		Applied: 9, Reason: TransitionRefusedActiveTransactions, Digest: [32]byte{7},
	}
	encoded, err := AppendState(nil, state)
	if err != nil {
		t.Fatal(err)
	}
	if got := binary.LittleEndian.Uint16(encoded[12:14]); got != stateRefusalHeaderBytes {
		t.Fatalf("header = %d, want %d", got, stateRefusalHeaderBytes)
	}
	decoded, err := OpenState(encoded)
	if err != nil || !equalState(decoded, state) {
		t.Fatalf("round trip state = %+v, err = %v", decoded, err)
	}
	// A refusal without a fence keeps the fence extension present but empty.
	state.FenceOriginDigest, state.FenceApplied = [32]byte{}, 0
	encoded, err = AppendState(nil, state)
	if err != nil {
		t.Fatal(err)
	}
	if decoded, err = OpenState(encoded); err != nil || !equalState(decoded, state) {
		t.Fatalf("refusal-only round trip = %+v, err = %v", decoded, err)
	}
	for name, mutate := range map[string]func(*State){
		"future index": func(s *State) { s.TransitionRefusal.Applied = s.Applied + 1 },
		"no reason":    func(s *State) { s.TransitionRefusal.Reason = TransitionRefusedNone },
		"no digest":    func(s *State) { s.TransitionRefusal.Digest = [32]byte{} },
		"kind without record": func(s *State) {
			s.LastKind = RecordTransitionRefused
			s.CommitClock = hlc.Timestamp{WallTime: 1, Logical: 1}
			s.TransitionRefusal.Applied = s.Applied - 1
		},
	} {
		bad := state
		mutate(&bad)
		if _, err := AppendState(nil, bad); !errors.Is(err, ErrStateCorrupt) {
			t.Fatalf("%s: AppendState error = %v", name, err)
		}
	}
}

// TestStateExecutionSessionLapseCountRoundTrip pins the execution-session
// extension: a nonzero lapse count alone selects it, with or without the
// lower extensions populated, and a zero count never uses it.
func TestStateExecutionSessionLapseCountRoundTrip(t *testing.T) {
	for _, tc := range []struct {
		name string
		set  func(*State)
	}{
		{"lapse_only", func(s *State) {}},
		{"with_refusal", func(s *State) {
			s.FenceOriginDigest[0], s.FenceApplied = 1, 7
			s.TransitionRefusal = TransitionRefusal{
				Applied: 9, Reason: TransitionRefusedActiveTransactions, Digest: [32]byte{7},
			}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			state := fenceCodecState()
			state.ExecutionSessionLapseCount = 1
			tc.set(&state)
			encoded, err := AppendState(nil, state)
			if err != nil {
				t.Fatal(err)
			}
			if got := binary.LittleEndian.Uint16(encoded[12:14]); got != stateExecutionSessionHeaderBytes {
				t.Fatalf("header = %d, want %d", got, stateExecutionSessionHeaderBytes)
			}
			if got := binary.LittleEndian.Uint64(encoded[664:672]); got != 1 {
				t.Fatalf("lapse count bytes = %d", got)
			}
			decoded, err := OpenState(encoded)
			if err != nil || !equalState(decoded, state) {
				t.Fatalf("round trip state = %+v, err = %v", decoded, err)
			}
			base := decoded
			base.ExecutionSessionLapseCount = 0
			withLapse, okLapse := stateSystemRowCount(decoded)
			without, okBase := stateSystemRowCount(base)
			if !okLapse || !okBase || withLapse != without+1 {
				t.Fatalf("system row count %d (%t), without lapse rows %d (%t)", withLapse, okLapse, without, okBase)
			}
			// The same envelope with a zero count is noncanonical.
			empty := bytes.Clone(encoded)
			clear(empty[664:672])
			sealRecord(empty, stateChecksumDomain)
			if _, err := OpenState(empty); !errors.Is(err, ErrStateCorrupt) {
				t.Fatalf("empty execution-session extension opened: %v", err)
			}
		})
	}
	state := fenceCodecState()
	state.ExecutionSessionLapseCount = state.SessionCount + 1
	if _, err := AppendState(nil, state); !errors.Is(err, ErrStateCorrupt) {
		t.Fatalf("lapse count above the session count: %v", err)
	}
}
