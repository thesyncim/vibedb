package histcheck

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"sort"

	"github.com/thesyncim/vibedb/internal/bytemap"
	"github.com/thesyncim/vibedb/internal/hlc"
)

// Kind is the client-visible operation class.
type Kind string

const (
	// KindWrite is a single-key or multi-key (possibly multi-group)
	// transactional write. Every mutation of one write commits atomically at
	// one commit timestamp or not at all.
	KindWrite Kind = "write"
	// KindLeaderRead is a linearizable read of exactly one key.
	KindLeaderRead Kind = "leader_read"
	// KindSnapshotRead reads a set of keys, possibly spanning groups, as of
	// one timestamp T reported by the system. T may be absent: today's
	// per-group-cut reads report none, and only atomic visibility is checked.
	KindSnapshotRead Kind = "snapshot_read"
	// KindStaleRead is a bounded-staleness snapshot read: it reports T and
	// carries the requested staleness bound.
	KindStaleRead Kind = "stale_read"
	// KindStrongRead is a linearizable read of a set of keys, possibly
	// spanning groups, answered as of one timestamp T it reports. It is
	// checked as a snapshot read at T and, per key, as a linearizable read.
	KindStrongRead Kind = "strong_read"
)

// Outcome is what the client learned about an operation.
type Outcome string

const (
	// OK means the operation took effect and its results are reported.
	OK Outcome = "ok"
	// Fail is a definite failure: a write did not and will never apply.
	Fail Outcome = "fail"
	// Unknown means the client cannot tell. A write may apply at any later
	// time; an unknown read carries no information.
	Unknown Outcome = "unknown"
	// Refused is an explicit refusal, such as history-unavailable. It is a
	// definite non-execution and is never a violation.
	Refused Outcome = "refused"
)

// Never is the completion instant of an operation whose client never saw a
// response.
const Never int64 = math.MaxInt64

// Mutation is one key of a write: a put of Value, or a delete.
type Mutation struct {
	Key    string
	Value  string
	Delete bool
}

// Observation is one key of a read: the value seen, or absence.
type Observation struct {
	Key    string
	Value  string
	Absent bool
}

// Op is one client operation. Invoke and Complete are real-time instants in
// nanoseconds on the recorder's clock, the reference clock of the history.
type Op struct {
	ID       uint64
	Session  string
	Kind     Kind
	Invoke   int64
	Complete int64
	Outcome  Outcome
	// Writes are the mutations of a KindWrite.
	Writes []Mutation
	// Reads are the observations of a read kind.
	Reads []Observation
	// TS is the commit timestamp of an OK write or the read timestamp T of a
	// snapshot or stale read. HasTS reports whether the system exposed it.
	TS    hlc.Timestamp
	HasTS bool
	// Staleness is the requested bound of a KindStaleRead, in nanoseconds.
	Staleness int64
	// Gateway names the frontend that served the operation, when known.
	Gateway string
	// Groups names the Raft groups a write touched, when known. Writes that
	// share a key always share a group, whether or not Groups is set.
	Groups []string
}

// History is a set of operations. Order is irrelevant; the checker orders
// by the recorded instants.
type History struct {
	Ops []Op
}

// Validate enforces the input contract the checks rely on. In particular,
// every put names a value unique across the history for its key, so an
// observed value identifies exactly one writer.
func (h *History) Validate() error {
	ids := make(map[uint64]struct{}, len(h.Ops))
	puts := make(map[[2]string]uint64)
	var sessions keyIntLists
	var keys bytemap.Set
	for i := range h.Ops {
		op := &h.Ops[i]
		if _, dup := ids[op.ID]; dup {
			return fmt.Errorf("histcheck: duplicate op id %d", op.ID)
		}
		ids[op.ID] = struct{}{}
		switch op.Outcome {
		case OK, Fail, Unknown, Refused:
		default:
			return fmt.Errorf("histcheck: op %d: invalid outcome %q", op.ID, op.Outcome)
		}
		if op.Complete < op.Invoke {
			return fmt.Errorf("histcheck: op %d completes before it is invoked", op.ID)
		}
		if op.Complete == Never && op.Outcome != Unknown {
			return fmt.Errorf("histcheck: op %d has no completion but outcome %q", op.ID, op.Outcome)
		}
		switch op.Kind {
		case KindWrite:
			if len(op.Writes) == 0 || len(op.Reads) != 0 {
				return fmt.Errorf("histcheck: write %d needs mutations and no observations", op.ID)
			}
			if op.HasTS && op.Outcome != OK {
				return fmt.Errorf("histcheck: write %d reports a commit timestamp without OK", op.ID)
			}
			keys.Reset()
			keys.Reserve(len(op.Writes))
			for _, m := range op.Writes {
				if keys.HasString(m.Key) {
					return fmt.Errorf("histcheck: write %d mutates %q twice", op.ID, m.Key)
				}
				keys.AddString(m.Key)
				if m.Delete {
					if m.Value != "" {
						return fmt.Errorf("histcheck: write %d deletes %q with a value", op.ID, m.Key)
					}
					continue
				}
				if m.Value == "" {
					return fmt.Errorf("histcheck: write %d puts an empty value on %q", op.ID, m.Key)
				}
				pair := [2]string{m.Key, m.Value}
				if other, dup := puts[pair]; dup {
					return fmt.Errorf("histcheck: writes %d and %d both put %q=%q; values must be unique per key",
						other, op.ID, m.Key, m.Value)
				}
				puts[pair] = op.ID
			}
		case KindLeaderRead, KindSnapshotRead, KindStaleRead, KindStrongRead:
			if len(op.Writes) != 0 || (op.Outcome == OK && len(op.Reads) == 0) {
				return fmt.Errorf("histcheck: read %d needs observations and no mutations", op.ID)
			}
			if op.Kind == KindLeaderRead && op.Outcome == OK && len(op.Reads) != 1 {
				return fmt.Errorf("histcheck: leader read %d must observe exactly one key", op.ID)
			}
			if op.Kind == KindLeaderRead && op.HasTS {
				return fmt.Errorf("histcheck: leader read %d reports a timestamp", op.ID)
			}
			if op.Kind == KindStaleRead && (op.Staleness <= 0 || (op.Outcome == OK && !op.HasTS)) {
				return fmt.Errorf("histcheck: stale read %d needs a positive bound and, when OK, T", op.ID)
			}
			keys.Reset()
			keys.Reserve(len(op.Reads))
			for _, o := range op.Reads {
				if keys.HasString(o.Key) {
					return fmt.Errorf("histcheck: read %d observes %q twice", op.ID, o.Key)
				}
				keys.AddString(o.Key)
				if o.Absent == (o.Value != "") {
					return fmt.Errorf("histcheck: read %d key %q must be either absent or a value", op.ID, o.Key)
				}
			}
		default:
			return fmt.Errorf("histcheck: op %d: invalid kind %q", op.ID, op.Kind)
		}
		if op.Session != "" && op.Complete != Never {
			// A session moves on after an op it never saw complete; that op
			// stays open-ended and is exempt from the sequencing check.
			sessions.add(op.Session, i)
		}
	}
	for sIdx, members := range sessions.lists {
		name := sessions.keys[sIdx]
		sort.Slice(members, func(a, b int) bool { return h.Ops[members[a]].Invoke < h.Ops[members[b]].Invoke })
		for i := 1; i < len(members); i++ {
			prev, cur := &h.Ops[members[i-1]], &h.Ops[members[i]]
			if prev.Complete >= cur.Invoke {
				return fmt.Errorf("histcheck: session %q overlaps ops %d and %d; a session is sequential",
					name, prev.ID, cur.ID)
			}
		}
	}
	return nil
}

// The JSON-lines encoding: one object per line, one line per operation.
//
//	{"id":7,"session":"c1","kind":"write","invoke_ns":10,"complete_ns":20,"outcome":"ok",
//	 "ts":{"wall_ns":15,"logical":0},"writes":[{"key":"a","value":"v7"},{"key":"b","delete":true}]}
//	{"id":8,"kind":"snapshot_read","invoke_ns":30,"complete_ns":40,"outcome":"ok",
//	 "ts":{"wall_ns":25,"logical":3},"reads":[{"key":"a","value":"v7"},{"key":"b","absent":true}]}
//	{"id":9,"kind":"stale_read","invoke_ns":50,"complete_ns":60,"outcome":"refused","staleness_ns":1000000,
//	 "reads":[{"key":"a","absent":true}]}
//
// Fields: id (unique), session (optional; ops of one session never overlap),
// kind, invoke_ns, complete_ns (omitted only for an unknown outcome the
// client never saw complete), outcome (ok, fail, unknown, refused), ts
// (optional; wall_ns is the HLC wall component in nanoseconds and logical
// the HLC logical counter), writes, reads, staleness_ns (stale reads),
// gateway (optional frontend name), groups (optional, the Raft groups a
// write touched). Kinds: write, leader_read, snapshot_read, stale_read,
// strong_read. Unknown fields are rejected. A refused or failed read may list the keys it
// asked for with absent set; they are ignored.
type jsonTS struct {
	Wall    int64 `json:"wall_ns"`
	Logical int32 `json:"logical"`
}

type jsonMutation struct {
	Key    string `json:"key"`
	Value  string `json:"value,omitempty"`
	Delete bool   `json:"delete,omitempty"`
}

type jsonObservation struct {
	Key    string `json:"key"`
	Value  string `json:"value,omitempty"`
	Absent bool   `json:"absent,omitempty"`
}

type jsonOp struct {
	ID        uint64            `json:"id"`
	Session   string            `json:"session,omitempty"`
	Kind      Kind              `json:"kind"`
	Invoke    int64             `json:"invoke_ns"`
	Complete  *int64            `json:"complete_ns,omitempty"`
	Outcome   Outcome           `json:"outcome"`
	TS        *jsonTS           `json:"ts,omitempty"`
	Writes    []jsonMutation    `json:"writes,omitempty"`
	Reads     []jsonObservation `json:"reads,omitempty"`
	Staleness int64             `json:"staleness_ns,omitempty"`
	Gateway   string            `json:"gateway,omitempty"`
	Groups    []string          `json:"groups,omitempty"`
}

func toJSON(op Op) jsonOp {
	out := jsonOp{ID: op.ID, Session: op.Session, Kind: op.Kind, Invoke: op.Invoke,
		Outcome: op.Outcome, Staleness: op.Staleness, Gateway: op.Gateway, Groups: op.Groups}
	if op.Complete != Never {
		complete := op.Complete
		out.Complete = &complete
	}
	if op.HasTS {
		out.TS = &jsonTS{Wall: op.TS.WallTime, Logical: op.TS.Logical}
	}
	for _, m := range op.Writes {
		out.Writes = append(out.Writes, jsonMutation(m))
	}
	for _, o := range op.Reads {
		out.Reads = append(out.Reads, jsonObservation(o))
	}
	return out
}

// MarshalOp encodes one operation as a single JSON line without the newline.
func MarshalOp(op Op) ([]byte, error) {
	return json.Marshal(toJSON(op))
}

// WriteJSONLines writes h as JSON lines.
func WriteJSONLines(w io.Writer, h *History) error {
	buffered := bufio.NewWriter(w)
	for _, op := range h.Ops {
		line, err := MarshalOp(op)
		if err != nil {
			return err
		}
		buffered.Write(line)
		buffered.WriteByte('\n')
	}
	return buffered.Flush()
}

// ReadJSONLines decodes and validates a JSON-lines history. Blank lines are
// skipped; anything else that is not exactly one known-field object fails.
func ReadJSONLines(r io.Reader) (*History, error) {
	h := &History{}
	scanner := bufio.NewScanner(r)
	scanner.Buffer(make([]byte, 64<<10), 64<<20)
	line := 0
	for scanner.Scan() {
		line++
		raw := bytes.TrimSpace(scanner.Bytes())
		if len(raw) == 0 {
			continue
		}
		decoder := json.NewDecoder(bytes.NewReader(raw))
		decoder.DisallowUnknownFields()
		var in jsonOp
		if err := decoder.Decode(&in); err != nil {
			return nil, fmt.Errorf("histcheck: line %d: %w", line, err)
		}
		if decoder.More() {
			return nil, fmt.Errorf("histcheck: line %d: trailing data", line)
		}
		op := Op{ID: in.ID, Session: in.Session, Kind: in.Kind, Invoke: in.Invoke,
			Complete: Never, Outcome: in.Outcome, Staleness: in.Staleness, Gateway: in.Gateway, Groups: in.Groups}
		if in.Complete != nil {
			op.Complete = *in.Complete
		}
		if in.TS != nil {
			op.TS, op.HasTS = hlc.Timestamp{WallTime: in.TS.Wall, Logical: in.TS.Logical}, true
		}
		for _, m := range in.Writes {
			op.Writes = append(op.Writes, Mutation(m))
		}
		for _, o := range in.Reads {
			op.Reads = append(op.Reads, Observation(o))
		}
		h.Ops = append(h.Ops, op)
	}
	if err := scanner.Err(); err != nil {
		return nil, err
	}
	if err := h.Validate(); err != nil {
		return nil, err
	}
	return h, nil
}

var errBudget = errors.New("histcheck: search budget exhausted")
