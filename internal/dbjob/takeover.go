package dbjob

import (
	"context"
	"encoding/binary"
	"errors"
	"strings"
	"time"
)

// Pulse is a catalog revision, never a wall-clock deadline. A peer must
// observe the same owner and pulse over a full local monotonic interval.
// The compare-and-swap below is the fence, not the failure detector.
const (
	JobInterval = 5 * time.Second
	jobSilence  = 6 * JobInterval
)

type observation struct {
	node  string
	pulse uint64
	since time.Time
}
type Monitor struct {
	Registry *Registry
	seen     map[uint64]observation
	rows     []Record
	cursor   int
	// Recovering holds the job ID currently being cleaned up by this monitor.
	Recovering uint64
	buf        []byte
}

// cleaning reports a failed job its own coordinator left for a monitor to
// settle under its checkpoint token.
func cleaning(state string) bool { return state == "cleaning" || state == "cleaning_commit" }

// uncleaned is the cleaning state a failed settlement of a claim returns to.
func uncleaned(state string) string {
	switch state {
	case "recovering":
		return "cleaning"
	case "recovering_commit":
		return "cleaning_commit"
	}
	return ""
}

func reclaiming(state string) bool {
	return state == "recovering" || state == "recovering_cancel" || state == "recovering_commit"
}

// Settlement and resumption own the job exclusively. A stale worker
// must not clear the checkpoint or turn a sealed cleanup into a discard.
func recoveryOwned(state string) bool {
	return reclaiming(state) || cleaning(state) || state == "resume_pending"
}

func (m *Monitor) Tick(ctx context.Context, now time.Time, offer func(Record) bool) error {
	r := m.Registry
	raw, err := r.Store.LoadJobs(ctx)
	if err != nil {
		return err
	}
	if len(raw) == 0 || len(raw) >= 13 && binary.LittleEndian.Uint16(raw[9:]) == 0 {
		m.seen = nil
		return nil
	}
	if len(raw) < 13 {
		return ErrJobDirectory
	}
	n := int(binary.LittleEndian.Uint16(raw[9:])) + int(binary.LittleEndian.Uint16(raw[11:])) + 2
	if n > maxActive+historyLimit+2 {
		return ErrJobDirectory
	}
	if cap(m.rows) < n {
		m.rows = make([]Record, n)
	} else {
		m.rows = m.rows[:n]
	}
	defer clear(m.rows)
	var d directory
	if err := decodeInto(raw, &d, m.rows); err != nil {
		return err
	}
	for id := range m.seen {
		if d.index(id) < 0 {
			delete(m.seen, id)
		}
	}
	local := false
	var candidate Record
	for index := range d.Active {
		a := d.Active[(m.cursor+index)%len(d.Active)]
		if a.Coordinator == r.Coordinator {
			if !recoveryOwned(a.State) || a.ID == m.Recovering {
				local = true
				d.Active[(m.cursor+index)%len(d.Active)].Pulse = d.Revision + 1
			}
			if recoveryOwned(a.State) && candidate.ID == 0 {
				candidate = a
			}
			continue
		}
		prev, ok := m.seen[a.ID]
		if !ok || prev.node != a.Coordinator || prev.pulse != a.Pulse {
			if m.seen == nil {
				m.seen = make(map[uint64]observation)
			}
			node := prev.node
			if node != a.Coordinator {
				node = strings.Clone(a.Coordinator)
			}
			m.seen[a.ID] = observation{node, a.Pulse, now}
		} else if now.Sub(prev.since) >= jobSilence && candidate.ID == 0 {
			candidate = a
		}
	}
	if local {
		// Use the observed bytes as the compare value. A concurrent change
		// invalidates this snapshot. Retry against fresh data on contention.
		d.Revision++
		m.buf, err = encodeInto(m.buf, &d)
		if err != nil {
			return err
		}
		swapped, err := r.Store.SwapJobs(ctx, raw, m.buf)
		if err != nil {
			return err
		}
		if !swapped {
			return update(ctx, r.Store, func(cur *directory) (bool, error) {
				changed := false
				for i := range cur.Active {
					a := &cur.Active[i]
					if a.Coordinator == r.Coordinator && (!recoveryOwned(a.State) || a.ID == m.Recovering) {
						a.Pulse = cur.Revision + 1
						changed = true
					}
				}
				return changed, nil
			})
		}
	}
	if candidate.ID != 0 && offer(candidate) {
		m.cursor = (d.index(candidate.ID) + 1) % len(d.Active)
		delete(m.seen, candidate.ID)
	}
	return nil
}

// Settle cleans up an abandoned job's private physical state under its
// checkpoint token. For a job that was sealed before it failed it may instead
// complete the change, when durable state shows the change already passed its
// point of no return; committed reports that it did.
type Settle func(context.Context, Record) (committed bool, err error)

// RecoverOne can be called concurrently on different nodes. No private
// state is touched before a successful conditional ownership transition.
//
// A sealed (committing) job with a checkpoint is not unknown: its token still
// names private state that only it can release, so it is claimed and settled
// like an unsealed one. Without that, a job that sealed and then failed before
// activation retained its shadow and blocked every later DDL on the table.
func (r *Registry) RecoverOne(ctx context.Context, a Record, discard Settle) error {
	var claim Record
	err := update(ctx, r.Store, func(d *directory) (bool, error) {
		claim = Record{}
		i := d.index(a.ID)
		if i < 0 || d.Active[i] != a {
			return false, nil
		}
		state := "interrupted"
		if a.State == "cancelling" || a.State == "recovering_cancel" {
			state = "cancelled"
		}
		if a.Checkpoint == "" {
			if a.State == "committing" {
				state = "unknown"
			}
			d.finish(i, state)
			return true, nil
		}
		if discard == nil {
			return false, ErrJobLost
		}
		claim = a
		claim.Coordinator = r.Coordinator
		// A pulse may advance during settlement and a coordinator may
		// reclaim its own work. Fence each claim independently of both.
		claim.Attempt = d.Revision + 1
		// Retrying a failed cleanup locally must not extend its lease forever.
		// A different authorized peer can still take over after jobSilence.
		if a.Coordinator != r.Coordinator || !reclaiming(a.State) && !cleaning(a.State) {
			claim.Pulse = d.Revision + 1
		}
		// A sealed job keeps its plan and its sealed origin through the claim:
		// settlement may have to complete the change rather than discard it.
		claim.State = "recovering"
		if state == "cancelled" {
			claim.State = "recovering_cancel"
		} else if a.State == "committing" || a.State == "cleaning_commit" || a.State == "recovering_commit" {
			claim.State = "recovering_commit"
		}
		d.Active[i] = claim
		return true, nil
	})
	if err != nil || claim.ID == 0 {
		return err
	}
	committed, err := discard(ctx, claim)
	if err != nil {
		// A failed settlement hands the job back to the cleaning state, so
		// "recovering" always means a settlement is in flight and the next
		// DDL on the table (or a monitor) can claim it again.
		if back := uncleaned(claim.State); back != "" {
			err = errors.Join(err, update(context.WithoutCancel(ctx), r.Store, func(d *directory) (bool, error) {
				i := d.index(a.ID)
				if i < 0 {
					return false, nil
				}
				if cur := d.Active[i]; cur.State != claim.State || cur.Coordinator != r.Coordinator || cur.Attempt != claim.Attempt {
					return false, nil
				}
				// Return an unsuccessful local retry to the exact observed
				// cleaning record. A peer that already waited jobSilence
				// can still take over. The next claim gets a fresh revision.
				if a.State == back && a.Coordinator == r.Coordinator {
					d.Active[i].Attempt = a.Attempt
				}
				d.Active[i].State = back
				return true, nil
			}))
		}
		return err
	}
	return update(ctx, r.Store, func(d *directory) (bool, error) {
		i := d.index(a.ID)
		if i < 0 {
			return false, ErrJobLost
		}
		// A long cleanup can renew its pulse while the RPC is in flight.
		claim.Pulse = d.Active[i].Pulse
		if d.Active[i] != claim {
			return false, ErrJobLost
		}
		state := "interrupted"
		if claim.State == "recovering_cancel" {
			state = "cancelled"
		} else if committed {
			state = "succeeded"
		}
		d.finish(i, state)
		return true, nil
	})
}
