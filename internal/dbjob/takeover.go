package dbjob

import (
	"context"
	"encoding/binary"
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

func reclaiming(state string) bool { return state == "recovering" || state == "recovering_cancel" }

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
			if !reclaiming(a.State) && a.State != "cleaning" && a.State != "resume_pending" || a.ID == m.Recovering {
				local = true
				d.Active[(m.cursor+index)%len(d.Active)].Pulse = d.Revision + 1
			}
			if (reclaiming(a.State) || a.State == "cleaning" || a.State == "resume_pending") && candidate.ID == 0 {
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
					if a.Coordinator == r.Coordinator && (!reclaiming(a.State) && a.State != "cleaning" && a.State != "resume_pending" || a.ID == m.Recovering) {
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

// RecoverOne can be called concurrently on different nodes. No private
// state is touched before a successful conditional ownership transition.
func (r *Registry) RecoverOne(ctx context.Context, a Record, discard func(context.Context, Record) error) error {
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
		if a.State == "committing" {
			state = "unknown"
		}
		if a.Checkpoint == "" || state == "unknown" {
			d.finish(i, state)
			return true, nil
		}
		if discard == nil {
			return false, ErrJobLost
		}
		claim = a
		claim.Coordinator = r.Coordinator
		// Retrying a failed cleanup locally must not extend its lease forever.
		// A different authorized peer can still take over after jobSilence.
		if a.Coordinator != r.Coordinator || !reclaiming(a.State) {
			claim.Pulse = d.Revision + 1
		}
		claim.State = "recovering"
		if state == "cancelled" {
			claim.State = "recovering_cancel"
		}
		d.Active[i] = claim
		return true, nil
	})
	if err != nil || claim.ID == 0 {
		return err
	}
	if err = discard(ctx, claim); err != nil {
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
		}
		d.finish(i, state)
		return true, nil
	})
}
