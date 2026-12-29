//go:build !norepl

package main

import (
	"errors"
	"fmt"
	"path/filepath"

	"github.com/thesyncim/vibedb/clusterdriver"
	"github.com/thesyncim/vibedb/internal/promotionbatch"
	"github.com/thesyncim/vibedb/pkg/dbimage"
	"github.com/thesyncim/vibedb/pkg/storeio"
	"github.com/thesyncim/vibedb/snapshot"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibekit/bytemap"
)

type promotionTail struct {
	replicate     func(snapshot.Position) error
	job           *dbimage.Job
	mirror        string
	hook          func(string) error
	changes       snapshot.JournalChanges
	inventory     devTableInventory
	journals      bytemap.Table[uint32]
	journalsReady bool
	tables        []tailTable
	window        promotionbatch.Window
	dirty         []*tailTable
	current       *tailTable
	voters        [3]tailVoter
	afterFirst    func() error // fault injection between durable member checkpoints
}

type tailTable struct {
	table *devTableProvision
	dirty bool
}

// Two workers and the caller share the decoder's immutable batch. A worker
// owns one voter at a time. Both workers must finish before Visit can
// recycle the rows, even when the caller's own checkpoint fails.
type tailVoter struct {
	member string
	handle *clusterdriver.BootstrapTail
	input  chan []storeio.RecoveryBatchEntry
	done   chan struct{}
	count  uint64
	digest [32]byte
	err    error
}

func (v *tailVoter) start() {
	v.input = make(chan []storeio.RecoveryBatchEntry)
	v.done = make(chan struct{})
	go func() {
		defer close(v.done)
		for rows := range v.input {
			v.write(rows)
			v.done <- struct{}{}
		}
	}()
}
func (v *tailVoter) write(rows []storeio.RecoveryBatchEntry) {
	v.count, v.digest, v.err = v.handle.Apply(rows)
}
func (t *promotionTail) close() error {
	for i := 1; i < len(t.voters); i++ {
		v := &t.voters[i]
		if v.input != nil {
			close(v.input)
			<-v.done
			v.input = nil
		}
	}
	return errors.Join(t.closeMembers(), t.changes.Close())
}

func (t *promotionTail) closeMembers() error {
	var err error
	for i := range t.voters {
		v := &t.voters[i]
		if v.handle != nil {
			err = errors.Join(err, v.handle.Close())
			v.handle = nil
		}
	}
	t.current = nil
	return err
}

func (t *promotionTail) indexTables() error {
	if len(t.inventory.Tables) != len(t.job.Schemas) {
		return errors.New("incomplete bootstrap inventory")
	}
	t.journals.Reset()
	t.journals.Reserve(len(t.inventory.Tables))
	t.tables = make([]tailTable, len(t.inventory.Tables))
	for i := range t.inventory.Tables {
		table := &t.inventory.Tables[i]
		image, ok := t.job.Images[table.Table]
		if !ok || image.Path == "" || len(table.GroupRoots) != 3 {
			return errors.New("incomplete bootstrap group")
		}
		name := filepath.Base(image.Path) + ".rjournal"
		if t.journals.HasString(name) {
			return errors.New("duplicate promotion journal")
		}
		t.journals.PutString(name, uint32(i))
		t.tables[i].table = table
	}
	t.journalsReady = true
	return nil
}

func (t *promotionTail) advance(from, to snapshot.Position) error {
	if from.Base != to.Base || from.End >= to.End {
		return storeio.ErrJournalGap
	}
	j := t.job
	if t.replicate == nil && !t.journalsReady {
		raw, e := readDevFile(filepath.Join(j.Root, "tables.vibejson"), 4<<20)
		if e != nil {
			return e
		}
		if e = vibejson.Unmarshal(raw, &t.inventory); e != nil {
			return e
		}
		if e := t.indexTables(); e != nil {
			return e
		}
	}
	// Pending must precede the first member checkpoint. All changes are
	// absolute puts/deletes, so replay after a partial publication is safe.
	resuming := j.Pending != ""
	if !resuming {
		j.Pending = to.String()
		if e := savePromotion(*j); e != nil {
			return e
		}
	}
	if t.replicate != nil {
		if !j.RaftTail || j.Pending != to.String() {
			return errors.New("promotion tail does not match pending cut")
		}
		if e := t.replicate(to); e != nil {
			return e
		}
		if t.hook != nil {
			if err := t.hook("advanced"); err != nil {
				return err
			}
		}
		// The durable pending record and the mirror are sufficient for
		// replay after a crash. Fold this checkpoint into either the next
		// pending cut or the activation record, saving a sync at the fence.
		j.CaughtUp, j.Pending = j.Pending, ""
		return nil
	}
	checkpoint := j.JournalCheckpoint
	if e := t.changes.VisitCheckpoint(t.mirror, from, to, &checkpoint, t.collect); e != nil {
		return e
	}
	if e := t.window.Flush(t.apply); e != nil {
		return e
	}
	// A resumed cut may follow a crash between checkpoints, so audit
	// the complete inventory once. Live cuts only changed the dirty roots.
	if resuming {
		if e := verifyPromotion(j, nil); e != nil {
			return e
		}
	} else {
		for _, entry := range t.dirty {
			table := entry.table
			for _, member := range table.GroupRoots {
				if e := verifyMember(sqldriver.ImageTable{}, table.Table, member, j.Images[table.Table], false); e != nil {
					return fmt.Errorf("verify %s: %w", member, e)
				}
			}
		}
	}
	for _, entry := range t.dirty {
		entry.dirty = false
	}
	t.dirty = t.dirty[:0]
	j.JournalCheckpoint = checkpoint
	j.CaughtUp, j.Pending = j.Pending, ""
	return savePromotion(*j)
}

func (t *promotionTail) collect(file string, rows []storeio.RecoveryBatchEntry) error {
	id, ok := t.journals.GetString(file)
	if !ok {
		return fmt.Errorf("missing journal target %q", file)
	}
	return t.window.Add(id, rows, t.apply)
}

func (t *promotionTail) apply(id uint32, rows []storeio.RecoveryBatchEntry) error {
	entry := &t.tables[id]
	table := entry.table
	// Bound live SQL caches to one group regardless of catalog size.
	if entry != t.current {
		if err := t.closeMembers(); err != nil {
			return err
		}
		for i, member := range table.GroupRoots {
			v := &t.voters[i]
			h, err := clusterdriver.OpenBootstrapTail(t.job.Root, member, table.Table)
			if err != nil {
				return fmt.Errorf("open private member %s: %w", member, err)
			}
			v.member, v.handle = member, h
			if i > 0 && v.input == nil {
				v.start()
			}
		}
		t.current = entry
	}
	first := &t.voters[0]
	if t.afterFirst != nil {
		first.write(rows)
		if first.err != nil {
			return first.err
		}
		if err := t.afterFirst(); err != nil {
			return err
		}
	}
	t.voters[1].input <- rows
	t.voters[2].input <- rows
	if t.afterFirst == nil {
		first.write(rows)
	}
	<-t.voters[1].done
	<-t.voters[2].done
	for i := range t.voters {
		v := &t.voters[i]
		if v.err != nil {
			return fmt.Errorf("advance %s: %w", v.member, v.err)
		}
		if v.count != first.count || v.digest != first.digest {
			return errors.New("bootstrap members diverged")
		}
		if t.hook != nil {
			if e := t.hook("advanced"); e != nil {
				return e
			}
		}
	}
	image := t.job.Images[table.Table]
	image.Rows = first.count
	t.job.Images[table.Table] = image
	if !entry.dirty {
		entry.dirty = true
		t.dirty = append(t.dirty, entry)
	}
	return nil
}
