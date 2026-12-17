package main

import (
	"errors"
	"fmt"
	"path/filepath"

	"github.com/thesyncim/vibedb/internal/dbimage"
	"github.com/thesyncim/vibedb/internal/storeio"
	"github.com/thesyncim/vibedb/snapshot"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibejson"
)

type promotionTail struct {
	job       *dbimage.Job
	mirror    string
	hook      func(string) error
	changes   snapshot.JournalChanges
	inventory devTableInventory
	handles   map[string]*sqldriver.BootstrapTail
}

func (t *promotionTail) close() error { return errors.Join(t.closeMembers(), t.changes.Close()) }

func (t *promotionTail) closeMembers() error {
	var err error
	for _, h := range t.handles {
		err = errors.Join(err, h.Close())
	}
	clear(t.handles)
	return err
}
func (t *promotionTail) advance(from, to snapshot.Position) error {
	if from.Base != to.Base || from.End >= to.End {
		return storeio.ErrJournalGap
	}
	j := t.job
	if t.handles == nil {
		raw, e := readDevFile(filepath.Join(j.Root, "tables.vibejson"), 4<<20)
		if e != nil {
			return e
		}
		if e = vibejson.Unmarshal(raw, &t.inventory); e != nil {
			return e
		}
		t.handles = make(map[string]*sqldriver.BootstrapTail)
	}
	// Pending must precede the first member checkpoint. All changes are
	// absolute puts/deletes, so replay after a partial publication is safe.
	if j.Pending == "" {
		j.Pending = to.String()
		if e := savePromotion(*j); e != nil {
			return e
		}
	}
	if e := t.changes.Visit(t.mirror, from, to, t.apply); e != nil {
		return e
	}
	if e := verifyPromotion(j, nil); e != nil {
		return e
	}
	j.CaughtUp, j.Pending = j.Pending, ""
	return savePromotion(*j)
}
func (t *promotionTail) apply(file string, rows []storeio.RecoveryBatchEntry) error {
	for _, table := range t.inventory.Tables {
		image := t.job.Images[table.Table]
		if filepath.Base(image.Path)+".rjournal" != file {
			continue
		}
		if len(table.GroupRoots) != 3 {
			return errors.New("incomplete bootstrap group")
		}
		// Keep at most one RF3 group open, independent of catalog size.
		if len(t.handles) > 0 && t.handles[table.GroupRoots[0]] == nil {
			if e := t.closeMembers(); e != nil {
				return e
			}
		}
		var digest [32]byte
		for i, member := range table.GroupRoots {
			h := t.handles[member]
			if h == nil {
				var e error
				h, e = sqldriver.OpenBootstrapTail(t.job.Root, member, table.Table)
				if e != nil {
					return fmt.Errorf("open private member %s: %w", member, e)
				}
				t.handles[member] = h
			}
			n, sum, e := h.Apply(rows)
			if e != nil {
				return fmt.Errorf("advance %s: %w", member, e)
			}
			if i != 0 && (n != image.Rows || sum != digest) {
				return errors.New("bootstrap members diverged")
			}
			image.Rows, digest = n, sum
			if t.hook != nil {
				if e = t.hook("advanced"); e != nil {
					return e
				}
			}
		}
		t.job.Images[table.Table] = image
		return nil
	}
	return fmt.Errorf("missing journal target %q", file)
}
