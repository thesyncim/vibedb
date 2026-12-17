package snapshot

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/thesyncim/vibedb"
)

// InitLedger provisions the head table in a separate control database.
// Independent hosts require a quorum-backed DB with atomic conditional DML.
// Give mirror workers SELECT, INSERT and UPDATE only. Never reuse a name or
// delete a row while an old worker could still be running.
func InitLedger(ctx context.Context, db vibedb.DB) error {
	_, err := db.Exec(ctx, "CREATE TABLE IF NOT EXISTS vibedb_snapshot_heads (mirror TEXT PRIMARY KEY, origin TEXT NOT NULL, revision BIGINT NOT NULL, version_id TEXT NOT NULL)")
	if err != nil {
		return err
	}
	_, err = db.Exec(ctx, "CREATE TABLE IF NOT EXISTS vibedb_handoffs (ticket TEXT PRIMARY KEY, holder TEXT NOT NULL)")
	return err
}

type head struct {
	name, origin, id string
	revision         int64
}

func readHead(ctx context.Context, db vibedb.DB, name, origin string) (head, error) {
	h := head{name: name, origin: origin}
	c, err := db.Query(ctx, "SELECT origin, revision, version_id FROM vibedb_snapshot_heads WHERE mirror = ?", name)
	if err != nil {
		return h, err
	}
	if !c.Next() {
		return h, c.Close()
	}
	got, ok := c.Cell(0).Text()
	rev, number := c.Cell(1).Int64()
	id, text := c.Cell(2).Text()
	if !ok || got != origin || !number || rev <= 0 || !text || !validSnapshotID(id) {
		return h, errors.Join(c.Close(), errors.New("invalid or conflicting mirror ledger"))
	}
	h.revision = rev
	h.id = strings.Clone(id)
	return h, c.Close()
}

// A worker reads the revision BEFORE fetching CURRENT. A delayed response
// or a partition can waste a download but cannot supersede a later commit.
// Revision also fences A -> B -> A. No lease or clock is involved.
func (h head) publish(ctx context.Context, db vibedb.DB, id string) error {
	if !validSnapshotID(id) {
		return errors.New("invalid mirror version")
	}
	if h.id == id {
		current, e := readHead(ctx, db, h.name, h.origin)
		if e != nil {
			return e
		}
		if current != h {
			return errors.New("mirror revision changed during pull")
		}
		return nil
	}
	var res vibedb.Result
	var err error
	if h.revision == 0 {
		res, err = db.Exec(ctx, "INSERT INTO vibedb_snapshot_heads (mirror,origin,revision,version_id) VALUES (?,?,1,?)", h.name, h.origin, id)
	} else {
		res, err = db.Exec(ctx, "UPDATE vibedb_snapshot_heads SET revision = ?, version_id = ? WHERE mirror = ? AND origin = ? AND revision = ?", h.revision+1, id, h.name, h.origin, h.revision)
	}
	if err == nil && res.RowsAffected == 1 {
		return nil
	}
	// Reconcile simultaneous claims and lost responses by reading the
	// committed version. A different winner requires a completely new poll.
	cur, e := readHead(ctx, db, h.name, h.origin)
	if e == nil && cur.id == id {
		return nil
	}
	return errors.Join(err, e, fmt.Errorf("mirror %q publication superseded or unconfirmed", h.name))
}
