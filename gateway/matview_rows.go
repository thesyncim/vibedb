package gateway

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/thesyncim/vibedb/internal/dbjob"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	dml "github.com/thesyncim/vibedb/internal/stmt"
	"github.com/thesyncim/vibedb/internal/tableaccess"
	"github.com/thesyncim/vibedb/pgwire"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibedb/shardservice"
	sqlast "github.com/thesyncim/vibedb/sql"
	driver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibejson"
)

// matViewReader is the session that reads a materialized view's query. Its
// transaction stays open beside the ones that write the view's rows, a
// temporary table of the caller cannot stand in for a table of the view, and
// the query needs no privileges of the caller: only its CREATE checks them.
func (s *postgresSession) matViewReader() *postgresSession {
	r := &postgresSession{
		backend:       s.backend,
		authority:     s.authority,
		capabilities:  s.capabilities,
		database:      s.database,
		sessionUser:   s.sessionUser,
		loginRole:     s.loginRole,
		state:         driver.SessionIdle,
		statements:    make(map[pgwire.BackendStatement]struct{}),
		flag:          s.flag,
		graph:         s.graph,
		rows:          -1,
		bytes:         -1,
		intermediate:  s.intermediate,
		tempFileLimit: s.tempFileLimit,
		staleness:     pgwire.DefaultReadStaleness,
		lockTimeout:   s.lockTimeout,
		mutationReads: true,
	}
	r.materializedRelease = r.releaseMaterialized
	return r
}

// populateMatView stores the rows of the view's query in its backing table, a
// batch at a time, and returns their number. The query streams where it can.
func (s *postgresSession) populateMatView(ctx context.Context, backing, querySQL string, outputs []string) (int64, error) {
	if s.backend.Write == nil && s.backend.DistributedTxn == nil {
		return 0, sqlast.NewFeatureNotSupportedError(
			"CREATE MATERIALIZED VIEW", 0,
			"distributed materialized view population requires a write backend",
		)
	}
	n, err := new(dml.Write).Run(ctx,
		&matViewRows{session: s, query: querySQL, outputs: outputs},
		dml.Target{Writer: &matViewWriter{session: s, table: backing}})
	if err != nil {
		return 0, err
	}
	if txn := s.backend.DistributedTxn; txn != nil && txn.ActiveTxnCount() == 0 {
		if inv, ok := txn.Participants().(interface{ InvalidateTable(string) }); ok {
			inv.InvalidateTable(backing)
		}
	}
	return n, nil
}

// matViewRows produces the rows of a materialized view, numbered in the order
// of its query.
type matViewRows struct {
	session *postgresSession
	query   string
	outputs []string
	batch   []byte // the rows the changes lend
}

func (r *matViewRows) Each(ctx context.Context, changes *tableaccess.Changes, emit func() error) (err error) {
	reader := r.session.matViewReader()
	defer func() { err = errors.Join(err, reader.Close()) }()
	stmt, err := reader.Prepare(ctx, r.query)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, stmt.Close()) }()
	if got := len(stmt.Columns()); got != len(r.outputs) {
		return fmt.Errorf("gateway: materialized view query returned %d columns, expected %d", got, len(r.outputs))
	}
	keys := make([][]byte, len(r.outputs))
	for i := range r.outputs {
		if keys[i], err = vibejson.Marshal(&r.outputs[i]); err != nil {
			return err
		}
	}
	var rows pgwire.BackendRows
	rows.AllowStreaming(true)
	if err := stmt.QueryInto(ctx, nil, &rows); err != nil {
		return err
	}
	// A stream reports its failure when it closes.
	defer func() { err = errors.Join(err, rows.Close()) }()
	for n := uint64(0); rows.Next(); n++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		start := len(r.batch)
		r.batch = binary.BigEndian.AppendUint64(r.batch, n)
		r.batch = append(r.batch, `{"`+clusterMatViewRowIDColumn+`":`...)
		r.batch = strconv.AppendUint(r.batch, n, 10)
		for i, key := range keys {
			r.batch = append(r.batch, ',')
			r.batch = append(r.batch, key...)
			r.batch = append(r.batch, ':')
			if cell := rows.Cell(i); cell.IsNull() {
				r.batch = append(r.batch, "null"...)
			} else {
				r.batch = cell.AppendJSON(r.batch)
			}
		}
		r.batch = append(r.batch, '}')
		if held := changes.Len(); held == replicatedstate.MaxDistinctMutations ||
			held > 0 && len(r.batch) > clusterMatViewMaxBatchBytes {
			if err := emit(); err != nil {
				return err
			}
			r.batch = append(r.batch[:0], r.batch[start:]...)
			start = 0
		}
		key := start + 8
		changes.Insert(r.batch[start:key:key], r.batch[key:len(r.batch):len(r.batch)])
	}
	// Rows end early when the statement is canceled.
	if r.session.flag.Canceled() {
		return query.ErrCanceled
	}
	return ctx.Err()
}

// matViewWriter commits each batch by itself: no view names the table yet.
type matViewWriter struct {
	session *postgresSession
	table   string
	rows    int
	text    string // INSERT of held rows
	held    int
	params  []shardservice.Param
	args    []any
}

func (w *matViewWriter) Apply(ctx context.Context, c *tableaccess.Changes) (int, error) {
	if w.rows > 0 && dbjob.Tracking(ctx) {
		if err := dbjob.Report(ctx, uint64(w.rows)); err != nil {
			return 0, err
		}
	}
	n := c.Len()
	if n != w.held {
		w.text = "INSERT INTO " + quoteSQLIdentifier(w.table) + " VALUES (?)" + strings.Repeat(", (?)", n-1)
		w.held = n
	}
	s := w.session
	if s.backend.Write != nil {
		w.params = w.params[:0]
		for i := range n {
			_, doc := c.New(i)
			w.params = append(w.params, shardservice.DocumentBytesParam(slices.Clone(doc)))
		}
		if _, err := s.backend.Write(ctx, s.authority, Query{SQL: w.text, Params: w.params, Class: ClassBatch}); err != nil {
			return 0, err
		}
	} else {
		w.args = w.args[:0]
		for i := range n {
			_, doc := c.New(i)
			w.args = append(w.args, string(doc))
		}
		tx, err := s.beginStandaloneTx(ctx, driver.TxOptions{})
		if err != nil {
			return 0, err
		}
		if _, _, err = s.execTriggerAwareWrite(ctx, tx, w.text, w.args, nil); err == nil {
			_, err = tx.Commit(ctx)
		}
		if err != nil {
			_ = tx.Rollback(context.WithoutCancel(ctx))
			return 0, err
		}
	}
	w.rows += n
	return n, nil
}

func (*matViewWriter) Touched(context.Context, tableaccess.Mark, [][]byte, []bool) error {
	return tableaccess.ErrUnsupported
}
