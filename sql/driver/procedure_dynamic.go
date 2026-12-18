package driver

import (
	"bytes"
	"context"
	"errors"
	"strconv"
	"strings"

	"github.com/thesyncim/vibedb/internal/sqlfunc"
	"github.com/thesyncim/vibedb/query"
	ast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibejson/x/byteview"
)

// DynamicProcedure holds a single prepared command per CALL, never per
// catalog entry. It owns the text because VM strings borrow scratch space.
type DynamicProcedure[T interface{ Close() error }] struct {
	into   sqlfunc.IntoTargets
	Step   T
	Args   []any
	source string
	index  int
	order  []int
}

func (d *DynamicProcedure[T]) Close() error {
	if d.source == "" {
		return nil
	}
	err := d.Step.Close()
	*d = DynamicProcedure[T]{}
	return err
}

// Finish releases borrowed inputs and drops unusually large plans. Gateways
// with table-level authorization always reprepare under the current identity.
func (d *DynamicProcedure[T]) Finish(err error, reuse bool) error {
	clear(d.Args)
	if !reuse || err != nil || len(d.source) > 64<<10 || len(d.order) > 1024 {
		if closeErr := d.Close(); closeErr != nil {
			return errors.Join(err, closeErr)
		}
	}
	return err
}

// Bind verifies a single statement before allowing the caller's ordinary
// prepare path to perform catalog lookup, authorization and routing.
func (d *DynamicProcedure[T]) Bind(ctx context.Context, p *Procedure, index int, locals []sqlfunc.Value, inputs []any, prepare func(context.Context, string, int, bool) (T, error)) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	slots := p.sql[index].order
	command := locals[slots[0]-1]
	switch command.Kind {
	case sqlfunc.KindNull:
		return &wasmFuncError{"22004", "query string argument of EXECUTE is null"}
	case sqlfunc.KindText:
	default:
		return &wasmFuncError{"42804", "EXECUTE command must be text"}
	}
	if d.source == "" || d.index != index || d.source != string(command.Bytes) {
		if err := d.Close(); err != nil {
			return err
		}
		source := string(command.Bytes)
		if strings.IndexByte(source, 0) >= 0 {
			return &wasmFuncError{"22021", "zero byte in EXECUTE command"}
		}
		rewritten, order, maxArg, err := rewriteNumberedSlots(source, false)
		if err != nil {
			return err
		}
		parts, err := ast.SplitStatements(rewritten)
		if err != nil {
			return err
		}
		if len(parts) != 1 {
			return &wasmFuncError{"0A000", "EXECUTE requires a single statement"}
		}
		text := parts[0]
		if maxArg >= len(slots) {
			return &wasmFuncError{"42P02", "missing EXECUTE USING argument"}
		}
		tree, err := ast.ParseStatement(text)
		if err != nil {
			return err
		}
		into := p.block.IntoTargets(index)
		write := tree.Kind == ast.KindInsert || tree.Kind == ast.KindUpdate || tree.Kind == ast.KindDelete
		if tree.Explain || write && into.Cursor != 0 || !write && tree.Kind != ast.KindSelect || tree.ReturnsRows() != (into.Count > 0 || into.Cursor != 0) || tree.Params() != len(order) {
			return &wasmFuncError{"0A000", "EXECUTE requires a single mutation or a result-producing statement with INTO and numbered parameters"}
		}
		for i, n := range order {
			order[i] = slots[n]
		}
		step, err := prepare(ctx, text, len(order), into.Count > 0 || into.Cursor != 0)
		if err != nil {
			return err
		}
		*d = DynamicProcedure[T]{into: into, source: source, index: index, Step: step, order: order, Args: make([]any, len(order))}
	}
	_, err := bindProcedureSlots(d.order, locals, inputs, d.Args)
	if err != nil {
		return d.Finish(err, false)
	}
	return nil
}

func (c *conn) prepareDynamic(ctx context.Context, text string, n int, into bool) (*stmt, error) {
	step, err := c.prepareContext(ctx, text)
	if err != nil {
		return nil, err
	}
	if into {
		err = step.checkPositionalArgumentCount(n)
	} else {
		err = step.preflightExec(n)
	}
	if err != nil {
		_ = step.Close()
		return nil, err
	}
	return step, nil
}

// Into reports whether this execution expects a row.
func (d *DynamicProcedure[T]) Into() bool { return d.into.Count > 0 || d.into.Cursor != 0 }

// Adapt the connection-owned row buffer without allocating a cursor handle.
type procedureCursor rows

func (r *procedureCursor) Next() bool            { return r.cursor.Next() }
func (r *procedureCursor) Cell(i int) query.Cell { return r.cursor.Cell(i) }
func (r *procedureCursor) Close() error          { return (*rows)(r).Close() }

type procedureRows interface {
	Next() bool
	Cell(int) query.Cell
	Close() error
}

// Fetch copies only the first row before releasing the borrowed result.
// STRICT probes one more row without materializing a second set of values.
func (d *DynamicProcedure[T]) Fetch(locals []sqlfunc.Value, columns []string, rows procedureRows) error {
	return fetchProcedureRow(d.into, locals, columns, rows)
}

// FetchInto consumes a prepared statement's result in the current VM frame.
func (p *Procedure) FetchInto(index int, locals []sqlfunc.Value, columns []string, rows procedureRows) error {
	return fetchProcedureRow(p.block.IntoTargets(index), locals, columns, rows)
}

func fetchProcedureRow(target sqlfunc.IntoTargets, locals []sqlfunc.Value, columns []string, rows procedureRows) (err error) {
	defer func() {
		if e := rows.Close(); e != nil {
			err = errors.Join(e, err)
		}
	}()
	found := rows.Next()
	if !found && target.Strict {
		return &wasmFuncError{"P0002", "query returned no rows"}
	}
	if err = assignProcedureRow(target, locals, columns, rows, found); err != nil {
		return err
	}
	if found && (target.Strict || target.Single) && rows.Next() {
		return &wasmFuncError{"P0003", "query returned more than one row"}
	}
	return nil
}

func assignProcedureRow(target sqlfunc.IntoTargets, locals []sqlfunc.Value, columns []string, rows procedureRows, found bool) error {
	if target.IsRecord() {
		return target.StageRecord(locals, columns, found, func(i int) (sqlfunc.Value, error) { return procedureValue(rows.Cell(i)) })
	}
	values := locals[target.First : target.First+target.Count]
	if !found {
		clear(values)
		return nil
	}
	for i := range values {
		if i >= len(columns) {
			values[i] = sqlfunc.NullValue()
			continue
		}
		v, err := procedureValue(rows.Cell(i))
		if err != nil {
			return err
		}
		values[i] = v
	}
	return nil
}
func procedureValue(cell query.Cell) (sqlfunc.Value, error) {
	switch cell.Kind() {
	case query.TypeNull:
		return sqlfunc.NullValue(), nil
	case query.TypeBool:
		v, _ := cell.Bool()
		return sqlfunc.BoolValue(v), nil
	case query.TypeString:
		v, _ := cell.TextBytes()
		return sqlfunc.TextValue(bytes.Clone(v)), nil
	case query.TypeNumber:
		if v, ok := cell.Int64(); ok {
			return sqlfunc.Int64Value(v), nil
		} else if v, e := strconv.ParseInt(byteview.String(cell.Payload()), 10, 64); e == nil {
			return sqlfunc.Int64Value(v), nil
		} else if v, ok := cell.Float64(); ok {
			return sqlfunc.Float64Value(v), nil
		} else {
			return sqlfunc.NullValue(), &wasmFuncError{"22003", "EXECUTE INTO numeric value out of range"}
		}
	default:
		return sqlfunc.NullValue(), &wasmFuncError{"42804", "EXECUTE INTO requires scalar fields"}
	}
}
