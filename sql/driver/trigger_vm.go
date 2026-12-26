package driver

import (
	"context"
	"errors"
	"strconv"

	"github.com/thesyncim/vibedb/internal/sqlfunc"
	"github.com/thesyncim/vibedb/query"
	ast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibejson/x/byteview"
)

func (a *triggerProgram) compileTriggerInserts() error {
	for i, op := range a.fn.VM.Inserts {
		stmt, err := ast.ParseStatement(op.Text)
		if err != nil {
			return err
		}
		ins := stmt.Insert
		if stmt.Kind != ast.KindInsert || ins == nil || ins.Table != a.fn.Steps[i].Action.InsertTable || ins.Source != nil || len(ins.Rows) != 1 || len(ins.Columns) == 0 || stmt.Params() != len(op.Order) || stmt.ReturnsRows() || ins.HasConflictAction() {
			return errors.New("expected static audit INSERT")
		}
		for _, v := range ins.Rows[0].Values {
			switch v.Kind {
			case ast.OperandString, ast.OperandNumber, ast.OperandParam, ast.OperandBool, ast.OperandNull:
			default:
				return errors.New("expected literal or variable in trigger VALUES")
			}
		}
		a.inserts = append(a.inserts, stmt)
	}
	return nil
}

type triggerVMFrame struct {
	duplicate *triggerDiagnostic
	scratch   sqlfunc.EvalScratch
	values    []sqlfunc.Value
	args      []any
	strings   []string
	owner     *triggerProgram
	emit      triggerEmitter
	tx        TriggerTransaction
}

func (f *triggerVMFrame) ExecMutation(_ context.Context, i int, locals []sqlfunc.Value) error {
	if f.emit == nil {
		return errors.New("audit insert requires transaction")
	}
	op := f.owner.fn.VM.Inserts[i]
	args := f.args[:len(op.Order)]
	defer clear(args)
	defer clear(f.strings[:len(args)])
	for j, n := range op.Order {
		if n <= 0 || n > len(locals) {
			return errTriggerShape
		}
		v := &locals[n-1]
		switch v.Kind {
		case sqlfunc.KindNull:
			args[j] = nil
		case sqlfunc.KindInt64:
			args[j] = &v.Int64
		case sqlfunc.KindBool:
			args[j] = v.Bool
		case sqlfunc.KindFloat64:
			args[j] = &v.Float
		case sqlfunc.KindText:
			f.strings[j] = byteview.String(v.Bytes)
			args[j] = &f.strings[j]
		default:
			return errors.New("trigger variables must be scalar")
		}
	}
	return f.emit(f.owner.inserts[i], op.Text, args)
}

func runTriggerVM(a *triggerProgram, s *triggerScratch, cur query.Cursor, dst, doc []byte, maxBytes int, emit triggerEmitter, tx ...TriggerTransaction) ([]byte, error) {
	fn := a.fn
	if s.vm == nil {
		n := 0
		for _, op := range fn.VM.Inserts {
			n = max(n, len(op.Order))
		}
		s.vm = &triggerVMFrame{args: make([]any, n), strings: make([]string, n), values: make([]sqlfunc.Value, len(fn.Columns)), owner: a}
	}
	f := s.vm
	defer clear(f.values)
	defer f.scratch.ReleaseFrame()
	for i := range f.values {
		c := cur.Cell(i)
		switch c.Kind() {
		case query.TypeNull:
		case query.TypeNumber:
			if n, ok := c.Int64(); ok {
				f.values[i] = sqlfunc.Int64Value(n)
				continue
			}
			raw := byteview.String(c.JSON())
			if n, err := strconv.ParseInt(raw, 10, 64); err == nil {
				f.values[i] = sqlfunc.Int64Value(n)
			} else if f64, err := strconv.ParseFloat(raw, 64); err == nil {
				f.values[i] = sqlfunc.Float64Value(f64)
			} else {
				return nil, err
			}
		case query.TypeString:
			v, _ := c.TextBytes()
			f.values[i] = sqlfunc.TextValue(v)
		case query.TypeBool:
			v, _ := c.Bool()
			f.values[i] = sqlfunc.BoolValue(v)
		default:
			return nil, errors.New("trigger variables must be scalar")
		}
	}
	if fn.RewriteColumn == "" {
		f.emit = emit
		if len(tx) > 0 {
			f.tx = tx[0]
		}
		var conn *conn
		var outer *triggerVMFrame
		if plan, ok := f.tx.(*localTriggerPlan); ok {
			conn = plan.owner.conn
			outer, conn.triggerFrame = conn.triggerFrame, f
		}
		err := fn.VM.Program.EvalProcedure(context.Background(), f.values, &f.scratch, f)
		if conn != nil {
			conn.triggerFrame = outer
		}
		if err != nil || f.duplicate != nil && cap(f.duplicate.message) > 4096 {
			f.duplicate = nil
		}
		f.emit = nil
		f.tx = nil
		return doc, err
	}
	v, err := fn.VM.Program.EvalInto(f.values, &f.scratch)
	if err != nil {
		return nil, err
	}
	raw := s.encoded[:0]
	switch v.Kind {
	case sqlfunc.KindNull:
		raw = jsonNullBytes
	case sqlfunc.KindInt64:
		raw = strconv.AppendInt(raw, v.Int64, 10)
	case sqlfunc.KindFloat64:
		raw, err = appendScalarJSON(raw, v.Float)
	case sqlfunc.KindBool:
		raw = strconv.AppendBool(raw, v.Bool)
	case sqlfunc.KindText:
		raw = appendJSONStringBytes(raw, v.Bytes)
	default:
		return nil, errors.New("trigger variables must be scalar")
	}
	if err != nil {
		return nil, err
	}
	return patchJSONObjectInto(dst, doc, []jsonObjectPatch{{column: fn.RewriteColumn, value: raw}}, maxBytes)
}
