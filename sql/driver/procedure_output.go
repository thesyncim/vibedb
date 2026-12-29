package driver

import (
	"errors"
	"strconv"

	"github.com/thesyncim/vibedb/internal/pginput"
	"github.com/thesyncim/vibedb/internal/sqlfunc"
	"github.com/thesyncim/vibedb/query"
	"github.com/thesyncim/vibejson/x/byteview"
)

// OutputColumns returns immutable borrowed OUT and INOUT names in declaration order.
func (p *Procedure) OutputColumns() []string { return p.outputs }

// AppendOutputSchema appends the single CALL result row's column types.
func (p *Procedure) AppendOutputSchema(dst []query.OutputColumn) []query.OutputColumn {
	n := 0
	for _, param := range p.spec.Params {
		if param.Mode == "" {
			continue
		}
		typ, rep := query.TypeNumber, query.OutputSQLInt8
		switch param.Type {
		case "TEXT", "REFCURSOR":
			typ, rep = query.TypeString, query.OutputSQLText
		case "BOOLEAN":
			typ, rep = query.TypeBool, query.OutputSQLBool
		case "DOUBLE", "REAL":
			rep = query.OutputSQLFloat8
		}
		dst = append(dst, query.OutputColumn{Header: p.outputs[n], Ordinal: uint32(n), Type: typ, Representation: rep})
		n++
	}
	return dst
}

func (s *stmt) outputProcedure() *Procedure {
	if s != nil && s.funcDDL != nil && s.funcDDL.call != nil && len(s.funcDDL.call.Def.outputs) > 0 {
		return s.funcDDL.call.Def
	}
	return nil
}

// Capture before releasing the VM frame. Append to the scratch suffix only,
// because input text may still reference its prefix.
func (p *Procedure) captureOutputs(out *query.Exec, values []sqlfunc.Value, buf []byte, sc *sqlFuncScratch) error {
	var cellsBuf [8]query.Cell
	cells := cellsBuf[:]
	if len(p.outputs) > len(cellsBuf) {
		cells = make([]query.Cell, len(p.outputs))
	}
	n := 0
	for i, param := range p.spec.Params {
		if param.Mode == "" {
			continue
		}
		v := values[i]
		var err error
		switch v.Kind {
		case sqlfunc.KindNull:
			cells[n] = query.NullCell()
		case sqlfunc.KindInt64:
			buf, cells[n] = query.AppendInt64Cell(buf, v.Int64)
		case sqlfunc.KindText:
			buf, cells[n], err = query.AppendTextCell(buf, byteview.String(v.Bytes))
		case sqlfunc.KindFloat64, sqlfunc.KindBool:
			start := len(buf)
			if v.Kind == sqlfunc.KindBool {
				buf = strconv.AppendBool(buf, v.Bool)
			} else {
				buf = pginput.AppendFloat8(buf, v.Float)
			}
			cells[n], err = query.ParseJSONCell(buf[start:])
		default:
			return errors.New("unsupported procedure output value")
		}
		if err != nil {
			return err
		}
		n++
	}
	if cap(buf) <= 64<<10 {
		sc.extBuf = buf[:0]
	}
	return out.SetSingleRow(p.outputs, cells[:n])
}
