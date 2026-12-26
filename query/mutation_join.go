package query

import (
	"fmt"
	"unsafe"

	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
)

// RunWithTargetKeysInto executes a joined mutation filter while preserving
// physical keys on the first operand. A table without a declared primary key
// may have several byte-identical rows, and its key cannot be reconstructed
// from the document. No user-visible column or JSON field carries the key.
func (s *Statement) RunWithTargetKeysInto(e *Exec, src Source, args []any) (Cursor, error) {
	j := s.relationJoin()
	if j == nil || len(j.operands) == 0 || !j.operands[0].physical {
		return Cursor{}, fmt.Errorf("query: joined mutation requires a physical target")
	}
	return s.runWithOperandKeys(e, src, args, &j.operands[0])
}

// RunWithRelationKeysInto is RunWithTargetKeysInto for a target that is not
// the first relation, such as MERGE's target, which a source-driven LEFT JOIN
// reads second. The statement must project the target's whole document as its
// first output column; a null-extended row has no key.
func (s *Statement) RunWithRelationKeysInto(e *Exec, src Source, args []any, alias string) (Cursor, error) {
	j := s.relationJoin()
	if j != nil {
		for i := range j.operands {
			if op := &j.operands[i]; op.physical && op.ref.Alias == alias {
				return s.runWithOperandKeys(e, src, args, op)
			}
		}
	}
	return Cursor{}, fmt.Errorf("query: joined mutation requires a physical target %q", alias)
}

func (s *Statement) runWithOperandKeys(e *Exec, src Source, args []any, target *relationJoinOperand) (Cursor, error) {
	// Columns hold no physical keys.
	tree := s.columnTree
	target.captureKey, s.columnTree = true, nil
	defer func() { target.captureKey, s.columnTree = false, tree }()
	return s.RunInto(e, src, args)
}

// TargetKey returns the borrowed physical key of the current target document
// produced by RunWithTargetKeysInto. It expires with the cursor.
func (c *Cursor) TargetKey() string {
	cell := c.Cell(0)
	if cell.kind != TypeJSON {
		return ""
	}
	return cell.text
}

// Materialize the key and document in one pass into the same accounted
// slabs. For containers the string slot is otherwise unused. Join reordering
// and fan-out copy the scalar as a unit, preserving physical row identity.
func (op *relationJoinOperand) materializeMutationTarget(src Source, cancel *CancelFlag, frame *statementFrame) error {
	const resource = "joined mutation target"
	op.bound, op.active = nil, 0
	spool := &op.spool
	spool.reset()
	if err := cancellationError(cancel); err != nil {
		return err
	}
	if err := reserveSpoolBytes(frame, resource, &op.active, relationSpoolRetainedBytes(0, 1, 0)); err != nil {
		return err
	}
	if err := spool.beginGrow(0, 1); err != nil {
		return err
	}
	visit := func(key, doc []byte) error {
		if err := cancellationCheckpoint(cancel, spool.rows); err != nil {
			return err
		}
		if err := reserveSpoolBytes(frame, resource, &op.active, int64(unsafe.Sizeof(spoolCell{}))); err != nil {
			return err
		}
		rawSlab, rawOff, raw, err := spool.appendOwnedBytesGrowSpan(doc, cancel, frame, resource, &op.active)
		if err != nil {
			return err
		}
		idSlab, idOff, id, err := spool.appendOwnedBytesGrowSpan(key, cancel, frame, resource, &op.active)
		if err != nil {
			return err
		}
		sc := spool.makeCell(kindContainer, len(raw) != 0, rawSlab, rawOff, uint32(len(raw)))
		if len(id) != 0 {
			sc.ival = spool.addExtString(idSlab, idOff, uint32(len(id)))
		}
		spool.columns[0].cells = append(spool.columns[0].cells, sc)
		spool.rows++
		return nil
	}
	name := op.ref.Name
	switch src.kind {
	case sourceDatabase:
		snap, ok := src.catalog.Table(name)
		if !ok {
			return fmt.Errorf("query: missing mutation target %q", name)
		}
		var err error
		snap.Range(func(key string, doc vibejson.RawValue) bool {
			err = visit(byteview.Bytes(key), doc.Bytes())
			return err == nil
		})
		if err != nil {
			return err
		}
	case sourceFileDatabase:
		snap, ok := src.files.Table(name)
		if !ok {
			return fmt.Errorf("query: missing mutation target %q", name)
		}
		if snap != nil {
			vrtSchema := snap.TypedTupleSchema()
			var vrtJSONBuf []byte
			if err := snap.RangeRaw(func(key, value []byte) error {
				if vrtSchema != nil && durable.IsTypedTuple(value) {
					var derr error
					vrtJSONBuf, derr = durable.AppendVRT1AsCanonicalJSON(vrtJSONBuf[:0], vrtSchema, value)
					if derr != nil {
						return derr
					}
					value = vrtJSONBuf
				}
				return visit(key, value)
			}); err != nil {
				return err
			}
		}
	default:
		return fmt.Errorf("query: missing mutation catalog for %q", name)
	}
	spool.plannedData = spool.dataLen
	op.bound = spool
	return nil
}
