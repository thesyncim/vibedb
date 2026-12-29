package query

import (
	"errors"
	"fmt"
	"regexp"
	"strconv"

	sqlast "github.com/thesyncim/vibedb/sql"
	"github.com/thesyncim/vibedb/store"
	"github.com/thesyncim/vibejson"
	"github.com/thesyncim/vibejson/x/byteview"
)

func (j *statementRelationJoin) findDimBuildOperand(buildSpool *relationSpool) *relationJoinOperand {
	if buildSpool == nil {
		return nil
	}
	for i := range j.operands {
		op := &j.operands[i]
		if op.dimValid && &op.spool == buildSpool {
			return op
		}
	}
	return nil
}

func (j *statementRelationJoin) preparePath(path *sqlast.PathExpr) (relationJoinPath, error) {
	if path == nil {
		return relationJoinPath{}, fmt.Errorf("query: nil generalized join path")
	}
	for i := range j.paths {
		if j.paths[i].ast == path {
			return j.paths[i].path, nil
		}
	}
	prepared := relationJoinPath{source: path.Source}
	segments := path.Segments
	if path.MergedUsing != 0 {
		if len(segments) == 0 {
			return prepared, fmt.Errorf("query: merged USING path has no name")
		}
		prepared.column = j.findMerged(int(path.MergedUsing), segments[0].Key)
		if prepared.column < 0 {
			return prepared, fmt.Errorf(
				"query: merged USING column %q is not prepared", segments[0].Key,
			)
		}
		segments = segments[1:]
	} else {
		if path.Source < 0 || path.Source >= len(j.sources) {
			return prepared, fmt.Errorf("query: relation source %d is out of range", path.Source)
		}
		binding := &j.sources[path.Source]
		if binding.physical {
			prepared.column = binding.offset
		} else {
			if len(segments) == 0 {
				return prepared, fmt.Errorf("query: relation wildcard is not a scalar join key")
			}
			ordinal, err := j.resolve(path.Source, segments[0].Key, "")
			if err != nil {
				if column, ok := err.(*RelationColumnError); ok {
					column.Relation = "relation"
				}
				return prepared, err
			}
			prepared.column = ordinal
			segments = segments[1:]
		}
	}
	prepared.root = len(segments) == 0
	if !prepared.root {
		if len(segments) == 1 && !segments[0].IsIndex && flatJSONKeyEligible(segments[0].Key) {
			prepared.singleKeyOK = true
		}
		var buf [64]byte
		data := appendRelationJoinPointer(buf[:0], segments)
		prepared.spec = string(data)
		compiled, err := vibejson.CompilePointer(prepared.spec)
		if err != nil {
			return prepared, err
		}
		prepared.suffix = compiled
	}
	j.paths = append(j.paths, relationJoinPreparedPath{ast: path, path: prepared})
	return prepared, nil
}

func appendRelationJoinPointer(dst []byte, segments []sqlast.Segment) []byte {
	for _, segment := range segments {
		dst = append(dst, '/')
		if segment.IsIndex {
			dst = strconv.AppendInt(dst, int64(segment.Index), 10)
			continue
		}
		for i := 0; i < len(segment.Key); i++ {
			switch segment.Key[i] {
			case '~':
				dst = append(dst, '~', '0')
			case '/':
				dst = append(dst, '~', '1')
			default:
				dst = append(dst, segment.Key[i])
			}
		}
	}
	return dst
}

func (j *statementRelationJoin) prepareExpr(expr *sqlast.Expr, stage *relationJoinStage) error {
	if expr == nil {
		return nil
	}
	if handled, err := j.prepareJoinOnScalarExpr(expr, stage); handled {
		return err
	}
	if expr.Path != nil {
		if _, err := j.preparePath(expr.Path); err != nil {
			return err
		}
	}
	if expr.RightPath != nil {
		if _, err := j.preparePath(expr.RightPath); err != nil {
			return err
		}
	}
	if expr.Kind == sqlast.ExprContains && expr.Value.Kind == sqlast.OperandJSON {
		needle, err := vibejson.ContainsIndex(byteview.Bytes(expr.Value.Text))
		if err != nil {
			return fmt.Errorf("query: invalid ON containment operand: %w", err)
		}
		stage.contains = append(stage.contains, relationJoinContains{
			expr: expr, needle: needle,
		})
	}
	if expr.Kind == sqlast.ExprCompare && expr.RightPath != nil {
		stage.comparisons = append(stage.comparisons, relationJoinComparison{
			left: expr.Path, right: expr.RightPath,
			op: Op(expr.Op), pos: expr.Value.Pos,
			sem: mergeSemanticOrder(semanticOrderOf(expr.Path.Type), semanticOrderOf(expr.RightPath.Type)),
		})
	}
	if expr.Kind == sqlast.ExprLike && expr.Value.Kind == sqlast.OperandString {
		if err := validateLikePattern(expr.Value.Text); err != nil {
			return fmt.Errorf("query: invalid LIKE pattern: %w", err)
		}
	}
	if expr.Kind == sqlast.ExprRegex && expr.Value.Kind == sqlast.OperandString {
		flags := ""
		if expr.Insensitive {
			flags = "i"
		}
		if re, err := cachedPGRegexp(expr.Value.Text, flags); err == nil {
			stage.regexes = append(stage.regexes, relationJoinRegex{
				expr: expr, re: re,
			})
		}
	}
	for _, kid := range expr.Kids {
		if err := j.prepareExpr(kid, stage); err != nil {
			return err
		}
	}
	return nil
}

func (j *statementRelationJoin) preparedPath(path *sqlast.PathExpr) relationJoinPath {
	for i := range j.paths {
		if j.paths[i].ast == path {
			return j.paths[i].path
		}
	}
	return relationJoinPath{column: -1}
}

func (j *statementRelationJoin) containsNeedle(
	stage *relationJoinStage,
	expr *sqlast.Expr,
) *vibejson.Index {
	for i := range stage.contains {
		if stage.contains[i].expr == expr {
			return &stage.contains[i].needle
		}
	}
	return nil
}

func (j *statementRelationJoin) preparedRegex(
	stage *relationJoinStage,
	expr *sqlast.Expr,
) *regexp.Regexp {
	for i := range stage.regexes {
		if stage.regexes[i].expr == expr {
			return stage.regexes[i].re
		}
	}
	return nil
}

func (j *statementRelationJoin) run(
	owner *Statement,
	parent *Exec,
	src Source,
	args []any,
	frame *statementFrame,
) (Source, error) {
	return j.runWithINLJ(owner, parent, src, args, frame)
}

func (j *statementRelationJoin) materializeOperand(
	owner *Statement,
	parent *Exec,
	src Source,
	args []any,
	frame *statementFrame,
	index int,
) error {
	op := &j.operands[index]
	op.bound = nil
	op.dimChunk = nil
	op.dimGen = 0
	op.dimLen = 0
	op.dimValid = false
	op.spool.reset()
	op.active = 0
	if err := parent.Options.Cancel.err(); err != nil {
		return err
	}
	if op.batched {
		return op.loadBatches(src, frame, parent.Options.Cancel)
	}
	if op.fn != nil {
		if err := op.fn.fill(owner, nil, args, frame, parent.Options.Cancel, "FROM function relation"); err != nil {
			return err
		}
		op.bound = &op.fn.elems
		return nil
	}
	if op.cte != nil {
		ref := op.cte
		if ref.mode() == cteSharedMaterialized {
			if err := ref.def.ensureMaterialized(parent, src, owner, frame); err != nil {
				return err
			}
			op.bound = &ref.def.spool
			return nil
		}
		charge, err := ref.def.materializeInto(
			parent, src, owner, frame, &op.spool,
			"joined CTE reference-local spool",
		)
		if err != nil {
			return err
		}
		op.active = charge
		ref.activeBytes = charge
		op.bound = &op.spool
		return nil
	}

	op.exec.acquireJoinBuffers()
	var cursor Cursor
	if op.physical {
		nestedSource, err := src.subquerySource(owner.Table(), op.ref.Name)
		if err != nil {
			return err
		}
		if nestedSource.kind == sourceDatabase {
			// Only immutable published tables (Generation >= 1) may stamp
			// relationJoinDimCache. Transient store.ScanBatch snapshots always
			// carry Generation == 0 and reuse mutable *store.Chunk pointers.
			if snap, ok := nestedSource.catalog.Table(op.ref.Name); ok && snap.Len() > 0 && snap.Generation() != 0 {
				var chunk0 *store.Chunk
				snap.EachChunk(func(_ uint32, c *store.Chunk) bool {
					chunk0 = c
					return false
				})
				if chunk0 != nil {
					op.dimChunk = chunk0
					op.dimGen = snap.Generation()
					op.dimLen = snap.Len()
					op.dimValid = true
				}
			}
		}
		if err := runJoinedPhysicalQuery(op, nestedSource, parent, frame); err != nil {
			return err
		}
		cursor = op.cursor.cursor(&op.exec.Result)
	} else {
		n := op.stmt.NumParams()
		base := op.ref.Query.ParamBase
		if base < 0 || base+n > len(args) {
			return fmt.Errorf("query: invalid joined derived placeholder range")
		}
		nestedSource, err := src.subquerySource(owner.Table(), op.stmt.Table())
		if err != nil {
			return err
		}
		op.exec.Options = parent.Options
		cursor, err = op.stmt.runIntoFrame(
			&op.exec, nestedSource, args[base:base+n], frame,
			"joined derived query result",
		)
		if err != nil {
			return err
		}
	}
	return finalizeJoinedOperand(op, cursor, frame, parent.Options.Cancel)
}

func runJoinedPhysicalQuery(
	op *relationJoinOperand,
	nestedSource Source,
	parent *Exec,
	frame *statementFrame,
) error {
	op.exec.Options.ResultRows = -1
	op.exec.Options.ResultBytes = frame.intermediate.remaining()
	if op.exec.Options.ResultBytes == 0 {
		return &IntermediateBudgetError{
			Resource: "joined physical relation result",
			Bytes:    saturatedBytes(frame.intermediate.used, 1),
			Limit:    frame.intermediate.limit,
		}
	}
	if err := op.query.RunInto(&op.exec, nestedSource); err != nil {
		var resultErr *ResultBudgetError
		if errorsAsResultBudget(err, &resultErr, op.exec.Options.ResultBytes) {
			return &IntermediateBudgetError{
				Resource: "joined physical relation result",
				Bytes:    saturatedBytes(frame.intermediate.used, resultErr.Bytes),
				Limit:    frame.intermediate.limit,
			}
		}
		return err
	}
	return nil
}

func finalizeJoinedOperand(
	op *relationJoinOperand,
	cursor Cursor,
	frame *statementFrame,
	cancel *CancelFlag,
) error {
	resultBytes := op.exec.Result.resultBytesUsed
	if err := frame.intermediate.reserve("joined operand result", resultBytes); err != nil {
		return err
	}
	charge, err := op.spool.materialize(cursor, op.columns, frame, cancel, "joined operand spool")
	frame.intermediate.release(resultBytes)
	op.exec.clearBorrowedViews()
	if op.stmt != nil {
		op.stmt.releaseRelations(frame)
	}
	if err != nil {
		return err
	}
	op.active = charge
	op.bound = &op.spool
	return nil
}

func errorsAsResultBudget(
	err error,
	target **ResultBudgetError,
	limit int64,
) bool {
	if !errors.As(err, target) {
		return false
	}
	return (*target).ByteLimit == limit
}
