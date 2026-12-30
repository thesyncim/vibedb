package query

import (
	"fmt"
	"io"
	"os"

	"github.com/thesyncim/vibedb-ext/jsonpath"
	"github.com/thesyncim/vibedb-ext/qcell"
	"github.com/thesyncim/vibedb-ext/sqlscalar"
	"github.com/thesyncim/vibekit/germanstr"
)

func (s *relationSpool) rawAt(col, row int) []byte {
	return s.colOwner(col).rawOf(s.columns[col].cells[row])
}
func (s *relationSpool) dataCapacity() int {
	if s == nil {
		return 0
	}
	return s.dataCap
}
func relationCellOwnedBytes(cell Cell) int {
	bytes, _ := relationCellOwnedBytesCancelable(cell, nil)
	return bytes
}
func (t *fileGroupIndex) lookupBytesHash(
	key []byte, hash uint32, groups []fileGroup,
) (int, bool) {
	id, _, ok := t.lookupBytesSlot(key, hash, groups)
	return id, ok
}
func (t *fileGroupIndex) lookupStringHash(
	key string, hash uint32, groups []fileGroup,
) (int, bool) {
	id, _, ok := t.lookupStringSlot(key, hash, groups)
	return id, ok
}

// installRecursiveDefinition is the hook a future WITH RECURSIVE
// lowerer calls after it has prepared the owning Statement and separately
// prepared both physical terms. It does not parse or mutate SQL AST metadata.
func (owner *Statement) installRecursiveDefinition(definition *statementCTE, descriptor *RecursiveCTEDescriptor, baseTable string) (*statementRecursiveDefinition, error) {
	if owner == nil || definition == nil || descriptor == nil || definition.definition == nil || definition.recursiveDefinition != nil {
		return nil, fmt.Errorf("query: recursive definition installation has nil or duplicate state: %w", errStatementRecursiveDefinition)
	}
	if err := owner.validateRecursiveDefinitionColumns(definition, descriptor); err != nil {
		return nil, err
	}
	anchor, anchorOK := descriptor.anchor.(*RecursiveCTEStatementTerm)
	recursive, recursiveOK := descriptor.recursive.(*RecursiveCTEStatementTerm)
	if !anchorOK || !recursiveOK || anchor == nil || recursive == nil ||
		anchor == recursive || anchor.statement == nil || recursive.statement == nil ||
		anchor.statement == recursive.statement || anchor.statement == owner ||
		recursive.statement == owner || anchor.target != nil || recursive.target == nil {
		return nil, fmt.Errorf("query: recursive definition %q requires distinct prepared anchor and recursive Statements: %w", descriptor.name, errStatementRecursiveDefinition)
	}
	params := owner.NumParams()
	if !anchor.rangeFits(params) || !recursive.rangeFits(params) || anchor.rangesOverlap(recursive) {
		return nil, fmt.Errorf("query: recursive definition %q has invalid or overlapping term placeholder ranges inside %d owning parameters: %w", descriptor.name, params, errStatementRecursiveDefinition)
	}
	if baseTable == "" {
		baseTable = anchor.statement.Table()
	}
	if baseTable == "" {
		return nil, fmt.Errorf("query: recursive definition %q has no base table: %w", descriptor.name, errStatementRecursiveDefinition)
	}
	return publishRecursiveDefinition(definition, descriptor, anchor, recursive, anchor.statement, recursive.statement, baseTable, params)
}

func (s *spillManager) writer(file *os.File) io.Writer {
	if s.limit < 0 && s.cancel == nil {
		return file
	}
	return mappedSpillWriter{w: s.ensureManager().Writer(file)}
}

func (s *spillManager) create(pattern string) (*os.File, error) {
	if err := s.cancel.err(); err != nil {
		return nil, err
	}
	f, err := s.ensureManager().Create(pattern)
	s.syncFromManager()
	return f, mapFilespillErr(err)
}
func (term *RecursiveCTEStatementTerm) rangeFits(bound int) bool {
	if term == nil || term.statement == nil || term.paramBase < 0 || bound < 0 || term.paramBase > bound {
		return false
	}
	return term.statement.NumParams() <= bound-term.paramBase
}

func (left *RecursiveCTEStatementTerm) rangesOverlap(right *RecursiveCTEStatementTerm) bool {
	leftParams, rightParams := left.statement.NumParams(), right.statement.NumParams()
	if leftParams == 0 || rightParams == 0 {
		return false
	}
	return left.paramBase < right.paramBase+rightParams && right.paramBase < left.paramBase+leftParams
}

func appendExtSingleKeyCell(dst []byte, c Cell) []byte {
	if c.IsNull() {
		return append(dst, 0)
	}
	return appendExtKeyPayload(append(dst, 1), c)
}
func (r *statementSetSQL) paramRepresentation(index int) OutputRepresentation {
	if r == nil || index < 0 || index >= len(r.paramTypes) {
		return OutputJSON
	}
	return r.paramTypes[index]
}
func pgInputIsValid(text, target string, cancel *CancelFlag) (bool, error) {
	var qc qcell.CancelFlag
	ok, err := sqlscalar.PGInputIsValid(text, target, bindQCancel(&qc, cancel))
	return ok, mapWindowErr(err)
}

func (a *byteSlabArena) largeSlabsLen() int { return a.LargeSlabsLen() }

func newGermanStringInline(src []byte) (germanString, bool) { return germanstr.NewInline(src) }

func pointerFromDotted(spec string) string { return jsonpath.PointerFromDotted(spec) }

func lateralDecodedJSONStringBytes(raw []byte, cancel *CancelFlag) (int, error) {
	_, n, err := lateralDecodeJSONString(nil, raw, false, cancel)
	return n, err
}

func lateralAppendDecodedJSONString(dst, raw []byte, cancel *CancelFlag) ([]byte, error) {
	out, _, err := lateralDecodeJSONString(dst, raw, true, cancel)
	return out, err
}
