package sql

import "fmt"

// recursiveCTEClauseExtension recognizes the standard SEARCH/CYCLE clauses
// without making either word globally reserved. They remain usable as JSON
// field and table identifiers everywhere the grammar is unambiguous.
func recursiveCTEClauseExtension(tok token) string {
	if tok.kind != tokIdent {
		return ""
	}
	switch {
	case equalFoldASCII(tok.text, "search"):
		return "SEARCH"
	case equalFoldASCII(tok.text, "cycle"):
		return "CYCLE"
	default:
		return ""
	}
}

func validateRecursiveCTEDefinitions(
	src string,
	definitions []CommonTableExpr,
) error {
	// Forward references are mutual-recursion candidates in this grammar. The
	// physical bridge deliberately supports only one self-recursive relation at
	// a time, so reject them before classifying any definition as ordinary.
	for i := range definitions {
		if ref := definitions[i].Query.recursiveCTEReferences(CTEReferenceForward).first; ref != nil {
			return newFeatureNotSupportedError(
				src, ref.Pos,
				fmt.Sprintf(
					"recursive common table expression %q references later definition %q; mutual or forward recursion is not supported",
					definitions[i].Name, ref.Name,
				),
			)
		}
	}

	for i := range definitions {
		definition := &definitions[i]
		self := definition.Query.recursiveCTEReferences(CTEReferenceSelf).first
		if self == nil {
			continue
		}
		if err := classifyRecursiveCTEDefinition(src, definition, self); err != nil {
			return err
		}
	}
	return nil
}

func classifyRecursiveCTEDefinition(
	src string,
	definition *CommonTableExpr,
	firstSelf *TableRef,
) error {
	query := definition.Query
	if query == nil || query.Set == nil || query.Set.Root == nil {
		return unsupportedRecursiveCTEShape(
			src, firstSelf.Pos, definition.Name,
			"requires an anchor SELECT followed by UNION or UNION ALL and one recursive SELECT",
		)
	}
	if query.Set.Tail != nil {
		return unsupportedRecursiveCTEShape(
			src, query.Set.Tail.Pos, definition.Name,
			"cannot apply ORDER BY, LIMIT, or OFFSET to the complete recursive UNION",
		)
	}
	root := query.Set.Root
	if root.Kind != SetBinaryExpr ||
		(root.Operation != SetUnionAll && root.Operation != SetUnionDistinct) {
		return unsupportedRecursiveCTEShape(
			src, root.Pos, definition.Name,
			"must use UNION or UNION ALL between its anchor and recursive term",
		)
	}
	anchor, anchorPos, ok := root.Left.recursiveCTELeaf()
	if !ok {
		return unsupportedRecursiveCTEShape(
			src, anchorPos, definition.Name,
			"anchor must be exactly one SELECT without an operand-local set tail",
		)
	}
	term, termPos, ok := root.Right.recursiveCTELeaf()
	if !ok {
		return unsupportedRecursiveCTEShape(
			src, termPos, definition.Name,
			"recursive term must be exactly one SELECT without an operand-local set tail",
		)
	}

	anchorRefs := anchor.recursiveCTEReferences(CTEReferenceSelf)
	if anchorRefs.count != 0 {
		return unsupportedRecursiveCTEShape(
			src, anchorRefs.first.Pos, definition.Name,
			"anchor term must not reference itself",
		)
	}
	termRefs := term.recursiveCTEReferences(CTEReferenceSelf)
	if termRefs.count == 0 {
		return unsupportedRecursiveCTEShape(
			src, firstSelf.Pos, definition.Name,
			"recursive term must contain exactly one direct self-reference",
		)
	}
	if termRefs.count > 1 {
		return unsupportedRecursiveCTEShape(
			src, termRefs.second.Pos, definition.Name,
			"recursive term contains more than one self-reference",
		)
	}
	if termRefs.direct == nil {
		return unsupportedRecursiveCTEShape(
			src, termRefs.first.Pos, definition.Name,
			"self-reference must be a direct FROM/JOIN item of the recursive SELECT",
		)
	}
	if pos, reason := term.validateRecursiveCTETermShape(termRefs.direct); reason != "" {
		return unsupportedRecursiveCTEShape(
			src, pos, definition.Name, reason,
		)
	}

	// Publish stable recursive-relation identity only after every refusal above
	// has passed. A failed parse therefore never exposes a partially rebound AST.
	termRefs.direct.Kind = RelationCTE
	termRefs.direct.Query = anchor
	termRefs.direct.UnresolvedCTE = CTEReferenceMetadata{}
	definition.Recursive = RecursiveCTE{
		Anchor: anchor, Term: term, Operation: root.Operation,
	}
	return nil
}

func (s *SelectStmt) validateRecursiveCTETermShape(self *TableRef) (int, string) {
	if s == nil || self == nil {
		return 0, "has an invalid recursive term"
	}
	if s.Distinct {
		return s.recursiveCTEPos(),
			"cannot use SELECT DISTINCT inside the recursive term; use UNION distinct for fixpoint duplicate elimination"
	}
	for i := range s.Columns {
		if s.Columns[i].Agg != AggNone {
			return s.Columns[i].Pos,
				"cannot use aggregate functions inside the recursive term"
		}
		if s.Columns[i].Window != nil {
			return s.Columns[i].Pos,
				"cannot use window functions inside the recursive term"
		}
	}
	if len(s.GroupBy) != 0 {
		return s.GroupBy[0].Pos,
			"cannot use GROUP BY inside the recursive term"
	}
	if s.Having != nil {
		return s.Having.Pos,
			"cannot use HAVING inside the recursive term"
	}
	if len(s.Windows) != 0 {
		return s.Windows[0].Pos,
			"cannot declare windows inside the recursive term"
	}
	if len(s.OrderBy) != 0 {
		return s.OrderBy[0].Pos,
			"cannot use operand-local ORDER BY inside the recursive term"
	}
	if s.Limit != nil {
		return s.Limit.Pos,
			"cannot use operand-local LIMIT inside the recursive term"
	}
	if s.Offset != nil {
		return s.Offset.Pos,
			"cannot use operand-local OFFSET inside the recursive term"
	}

	selfIndex := -1
	for i := range s.From {
		if &s.From[i] == self {
			selfIndex = i
			break
		}
	}
	if selfIndex < 0 {
		return self.Pos,
			"must bind its self-reference directly in the recursive SELECT"
	}
	// In the left-deep join tree, LEFT makes only the new right operand
	// nullable, while RIGHT makes the accumulated left input nullable. FULL
	// always makes the recursive relation nullable. Preserved-side outer joins
	// remain monotone over the previous breadth-first delta.
	if selfIndex > 0 {
		switch s.From[selfIndex].Join {
		case JoinLeft, JoinFull:
			return s.From[selfIndex].Pos,
				"cannot place its self-reference on the nullable side of an outer join"
		}
	}
	for i := selfIndex + 1; i < len(s.From); i++ {
		switch s.From[i].Join {
		case JoinRight, JoinFull:
			return s.From[i].Pos,
				"cannot make its self-reference nullable through a later outer join"
		}
	}
	return 0, ""
}

func (s *SelectStmt) recursiveCTEPos() int {
	if s == nil {
		return 0
	}
	if s.Set != nil {
		return s.Set.Pos
	}
	if s.With != nil {
		return s.With.Pos
	}
	if len(s.Columns) != 0 {
		return s.Columns[0].Pos
	}
	if len(s.From) != 0 {
		return s.From[0].Pos
	}
	return 0
}

func unsupportedRecursiveCTEShape(
	src string,
	pos int,
	name string,
	reason string,
) error {
	return newFeatureNotSupportedError(
		src, pos,
		fmt.Sprintf("recursive common table expression %q %s", name, reason),
	)
}

func (e *SetExpr) recursiveCTELeaf() (*SelectStmt, int, bool) {
	if e == nil {
		return nil, 0, false
	}
	pos := e.Pos
	for e.Kind == SetGroupExpr {
		if e.Tail != nil || e.Child == nil {
			return nil, pos, false
		}
		e = e.Child
	}
	if e.Kind != SetSelectExpr || e.Select == nil {
		return nil, e.Pos, false
	}
	return e.Select, e.Pos, true
}

type recursiveCTEScan struct {
	count  int
	first  *TableRef
	second *TableRef
	direct *TableRef
}

func (s *SelectStmt) recursiveCTEReferences(kind CTEReferenceKind) recursiveCTEScan {
	var scan recursiveCTEScan
	s.scanRecursiveCTE(true, kind, &scan)
	return scan
}

func (e *SetExpr) scanRecursiveCTE(kind CTEReferenceKind, scan *recursiveCTEScan) {
	if e == nil {
		return
	}
	switch e.Kind {
	case SetSelectExpr, SetTableExpr:
		e.Select.scanRecursiveCTE(true, kind, scan)
	case SetBinaryExpr:
		e.Left.scanRecursiveCTE(kind, scan)
		e.Right.scanRecursiveCTE(kind, scan)
	case SetGroupExpr:
		e.Child.scanRecursiveCTE(kind, scan)
	}
}

func (s *SelectStmt) scanRecursiveCTE(direct bool, kind CTEReferenceKind, scan *recursiveCTEScan) {
	if s == nil || scan == nil {
		return
	}
	if s.Set != nil {
		s.Set.Root.scanRecursiveCTE(kind, scan)
		return
	}
	if s.With != nil {
		for i := range s.With.CTEs {
			s.With.CTEs[i].Query.scanRecursiveCTE(false, kind, scan)
		}
	}
	for i := range s.From {
		ref := &s.From[i]
		if ref.Kind == RelationTable && ref.UnresolvedCTE.Kind == kind {
			scan.count++
			if scan.first == nil {
				scan.first = ref
			} else if scan.second == nil {
				scan.second = ref
			}
			if direct && scan.direct == nil {
				scan.direct = ref
			}
		}
		if ref.Kind == RelationDerived {
			ref.Query.scanRecursiveCTE(false, kind, scan)
		}
	}
	s.Where.scanRecursiveCTE(kind, scan)
	s.Having.scanRecursiveCTE(kind, scan)
}

func (e *Expr) scanRecursiveCTE(kind CTEReferenceKind, scan *recursiveCTEScan) {
	if e == nil {
		return
	}
	if e.Subquery != nil {
		e.Subquery.scanRecursiveCTE(false, kind, scan)
	}
	for _, child := range e.Kids {
		child.scanRecursiveCTE(kind, scan)
	}
}
