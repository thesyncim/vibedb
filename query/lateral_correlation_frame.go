package query

import (
	"fmt"
	"slices"

	sqlast "github.com/thesyncim/vibedb-ext/sql"
)

// lateralPrepareFrame links a LATERAL child being prepared to its containing
// APPLY adapter so depth-two bindings reuse the parent's immutable slot.
type lateralPrepareFrame struct {
	apply *statementLateral
}

// lateralInheritedBinding names one immutable prepared slot in the containing
// APPLY adapter.
type lateralInheritedBinding struct {
	apply   *statementLateral
	binding int
}

func (f *lateralPrepareFrame) resolve(text string, binding *sqlast.LateralBinding) (lateralInheritedBinding, error) {
	if f == nil || f.apply == nil || binding == nil || binding.Depth <= 1 {
		pos := 0
		if binding != nil {
			pos = binding.Pos
		}
		return lateralInheritedBinding{}, sqlast.NewFeatureNotSupportedError(
			text, pos, "nested LATERAL correlation has no containing APPLY frame",
		)
	}
	ancestor := *binding
	ancestor.Depth--
	for i := range f.apply.spec.Bindings {
		cand := &f.apply.spec.Bindings[i]
		if cand.Depth == ancestor.Depth && cand.Source == ancestor.Source && slices.Equal(cand.Segments, ancestor.Segments) {
			if i >= len(f.apply.bindingUse) {
				return lateralInheritedBinding{}, fmt.Errorf("query: containing LATERAL binding state is incomplete")
			}
			f.apply.bindingUse[i] = true
			return lateralInheritedBinding{apply: f.apply, binding: i}, nil
		}
	}
	return lateralInheritedBinding{}, sqlast.NewFeatureNotSupportedError(
		text, binding.Pos, "nested LATERAL binding is absent from its containing lexical APPLY frame",
	)
}

func (b lateralInheritedBinding) scalar() (scalar, error) {
	if b.apply == nil || !b.apply.bindingReady || b.binding < 0 || b.binding >= len(b.apply.slots) {
		return scalar{}, fmt.Errorf("query: inherited LATERAL binding is not active")
	}
	return b.apply.slots[b.binding].value, nil
}
