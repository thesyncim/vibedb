//go:build noext

package query

type MultiModalStrategy uint8

func (MultiModalStrategy) String() string { return "Disabled" }

type MultiModalQuerySpec struct{}
type MultiModalCostParams struct{}
type MultiModalPlanChoice struct {
	Strategy   MultiModalStrategy
	ChosenCost float64
}

func DefaultMultiModalCostParams() MultiModalCostParams { return MultiModalCostParams{} }
func PlanMultiModal(_ MultiModalQuerySpec, _ MultiModalCostParams) MultiModalPlanChoice {
	return MultiModalPlanChoice{}
}
