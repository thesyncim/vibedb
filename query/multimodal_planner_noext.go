//go:build noext

package query

import "github.com/thesyncim/vibedb-ext/multimodal"

type MultiModalStrategy = multimodal.MultiModalStrategy
type MultiModalQuerySpec = multimodal.MultiModalQuerySpec
type MultiModalCostParams = multimodal.MultiModalCostParams
type MultiModalPlanChoice = multimodal.MultiModalPlanChoice

func DefaultMultiModalCostParams() MultiModalCostParams {
	return multimodal.DefaultMultiModalCostParams()
}

func PlanMultiModal(spec MultiModalQuerySpec, params MultiModalCostParams) MultiModalPlanChoice {
	return multimodal.PlanMultiModal(spec, params)
}
