package main

import (
	"github.com/thesyncim/vibedb/internal/manifestwire"

	"github.com/thesyncim/vibejson"
)

//go:generate go run ../../internal/manifestwire/manifestgen bootstrap

func marshalDevManifest[T any](value *T) ([]byte, error) {
	var w manifestwire.Writer
	switch x := any(value).(type) {
	case *devPrepareNodeManifest:
		appendWireDevPrepareNodeManifest(&w, x)
	case *devReplicaControlManifest:
		appendWireDevReplicaControlManifest(&w, x)
	case *devClusterManifest:
		appendWireDevClusterManifest(&w, x)
	case *devPrepareManifest:
		appendWireDevPrepareManifest(&w, x)
	case *devPolicy:
		appendWireDevPolicy(&w, x)
	case *devTableInventory:
		appendWireDevTableInventory(&w, x)
	case *devCatalogGenesisPlan:
		appendWireDevCatalogGenesisPlan(&w, x)
	case *devCatalogGenesisConfig:
		appendWireDevCatalogGenesisConfig(&w, x)
	case *devGatewayConfig:
		appendWireDevGatewayConfig(&w, x)
	case *devNodeLogManifest:
		appendWireDevNodeLogManifest(&w, x)
	case *devPrepareListeners:
		appendWireDevPrepareListeners(&w, x)
	case *devPrepareTLS:
		appendWireDevPrepareTLS(&w, x)
	case *devReplicaSplitSource:
		appendWireDevReplicaSplitSource(&w, x)
	default:
		return vibejson.Marshal(value)
	}
	return w.Bytes()
}

func encodeDevNodePlan(plan *devPrepareNodeManifest) ([]byte, error) { return marshalDevManifest(plan) }
func encodeDevReplicaControl(plan *devReplicaControlManifest) ([]byte, error) {
	return marshalDevManifest(plan)
}
