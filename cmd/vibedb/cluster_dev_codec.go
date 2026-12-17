package main

import (
	"strconv"

	"github.com/thesyncim/vibejson"
)

//go:generate go run ./internal/manifestgen

// Bootstrap writes many distinct short-lived manifests once per invocation.
// Keep the usual decoder for recovery, but avoid building an encoder graph
// for every manifest on a cold start.
type devWire struct {
	data []byte
	err  error
}

func (w *devWire) raw(s string)      { w.data = append(w.data, s...) }
func (w *devWire) str(key, s string) { w.key(key); w.data = vibejson.AppendStringHTML(w.data, s) }
func (w *devWire) number(key string, n uint64) {
	w.key(key)
	w.data = strconv.AppendUint(w.data, n, 10)
}
func (w *devWire) integer(key string, n int64) { w.key(key); w.data = strconv.AppendInt(w.data, n, 10) }
func (w *devWire) boolean(key string, b bool)  { w.key(key); w.data = strconv.AppendBool(w.data, b) }
func devWireString(w *devWire, s *string)      { w.data = vibejson.AppendStringHTML(w.data, *s) }
func devWireByte(w *devWire, n *byte)          { w.data = strconv.AppendUint(w.data, uint64(*n), 10) }
func devWireUint64(w *devWire, n *uint64)      { w.data = strconv.AppendUint(w.data, *n, 10) }
func devWireList[T any](w *devWire, key string, values []T, emit func(*devWire, *T)) {
	w.key(key)
	if values == nil {
		w.raw("null")
		return
	}
	w.raw("[")
	for i := range values {
		if i != 0 {
			w.raw(",")
		}
		emit(w, &values[i])
	}
	w.raw("]")
}
func (w *devWire) key(s string) {
	if w.data[len(w.data)-1] != '{' {
		w.data = append(w.data, ',')
	}
	w.raw(s)
}

func devWireExternal[T any](w *devWire, x *T) {
	if w.err != nil {
		return
	}
	var raw []byte
	if m, ok := any(x).(interface{ MarshalJSON() ([]byte, error) }); ok {
		raw, w.err = m.MarshalJSON()
	} else {
		raw, w.err = vibejson.Marshal(x)
	}
	w.data = append(w.data, raw...)
}

func marshalDevManifest[T any](value *T) ([]byte, error) {
	var w devWire
	switch x := any(value).(type) {
	case *devPrepareNodeManifest:
		w.devPrepareNodeManifest(x)
	case *devReplicaControlManifest:
		w.devReplicaControlManifest(x)
	case *devClusterManifest:
		w.devClusterManifest(x)
	case *devPrepareManifest:
		w.devPrepareManifest(x)
	case *devPolicy:
		w.devPolicy(x)
	case *devTableInventory:
		w.devTableInventory(x)
	case *devCatalogGenesisPlan:
		w.devCatalogGenesisPlan(x)
	case *devCatalogGenesisConfig:
		w.devCatalogGenesisConfig(x)
	case *devGatewayConfig:
		w.devGatewayConfig(x)
	case *devNodeLogManifest:
		w.devNodeLogManifest(x)
	case *devPrepareListeners:
		w.devPrepareListeners(x)
	case *devPrepareTLS:
		w.devPrepareTLS(x)
	case *devReplicaSplitSource:
		w.devReplicaSplitSource(x)
	default:
		return vibejson.Marshal(value)
	}
	if w.err != nil {
		return nil, w.err
	}
	return w.data, nil
}

func encodeDevNodePlan(plan *devPrepareNodeManifest) ([]byte, error) { return marshalDevManifest(plan) }
func encodeDevReplicaControl(plan *devReplicaControlManifest) ([]byte, error) {
	return marshalDevManifest(plan)
}
