package tracing

import (
	"encoding/binary"
	"math"
)

// SamplingDecision indicates whether a span should be dropped or recorded and sampled.
type SamplingDecision uint8

const (
	// DecisionDrop drops the span without recording or exporting it.
	DecisionDrop SamplingDecision = iota
	// DecisionRecordAndSample records the span, sets FlagSampled, and exports it.
	DecisionRecordAndSample
)

// SamplingParams provides head-based sampling inputs for a candidate span.
type SamplingParams struct {
	ParentContext SpanContext
	TraceID       TraceID
	Name          string
	Kind          SpanKind
}

// Sampler makes a deterministic head-based sampling decision for a new span.
type Sampler interface {
	ShouldSample(p SamplingParams) SamplingDecision
}

type alwaysSampler struct{}

func (alwaysSampler) ShouldSample(SamplingParams) SamplingDecision {
	return DecisionRecordAndSample
}

// AlwaysSample returns a Sampler that samples every span.
func AlwaysSample() Sampler { return alwaysSampler{} }

type neverSampler struct{}

func (neverSampler) ShouldSample(SamplingParams) SamplingDecision {
	return DecisionDrop
}

// NeverSample returns a Sampler that drops every span.
func NeverSample() Sampler { return neverSampler{} }

type ratioSampler struct {
	threshold uint64
}

// RatioSample returns a deterministic head-based sampler that samples approximately
// rate (in [0.0, 1.0]) of traces based on a hash of the TraceID.
// All spans sharing a TraceID receive the same decision.
func RatioSample(rate float64) Sampler {
	if rate <= 0 || math.IsNaN(rate) {
		return NeverSample()
	}
	if rate >= 1 {
		return AlwaysSample()
	}
	// Scale rate into [0, 2^64). Use 2^53 precision to avoid float64->uint64 overflow near 1.0.
	const scale53 = float64(uint64(1) << 53)
	scaled := uint64(rate * scale53)
	threshold := scaled << 11
	return ratioSampler{threshold: threshold}
}

func (s ratioSampler) ShouldSample(p SamplingParams) SamplingDecision {
	if traceIDHash(p.TraceID) < s.threshold {
		return DecisionRecordAndSample
	}
	return DecisionDrop
}

// traceIDHash mixes all 16 bytes of a TraceID into a uniformly distributed uint64
// using SplitMix64 finalization.
func traceIDHash(id TraceID) uint64 {
	hi := binary.BigEndian.Uint64(id[0:8])
	lo := binary.BigEndian.Uint64(id[8:16])
	x := hi ^ (lo * 0x9e3779b97f4a7c15)
	x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9
	x = (x ^ (x >> 27)) * 0x94d049bb133111eb
	return x ^ (x >> 31)
}

type parentBasedSampler struct {
	root Sampler
}

// ParentBasedSampler respects the parent SpanContext's sampled flag when a valid
// parent exists, and delegates to root for root spans (defaulting to AlwaysSample
// when root is nil).
func ParentBasedSampler(root Sampler) Sampler {
	if root == nil {
		root = AlwaysSample()
	}
	return parentBasedSampler{root: root}
}

func (s parentBasedSampler) ShouldSample(p SamplingParams) SamplingDecision {
	if p.ParentContext.IsValid() {
		if p.ParentContext.IsSampled() {
			return DecisionRecordAndSample
		}
		return DecisionDrop
	}
	return s.root.ShouldSample(p)
}

func isNeverSampler(s Sampler) bool {
	_, ok := s.(neverSampler)
	return ok
}
