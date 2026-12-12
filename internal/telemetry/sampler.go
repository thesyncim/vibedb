package telemetry

import (
	"encoding/binary"
	"fmt"
	"math"
)

// SamplingDecision determines whether a span should be dropped, recorded only,
// or recorded and sampled for export.
type SamplingDecision uint8

const (
	// Drop discards the span without recording or exporting.
	Drop SamplingDecision = iota
	// RecordOnly records the span locally without setting the sampled flag or exporting.
	RecordOnly
	// RecordAndSample records the span, sets FlagSampled, and exports it on End.
	RecordAndSample
)

// SamplingParameters carries the decision inputs passed to a Sampler.
type SamplingParameters struct {
	ParentContext SpanContext
	TraceID       TraceID
	Name          string
	Kind          SpanKind
}

// Sampler decides whether a newly created span should be recorded and sampled.
type Sampler interface {
	ShouldSample(p SamplingParameters) SamplingDecision
	Description() string
}

type alwaysSampler struct{}

func (alwaysSampler) ShouldSample(SamplingParameters) SamplingDecision { return RecordAndSample }
func (alwaysSampler) Description() string                              { return "AlwaysOnSampler" }

// AlwaysSample returns a Sampler that samples every span.
func AlwaysSample() Sampler { return alwaysSampler{} }

type neverSampler struct{}

func (neverSampler) ShouldSample(SamplingParameters) SamplingDecision { return Drop }
func (neverSampler) Description() string                              { return "AlwaysOffSampler" }

// NeverSample returns a Sampler that drops every span.
func NeverSample() Sampler { return neverSampler{} }

type ratioSampler struct {
	rate       float64
	upperBound uint64
	desc       string
}

// RatioSample returns a deterministic Sampler based on the lower 64 bits of
// TraceID. Identical TraceIDs always produce identical decisions across all
// nodes in a cluster. Rates <= 0 or NaN never sample; rates >= 1 always sample.
func RatioSample(rate float64) Sampler {
	if math.IsNaN(rate) || rate <= 0 {
		return ratioSampler{rate: 0, upperBound: 0, desc: "TraceIDRatioBased{0}"}
	}
	if rate >= 1 {
		return ratioSampler{rate: 1, upperBound: 1 << 63, desc: "TraceIDRatioBased{1}"}
	}
	// Compare against 63-bit domain [0, 2^63) to avoid float64->uint64 overflow near 1.0.
	bound := uint64(rate * float64(uint64(1)<<63))
	return ratioSampler{
		rate:       rate,
		upperBound: bound,
		desc:       fmt.Sprintf("TraceIDRatioBased{%g}", rate),
	}
}

func (s ratioSampler) ShouldSample(p SamplingParameters) SamplingDecision {
	if s.rate <= 0 {
		return Drop
	}
	if s.rate >= 1 {
		return RecordAndSample
	}
	v := binary.BigEndian.Uint64(p.TraceID[8:16]) >> 1
	if v < s.upperBound {
		return RecordAndSample
	}
	return Drop
}

func (s ratioSampler) Description() string { return s.desc }

// ParentBasedOptions overrides the delegate samplers used by ParentBasedWithOptions.
type ParentBasedOptions struct {
	RemoteParentSampled    Sampler
	RemoteParentNotSampled Sampler
	LocalParentSampled     Sampler
	LocalParentNotSampled  Sampler
}

type parentBasedSampler struct {
	root                   Sampler
	remoteParentSampled    Sampler
	remoteParentNotSampled Sampler
	localParentSampled     Sampler
	localParentNotSampled  Sampler
	desc                   string
}

// ParentBased returns an OpenTelemetry-standard ParentBased sampler that
// honors an existing parent's sampling decision and delegates root spans (no
// valid parent) to root.
func ParentBased(root Sampler) Sampler {
	return ParentBasedWithOptions(root, ParentBasedOptions{})
}

// ParentBasedWithOptions returns a ParentBased sampler with customizable
// delegate samplers for each parent state.
func ParentBasedWithOptions(root Sampler, opts ParentBasedOptions) Sampler {
	if root == nil {
		root = AlwaysSample()
	}
	rps := opts.RemoteParentSampled
	if rps == nil {
		rps = AlwaysSample()
	}
	rpns := opts.RemoteParentNotSampled
	if rpns == nil {
		rpns = NeverSample()
	}
	lps := opts.LocalParentSampled
	if lps == nil {
		lps = AlwaysSample()
	}
	lpns := opts.LocalParentNotSampled
	if lpns == nil {
		lpns = NeverSample()
	}
	return parentBasedSampler{
		root:                   root,
		remoteParentSampled:    rps,
		remoteParentNotSampled: rpns,
		localParentSampled:     lps,
		localParentNotSampled:  lpns,
		desc:                   fmt.Sprintf("ParentBased{root:%s}", root.Description()),
	}
}

func (s parentBasedSampler) ShouldSample(p SamplingParameters) SamplingDecision {
	if !p.ParentContext.IsValid() {
		return s.root.ShouldSample(p)
	}
	if p.ParentContext.Remote {
		if p.ParentContext.IsSampled() {
			return s.remoteParentSampled.ShouldSample(p)
		}
		return s.remoteParentNotSampled.ShouldSample(p)
	}
	if p.ParentContext.IsSampled() {
		return s.localParentSampled.ShouldSample(p)
	}
	return s.localParentNotSampled.ShouldSample(p)
}

func (s parentBasedSampler) Description() string { return s.desc }
