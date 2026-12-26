package routegate

const (
	// OutcomeBytes is the exact settlement-result size for every transition.
	OutcomeBytes = StatusBytes

	outcomeBodyBytes = statusBodyBytes
)

var outcomeMagic = [4]byte{'V', 'R', 'G', 'R'}

// AppendOutcome appends one canonical fixed-size settlement result. Replicas
// can return these bytes directly through the committed-result sink.
func AppendOutcome(dst []byte, outcome Outcome) ([]byte, error) {
	if !validOutcome(outcome) {
		return dst, ErrCorrupt
	}
	return appendStatusFrame(dst, outcomeMagic, outcome.Reason, outcome.Mutated, outcome.Status), nil
}

// OpenOutcome authenticates and opens exactly one canonical settlement result.
func OpenOutcome(raw []byte) (Outcome, error) {
	reason, mutated, status, ok := openStatusFrame(raw, outcomeMagic)
	if !ok {
		return Outcome{}, ErrCorrupt
	}
	outcome := Outcome{Reason: reason, Mutated: mutated, Status: status}
	if !validOutcome(outcome) {
		return Outcome{}, ErrCorrupt
	}
	return outcome, nil
}

func validOutcome(outcome Outcome) bool {
	if outcome.Reason <= ReasonInvalid || outcome.Reason > ReasonExhausted || !validStatus(outcome.Status) {
		return false
	}
	mutating := outcome.Reason == ReasonDrainPending || outcome.Reason == ReasonDrainAcquired ||
		outcome.Reason == ReasonDrainReleased || outcome.Reason == ReasonCompacted
	return outcome.Mutated == mutating
}
