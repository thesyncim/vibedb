package requestledger

import (
	"bytes"
	"encoding/binary"
)

// MaterializeCreate converts the sole canonical Create template into the
// operational head persisted by replicated apply. The lease is measured in
// applied entries, so no wall clock or caller-observed absolute index enters
// the immutable execution contract.
func MaterializeCreate(template HeadRecord, appliedIndex uint64) (HeadRecord, error) {
	return MaterializeCreateAt(template, appliedIndex, 0)
}

// MaterializeCreateAt converts the canonical Create template into the
// operational head persisted by replicated apply, materializing both the
// applied-index expiry and (when PlanningLeaseDurationNanos and commitClockNanos
// are nonzero) the commit-clock wall expiry.
func MaterializeCreateAt(template HeadRecord, appliedIndex, commitClockNanos uint64) (HeadRecord, error) {
	if err := validateHead(template); err != nil ||
		template.PlanningLeaseExpiryIndex != UnmaterializedPlanningLeaseExpiryIndex ||
		template.PlanningLeaseExpiryNanos != 0 ||
		appliedIndex == 0 || template.PlanningLeaseSpan == 0 ||
		template.PlanningLeaseSpan > MaxPlanningLeaseSpan ||
		appliedIndex > ^uint64(0)-template.PlanningLeaseSpan {
		return HeadRecord{}, ErrInvalidState
	}
	template.PlanningLeaseExpiryIndex = appliedIndex + template.PlanningLeaseSpan
	if template.PlanningLeaseDurationNanos != 0 && commitClockNanos != 0 {
		if commitClockNanos > ^uint64(0)-template.PlanningLeaseDurationNanos {
			return HeadRecord{}, ErrInvalidState
		}
		template.PlanningLeaseExpiryNanos = commitClockNanos + template.PlanningLeaseDurationNanos
	}
	return template, validateHead(template)
}

// MaterializeCreateAtExpiry reconstructs the exact persisted Create head from
// a replicated settlement that carries the original absolute expiry.
func MaterializeCreateAtExpiry(template HeadRecord, expiry uint64) (HeadRecord, error) {
	if err := validateHead(template); err != nil ||
		template.PlanningLeaseExpiryIndex != UnmaterializedPlanningLeaseExpiryIndex ||
		expiry <= template.PlanningLeaseSpan {
		return HeadRecord{}, ErrInvalidState
	}
	template.PlanningLeaseExpiryIndex = expiry
	return template, validateHead(template)
}

// SameCreateBytes reports whether persistedRaw is the exact materialization
// of templateRaw. Both records are independently authenticated first. The
// comparison skips only the operational expiry lane and the checksum which
// necessarily covers it; all other bytes, including inline plan and span, are
// compared in place without allocation.
func SameCreateBytes(persistedRaw, templateRaw []byte) bool {
	if len(persistedRaw) != len(templateRaw) || len(persistedRaw) < headHeaderBytes+checksumBytes {
		return false
	}
	if !bytes.Equal(persistedRaw[:640], templateRaw[:640]) ||
		!bytes.Equal(persistedRaw[648:864], templateRaw[648:864]) ||
		!bytes.Equal(persistedRaw[872:len(persistedRaw)-checksumBytes],
			templateRaw[872:len(templateRaw)-checksumBytes]) {
		return false
	}
	if !checksumOK(persistedRaw) {
		return false
	}
	template, templateErr := OpenHead(templateRaw)
	if templateErr != nil {
		return false
	}
	if template.PlanningLeaseExpiryIndex != UnmaterializedPlanningLeaseExpiryIndex ||
		template.PlanningLeaseExpiryNanos != 0 {
		return false
	}
	persistedExpiryIndex := binary.LittleEndian.Uint64(persistedRaw[640:648])
	persistedExpiryNanos := binary.LittleEndian.Uint64(persistedRaw[864:872])
	if persistedExpiryIndex <= template.PlanningLeaseSpan {
		return false
	}
	if persistedExpiryNanos != 0 &&
		(template.PlanningLeaseDurationNanos == 0 || persistedExpiryNanos <= template.PlanningLeaseDurationNanos) {
		return false
	}
	return true
}
