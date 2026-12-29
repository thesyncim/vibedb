package clusterdriver

import (
	"github.com/thesyncim/vibedb/internal/repldriver/replapply"
	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibejson"
)

type replicatedApplyMetaVibe struct{ meta replicatedApplyMeta }

func (m replicatedApplyMeta) MarshalJSON() ([]byte, error) {
	return toReplApplyMeta(m).MarshalJSON()
}

// MarshalJSON emits the same strict grammar stored in the SQL catalog so
// orchestrators can retain an exact restart identity.
func (identity ReplicatedApplyIdentity) MarshalJSON() ([]byte, error) {
	return replicatedApplyMetaFromIdentity(identity).MarshalJSON()
}

func (m *replicatedApplyMetaVibe) MarshalVibeJSON(w vibejson.TrustedAppender) vibejson.TrustedAppender {
	conv := toReplApplyMeta(m.meta)
	meta := &conv
	w = w.RawUnchecked(`{"format":`).Uint(uint64(meta.Format))
	w = w.RawUnchecked(`,"storage":`).String(meta.Storage)
	w = w.RawUnchecked(`,"capture_storage":`).String(meta.CaptureStorage)
	w = w.RawUnchecked(`,"validation_profile":`).Uint(uint64(meta.ValidationProfile))
	w = w.RawUnchecked(`,"validation_digest":`)
	w = replapply.AppendHexString(w, meta.ValidationDigest[:])
	w = w.RawUnchecked(`,"system_limits":`)
	w = replapply.AppendLimits(w, meta.SystemLimits)
	w = w.RawUnchecked(`,"capture_limits":`)
	w = replapply.AppendLimits(w, meta.CaptureLimits)
	w = w.RawUnchecked(`,"max_sessions":`).Uint(meta.MaxSessions)
	w = w.RawUnchecked(`,"retry_window":`).Uint(uint64(meta.RetryWindow))
	w = w.RawUnchecked(`,"txn_max_collections":`).Int(int64(meta.TxnMaxTables))
	w = w.RawUnchecked(`,"txn_max_documents":`).Int(int64(meta.TxnMaxDocuments))
	w = w.RawUnchecked(`,"txn_max_bytes":`).Int(meta.TxnMaxBytes)
	w = w.RawUnchecked(`,"request_ledger_capacity_bytes":`).Uint(meta.RequestLedgerCapacityBytes)
	w = w.RawUnchecked(`,"request_ledger_cleanup_reserve_bytes":`).Uint(meta.RequestLedgerCleanupReserveBytes)
	w = w.RawUnchecked(`,"request_ledger_range_start":`)
	w = replapply.AppendHexString(w, meta.RequestLedgerRangeStart[:])
	w = w.RawUnchecked(`,"request_ledger_range_end":`)
	w = replapply.AppendHexString(w, meta.RequestLedgerRangeEnd[:])
	w = w.RawUnchecked(`,"request_ledger_range_identity":`)
	w = replapply.AppendHexString(w, meta.RequestLedgerRangeIdentity[:])
	w = w.RawUnchecked(`,"placement":`)
	w = replapply.AppendPlacement(w, meta.Placement)
	w = w.RawUnchecked(`,"sidecars":`)
	w = replapply.AppendApplySidecars(w, meta.Sidecars)
	return w.RawByteUnchecked('}')
}

func appendReplicatedLimits(w vibejson.TrustedAppender, limits ReplicatedShardStoreLimits) vibejson.TrustedAppender {
	return replapply.AppendLimits(w, toReplLimits(limits))
}

func appendReplicatedApplySidecars(w vibejson.TrustedAppender, profile ReplicatedApplySidecarProfile) vibejson.TrustedAppender {
	return replapply.AppendApplySidecars(w, profile)
}

func appendReplicatedHexString(w vibejson.TrustedAppender, src []byte) vibejson.TrustedAppender {
	return replapply.AppendHexString(w, src)
}

// UnmarshalJSON decodes the strict retained grammar. Base-binding-dependent
// profile validation occurs in the exact open API before recovery.
func (identity *ReplicatedApplyIdentity) UnmarshalJSON(data []byte) error {
	var decoded replapply.ApplyIdentity
	if err := decoded.UnmarshalJSON(data); err != nil {
		return err
	}
	*identity = fromReplApplyIdentity(decoded)
	return nil
}

func (m *replicatedApplyMeta) UnmarshalJSON(data []byte) error {
	var decoded replapply.ApplyMeta
	if err := decoded.UnmarshalJSON(data); err != nil {
		return err
	}
	*m = fromReplApplyMeta(decoded)
	return nil
}

func (m *replicatedApplyMetaVibe) UnmarshalVibeJSON(c vibejson.DecodeCursor) (vibejson.DecodeCursor, error) {
	var decoded replicatedApplyMeta
	if err := decodeReplicatedApplyMetaVibe(&c, &decoded); err != nil {
		return c, err
	}
	m.meta = decoded
	return c, nil
}

func decodeReplicatedApplyMetaVibe(c *vibejson.DecodeCursor, dst *replicatedApplyMeta) error {
	var decoded replapply.ApplyMeta
	if err := replapply.DecodeApplyMetaVibe(c, &decoded, ErrReplicatedApplyMismatch); err != nil {
		return err
	}
	*dst = fromReplApplyMeta(decoded)
	return nil
}

func decodeReplicatedSystemLimitsVibe(c *vibejson.DecodeCursor, dst *ReplicatedShardStoreLimits) error {
	var decoded replapply.Limits
	if err := replapply.DecodeSystemLimitsVibe(c, &decoded); err != nil {
		return err
	}
	*dst = fromReplLimits(decoded)
	return nil
}

func decodeReplicatedApplySidecarsVibe(c *vibejson.DecodeCursor, dst *ReplicatedApplySidecarProfile) error {
	return replapply.DecodeApplySidecarsVibe(c, dst, ErrReplicatedApplyMismatch)
}

func markReplicatedCatalogField(seen *uint64, index int, kind, name string) error {
	return sqldriver.MarkCatalogField(seen, index, kind, name)
}

func decodeRequiredReplicatedUint16(c *vibejson.DecodeCursor, label string, dst *uint16) error {
	return replapply.DecodeRequiredUint16(c, label, dst)
}

func decodeReplicatedLowerHex(c *vibejson.DecodeCursor, dst []byte, grammar, label string) error {
	return replapply.DecodeLowerHex(c, dst, grammar, label)
}

func decodeReplicatedPointerArray(c *vibejson.DecodeCursor, label string, maxCount int, dst *[]string) error {
	return replapply.DecodePointerArray(c, label, maxCount, dst)
}
