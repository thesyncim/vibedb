//go:build !norepl

package driver

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibejson"
)

// The retained replicated-apply identity uses vibejson's native hooks rather
// rather than routing catalog metadata through a reflective codec. The hooks keep the
// canonical field order stable, append fixed-width hexadecimal fields directly
// from bytes, and reject unknown, duplicate, or missing members in one pass.

// Only the explicit cursor and appender hooks define this grammar. Keep the
// payload private so vibejson need not build unused structural field plans
// for the entire nested identity on a cold open.
type replicatedApplyMetaVibe struct{ meta replicatedApplyMeta }
type replicatedPlacementProfileVibe ReplicatedPlacementProfile

var (
	replicatedApplyMetaFields = vibejson.MakeFieldSet(
		"format", "storage", "capture_storage", "validation_profile", "validation_digest",
		"system_limits", "capture_limits", "max_sessions", "retry_window", "txn_max_collections",
		"txn_max_documents", "txn_max_bytes", "request_ledger_capacity_bytes",
		"request_ledger_cleanup_reserve_bytes", "request_ledger_range_start",
		"request_ledger_range_end", "request_ledger_range_identity", "placement", "sidecars",
	)
	replicatedPlacementFields = vibejson.MakeFieldSet(
		"format", "shard_keys", "tuple_version", "mapper_version",
		"range_start", "range_end", "range_end_max",
	)
	replicatedLimitsFields = vibejson.MakeFieldSet(
		"max_key_bytes", "max_document_bytes", "max_batch_documents", "max_batch_bytes",
	)
	replicatedApplySidecarFields = vibejson.MakeFieldSet(
		"system_recovery_journal_bytes",
	)
)

var (
	replicatedApplyMetaFieldNames = [...]string{
		"format", "storage", "capture_storage", "validation_profile", "validation_digest",
		"system_limits", "capture_limits", "max_sessions", "retry_window", "txn_max_collections",
		"txn_max_documents", "txn_max_bytes", "request_ledger_capacity_bytes",
		"request_ledger_cleanup_reserve_bytes", "request_ledger_range_start",
		"request_ledger_range_end", "request_ledger_range_identity", "placement", "sidecars",
	}
	replicatedPlacementFieldNames = [...]string{
		"format", "shard_keys", "tuple_version", "mapper_version",
		"range_start", "range_end", "range_end_max",
	}
	replicatedLimitsFieldNames = [...]string{
		"max_key_bytes", "max_document_bytes", "max_batch_documents", "max_batch_bytes",
	}
)

func (m replicatedApplyMeta) MarshalJSON() ([]byte, error) {
	if m.Format != ReplicatedApplyFormat {
		return nil, fmt.Errorf("vibedb: unsupported replicated apply format %d", m.Format)
	}
	if err := validateReplicatedPlacementProfileGrammar(m.Placement); err != nil {
		return nil, err
	}
	if err := validateReplicatedApplySidecarsForLimits(m.Sidecars, m.SystemLimits); err != nil {
		return nil, err
	}
	if err := validateReplicatedRequestLedgerOptions(m.options()); err != nil {
		return nil, err
	}
	encoded := replicatedApplyMetaVibe{meta: m}
	return vibejson.Marshal(&encoded)
}

func (profile ReplicatedPlacementProfile) MarshalJSON() ([]byte, error) {
	if err := validateReplicatedPlacementProfileGrammar(profile); err != nil {
		return nil, err
	}
	encoded := replicatedPlacementProfileVibe(profile)
	return vibejson.Marshal(&encoded)
}

// MarshalJSON emits the same strict grammar stored in the SQL catalog so
// orchestrators can retain an exact restart identity.
func (identity ReplicatedApplyIdentity) MarshalJSON() ([]byte, error) {
	return replicatedApplyMetaFromIdentity(identity).MarshalJSON()
}

func (m *replicatedApplyMetaVibe) MarshalVibeJSON(w vibejson.TrustedAppender) vibejson.TrustedAppender {
	meta := &m.meta
	w = w.RawUnchecked(`{"format":`).Uint(uint64(meta.Format))
	w = w.RawUnchecked(`,"storage":`).String(meta.Storage)
	w = w.RawUnchecked(`,"capture_storage":`).String(meta.CaptureStorage)
	w = w.RawUnchecked(`,"validation_profile":`).Uint(uint64(meta.ValidationProfile))
	w = w.RawUnchecked(`,"validation_digest":`)
	w = appendReplicatedHexString(w, meta.ValidationDigest[:])
	w = w.RawUnchecked(`,"system_limits":`)
	w = appendReplicatedLimits(w, meta.SystemLimits)
	w = w.RawUnchecked(`,"capture_limits":`)
	w = appendReplicatedLimits(w, meta.CaptureLimits)
	w = w.RawUnchecked(`,"max_sessions":`).Uint(meta.MaxSessions)
	w = w.RawUnchecked(`,"retry_window":`).Uint(uint64(meta.RetryWindow))
	w = w.RawUnchecked(`,"txn_max_collections":`).Int(int64(meta.TxnMaxTables))
	w = w.RawUnchecked(`,"txn_max_documents":`).Int(int64(meta.TxnMaxDocuments))
	w = w.RawUnchecked(`,"txn_max_bytes":`).Int(meta.TxnMaxBytes)
	w = w.RawUnchecked(`,"request_ledger_capacity_bytes":`).Uint(
		meta.RequestLedgerCapacityBytes,
	)
	w = w.RawUnchecked(`,"request_ledger_cleanup_reserve_bytes":`).Uint(
		meta.RequestLedgerCleanupReserveBytes,
	)
	w = w.RawUnchecked(`,"request_ledger_range_start":`)
	w = appendReplicatedHexString(w, meta.RequestLedgerRangeStart[:])
	w = w.RawUnchecked(`,"request_ledger_range_end":`)
	w = appendReplicatedHexString(w, meta.RequestLedgerRangeEnd[:])
	w = w.RawUnchecked(`,"request_ledger_range_identity":`)
	w = appendReplicatedHexString(w, meta.RequestLedgerRangeIdentity[:])
	w = w.RawUnchecked(`,"placement":`)
	w = appendReplicatedPlacement(w, meta.Placement)
	w = w.RawUnchecked(`,"sidecars":`)
	w = appendReplicatedApplySidecars(w, meta.Sidecars)
	return w.RawByteUnchecked('}')
}

func (profile *replicatedPlacementProfileVibe) MarshalVibeJSON(w vibejson.TrustedAppender) vibejson.TrustedAppender {
	return appendReplicatedPlacement(w, ReplicatedPlacementProfile(*profile))
}

func appendReplicatedLimits(
	w vibejson.TrustedAppender,
	limits ReplicatedShardStoreLimits,
) vibejson.TrustedAppender {
	w = w.RawUnchecked(`{"max_key_bytes":`).Int(int64(limits.MaxKeyBytes))
	w = w.RawUnchecked(`,"max_document_bytes":`).Int(int64(limits.MaxDocumentBytes))
	w = w.RawUnchecked(`,"max_batch_documents":`).Int(int64(limits.MaxBatchDocuments))
	w = w.RawUnchecked(`,"max_batch_bytes":`).Int(int64(limits.MaxBatchBytes))
	return w.RawByteUnchecked('}')
}

func appendReplicatedPlacement(
	w vibejson.TrustedAppender,
	profile ReplicatedPlacementProfile,
) vibejson.TrustedAppender {
	w = w.RawUnchecked(`{"format":`).Uint(uint64(profile.Format))
	w = w.RawUnchecked(`,"shard_keys":`)
	w = appendStringArray(w, profile.ShardKeys)
	w = w.RawUnchecked(`,"tuple_version":`).Uint(uint64(profile.TupleVersion))
	w = w.RawUnchecked(`,"mapper_version":`).Uint(uint64(profile.MapperVersion))
	w = w.RawUnchecked(`,"range_start":`)
	w = appendReplicatedHexString(w, profile.Range.Start[:])
	w = w.RawUnchecked(`,"range_end":`)
	w = appendReplicatedHexString(w, profile.Range.End.Point[:])
	w = w.RawUnchecked(`,"range_end_max":`).Bool(profile.Range.End.Max)
	return w.RawByteUnchecked('}')
}

func appendReplicatedApplySidecars(
	w vibejson.TrustedAppender,
	profile ReplicatedApplySidecarProfile,
) vibejson.TrustedAppender {
	w = w.RawUnchecked(`{"system_recovery_journal_bytes":`).Uint(
		profile.SystemRecoveryJournalBytes,
	)
	return w.RawByteUnchecked('}')
}

func appendReplicatedHexString(
	w vibejson.TrustedAppender,
	src []byte,
) vibejson.TrustedAppender {
	var encoded [sha256.Size * 2]byte
	n := hex.Encode(encoded[:], src)
	w = w.RawByteUnchecked('"').RawBytesUnchecked(encoded[:n])
	return w.RawByteUnchecked('"')
}

// UnmarshalJSON decodes the strict retained grammar. Base-binding-dependent
// profile validation occurs in the exact open API before recovery.
func (identity *ReplicatedApplyIdentity) UnmarshalJSON(data []byte) error {
	var decoded replicatedApplyMetaVibe
	if err := vibejson.Unmarshal(data, &decoded); err != nil {
		return err
	}
	*identity = decoded.meta.identity()
	return nil
}

func (profile *ReplicatedPlacementProfile) UnmarshalJSON(data []byte) error {
	var decoded replicatedPlacementProfileVibe
	if err := vibejson.Unmarshal(data, &decoded); err != nil {
		return err
	}
	*profile = ReplicatedPlacementProfile(decoded)
	return nil
}

func (m *replicatedApplyMeta) UnmarshalJSON(data []byte) error {
	var decoded replicatedApplyMetaVibe
	if err := vibejson.Unmarshal(data, &decoded); err != nil {
		return err
	}
	*m = decoded.meta
	return nil
}

func (m *replicatedApplyMetaVibe) UnmarshalVibeJSON(
	c vibejson.DecodeCursor,
) (vibejson.DecodeCursor, error) {
	var decoded replicatedApplyMeta
	if err := decodeReplicatedApplyMetaVibe(&c, &decoded); err != nil {
		return c, err
	}
	m.meta = decoded
	return c, nil
}

func (profile *replicatedPlacementProfileVibe) UnmarshalVibeJSON(
	c vibejson.DecodeCursor,
) (vibejson.DecodeCursor, error) {
	var decoded ReplicatedPlacementProfile
	if err := decodeReplicatedPlacementVibe(&c, &decoded); err != nil {
		return c, err
	}
	*profile = replicatedPlacementProfileVibe(decoded)
	return c, nil
}

func decodeReplicatedApplyMetaVibe(
	c *vibejson.DecodeCursor,
	dst *replicatedApplyMeta,
) error {
	var decoded replicatedApplyMeta
	seen, err := decodeVibeObject(c, "replicated apply", "SQL catalog replicated apply", "replicated apply", replicatedApplyMetaFields, markReplicatedCatalogField, func(index int) error {
		switch index {
		case 0:
			return decodeRequiredReplicatedUint16(c, "replicated apply format", &decoded.Format)
		case 1:
			return c.String(&decoded.Storage)
		case 2:
			return c.String(&decoded.CaptureStorage)
		case 3:
			return c.Uint(&decoded.ValidationProfile)
		case 4:
			return decodeReplicatedLowerHex(
				c, decoded.ValidationDigest[:],
				"vibedb: replicated apply validation digest must be lowercase SHA-256 hexadecimal",
				"vibedb: replicated apply validation digest",
			)
		case 5:
			return decodeReplicatedSystemLimitsVibe(c, &decoded.SystemLimits)
		case 6:
			return decodeReplicatedSystemLimitsVibe(c, &decoded.CaptureLimits)
		case 7:
			return c.Uint(&decoded.MaxSessions)
		case 8:
			return c.Uint(&decoded.RetryWindow)
		case 9:
			return c.Int(&decoded.TxnMaxTables)
		case 10:
			return c.Int(&decoded.TxnMaxDocuments)
		case 11:
			return c.Int(&decoded.TxnMaxBytes)
		case 12:
			return c.Uint(&decoded.RequestLedgerCapacityBytes)
		case 13:
			return c.Uint(&decoded.RequestLedgerCleanupReserveBytes)
		case 14:
			return decodeReplicatedLowerHex(
				c, decoded.RequestLedgerRangeStart[:],
				"vibedb: replicated apply request-ledger range start must be lowercase SHA-256 hexadecimal",
				"vibedb: replicated apply request-ledger range start",
			)
		case 15:
			return decodeReplicatedLowerHex(
				c, decoded.RequestLedgerRangeEnd[:],
				"vibedb: replicated apply request-ledger range end must be lowercase SHA-256 hexadecimal",
				"vibedb: replicated apply request-ledger range end",
			)
		case 16:
			return decodeReplicatedLowerHex(
				c, decoded.RequestLedgerRangeIdentity[:],
				"vibedb: replicated apply request-ledger range identity must be lowercase SHA-256 hexadecimal",
				"vibedb: replicated apply request-ledger range identity",
			)
		case 17:
			return decodeReplicatedPlacementVibe(c, &decoded.Placement)
		case 18:
			return decodeReplicatedApplySidecarsVibe(c, &decoded.Sidecars)
		}
		return nil
	})
	if err != nil {
		return err
	}
	for index, name := range replicatedApplyMetaFieldNames {
		if seen&(uint64(1)<<index) == 0 {
			return fmt.Errorf("vibedb: replicated apply is missing member %q", name)
		}
	}
	if decoded.Format != ReplicatedApplyFormat {
		return fmt.Errorf("vibedb: unsupported replicated apply format %d", decoded.Format)
	}
	if decoded.ValidationProfile != uint8(replicatedstate.ValidationDeterministicMutation) {
		return errors.New("vibedb: replicated apply has the wrong validation profile")
	}
	if decoded.RetryWindow == 0 ||
		decoded.RetryWindow > replicatedstate.MaxSessionRetryWindow {
		return fmt.Errorf("%w: retry window", ErrReplicatedApplyMismatch)
	}
	if decoded.SystemLimits != replicatedApplySystemLimitsForLedger(decoded.RetryWindow,
		decoded.RequestLedgerRangeIdentity != ([sha256.Size]byte{})) &&
		(decoded.SystemLimits.MaxBatchDocuments > decoded.TxnMaxDocuments ||
			decoded.SystemLimits != replicatedApplySystemLimitsForLedger(decoded.RetryWindow,
				decoded.RequestLedgerRangeIdentity != ([sha256.Size]byte{}), decoded.SystemLimits.MaxBatchDocuments)) {
		return fmt.Errorf("%w: system table limits", ErrReplicatedApplyMismatch)
	}
	if err := validateReplicatedApplySidecarsForLimits(decoded.Sidecars, decoded.SystemLimits); err != nil {
		return err
	}
	if err := validateReplicatedRequestLedgerOptions(decoded.options()); err != nil {
		return err
	}
	*dst = decoded
	return nil
}

func decodeReplicatedPlacementVibe(
	c *vibejson.DecodeCursor,
	dst *ReplicatedPlacementProfile,
) error {
	var decoded ReplicatedPlacementProfile
	seen, err := decodeVibeObject(c, "replicated placement", "SQL catalog replicated placement", "replicated placement", replicatedPlacementFields, markReplicatedCatalogField, func(index int) error {
		switch index {
		case 0:
			return decodeRequiredReplicatedUint16(c, "replicated placement format", &decoded.Format)
		case 1:
			return decodeReplicatedPointerArray(
				c, "replicated placement shard_keys", distribution.KeyspaceWidth,
				&decoded.ShardKeys,
			)
		case 2:
			return c.Uint(&decoded.TupleVersion)
		case 3:
			return c.Uint(&decoded.MapperVersion)
		case 4:
			return decodeReplicatedLowerHex(
				c, decoded.Range.Start[:],
				"vibedb: replicated placement range start must be lowercase 8-byte hexadecimal",
				"vibedb: replicated placement range start",
			)
		case 5:
			return decodeReplicatedLowerHex(
				c, decoded.Range.End.Point[:],
				"vibedb: replicated placement range end must be lowercase 8-byte hexadecimal",
				"vibedb: replicated placement range end",
			)
		case 6:
			return c.Bool(&decoded.Range.End.Max)
		}
		return nil
	})
	if err != nil {
		return err
	}
	for index, name := range replicatedPlacementFieldNames {
		if seen&(uint64(1)<<index) == 0 {
			return fmt.Errorf("vibedb: replicated placement is missing member %q", name)
		}
	}
	if decoded.Range.End.Max && decoded.Range.End.Point != (distribution.KeyspacePoint{}) {
		return errors.New("vibedb: replicated placement max range end must use the zero point")
	}
	if err := validateReplicatedPlacementProfileGrammar(decoded); err != nil {
		return err
	}
	*dst = decoded
	return nil
}

func decodeReplicatedSystemLimitsVibe(
	c *vibejson.DecodeCursor,
	dst *ReplicatedShardStoreLimits,
) error {
	var decoded ReplicatedShardStoreLimits
	seen, err := decodeVibeObject(c, "replicated shard store limits", "SQL catalog replicated shard store limits", "replicated shard store limits", replicatedLimitsFields, markReplicatedCatalogField, func(index int) error {
		switch index {
		case 0:
			return c.Int(&decoded.MaxKeyBytes)
		case 1:
			return c.Int(&decoded.MaxDocumentBytes)
		case 2:
			return c.Int(&decoded.MaxBatchDocuments)
		case 3:
			return c.Int(&decoded.MaxBatchBytes)
		}
		return nil
	})
	if err != nil {
		return err
	}
	for index, name := range replicatedLimitsFieldNames {
		if seen&(uint64(1)<<index) == 0 {
			return fmt.Errorf("vibedb: replicated shard store limits are missing member %q", name)
		}
	}
	*dst = decoded
	return nil
}

func decodeReplicatedApplySidecarsVibe(
	c *vibejson.DecodeCursor,
	dst *ReplicatedApplySidecarProfile,
) error {
	var decoded ReplicatedApplySidecarProfile
	seen, err := decodeVibeObject(c, "replicated apply sidecars", "SQL catalog replicated apply sidecars", "replicated apply sidecars", replicatedApplySidecarFields, markReplicatedCatalogField, func(int) error {
		return c.Uint(&decoded.SystemRecoveryJournalBytes)
	})
	if err != nil {
		return err
	}
	if seen == 0 {
		return fmt.Errorf(
			"vibedb: replicated apply sidecars are missing member %q",
			"system_recovery_journal_bytes",
		)
	}
	if err := validateReplicatedApplySidecarGrammar(decoded); err != nil {
		return err
	}
	*dst = decoded
	return nil
}

func markReplicatedCatalogField(seen *uint64, index int, kind, name string) error {
	return markCatalogField(seen, index, kind, name)
}

func decodeRequiredReplicatedUint16(
	c *vibejson.DecodeCursor,
	label string,
	dst *uint16,
) error {
	null, err := c.Null()
	if err != nil {
		return err
	}
	if null {
		return fmt.Errorf("vibedb: %s must not be null", label)
	}
	return c.Uint(dst)
}

func decodeReplicatedLowerHex(
	c *vibejson.DecodeCursor,
	dst []byte,
	grammar string,
	label string,
) error {
	raw, err := c.Raw()
	if err != nil {
		return err
	}
	expected := hex.EncodedLen(len(dst))
	text, unescaped := raw.StringBytes()
	if !unescaped {
		// One decoded byte can occupy at most six JSON source bytes (\u00xx).
		// Bound the escaped slow path before decoding so corrupt catalog input
		// cannot turn a fixed-width identity field into an unbounded allocation.
		if len(raw.Bytes()) > expected*6+2 {
			return errors.New(grammar)
		}
		var scratch [sha256.Size * 2 * 6]byte
		var isString bool
		text, isString, err = raw.AppendText(scratch[:0])
		if err != nil {
			return err
		}
		if !isString {
			return errors.New(grammar)
		}
	}
	if len(text) != expected || containsUpperASCII(text) {
		return errors.New(grammar)
	}
	if _, err := hex.Decode(dst, text); err != nil {
		return fmt.Errorf("%s: %w", label, err)
	}
	return nil
}

func containsUpperASCII(value []byte) bool {
	for _, b := range value {
		if b >= 'A' && b <= 'Z' {
			return true
		}
	}
	return false
}

func decodeReplicatedPointerArray(
	c *vibejson.DecodeCursor,
	label string,
	maxCount int,
	dst *[]string,
) error {
	if err := c.BeginArray(label); err != nil {
		return fmt.Errorf("vibedb: %s must be a JSON array", label)
	}
	var items [distribution.KeyspaceWidth]string
	count := 0
	for first := true; ; first = false {
		more, err := c.NextElement(first)
		if err != nil {
			return err
		}
		if !more {
			break
		}
		if count >= maxCount || count >= len(items) {
			return fmt.Errorf("vibedb: %s exceeds %d entries", label, maxCount)
		}
		if err := c.String(&items[count]); err != nil {
			return err
		}
		count++
	}
	if count == 0 {
		return fmt.Errorf("vibedb: %s must not be empty", label)
	}
	out := make([]string, count)
	copy(out, items[:count])
	*dst = out
	return nil
}
