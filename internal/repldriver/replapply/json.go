package replapply

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"

	"github.com/thesyncim/vibedb/distribution"
	"github.com/thesyncim/vibedb/internal/replicatedstate"
	"github.com/thesyncim/vibejson"
)

type applyMetaVibe struct{ meta ApplyMeta }
type placementProfileVibe PlacementProfile

var (
	applyMetaFields = vibejson.MakeFieldSet(
		"format", "storage", "capture_storage", "validation_profile", "validation_digest",
		"system_limits", "capture_limits", "max_sessions", "retry_window", "txn_max_collections",
		"txn_max_documents", "txn_max_bytes", "request_ledger_capacity_bytes",
		"request_ledger_cleanup_reserve_bytes", "request_ledger_range_start",
		"request_ledger_range_end", "request_ledger_range_identity", "placement", "sidecars",
	)
	placementFields = vibejson.MakeFieldSet(
		"format", "shard_keys", "tuple_version", "mapper_version",
		"range_start", "range_end", "range_end_max",
	)
	limitsFields = vibejson.MakeFieldSet(
		"max_key_bytes", "max_document_bytes", "max_batch_documents", "max_batch_bytes",
	)
	applySidecarFields = vibejson.MakeFieldSet(
		"system_recovery_journal_bytes",
	)
)

var (
	applyMetaFieldNames = [...]string{
		"format", "storage", "capture_storage", "validation_profile", "validation_digest",
		"system_limits", "capture_limits", "max_sessions", "retry_window", "txn_max_collections",
		"txn_max_documents", "txn_max_bytes", "request_ledger_capacity_bytes",
		"request_ledger_cleanup_reserve_bytes", "request_ledger_range_start",
		"request_ledger_range_end", "request_ledger_range_identity", "placement", "sidecars",
	}
	placementFieldNames = [...]string{
		"format", "shard_keys", "tuple_version", "mapper_version",
		"range_start", "range_end", "range_end_max",
	}
	limitsFieldNames = [...]string{
		"max_key_bytes", "max_document_bytes", "max_batch_documents", "max_batch_bytes",
	}
)

// MarshalJSON encodes ApplyMeta in strict canonical grammar.
func (m ApplyMeta) MarshalJSON() ([]byte, error) {
	if m.Format != ApplyFormat {
		return nil, fmt.Errorf("vibedb: unsupported replicated apply format %d", m.Format)
	}
	if err := ValidatePlacementProfileGrammar(m.Placement, defaultMismatchErr); err != nil {
		return nil, err
	}
	if err := ValidateApplySidecarsForLimits(m.Sidecars, m.SystemLimits, defaultMismatchErr); err != nil {
		return nil, err
	}
	if err := ValidateRequestLedgerOptions(m.Options(), defaultMismatchErr); err != nil {
		return nil, err
	}
	encoded := applyMetaVibe{meta: m}
	return vibejson.Marshal(&encoded)
}

// MarshalJSON encodes PlacementProfile in strict canonical grammar.
func (profile PlacementProfile) MarshalJSON() ([]byte, error) {
	if err := ValidatePlacementProfileGrammar(profile, defaultMismatchErr); err != nil {
		return nil, err
	}
	encoded := placementProfileVibe(profile)
	return vibejson.Marshal(&encoded)
}

// MarshalJSON encodes ApplyIdentity in strict canonical grammar.
func (identity ApplyIdentity) MarshalJSON() ([]byte, error) {
	return ApplyMetaFromIdentity(identity).MarshalJSON()
}

// UnmarshalJSON decodes ApplyIdentity in strict canonical grammar.
func (identity *ApplyIdentity) UnmarshalJSON(data []byte) error {
	var decoded applyMetaVibe
	if err := vibejson.Unmarshal(data, &decoded); err != nil {
		return err
	}
	*identity = decoded.meta.Identity()
	return nil
}

// UnmarshalJSON decodes PlacementProfile in strict canonical grammar.
func (profile *PlacementProfile) UnmarshalJSON(data []byte) error {
	var decoded placementProfileVibe
	if err := vibejson.Unmarshal(data, &decoded); err != nil {
		return err
	}
	*profile = PlacementProfile(decoded)
	return nil
}

// UnmarshalJSON decodes ApplyMeta in strict canonical grammar.
func (m *ApplyMeta) UnmarshalJSON(data []byte) error {
	var decoded applyMetaVibe
	if err := vibejson.Unmarshal(data, &decoded); err != nil {
		return err
	}
	*m = decoded.meta
	return nil
}

func (m *applyMetaVibe) MarshalVibeJSON(w vibejson.TrustedAppender) vibejson.TrustedAppender {
	meta := &m.meta
	w = w.RawUnchecked(`{"format":`).Uint(uint64(meta.Format))
	w = w.RawUnchecked(`,"storage":`).String(meta.Storage)
	w = w.RawUnchecked(`,"capture_storage":`).String(meta.CaptureStorage)
	w = w.RawUnchecked(`,"validation_profile":`).Uint(uint64(meta.ValidationProfile))
	w = w.RawUnchecked(`,"validation_digest":`)
	w = AppendHexString(w, meta.ValidationDigest[:])
	w = w.RawUnchecked(`,"system_limits":`)
	w = AppendLimits(w, meta.SystemLimits)
	w = w.RawUnchecked(`,"capture_limits":`)
	w = AppendLimits(w, meta.CaptureLimits)
	w = w.RawUnchecked(`,"max_sessions":`).Uint(meta.MaxSessions)
	w = w.RawUnchecked(`,"retry_window":`).Uint(uint64(meta.RetryWindow))
	w = w.RawUnchecked(`,"txn_max_collections":`).Int(int64(meta.TxnMaxTables))
	w = w.RawUnchecked(`,"txn_max_documents":`).Int(int64(meta.TxnMaxDocuments))
	w = w.RawUnchecked(`,"txn_max_bytes":`).Int(meta.TxnMaxBytes)
	w = w.RawUnchecked(`,"request_ledger_capacity_bytes":`).Uint(meta.RequestLedgerCapacityBytes)
	w = w.RawUnchecked(`,"request_ledger_cleanup_reserve_bytes":`).Uint(meta.RequestLedgerCleanupReserveBytes)
	w = w.RawUnchecked(`,"request_ledger_range_start":`)
	w = AppendHexString(w, meta.RequestLedgerRangeStart[:])
	w = w.RawUnchecked(`,"request_ledger_range_end":`)
	w = AppendHexString(w, meta.RequestLedgerRangeEnd[:])
	w = w.RawUnchecked(`,"request_ledger_range_identity":`)
	w = AppendHexString(w, meta.RequestLedgerRangeIdentity[:])
	w = w.RawUnchecked(`,"placement":`)
	w = AppendPlacement(w, meta.Placement)
	w = w.RawUnchecked(`,"sidecars":`)
	w = AppendApplySidecars(w, meta.Sidecars)
	return w.RawByteUnchecked('}')
}

func (profile *placementProfileVibe) MarshalVibeJSON(w vibejson.TrustedAppender) vibejson.TrustedAppender {
	return AppendPlacement(w, PlacementProfile(*profile))
}

// AppendLimits encodes Limits in canonical JSON form.
func AppendLimits(w vibejson.TrustedAppender, limits Limits) vibejson.TrustedAppender {
	w = w.RawUnchecked(`{"max_key_bytes":`).Int(int64(limits.MaxKeyBytes))
	w = w.RawUnchecked(`,"max_document_bytes":`).Int(int64(limits.MaxDocumentBytes))
	w = w.RawUnchecked(`,"max_batch_documents":`).Int(int64(limits.MaxBatchDocuments))
	w = w.RawUnchecked(`,"max_batch_bytes":`).Int(int64(limits.MaxBatchBytes))
	return w.RawByteUnchecked('}')
}

// AppendPlacement encodes PlacementProfile in canonical JSON form.
func AppendPlacement(w vibejson.TrustedAppender, profile PlacementProfile) vibejson.TrustedAppender {
	w = w.RawUnchecked(`{"format":`).Uint(uint64(profile.Format))
	w = w.RawUnchecked(`,"shard_keys":`)
	w = AppendStringArray(w, profile.ShardKeys)
	w = w.RawUnchecked(`,"tuple_version":`).Uint(uint64(profile.TupleVersion))
	w = w.RawUnchecked(`,"mapper_version":`).Uint(uint64(profile.MapperVersion))
	w = w.RawUnchecked(`,"range_start":`)
	w = AppendHexString(w, profile.Range.Start[:])
	w = w.RawUnchecked(`,"range_end":`)
	w = AppendHexString(w, profile.Range.End.Point[:])
	w = w.RawUnchecked(`,"range_end_max":`).Bool(profile.Range.End.Max)
	return w.RawByteUnchecked('}')
}

// AppendApplySidecars encodes ApplySidecarProfile in canonical JSON form.
func AppendApplySidecars(w vibejson.TrustedAppender, profile ApplySidecarProfile) vibejson.TrustedAppender {
	w = w.RawUnchecked(`{"system_recovery_journal_bytes":`).Uint(profile.SystemRecoveryJournalBytes)
	return w.RawByteUnchecked('}')
}

// AppendHexString appends src as a lowercase hexadecimal JSON string.
func AppendHexString(w vibejson.TrustedAppender, src []byte) vibejson.TrustedAppender {
	var encoded [sha256.Size * 2]byte
	n := hex.Encode(encoded[:], src)
	w = w.RawByteUnchecked('"').RawBytesUnchecked(encoded[:n])
	return w.RawByteUnchecked('"')
}

func (m *applyMetaVibe) UnmarshalVibeJSON(c vibejson.DecodeCursor) (vibejson.DecodeCursor, error) {
	var decoded ApplyMeta
	if err := DecodeApplyMetaVibe(&c, &decoded, defaultMismatchErr); err != nil {
		return c, err
	}
	m.meta = decoded
	return c, nil
}

func (profile *placementProfileVibe) UnmarshalVibeJSON(c vibejson.DecodeCursor) (vibejson.DecodeCursor, error) {
	var decoded PlacementProfile
	if err := DecodePlacementVibe(&c, &decoded, defaultMismatchErr); err != nil {
		return c, err
	}
	*profile = placementProfileVibe(decoded)
	return c, nil
}

// DecodeApplyMetaVibe strictly decodes ApplyMeta from c.
func DecodeApplyMetaVibe(c *vibejson.DecodeCursor, dst *ApplyMeta, errMismatch error) error {
	var decoded ApplyMeta
	seen, err := DecodeVibeObject(c, "replicated apply", "SQL catalog replicated apply", "replicated apply", applyMetaFields, MarkCatalogField, func(index int) error {
		switch index {
		case 0:
			return DecodeRequiredUint16(c, "replicated apply format", &decoded.Format)
		case 1:
			return c.String(&decoded.Storage)
		case 2:
			return c.String(&decoded.CaptureStorage)
		case 3:
			return c.Uint(&decoded.ValidationProfile)
		case 4:
			return DecodeLowerHex(
				c, decoded.ValidationDigest[:],
				"vibedb: replicated apply validation digest must be lowercase SHA-256 hexadecimal",
				"vibedb: replicated apply validation digest",
			)
		case 5:
			return DecodeSystemLimitsVibe(c, &decoded.SystemLimits)
		case 6:
			return DecodeSystemLimitsVibe(c, &decoded.CaptureLimits)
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
			return DecodeLowerHex(
				c, decoded.RequestLedgerRangeStart[:],
				"vibedb: replicated apply request-ledger range start must be lowercase SHA-256 hexadecimal",
				"vibedb: replicated apply request-ledger range start",
			)
		case 15:
			return DecodeLowerHex(
				c, decoded.RequestLedgerRangeEnd[:],
				"vibedb: replicated apply request-ledger range end must be lowercase SHA-256 hexadecimal",
				"vibedb: replicated apply request-ledger range end",
			)
		case 16:
			return DecodeLowerHex(
				c, decoded.RequestLedgerRangeIdentity[:],
				"vibedb: replicated apply request-ledger range identity must be lowercase SHA-256 hexadecimal",
				"vibedb: replicated apply request-ledger range identity",
			)
		case 17:
			return DecodePlacementVibe(c, &decoded.Placement, errMismatch)
		case 18:
			return DecodeApplySidecarsVibe(c, &decoded.Sidecars, errMismatch)
		}
		return nil
	})
	if err != nil {
		return err
	}
	for index, name := range applyMetaFieldNames {
		if seen&(uint64(1)<<index) == 0 {
			return fmt.Errorf("vibedb: replicated apply is missing member %q", name)
		}
	}
	if decoded.Format != ApplyFormat {
		return fmt.Errorf("vibedb: unsupported replicated apply format %d", decoded.Format)
	}
	if decoded.ValidationProfile != uint8(replicatedstate.ValidationDeterministicMutation) {
		return errors.New("vibedb: replicated apply has the wrong validation profile")
	}
	if decoded.RetryWindow == 0 || decoded.RetryWindow > replicatedstate.MaxSessionRetryWindow {
		return fmt.Errorf("%w: retry window", errMismatch)
	}
	if decoded.SystemLimits != ApplySystemLimitsForLedger(decoded.RetryWindow,
		decoded.RequestLedgerRangeIdentity != ([sha256.Size]byte{})) &&
		(decoded.SystemLimits.MaxBatchDocuments > decoded.TxnMaxDocuments ||
			decoded.SystemLimits != ApplySystemLimitsForLedger(decoded.RetryWindow,
				decoded.RequestLedgerRangeIdentity != ([sha256.Size]byte{}), decoded.SystemLimits.MaxBatchDocuments)) {
		return fmt.Errorf("%w: system table limits", errMismatch)
	}
	if err := ValidateApplySidecarsForLimits(decoded.Sidecars, decoded.SystemLimits, errMismatch); err != nil {
		return err
	}
	if err := ValidateRequestLedgerOptions(decoded.Options(), errMismatch); err != nil {
		return err
	}
	*dst = decoded
	return nil
}

// DecodePlacementVibe strictly decodes PlacementProfile from c.
func DecodePlacementVibe(c *vibejson.DecodeCursor, dst *PlacementProfile, errMismatch error) error {
	var decoded PlacementProfile
	seen, err := DecodeVibeObject(c, "replicated placement", "SQL catalog replicated placement", "replicated placement", placementFields, MarkCatalogField, func(index int) error {
		switch index {
		case 0:
			return DecodeRequiredUint16(c, "replicated placement format", &decoded.Format)
		case 1:
			return DecodePointerArray(c, "replicated placement shard_keys", distribution.KeyspaceWidth, &decoded.ShardKeys)
		case 2:
			return c.Uint(&decoded.TupleVersion)
		case 3:
			return c.Uint(&decoded.MapperVersion)
		case 4:
			return DecodeLowerHex(
				c, decoded.Range.Start[:],
				"vibedb: replicated placement range start must be lowercase 8-byte hexadecimal",
				"vibedb: replicated placement range start",
			)
		case 5:
			return DecodeLowerHex(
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
	for index, name := range placementFieldNames {
		if seen&(uint64(1)<<index) == 0 {
			return fmt.Errorf("vibedb: replicated placement is missing member %q", name)
		}
	}
	if decoded.Range.End.Max && decoded.Range.End.Point != (distribution.KeyspacePoint{}) {
		return errors.New("vibedb: replicated placement max range end must use the zero point")
	}
	if err := ValidatePlacementProfileGrammar(decoded, errMismatch); err != nil {
		return err
	}
	*dst = decoded
	return nil
}

// DecodeSystemLimitsVibe strictly decodes Limits from c.
func DecodeSystemLimitsVibe(c *vibejson.DecodeCursor, dst *Limits) error {
	var decoded Limits
	seen, err := DecodeVibeObject(c, "replicated shard store limits", "SQL catalog replicated shard store limits", "replicated shard store limits", limitsFields, MarkCatalogField, func(index int) error {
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
	for index, name := range limitsFieldNames {
		if seen&(uint64(1)<<index) == 0 {
			return fmt.Errorf("vibedb: replicated shard store limits are missing member %q", name)
		}
	}
	*dst = decoded
	return nil
}

// DecodeApplySidecarsVibe strictly decodes ApplySidecarProfile from c.
func DecodeApplySidecarsVibe(c *vibejson.DecodeCursor, dst *ApplySidecarProfile, errMismatch error) error {
	var decoded ApplySidecarProfile
	seen, err := DecodeVibeObject(c, "replicated apply sidecars", "SQL catalog replicated apply sidecars", "replicated apply sidecars", applySidecarFields, MarkCatalogField, func(int) error {
		return c.Uint(&decoded.SystemRecoveryJournalBytes)
	})
	if err != nil {
		return err
	}
	if seen == 0 {
		return fmt.Errorf("vibedb: replicated apply sidecars are missing member %q", "system_recovery_journal_bytes")
	}
	if err := ValidateApplySidecarGrammar(decoded, errMismatch); err != nil {
		return err
	}
	*dst = decoded
	return nil
}

// DecodeRequiredUint16 decodes a non-null uint16 from c.
func DecodeRequiredUint16(c *vibejson.DecodeCursor, label string, dst *uint16) error {
	null, err := c.Null()
	if err != nil {
		return err
	}
	if null {
		return fmt.Errorf("vibedb: %s must not be null", label)
	}
	return c.Uint(dst)
}

// DecodeLowerHex decodes a fixed-width lowercase hexadecimal JSON string into dst.
func DecodeLowerHex(c *vibejson.DecodeCursor, dst []byte, grammar, label string) error {
	raw, err := c.Raw()
	if err != nil {
		return err
	}
	expected := hex.EncodedLen(len(dst))
	text, unescaped := raw.StringBytes()
	if !unescaped {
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
	if len(text) != expected || ContainsUpperASCII(text) {
		return errors.New(grammar)
	}
	if _, err := hex.Decode(dst, text); err != nil {
		return fmt.Errorf("%s: %w", label, err)
	}
	return nil
}

// ContainsUpperASCII reports whether value contains any ASCII uppercase byte.
func ContainsUpperASCII(value []byte) bool {
	for _, b := range value {
		if b >= 'A' && b <= 'Z' {
			return true
		}
	}
	return false
}

// DecodePointerArray strictly decodes a bounded non-empty array of pointer strings.
func DecodePointerArray(c *vibejson.DecodeCursor, label string, maxCount int, dst *[]string) error {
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
