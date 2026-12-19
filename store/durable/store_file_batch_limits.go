package durable

import "github.com/thesyncim/vibedb/store"

// NormalizeOptions applies every zero-value default and validates the result.
// The returned Options are the exact logical bounds and modes a new table
// will freeze into its catalog. Callers that stage work before a Table
// exists use this to enforce the same limits before allocating from
// peer-controlled input.
func NormalizeOptions(options Options) (Options, error) {
	normalized, err := options.normalized()
	if err != nil {
		return Options{}, err
	}
	return normalized.Options, nil
}

// MaxKeyBytes reports the maximum encoded primary-key size.
func (c *Table) MaxKeyBytes() int {
	if c == nil {
		return 0
	}
	return c.options.MaxKeyBytes
}

// MaxDocumentBytes reports the maximum document or opaque-value size.
func (c *Table) MaxDocumentBytes() int {
	if c == nil {
		return 0
	}
	return c.options.MaxDocumentBytes
}

// MaxBatchDocuments reports how many distinct keys one [Table.Update] may
// mutate before the batch is refused with [ErrBatchTooLarge].
//
// The bound is set when the table is created and cannot change, so a
// caller that assembles a batch incrementally — a SQL transaction, say — can
// read it once and refuse an over-large statement where it was written, rather
// than discovering the limit at commit with a batch it has to throw away. That
// is the whole reason this exists: Update already reports the violation, but it
// reports it at the point where the caller has the least useful context.
func (c *Table) MaxBatchDocuments() int {
	if c == nil {
		return 0
	}
	return c.options.MaxBatchDocuments
}

// MaxBatchBytes reports the maximum copied key and current-value bytes one
// [Table.Update] may retain. Superseded values do not consume this budget.
func (c *Table) MaxBatchBytes() int {
	if c == nil {
		return 0
	}
	return c.options.MaxBatchBytes
}

// SealedRecoveryJournalBytes returns the immutable sealed record
// region of the paired recovery journal. Zero denotes the ordinary elastic
// journal geometry.
func (c *Table) SealedRecoveryJournalBytes() uint64 {
	if c == nil {
		return 0
	}
	return c.options.SealedRecoveryJournalBytes
}

// HasSchema reports whether the table's sealed logical definition
// enforces a document schema. The result is immutable for the table
// lifetime. Integration layers that accept an explicitly schema-free command
// grammar use this at construction instead of trusting a caller assertion that
// could make committed input fail only at apply time.
func (c *Table) HasSchema() bool {
	return c != nil && c.options.Table.Schema != nil
}

// Schema returns the immutable compiled declaration, or nil for a schema-free
// table. Construction-time adapters use it to authenticate their exact
// mutation-validation contract; callers cannot mutate a compiled Schema.
func (c *Table) Schema() *store.Schema {
	if c == nil {
		return nil
	}
	return c.options.Table.Schema
}

// HasOpaqueValues reports whether the table stores uninterpreted primary
// value bytes instead of JSON documents. The result is persisted and immutable
// for the table lifetime.
func (c *Table) HasOpaqueValues() bool {
	return c != nil && c.options.OpaqueValues
}

// HasIndexes reports whether the table's current durable logical catalog
// contains any exact index definitions. The result is captured under the same
// publication gate as snapshots and online index changes.
func (c *Table) HasIndexes() bool {
	if c == nil {
		return false
	}
	c.snapshotGate.RLock()
	defer c.snapshotGate.RUnlock()
	return len(c.options.Indexes) != 0
}

// HasTinIndexes reports whether the table's current durable logical catalog
// declares any full-text (tin) index. Exact and tin definitions are kept in
// separate catalog families, so HasIndexes alone does not see a tin-only
// table. The result is captured under the same publication gate as
// snapshots and online index changes.
func (c *Table) HasTinIndexes() bool {
	if c == nil {
		return false
	}
	c.snapshotGate.RLock()
	defer c.snapshotGate.RUnlock()
	return len(c.options.tinIndexes) != 0
}

// HasSynchronousDurability reports whether every acknowledged mutation is
// fenced before it becomes visible. Replicated state-machine construction uses
// this to refuse volatile or deferred-acknowledgement handles before a
// committed entry can reach apply.
func (c *Table) HasSynchronousDurability() bool {
	return c != nil && (c.options.Durability == DurabilitySync || c.HasWALBackedCheckpointGroup())
}
