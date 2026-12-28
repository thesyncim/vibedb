package driver

import (
	"bytes"
	"context"
	"crypto/sha256"
	sqldriver "database/sql/driver"
	"errors"
	"fmt"

	"github.com/thesyncim/vibedb/store/durable"
	"github.com/thesyncim/vibejson/x/byteview"
)

var (
	// ErrDocumentScanPageTooSmall reports a positive page budget that cannot
	// hold even one key/document pair. Retrying with the returned cursor would
	// make no progress, so the scan fails instead of looping.
	ErrDocumentScanPageTooSmall = errors.New("vibedb: document scan page cannot hold its next row")
	errDocumentScanPageFull     = errors.New("vibedb: document scan page is full")
)

// ScanDocumentsAfter visits a bounded page of canonical documents in native
// primary-key order, starting strictly after the supplied cursor. It seeks the
// durable primary graph directly and returns an owned resume key. Complete is
// true only when the captured snapshot has no later row.
func (s *Session) ScanDocumentsAfter(
	ctx context.Context,
	relation string,
	after []byte,
	maxRows int,
	maxBytes int64,
	visit func(key, document []byte) error,
) (next []byte, complete bool, err error) {
	if err := s.ready(ctx); err != nil {
		return nil, false, err
	}
	if s.state != SessionIdle || s.conn.tx != nil {
		return nil, false, s.fail(ErrTransactionActive)
	}
	if relation == "" || maxRows <= 0 || maxBytes <= 0 || visit == nil {
		return nil, false, s.fail(errors.New("vibedb: invalid bounded document scan"))
	}
	d := s.conn.db
	if err := lockContext(ctx, &d.mu); err != nil {
		return nil, false, s.fail(err)
	}
	if d.closed {
		d.mu.Unlock()
		return nil, false, s.fail(sqldriver.ErrBadConn)
	}
	if err := d.settleCatalogLocked(); err != nil {
		d.mu.Unlock()
		return nil, false, s.fail(err)
	}
	t, ok := d.tables.find(relation)
	if !ok {
		d.mu.Unlock()
		return nil, false, s.fail(fmt.Errorf("%w: %q", ErrTableNotFound, relation))
	}
	if t.collection == nil {
		d.mu.Unlock()
		return nil, true, nil
	}
	snapshot, err := t.collection.Snapshot()
	d.mu.Unlock()
	if err != nil {
		return nil, false, s.fail(err)
	}
	defer func() {
		err = errors.Join(err, snapshot.Close())
		if err != nil {
			err = s.fail(err)
		}
	}()
	ctx = withCooperativeCancellation(ctx, s.conn.exec.Options.Cancel)
	vrt := snapshot.TypedTupleSchema()
	var vrtBuf []byte
	rows := 0
	var retained int64
	err = snapshot.RangeAfterRaw(after, func(key, document []byte) error {
		if err := contextCheckpoint(ctx); err != nil {
			return err
		}
		if vrt != nil && durable.IsTypedTuple(document) {
			dec, derr := durable.AppendVRT1AsCanonicalJSON(vrtBuf[:0], vrt, document)
			if derr != nil {
				return derr
			}
			vrtBuf = dec
			document = dec
		}
		rowBytes := int64(len(key) + len(document))
		if rows >= maxRows || rowBytes > maxBytes-retained {
			if rows == 0 {
				return ErrDocumentScanPageTooSmall
			}
			return errDocumentScanPageFull
		}
		if err := visit(key, document); err != nil {
			return err
		}
		next = append(next[:0], key...)
		rows++
		retained += rowBytes
		return nil
	})
	if errors.Is(err, errDocumentScanPageFull) {
		return next, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	return next, true, nil
}

// ValidatePrimaryDocumentDigests compares a bounded, sorted primary-key set
// with the documents visible in the active serializable transaction. Exact
// point dependencies are retained through commit, closing the capture-to-apply
// race without copying full documents into the distributed transaction log.
func (s *Session) ValidatePrimaryDocumentDigests(
	ctx context.Context,
	relation string,
	primaryPath []byte,
	keys [][]byte,
	digests [][sha256.Size]byte,
) error {
	return s.validatePrimaryDocumentDigests(
		ctx, relation, primaryPath, keys, digests, true,
	)
}

// CheckPrimaryDocumentDigests retains the same serializable point
// dependencies as ValidatePrimaryDocumentDigests without arming a following
// SQL mutation guard. Online backfill uses it as the base target of a
// compare-and-put transaction.
func (s *Session) CheckPrimaryDocumentDigests(
	ctx context.Context,
	relation string,
	primaryPath []byte,
	keys [][]byte,
	digests [][sha256.Size]byte,
) error {
	return s.validatePrimaryDocumentDigests(
		ctx, relation, primaryPath, keys, digests, false,
	)
}

func (s *Session) validatePrimaryDocumentDigests(
	ctx context.Context,
	relation string,
	primaryPath []byte,
	keys [][]byte,
	digests [][sha256.Size]byte,
	installGuard bool,
) error {
	if err := s.ready(ctx); err != nil {
		return err
	}
	if s.state != SessionInTransaction || s.conn.tx == nil {
		return s.fail(ErrNoTransaction)
	}
	tx := s.conn.tx
	if tx.refusesWrites() {
		return s.fail(ErrReadOnlyTransaction)
	}
	state := tx.tables.get(relation)
	if state == nil {
		return s.fail(fmt.Errorf("%w: %q", ErrTableNotFound, relation))
	}
	if relation == "" || len(primaryPath) == 0 ||
		!primaryPathBytesMatchTable(primaryPath, state.primaryKey, state.primaryKeys) ||
		len(keys) != len(digests) || tx.primaryMutationGuard != nil {
		return s.fail(ErrDistributedTransactionConflict)
	}
	var guard *primaryMutationGuard
	if installGuard {
		guard = &primaryMutationGuard{relation: relation, keys: make([]string, len(keys))}
	}
	scratch := s.conn.pointRaw[:0]
	defer func() { s.conn.pointRaw = scratch[:0] }()
	previous := ""
	for i := range keys {
		if err := contextCheckpoint(ctx); err != nil {
			return s.fail(err)
		}
		if len(keys[i]) == 0 || len(keys[i]) > state.limits.MaxKeyBytes {
			return s.fail(ErrDistributedTransactionConflict)
		}
		key := byteview.String(keys[i])
		if i != 0 && previous >= key {
			return s.fail(ErrDistributedTransactionConflict)
		}
		previous = key
		if installGuard {
			guard.keys[i] = key
		}
		tx.trackSerializablePointRead(state, key)
		var found bool
		var err error
		scratch, found, err = state.appendRaw(scratch[:0], key)
		if err != nil {
			return s.fail(err)
		}
		if installGuard && digests[i] == ([sha256.Size]byte{}) {
			// Absent-key precondition (INSERT ON CONFLICT with global indexes):
			// the key must NOT exist at commit time.
			if found {
				return s.fail(ErrDistributedTransactionConflict)
			}
			continue
		}
		if !found {
			return s.fail(ErrDistributedTransactionConflict)
		}
		if sha256.Sum256(scratch) != digests[i] {
			// Whole-document transaction overlays retain the caller's valid JSON
			// spelling until durable apply canonicalizes it. Captured postimages
			// already describe those canonical durable bytes, so preserve the
			// ordinary raw hash fast path and normalize only a mismatch.
			canonical, canonicalErr := canonicalMutationCapturePostimage(
				scratch, state.limits.MaxDocumentBytes,
			)
			if canonicalErr != nil || sha256.Sum256(canonical) != digests[i] {
				return s.fail(ErrDistributedTransactionConflict)
			}
		}
	}
	if installGuard {
		tx.primaryMutationGuard = guard
	}
	return nil
}

func primaryPathBytesMatchTable(encoded []byte, primaryKey string, primaryKeys []string) bool {
	if len(primaryKeys) <= 1 {
		return bytes.Equal(encoded, byteview.Bytes(primaryKey))
	}
	offset := 0
	for i, pk := range primaryKeys {
		if i != 0 {
			if offset >= len(encoded) || encoded[offset] != 0 {
				return false
			}
			offset++
		}
		if len(encoded)-offset < len(pk) || !bytes.Equal(encoded[offset:offset+len(pk)], byteview.Bytes(pk)) {
			return false
		}
		offset += len(pk)
	}
	return offset == len(encoded)
}
