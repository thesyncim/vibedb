package replicatedstate

import (
	"bytes"
	"encoding/binary"

	"github.com/thesyncim/vibedb/internal/distributedtxn"
	"github.com/thesyncim/vibedb/internal/replication"
)

const (
	transactionRelationPayloadHeaderBytes = 48
	transactionRelationPayloadKeyBytes    = 19
	// A paged target's relation row adds its uint64 page index to the key and
	// to an extended header, so pages of one relation never collide.
	transactionPagedRelationPayloadHeaderBytes = 56
	transactionPagedRelationPayloadKeyBytes    = 27

	MaxTransactionRelationPayloadRecordBytes = transactionPagedRelationPayloadHeaderBytes +
		replication.MaxCommandBytes + recordChecksumLen
)

var (
	transactionRelationPayloadMagic          = [8]byte{'V', 'D', 'B', 'T', 'R', 'E', 'L', 0}
	transactionRelationPayloadChecksumDomain = []byte(
		"vibedb/replicated-state/transaction-relation-checksum\x00",
	)
)

type TransactionRelationPayloadView struct {
	ID       distributedtxn.ID
	Relation replication.RelationID
	Count    uint32
	// Paged and Page place the row in a paged target. An unpaged row keeps
	// the original 48-byte header and 19-byte key.
	Paged bool
	Page  uint64
	Batch replication.RelationBatchView
	raw   []byte
}

func (view TransactionRelationPayloadView) Bytes() []byte {
	return view.raw[:len(view.raw):len(view.raw)]
}

func (view TransactionRelationPayloadView) MutationBytes() []byte {
	return view.Batch.MutationBytes()
}

func (view TransactionRelationPayloadView) StorageKey() (
	[transactionRelationPayloadKeyBytes]byte,
	error,
) {
	if view.Paged {
		return [transactionRelationPayloadKeyBytes]byte{}, ErrTransactionStateCorrupt
	}
	return TransactionRelationPayloadStorageKey(view.ID, view.Relation)
}

// RowKey returns the row's exact storage key, paged or not, without
// allocating: n bytes of key are meaningful.
func (view TransactionRelationPayloadView) RowKey() (
	key [transactionPagedRelationPayloadKeyBytes]byte,
	n int,
	err error,
) {
	if !view.Paged {
		short, keyErr := TransactionRelationPayloadStorageKey(view.ID, view.Relation)
		copy(key[:], short[:])
		return key, len(short), keyErr
	}
	key, err = TransactionPagedRelationPayloadStorageKey(view.ID, view.Page, view.Relation)
	return key, len(key), err
}

// TransactionPagedRelationPayloadStorageKey is {mutation-prefix, id, page,
// relation}. Big-endian page and relation keep one page's rows contiguous
// and in relation order, so a page loads with one prefix scan.
func TransactionPagedRelationPayloadStorageKey(
	id distributedtxn.ID,
	page uint64,
	relation replication.RelationID,
) ([transactionPagedRelationPayloadKeyBytes]byte, error) {
	var key [transactionPagedRelationPayloadKeyBytes]byte
	if id.IsZero() || !transactionRelationValid(relation) {
		return key, ErrTransactionStateCorrupt
	}
	key[0] = transactionMutationPrefix
	copy(key[1:17], id[:])
	binary.BigEndian.PutUint64(key[17:25], page)
	binary.BigEndian.PutUint16(key[25:27], uint16(relation))
	return key, nil
}

// transactionPagedRelationPayloadPrefix is the scan prefix of one page.
func transactionPagedRelationPayloadPrefix(id distributedtxn.ID, page uint64) [25]byte {
	var prefix [25]byte
	prefix[0] = transactionMutationPrefix
	copy(prefix[1:17], id[:])
	binary.BigEndian.PutUint64(prefix[17:25], page)
	return prefix
}

func TransactionRelationPayloadStorageKey(
	id distributedtxn.ID,
	relation replication.RelationID,
) ([transactionRelationPayloadKeyBytes]byte, error) {
	var key [transactionRelationPayloadKeyBytes]byte
	if id.IsZero() || !transactionRelationValid(relation) {
		return key, ErrTransactionStateCorrupt
	}
	key[0] = transactionMutationPrefix
	copy(key[1:17], id[:])
	binary.BigEndian.PutUint16(key[17:19], uint16(relation))
	return key, nil
}

func TransactionRelationPayloadResidentBytes(payloadBytes int) (uint64, error) {
	if payloadBytes <= 0 || payloadBytes > replication.MaxCommandBytes {
		return 0, ErrTransactionStateCorrupt
	}
	return transactionRelationPayloadKeyBytes + transactionRelationPayloadHeaderBytes +
		uint64(payloadBytes+recordChecksumLen), nil
}

// TransactionPagedRelationPayloadResidentBytes is the exact key and value
// charge of one paged relation row.
func TransactionPagedRelationPayloadResidentBytes(payloadBytes int) (uint64, error) {
	if payloadBytes <= 0 || payloadBytes > replication.MaxCommandBytes {
		return 0, ErrTransactionStateCorrupt
	}
	return transactionPagedRelationPayloadKeyBytes + transactionPagedRelationPayloadHeaderBytes +
		uint64(payloadBytes+recordChecksumLen), nil
}

// AppendTransactionPagedRelationPayload encodes one paged relation row: the
// unpaged grammar with the paged flag at byte 26 and the page index in an
// extended 56-byte header.
func AppendTransactionPagedRelationPayload(
	dst []byte,
	id distributedtxn.ID,
	page uint64,
	batch replication.RelationBatchView,
) ([]byte, error) {
	return appendTransactionRelationPayload(dst, id, batch, true, page)
}

func AppendTransactionRelationPayload(
	dst []byte,
	id distributedtxn.ID,
	batch replication.RelationBatchView,
) ([]byte, error) {
	return appendTransactionRelationPayload(dst, id, batch, false, 0)
}

func appendTransactionRelationPayload(
	dst []byte,
	id distributedtxn.ID,
	batch replication.RelationBatchView,
	paged bool,
	page uint64,
) ([]byte, error) {
	header := transactionRelationPayloadHeaderBytes
	if paged {
		header = transactionPagedRelationPayloadHeaderBytes
	}
	payload := batch.MutationBytes()
	count := uint32(batch.MutationCount())
	if id.IsZero() || !transactionRelationValid(batch.Relation) || count == 0 ||
		len(payload) == 0 || len(payload) > replication.MaxCommandBytes {
		return dst, ErrTransactionStateCorrupt
	}
	if _, err := replication.OpenRelationMutationBytes(batch.Relation, count, payload); err != nil {
		return dst, ErrTransactionStateCorrupt
	}
	total := header + len(payload) + recordChecksumLen
	if byteSlicesOverlap(writableAppendRegion(dst, total), payload) {
		return dst, ErrCodecAlias
	}
	start := len(dst)
	dst = append(dst, make([]byte, total)...)
	frame := dst[start:]
	copy(frame[:8], transactionRelationPayloadMagic[:])
	binary.LittleEndian.PutUint16(frame[8:10], transactionCodecSentinel)
	binary.LittleEndian.PutUint16(frame[10:12], uint16(header))
	binary.LittleEndian.PutUint32(frame[12:16], uint32(total))
	binary.LittleEndian.PutUint32(frame[16:20], uint32(len(payload)))
	binary.LittleEndian.PutUint32(frame[20:24], count)
	binary.LittleEndian.PutUint16(frame[24:26], uint16(batch.Relation))
	copy(frame[32:48], id[:])
	if paged {
		frame[26] = 1
		binary.LittleEndian.PutUint64(frame[48:56], page)
	}
	copy(frame[header:], payload)
	sealRecord(frame, transactionRelationPayloadChecksumDomain)
	return dst, nil
}

func OpenTransactionRelationPayload(src []byte) (TransactionRelationPayloadView, error) {
	if len(src) < transactionRelationPayloadHeaderBytes+1+recordChecksumLen ||
		len(src) > MaxTransactionRelationPayloadRecordBytes ||
		!bytes.Equal(src[:8], transactionRelationPayloadMagic[:]) ||
		binary.LittleEndian.Uint16(src[8:10]) != transactionCodecSentinel ||
		src[26] > 1 || !allZero(src[27:32]) ||
		binary.LittleEndian.Uint32(src[12:16]) != uint32(len(src)) ||
		!verifyRecord(src, transactionRelationPayloadChecksumDomain) {
		return TransactionRelationPayloadView{}, ErrTransactionStateCorrupt
	}
	paged := src[26] == 1
	header := transactionRelationPayloadHeaderBytes
	if paged {
		header = transactionPagedRelationPayloadHeaderBytes
	}
	payloadBytes := uint64(binary.LittleEndian.Uint32(src[16:20]))
	count := binary.LittleEndian.Uint32(src[20:24])
	if int(binary.LittleEndian.Uint16(src[10:12])) != header ||
		len(src) < header+1+recordChecksumLen ||
		payloadBytes == 0 || payloadBytes > replication.MaxCommandBytes ||
		uint64(header+recordChecksumLen)+payloadBytes != uint64(len(src)) {
		return TransactionRelationPayloadView{}, ErrTransactionStateCorrupt
	}
	view := TransactionRelationPayloadView{
		Relation: replication.RelationID(binary.LittleEndian.Uint16(src[24:26])),
		Count:    count, Paged: paged, raw: src[:len(src):len(src)],
	}
	if paged {
		view.Page = binary.LittleEndian.Uint64(src[48:56])
	}
	copy(view.ID[:], src[32:48])
	end := header + int(payloadBytes)
	payload := src[header:end:end]
	batch, err := replication.OpenRelationMutationBytes(view.Relation, count, payload)
	if err != nil || view.ID.IsZero() {
		return TransactionRelationPayloadView{}, ErrTransactionStateCorrupt
	}
	view.Batch = batch
	return view, nil
}
