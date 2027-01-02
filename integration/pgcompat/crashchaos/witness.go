package crashchaos

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"sync"
)

// RecordKind identifies an acknowledged committed operation written to the
// external fsynced witness log.
type RecordKind string

const (
	KindTransfer        RecordKind = "transfer"
	KindEphemeralIns    RecordKind = "ephemeral_insert"
	KindEphemeralDel    RecordKind = "ephemeral_delete"
	KindWideBatchIns    RecordKind = "wide_batch_insert"
	KindWideRowUpd      RecordKind = "wide_row_update"
	KindWideRowDel      RecordKind = "wide_row_delete"
	KindIntentEphDel    RecordKind = "intent_eph_del"
	KindIntentWideUpd   RecordKind = "intent_wide_upd"
	KindIntentWideDel   RecordKind = "intent_wide_del"
)

// StorageKind identifies the table engine targeted by a witnessed operation.
type StorageKind string

const (
	StorageDoc   StorageKind = "doc"
	StorageCol   StorageKind = "col"
	StorageCross StorageKind = "cross"
)

// WitnessRecord captures a single transaction that received COMMIT
// CommandComplete from the VibeDB server over the PostgreSQL wire protocol.
type WitnessRecord struct {
	TxnID   int64       `json:"txn_id"`
	Kind    RecordKind  `json:"kind"`
	Storage StorageKind `json:"storage"`
	Cycle   int         `json:"cycle"`
	Worker  int         `json:"worker"`

	// Transfer fields (KindTransfer).
	FromID int64 `json:"from_id,omitempty"`
	ToID   int64 `json:"to_id,omitempty"`
	Amount int64 `json:"amount,omitempty"`

	// Ephemeral fields (KindEphemeralIns, KindEphemeralDel).
	RowID   int64  `json:"row_id,omitempty"`
	Payload string `json:"payload,omitempty"`

	// Wide columnar batch fields (KindWideBatchIns, KindWideRowUpd, KindWideRowDel).
	StartID int64 `json:"start_id,omitempty"`
	Count   int64 `json:"count,omitempty"`
	ValBase int64 `json:"val_base,omitempty"`
	Delta   int64 `json:"delta,omitempty"`
	Tag     string `json:"tag,omitempty"`
}

// Witness is an append-only, fsync-on-every-append external commit ledger.
// Every record persisted here corresponds to a transaction for which the client
// already received a COMMIT CommandComplete message from the server.
type Witness struct {
	mu      sync.Mutex
	file    *os.File
	records []WitnessRecord
	path    string
}

// OpenWitness opens (or creates) an append-only witness file and loads any
// previously fsynced records.
func OpenWitness(path string) (*Witness, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, fmt.Errorf("open witness %s: %w", path, err)
	}

	var records []WitnessRecord
	br := bufio.NewReader(f)
	lineNo := 0
	for {
		line, err := br.ReadBytes('\n')
		if len(line) > 0 {
			lineNo++
			var rec WitnessRecord
			if jerr := json.Unmarshal(line, &rec); jerr != nil {
				_ = f.Close()
				return nil, fmt.Errorf("parse witness line %d: %w", lineNo, jerr)
			}
			records = append(records, rec)
		}
		if err == io.EOF {
			break
		}
		if err != nil {
			_ = f.Close()
			return nil, fmt.Errorf("read witness line %d: %w", lineNo+1, err)
		}
	}
	if _, err := f.Seek(0, io.SeekEnd); err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("seek witness end: %w", err)
	}
	return &Witness{
		file:    f,
		records: records,
		path:    path,
	}, nil
}

// Append immediately writes and fsyncs an acknowledged commit record.
func (w *Witness) Append(rec WitnessRecord) error {
	data, err := json.Marshal(rec)
	if err != nil {
		return fmt.Errorf("marshal witness record: %w", err)
	}
	data = append(data, '\n')

	w.mu.Lock()
	defer w.mu.Unlock()

	if _, err := w.file.Write(data); err != nil {
		return fmt.Errorf("write witness record: %w", err)
	}
	if err := w.file.Sync(); err != nil {
		return fmt.Errorf("fsync witness record: %w", err)
	}
	w.records = append(w.records, rec)
	return nil
}

// Snapshot returns a copy of all fsynced records in append order.
func (w *Witness) Snapshot() []WitnessRecord {
	w.mu.Lock()
	defer w.mu.Unlock()
	out := make([]WitnessRecord, len(w.records))
	copy(out, w.records)
	return out
}

// Close closes the underlying witness file.
func (w *Witness) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.file == nil {
		return nil
	}
	err := w.file.Close()
	w.file = nil
	return err
}

// Path returns the witness file path.
func (w *Witness) Path() string {
	return w.path
}
