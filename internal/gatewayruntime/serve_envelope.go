package gatewayruntime

import (
	"bytes"
	"errors"
	"time"

	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/clusterbackup"
	"github.com/thesyncim/vibedb/internal/hlc"
	"github.com/thesyncim/vibedb/internal/replication"
)

// maxServeRequestBytes bounds one newline-delimited JSON envelope before JSON
// decoding or SQL parsing. Scanner grows only for an actually large request and
// releases the buffer with the connection.
const (
	maxServeRequestBytes              = 1 << 20
	defaultNativeResponseWriteTimeout = 5 * time.Second
)

type serveEnvelopeKind uint8

const (
	serveStandard serveEnvelopeKind = iota
	serveCatalogForward
	serveDDLForward
	serveIssuerOpen
	serveBatchAck
	serveNativeData
	serveExecBatch
	serveBackup
)

// classifyServeEnvelope selects a decoder, never authorizes a request.
// Only an exact, unescaped first "op" field can select a special grammar.
// The selected decoder still validates the entire line, including duplicates.
func classifyServeEnvelope(line []byte) serveEnvelopeKind {
	i := skipNativeJSONSpace(line, 0)
	if i == len(line) || line[i] != '{' {
		return serveStandard
	}
	i = skipNativeJSONSpace(line, i+1)
	const key = `"op"`
	if len(line)-i < len(key) || string(line[i:i+len(key)]) != key {
		return serveStandard
	}
	i = skipNativeJSONSpace(line, i+len(key))
	if i == len(line) || line[i] != ':' {
		return serveStandard
	}
	i = skipNativeJSONSpace(line, i+1)
	if i == len(line) || line[i] != '"' {
		return serveStandard
	}
	// Limit the prefix scan to the longest special operation and its
	// closing quote even when a client supplies an unterminated value.
	value := line[i+1:]
	end := bytes.IndexByte(value[:min(len(value), len("ddl_batch_forward")+1)], '"')
	if end < 0 {
		return serveStandard
	}
	if end+1 < len(value) {
		switch value[end+1] {
		case ',', '}', ' ', '\t', '\r', '\n':
		default:
			return serveStandard
		}
	}
	switch string(value[:end]) {
	case "rbac_forward", "object_forward":
		return serveCatalogForward
	case "ddl_forward", "ddl_batch_forward", "schema_settle":
		return serveDDLForward
	case "issuer_open":
		return serveIssuerOpen
	case "ack_exec_batch":
		return serveBatchAck
	case "get", "put", "delete":
		return serveNativeData
	case "exec_batch":
		return serveExecBatch
	}
	if gatewayBackupOperation(string(value[:end])) {
		return serveBackup
	}
	return serveStandard
}

func skipNativeJSONSpace(source []byte, index int) int {
	for index < len(source) {
		switch source[index] {
		case ' ', '\t', '\r', '\n':
			index++
		default:
			return index
		}
	}
	return index
}

// serveRequest carries SQL and typed parameters. The pinned catalog and
// planner determine placement and merge order. Only authenticated RF3
// listeners dispatch durable exec_batch requests.
type serveRequest struct {
	// Op selects the gateway operation: the empty value and "query" are the
	// read path; "read_batch" is the RF3 exact-point SQL vector; "exec" is the
	// single-base-owner write path; authenticated durable RF3 "exec_batch" uses
	// Statements and applies one Class to the complete atomic batch.
	Op string `json:"op,omitempty"`
	// RequestID is the caller's fixed 128-bit hexadecimal idempotency key for
	// an RF3 exec_batch. It remains ingress metadata and never enters Raft as a
	// table or SQL string.
	RequestID      string `json:"request_id,omitempty"`
	InstallationID string `json:"installation_id,omitempty"`
	IssuerEpoch    uint64 `json:"issuer_epoch,omitempty"`
	LaneOrdinal    uint16 `json:"lane_ordinal,omitempty"`
	GrantDigest    string `json:"grant_digest,omitempty"`
	IssuerSequence uint64 `json:"issuer_sequence,omitempty"`
	// Legacy fields remain decode-only; the strict raw exec_batch decoder rejects
	// them and public dispatch has no unsequenced fallback.
	IssuerLane          string `json:"issuer_lane,omitempty"`
	IssuerAuthenticator string `json:"issuer_authenticator,omitempty"`
	SQL                 string `json:"sql"`
	Class               string `json:"class,omitempty"`
	// MaxResultBytes is required by read_batch and bounds its complete JSON
	// success response, including documents and the per-group observation vector.
	MaxResultBytes uint32 `json:"max_result_bytes,omitempty"`
	BackupID       string `json:"backup_id,omitempty"`
	// AllowPartialTransactions opts a backup out of the default consistent
	// cut: each group exports its own latest state, so a transaction across
	// groups can be captured in only some of them.
	AllowPartialTransactions bool             `json:"allow_partial_transactions,omitempty"`
	SnapshotTimestamp        uint64           `json:"snapshot_timestamp,omitempty"`
	SnapshotLogical          int32            `json:"snapshot_logical,omitempty"`
	Params                   []serveParam     `json:"params,omitempty"`
	Statements               []serveStatement `json:"statements,omitempty"`

	// wireIdentity is populated directly into fixed storage by the compiled
	// ingress decoder. It avoids materializing three hexadecimal identities as
	// strings and avoids decoding a structured exec_batch twice.
	wireIdentity    durableExecBatchIdentity
	wireIdentitySet bool
	wireSQL         []byte
}

type serveStatement struct {
	SQL     string       `json:"sql"`
	Params  []serveParam `json:"params,omitempty"`
	wireSQL []byte
}

// serveParam is one typed bound parameter in placeholder order.
type serveParam struct {
	Kind     string `json:"kind"`
	Bool     bool   `json:"bool,omitempty"`
	Text     string `json:"text,omitempty"`
	wireKind serveParamKind
	wireText []byte
}

// serveResponse is the merged reply plus the routing metadata a client reads for
// observability. Rows carries each cell as raw JSON (a null cell is the JSON
// literal null); Error is set instead when the operation failed.
type serveResponse struct {
	Kind                    string                          `json:"kind,omitempty"`
	Columns                 []string                        `json:"columns,omitempty"`
	Rows                    [][]serveRawValue               `json:"rows,omitempty"`
	RowsAffected            int64                           `json:"rows_affected,omitempty"`
	Route                   string                          `json:"route,omitempty"`
	Generation              uint64                          `json:"generation,omitempty"`
	ShardsFanned            int                             `json:"shards_fanned,omitempty"`
	Retries                 int                             `json:"retries,omitempty"`
	TransactionID           replication.ID128               `json:"-"`
	Committed               bool                            `json:"committed,omitempty"`
	OutcomeUnknown          bool                            `json:"outcome_unknown,omitempty"`
	DurableAck              *durableExecBatchAckWireRequest `json:"-"`
	Metrics                 *gateway.MetricsSnapshot        `json:"metrics,omitempty"`
	DistributedMetrics      *gateway.DistributedMetrics     `json:"-"`
	ControllerMetrics       *gatewayControllerMetrics       `json:"-"`
	BackupID                [32]byte                        `json:"-"`
	BackupStage             uint64                          `json:"backup_stage,omitempty"`
	BackupProof             [32]byte                        `json:"-"`
	BackupConsistent        bool                            `json:"-"`
	BackupSnapshotTimestamp hlc.Timestamp                   `json:"-"`
	BackupReleased          bool                            `json:"-"`
	BackupList              []clusterbackup.BackupSummary   `json:"-"`
	BackupListed            bool                            `json:"-"`
	Error                   string                          `json:"error,omitempty"`
}

var errServeResponseTransactionState = errors.New(
	"vibedb-gateway: invalid transaction response state",
)

// serveRawValue is one already-encoded JSON cell. The methods preserve test and
// client interoperability with encoding/json without using it in the server;
// production output writes the bytes directly through vibejson.Writer.
type serveRawValue []byte

func (r serveRawValue) MarshalJSON() ([]byte, error) { return r, nil }

func (r *serveRawValue) UnmarshalJSON(src []byte) error {
	*r = append((*r)[:0], src...)
	return nil
}
