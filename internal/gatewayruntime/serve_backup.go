package gatewayruntime

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"math"
	"strconv"

	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/clusterbackup"
	"github.com/thesyncim/vibedb/internal/hlc"
	vibejson "github.com/thesyncim/vibejson"
)

const maxGatewayBackupRequestBytes = 256

var (
	errInvalidGatewayBackupRequest = errors.New("vibedb-gateway: invalid backup request")
	gatewayBackupRequestFields     = vibejson.MakeFieldSet("op", "backup_id", "allow_partial_transactions", "snapshot_timestamp", "snapshot_logical")
	gatewayBackupRequestDecoder    = func() vibejson.Decoder[gatewayBackupWireRequest] {
		decoder, err := vibejson.CompileDecoder[gatewayBackupWireRequest](vibejson.DecoderOptions{
			MaxDepth: 2, ZeroCopy: true, CaseSensitive: true, Replace: true,
		})
		if err != nil {
			panic(err)
		}
		return decoder
	}()
)

type gatewayBackupWireRequest struct {
	request                serveRequest
	snapshotLogicalPresent bool
}

type gatewayBackupOperator interface {
	Run(context.Context, [sha256.Size]byte) (gateway.ReplicatedOperationRecord, clusterbackup.Certificate, error)
	Status(context.Context, [sha256.Size]byte) (gateway.ReplicatedOperationRecord, error)
	// List returns every backup published in the server-local repository.
	List(context.Context) ([]clusterbackup.BackupSummary, error)
	// Release crash-safely removes the published backup of one operation and
	// returns its certificate digest.
	Release(context.Context, [sha256.Size]byte) ([sha256.Size]byte, error)
}

type gatewayConsistentBackupOperator interface {
	RunConsistent(context.Context, [sha256.Size]byte, hlc.Timestamp) (
		gateway.ReplicatedOperationRecord, clusterbackup.ConsistentCertificate, error,
	)
}

type gatewayBackupStatusMetadataOperator interface {
	ConsistentMetadata(context.Context, gateway.ReplicatedOperationRecord) (
		clusterbackup.ConsistentCertificate, bool, error,
	)
}

// gatewayBackupOperation reports whether op is one of the backup lifecycle
// operations, all of which require the backup capability.
func gatewayBackupOperation(op string) bool {
	return op == "backup" || op == "backup_status" || op == "backup_list" || op == "backup_release"
}

type gatewayBackupOperatorContextKey struct{}

func withGatewayBackupOperator(ctx context.Context, operator gatewayBackupOperator) context.Context {
	if ctx == nil || operator == nil {
		return ctx
	}
	return context.WithValue(ctx, gatewayBackupOperatorContextKey{}, operator)
}

func gatewayBackupOperatorFromContext(ctx context.Context) gatewayBackupOperator {
	operator, _ := ctx.Value(gatewayBackupOperatorContextKey{}).(gatewayBackupOperator)
	return operator
}

func validGatewayBackupRequest(request serveRequest) bool {
	identified := request.Op == "backup" || request.Op == "backup_status" || request.Op == "backup_release"
	if !(identified && len(request.BackupID) == sha256.Size*2 ||
		request.Op == "backup_list" && request.BackupID == "") {
		return false
	}
	if request.Op != "backup" {
		if request.AllowPartialTransactions || request.SnapshotTimestamp != 0 || request.SnapshotLogical != 0 {
			return false
		}
	} else {
		// A snapshot timestamp names a consistent cut; it cannot be combined
		// with the per-group opt-out.
		if request.AllowPartialTransactions && (request.SnapshotTimestamp != 0 || request.SnapshotLogical != 0) {
			return false
		}
		if request.SnapshotTimestamp > math.MaxInt64 || request.SnapshotLogical < 0 {
			return false
		}
		if request.SnapshotLogical != 0 && request.SnapshotTimestamp == 0 {
			return false
		}
	}
	return request.RequestID == "" &&
		request.InstallationID == "" && request.IssuerEpoch == 0 && request.LaneOrdinal == 0 &&
		request.GrantDigest == "" && request.IssuerSequence == 0 && request.IssuerLane == "" &&
		request.IssuerAuthenticator == "" && !request.hasSQL() && request.Class == "" &&
		request.MaxResultBytes == 0 && len(request.Params) == 0 && len(request.Statements) == 0
}

func gatewayBackupRequestCandidate(raw []byte) bool {
	return exactOperationCandidate(raw, []byte(`"backup"`)) ||
		exactOperationCandidate(raw, []byte(`"backup_status"`)) ||
		exactOperationCandidate(raw, []byte(`"backup_list"`)) ||
		exactOperationCandidate(raw, []byte(`"backup_release"`))
}

func validateGatewayBackupEnvelope(raw []byte) error {
	if len(raw) == 0 || len(raw) > maxGatewayBackupRequestBytes || raw[0] != '{' || raw[len(raw)-1] != '}' {
		return errInvalidGatewayBackupRequest
	}
	var request gatewayBackupWireRequest
	if gatewayBackupRequestDecoder.Decode(raw, &request) != nil || !validGatewayBackupRequest(request.request) {
		return errInvalidGatewayBackupRequest
	}
	var canonical [maxGatewayBackupRequestBytes]byte
	encoded := appendCanonicalGatewayBackupRequest(canonical[:0], request)
	if !bytes.Equal(raw, encoded) {
		return errInvalidGatewayBackupRequest
	}
	return nil
}

func appendCanonicalGatewayBackupRequest(dst []byte, wire gatewayBackupWireRequest) []byte {
	dst = append(dst, `{"op":"`...)
	dst = append(dst, wire.request.Op...)
	dst = append(dst, '"')
	if wire.request.Op != "backup_list" {
		dst = append(dst, `,"backup_id":"`...)
		dst = append(dst, wire.request.BackupID...)
		dst = append(dst, '"')
	}
	if wire.request.Op == "backup" {
		if wire.request.AllowPartialTransactions {
			dst = append(dst, `,"allow_partial_transactions":true`...)
		}
		if wire.request.SnapshotTimestamp != 0 {
			dst = append(dst, `,"snapshot_timestamp":`...)
			dst = strconv.AppendUint(dst, wire.request.SnapshotTimestamp, 10)
			if wire.snapshotLogicalPresent {
				dst = append(dst, `,"snapshot_logical":`...)
				dst = strconv.AppendInt(dst, int64(wire.request.SnapshotLogical), 10)
			}
		}
	}
	dst = append(dst, '}')
	return dst
}

func (wire *gatewayBackupWireRequest) UnmarshalVibeJSON(cursor vibejson.DecodeCursor) (vibejson.DecodeCursor, error) {
	wire.request = serveRequest{}
	wire.snapshotLogicalPresent = false
	if cursor.BeginObject("gateway backup") != nil || !cursor.Field(true, gatewayBackupRequestFields.Field(0)) {
		return cursor, errInvalidGatewayBackupRequest
	}
	var operation []byte
	var err error
	cursor, operation, err = durableExecBatchAckString(cursor)
	if err != nil {
		return cursor, errInvalidGatewayBackupRequest
	}
	switch {
	case bytes.Equal(operation, []byte("backup")):
		wire.request.Op = "backup"
	case bytes.Equal(operation, []byte("backup_status")):
		wire.request.Op = "backup_status"
	case bytes.Equal(operation, []byte("backup_release")):
		wire.request.Op = "backup_release"
	case bytes.Equal(operation, []byte("backup_list")):
		wire.request.Op = "backup_list"
		if !cursor.ExpectObjectClose() {
			return cursor, errInvalidGatewayBackupRequest
		}
		return cursor, nil
	default:
		return cursor, errInvalidGatewayBackupRequest
	}
	if !cursor.Field(false, gatewayBackupRequestFields.Field(1)) {
		return cursor, errInvalidGatewayBackupRequest
	}
	var operationID [sha256.Size]byte
	if cursor, err = decodeDurableExecBatchAckFixedHex(cursor, operationID[:]); err != nil ||
		operationID == ([sha256.Size]byte{}) {
		return cursor, errInvalidGatewayBackupRequest
	}
	wire.request.BackupID = hex.EncodeToString(operationID[:])
	if wire.request.Op != "backup" {
		if !cursor.ExpectObjectClose() {
			return cursor, errInvalidGatewayBackupRequest
		}
		return cursor, nil
	}
	key, more, err := cursor.NextField(false)
	if err != nil {
		return cursor, errInvalidGatewayBackupRequest
	}
	if !more {
		return cursor, nil
	}
	if key == "allow_partial_transactions" {
		// The opt-out has one canonical spelling and ends the request.
		raw, rawErr := cursor.Raw()
		if rawErr != nil {
			return cursor, errInvalidGatewayBackupRequest
		}
		if allow, ok := raw.Bool(); !ok || !allow {
			return cursor, errInvalidGatewayBackupRequest
		}
		wire.request.AllowPartialTransactions = true
		if _, more, err = cursor.NextField(false); err != nil || more {
			return cursor, errInvalidGatewayBackupRequest
		}
		return cursor, nil
	}
	if key != "snapshot_timestamp" {
		return cursor, errInvalidGatewayBackupRequest
	}
	raw, rawErr := cursor.Raw()
	if rawErr != nil {
		return cursor, errInvalidGatewayBackupRequest
	}
	snapTS, ok := raw.Uint64()
	if !ok || snapTS == 0 || snapTS > math.MaxInt64 {
		return cursor, errInvalidGatewayBackupRequest
	}
	wire.request.SnapshotTimestamp = snapTS

	key, more, err = cursor.NextField(false)
	if err != nil {
		return cursor, errInvalidGatewayBackupRequest
	}
	if !more {
		return cursor, nil
	}
	if key != "snapshot_logical" {
		return cursor, errInvalidGatewayBackupRequest
	}
	raw, rawErr = cursor.Raw()
	if rawErr != nil {
		return cursor, errInvalidGatewayBackupRequest
	}
	snapLogical, ok := raw.Uint64()
	if !ok || snapLogical > math.MaxInt32 {
		return cursor, errInvalidGatewayBackupRequest
	}
	wire.request.SnapshotLogical = int32(snapLogical)
	wire.snapshotLogicalPresent = true

	_, more, err = cursor.NextField(false)
	if err != nil || more {
		return cursor, errInvalidGatewayBackupRequest
	}
	return cursor, nil
}

func executeGatewayBackup(ctx context.Context, operator gatewayBackupOperator, request serveRequest) *serveResponse {
	if operator == nil || !validGatewayBackupRequest(request) {
		return &serveResponse{Error: errGatewayBackupOperator.Error()}
	}
	if request.Op == "backup_list" {
		backups, err := operator.List(ctx)
		if err != nil {
			return &serveResponse{Error: err.Error()}
		}
		return &serveResponse{BackupList: backups, BackupListed: true}
	}
	var operation [sha256.Size]byte
	if count, err := hex.Decode(operation[:], []byte(request.BackupID)); err != nil || count != len(operation) ||
		hex.EncodeToString(operation[:]) != request.BackupID || operation == ([sha256.Size]byte{}) {
		return &serveResponse{Error: errGatewayBackupOperator.Error()}
	}
	if request.Op == "backup_release" {
		certificate, err := operator.Release(ctx, operation)
		if err != nil {
			return &serveResponse{Error: err.Error()}
		}
		return &serveResponse{BackupID: operation, BackupProof: certificate, BackupReleased: true}
	}
	if request.Op == "backup_status" {
		record, err := operator.Status(ctx, operation)
		if err != nil {
			return &serveResponse{Error: err.Error()}
		}
		response := backupServeResponse(operation, record)
		if metaOp, ok := operator.(gatewayBackupStatusMetadataOperator); ok {
			cc, consistent, metaErr := metaOp.ConsistentMetadata(ctx, record)
			if metaErr != nil {
				return &serveResponse{Error: metaErr.Error()}
			}
			if consistent {
				response.BackupConsistent = true
				response.BackupSnapshotTimestamp = cc.SnapshotTimestamp
			}
		}
		return response
	}
	if !request.AllowPartialTransactions {
		// Consistent is the default. An operator without it refuses rather
		// than silently falling back to independent per-group cuts.
		consistentOp, ok := operator.(gatewayConsistentBackupOperator)
		if !ok {
			return &serveResponse{Error: errGatewayBackupOperator.Error()}
		}
		var snapTS hlc.Timestamp
		if request.SnapshotTimestamp != 0 {
			snapTS = hlc.Timestamp{
				WallTime: int64(request.SnapshotTimestamp),
				Logical:  request.SnapshotLogical,
			}
		}
		record, cc, err := consistentOp.RunConsistent(ctx, operation, snapTS)
		if err != nil {
			return &serveResponse{Error: err.Error()}
		}
		response := backupServeResponse(operation, record)
		response.BackupProof = cc.Certificate.Digest
		response.BackupConsistent = true
		response.BackupSnapshotTimestamp = cc.SnapshotTimestamp
		return response
	}
	record, certificate, err := operator.Run(ctx, operation)
	if err != nil {
		return &serveResponse{Error: err.Error()}
	}
	response := backupServeResponse(operation, record)
	response.BackupProof = certificate.Digest
	return response
}

func backupServeResponse(operation [sha256.Size]byte, record gateway.ReplicatedOperationRecord) *serveResponse {
	return &serveResponse{BackupID: operation, BackupStage: record.Cursor[0], BackupProof: record.Proof}
}

func writeGatewayBackupResponseFields(w *vibejson.Writer, resp *serveResponse) error {
	if resp.BackupID != ([32]byte{}) {
		if err := w.Key("backup_id"); err != nil {
			return err
		}
		if err := writeNativeHex(w, resp.BackupID[:]); err != nil {
			return err
		}
	}
	if resp.BackupStage != 0 {
		if err := w.Key("backup_stage"); err != nil {
			return err
		}
		if err := w.Uint(resp.BackupStage); err != nil {
			return err
		}
	}
	if resp.BackupProof != ([32]byte{}) {
		if err := w.Key("backup_proof"); err != nil {
			return err
		}
		if err := writeNativeHex(w, resp.BackupProof[:]); err != nil {
			return err
		}
	}
	if resp.BackupConsistent {
		if err := w.Key("consistent"); err != nil {
			return err
		}
		if err := w.Bool(true); err != nil {
			return err
		}
		if !resp.BackupSnapshotTimestamp.IsEmpty() {
			if err := w.Key("snapshot_timestamp"); err != nil {
				return err
			}
			if err := w.Uint(uint64(resp.BackupSnapshotTimestamp.WallTime)); err != nil {
				return err
			}
			if resp.BackupSnapshotTimestamp.Logical != 0 {
				if err := w.Key("snapshot_logical"); err != nil {
					return err
				}
				if err := w.Uint(uint64(resp.BackupSnapshotTimestamp.Logical)); err != nil {
					return err
				}
			}
		}
	}
	if resp.BackupReleased {
		if err := w.Key("backup_released"); err != nil {
			return err
		}
		if err := w.Bool(true); err != nil {
			return err
		}
	}
	if resp.BackupListed {
		if err := writeGatewayBackupList(w, resp.BackupList); err != nil {
			return err
		}
	}
	return nil
}

// writeGatewayBackupList emits the published backups as one canonical array.
func writeGatewayBackupList(w *vibejson.Writer, backups []clusterbackup.BackupSummary) error {
	if err := w.Key("backups"); err != nil {
		return err
	}
	if err := w.BeginArray(); err != nil {
		return err
	}
	for _, backup := range backups {
		if err := w.BeginObject(); err != nil {
			return err
		}
		if err := w.Key("backup_id"); err != nil {
			return err
		}
		if err := writeNativeHex(w, backup.Operation[:]); err != nil {
			return err
		}
		if err := w.Key("backup_proof"); err != nil {
			return err
		}
		if err := writeNativeHex(w, backup.Certificate[:]); err != nil {
			return err
		}
		if err := w.Key("catalog_generation"); err != nil {
			return err
		}
		if err := w.Uint(backup.CatalogGeneration); err != nil {
			return err
		}
		if err := w.Key("groups"); err != nil {
			return err
		}
		if err := w.Uint(uint64(backup.Groups)); err != nil {
			return err
		}
		if err := w.Key("bytes"); err != nil {
			return err
		}
		if err := w.Uint(backup.Bytes); err != nil {
			return err
		}
		if err := w.Key("consistent"); err != nil {
			return err
		}
		if err := w.Bool(backup.Consistent); err != nil {
			return err
		}
		if backup.Consistent && !backup.SnapshotTimestamp.IsEmpty() {
			if err := w.Key("snapshot_timestamp"); err != nil {
				return err
			}
			if err := w.Uint(uint64(backup.SnapshotTimestamp.WallTime)); err != nil {
				return err
			}
			if backup.SnapshotTimestamp.Logical != 0 {
				if err := w.Key("snapshot_logical"); err != nil {
					return err
				}
				if err := w.Uint(uint64(backup.SnapshotTimestamp.Logical)); err != nil {
					return err
				}
			}
		}
		if err := w.EndObject(); err != nil {
			return err
		}
	}
	return w.EndArray()
}
