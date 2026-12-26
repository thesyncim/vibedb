package gatewayruntime

import (
	"bytes"
	"errors"
	"fmt"
	"net"
	"time"

	"github.com/thesyncim/vibedb/gateway"
	"github.com/thesyncim/vibedb/internal/replication"
	"github.com/thesyncim/vibedb/internal/serviceauthz"
	"github.com/thesyncim/vibedb/shardservice"
	vibejson "github.com/thesyncim/vibejson"
)

func writeNativeDataConnResponse(
	connection net.Conn,
	response *nativeDataWireResponse,
	scratch *nativeDataResponseScratch,
	timeout time.Duration,
) error {
	if connection == nil || timeout <= 0 {
		return errInvalidNativeDataResponse
	}
	if err := connection.SetWriteDeadline(time.Now().Add(timeout)); err != nil {
		return err
	}
	writeErr := writeNativeDataResponseDirect(connection, response, scratch)
	clearErr := connection.SetWriteDeadline(time.Time{})
	if writeErr != nil {
		return writeErr
	}
	return clearErr
}

func nativeDataRequestCandidate(source []byte) bool {
	index := skipNativeJSONSpace(source, 0)
	if index >= len(source) || source[index] != '{' {
		return false
	}
	index = skipNativeJSONSpace(source, index+1)
	if len(source)-index < len(`"op"`) ||
		!bytes.Equal(source[index:index+len(`"op"`)], []byte(`"op"`)) {
		return false
	}
	index = skipNativeJSONSpace(source, index+len(`"op"`))
	if index >= len(source) || source[index] != ':' {
		return false
	}
	index = skipNativeJSONSpace(source, index+1)
	for _, operation := range [...]string{`"get"`, `"put"`, `"delete"`} {
		if len(source)-index < len(operation) ||
			!bytes.Equal(source[index:index+len(operation)], []byte(operation)) {
			continue
		}
		next := index + len(operation)
		if next == len(source) {
			return true
		}
		switch source[next] {
		case ',', '}', ' ', '\t', '\r', '\n':
			return true
		default:
			return false
		}
	}
	return false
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

func serveRequestCapability(request *serveRequest) serviceauthz.Capability {
	if request == nil {
		return 0
	}
	if request.Op == "metrics" {
		return serviceauthz.CapabilityTopology
	}
	if gatewayBackupOperation(request.Op) {
		return serviceauthz.CapabilityBackup
	}
	var required serviceauthz.Capability
	if request.hasSQL() {
		required = serviceauthz.SQLCapability(request.sqlText())
	}
	for index := range request.Statements {
		required |= serviceauthz.SQLCapability(request.Statements[index].sqlText())
	}
	return required
}

// writeServeResponse emits one NDJSON response without converting raw result
// cells into strings or passing them through a generic JSON tree.
func writeServeResponse(w *vibejson.Writer, resp *serveResponse) error {
	if resp == nil {
		return errServeResponseTransactionState
	}
	hasTransaction := resp.TransactionID != (replication.ID128{})
	hasOutcome := resp.Committed || resp.OutcomeUnknown
	if hasTransaction != hasOutcome || resp.Committed && resp.OutcomeUnknown {
		return errServeResponseTransactionState
	}
	if resp.DurableAck != nil && (!resp.Committed || !validDurableExecBatchAckRequest(resp.DurableAck)) {
		return errServeResponseTransactionState
	}
	if err := w.BeginObject(); err != nil {
		return err
	}
	stringField := func(name, value string) error {
		if value == "" {
			return nil
		}
		if err := w.Key(name); err != nil {
			return err
		}
		return w.String(value)
	}
	if err := stringField("kind", resp.Kind); err != nil {
		return err
	}
	if len(resp.Columns) != 0 {
		if err := w.Key("columns"); err != nil {
			return err
		}
		if err := w.BeginArray(); err != nil {
			return err
		}
		for _, column := range resp.Columns {
			if err := w.String(column); err != nil {
				return err
			}
		}
		if err := w.EndArray(); err != nil {
			return err
		}
	}
	if len(resp.Rows) != 0 {
		if err := w.Key("rows"); err != nil {
			return err
		}
		if err := w.BeginArray(); err != nil {
			return err
		}
		for _, row := range resp.Rows {
			if err := w.BeginArray(); err != nil {
				return err
			}
			for _, cell := range row {
				if err := w.RawUnchecked(cell); err != nil {
					return err
				}
			}
			if err := w.EndArray(); err != nil {
				return err
			}
		}
		if err := w.EndArray(); err != nil {
			return err
		}
	}
	if resp.RowsAffected != 0 {
		if err := w.Key("rows_affected"); err != nil {
			return err
		}
		if err := w.Int(resp.RowsAffected); err != nil {
			return err
		}
	}
	if err := stringField("route", resp.Route); err != nil {
		return err
	}
	if resp.Generation != 0 {
		if err := w.Key("generation"); err != nil {
			return err
		}
		if err := w.Uint(resp.Generation); err != nil {
			return err
		}
	}
	if resp.ShardsFanned != 0 {
		if err := w.Key("shards_fanned"); err != nil {
			return err
		}
		if err := w.Int(int64(resp.ShardsFanned)); err != nil {
			return err
		}
	}
	if resp.Retries != 0 {
		if err := w.Key("retries"); err != nil {
			return err
		}
		if err := w.Int(int64(resp.Retries)); err != nil {
			return err
		}
	}
	if resp.TransactionID != (replication.ID128{}) {
		if err := w.Key("transaction_id"); err != nil {
			return err
		}
		if err := writeNativeHex(w, resp.TransactionID[:]); err != nil {
			return err
		}
	}
	if resp.Committed {
		if err := w.Key("committed"); err != nil {
			return err
		}
		if err := w.Bool(true); err != nil {
			return err
		}
	}
	if resp.OutcomeUnknown {
		if err := w.Key("outcome_unknown"); err != nil {
			return err
		}
		if err := w.Bool(true); err != nil {
			return err
		}
	}
	if resp.DurableAck != nil {
		ack := resp.DurableAck
		if err := writeDurableExecBatchAckHexField(w, "request_id", ack.Identity.RequestID[:]); err != nil {
			return err
		}
		if err := writeDurableExecBatchAckHexField(w, "request_digest", ack.Identity.RequestDigest[:]); err != nil {
			return err
		}
		if err := writeDurableExecBatchAckHexField(w, "installation_id", ack.Identity.Reference.Installation[:]); err != nil {
			return err
		}
		if err := writeDurableExecBatchAckUintField(w, "issuer_epoch", ack.Identity.Reference.Epoch); err != nil {
			return err
		}
		if err := writeDurableExecBatchAckUintField(w, "lane_ordinal", uint64(ack.Identity.Reference.LaneOrdinal)); err != nil {
			return err
		}
		if err := writeDurableExecBatchAckHexField(w, "grant_digest", ack.Identity.Reference.GrantDigest[:]); err != nil {
			return err
		}
		if err := writeDurableExecBatchAckUintField(w, "issuer_sequence", ack.Identity.IssuerSequence); err != nil {
			return err
		}
		if err := writeDurableExecBatchAckUintField(w, "terminal_revision", ack.TerminalRevision); err != nil {
			return err
		}
		if err := writeDurableExecBatchAckHexField(w, "result_digest", ack.ResultDigest[:]); err != nil {
			return err
		}
		if err := writeDurableExecBatchAckHexField(w, "ack_token", ack.AckToken[:]); err != nil {
			return err
		}
	}
	if resp.Metrics != nil {
		if err := writeGatewayMetrics(w, *resp.Metrics); err != nil {
			return err
		}
	}
	if resp.DistributedMetrics != nil {
		if err := writeGatewayDistributedMetrics(w, resp.DistributedMetrics); err != nil {
			return err
		}
	}
	if resp.ControllerMetrics != nil {
		if err := writeGatewayControllerMetrics(w, resp.ControllerMetrics.Snapshot()); err != nil {
			return err
		}
	}
	if err := writeGatewayBackupResponseFields(w, resp); err != nil {
		return err
	}
	if err := stringField("error", resp.Error); err != nil {
		return err
	}
	if err := w.EndObject(); err != nil {
		return err
	}
	if err := w.Newline(); err != nil {
		return err
	}
	return w.Flush()
}

// execRequest translates one request and dispatches it, mapping any failure into
// an error reply rather than dropping the connection.

func buildBatchQueries(req serveRequest) ([]gateway.Query, error) {
	if req.hasSQL() || len(req.Params) != 0 || req.MaxResultBytes != 0 {
		return nil, errors.New("exec_batch uses statements instead of top-level sql or params")
	}
	if len(req.Statements) == 0 {
		return nil, gateway.ErrBatchEmpty
	}
	class, err := parseClass(req.Class)
	if err != nil {
		return nil, err
	}
	queries := make([]gateway.Query, len(req.Statements))
	for i := range req.Statements {
		params, err := buildParams(req.Statements[i].Params)
		if err != nil {
			return nil, fmt.Errorf("statement %d: %w", i, err)
		}
		queries[i] = gateway.Query{SQL: req.Statements[i].sqlText(), Params: params, Class: class}
	}
	return queries, nil
}

// buildQuery turns a request envelope into a gateway query. Placement, routing,
// ordering, and limiting are deliberately absent here: the executor derives
// them from SQL against its pinned catalog generation.
func buildQuery(req serveRequest) (gateway.Query, error) {
	if req.MaxResultBytes != 0 {
		return gateway.Query{}, errors.New("max_result_bytes is only valid for read_batch")
	}
	params, err := buildParams(req.Params)
	if err != nil {
		return gateway.Query{}, err
	}
	class, err := parseClass(req.Class)
	if err != nil {
		return gateway.Query{}, err
	}
	return gateway.Query{
		SQL:    req.sqlText(),
		Params: params,
		Class:  class,
	}, nil
}

// buildParams maps the typed request parameters onto shard-service parameters in
// placeholder order.
func buildParams(in []serveParam) ([]shardservice.Param, error) {
	if len(in) == 0 {
		return nil, nil
	}
	out := make([]shardservice.Param, len(in))
	for i, p := range in {
		kind := p.wireKind
		if kind == 0 {
			switch p.Kind {
			case "null":
				kind = serveParamNull
			case "bool":
				kind = serveParamBool
			case "number":
				kind = serveParamNumber
			case "string":
				kind = serveParamString
			case "document":
				kind = serveParamDocument
			}
		}
		switch kind {
		case serveParamNull:
			out[i] = shardservice.NullParam()
		case serveParamBool:
			out[i] = shardservice.BoolParam(p.Bool)
		case serveParamNumber:
			out[i] = shardservice.NumberParam(p.textValue())
		case serveParamString:
			out[i] = shardservice.StringParam(p.textValue())
		case serveParamDocument:
			out[i] = shardservice.DocumentParam(p.textValue())
		default:
			return nil, fmt.Errorf("unknown parameter kind %q", p.Kind)
		}
	}
	return out, nil
}

// parseClass maps the request's class name onto an operational class, defaulting
// to the interactive profile.
func parseClass(name string) (gateway.OperationClass, error) {
	switch name {
	case "", "interactive":
		return gateway.ClassInteractive, nil
	case "batch":
		return gateway.ClassBatch, nil
	case "admin":
		return gateway.ClassAdmin, nil
	default:
		return 0, fmt.Errorf("unknown class %q", name)
	}
}

// encodeResult renders a merged result as a reply envelope, carrying each cell as
// raw JSON so an already-encoded value is not re-encoded.
func encodeResult(res *gateway.Result) *serveResponse {
	resp := &serveResponse{
		Kind:          res.Kind.String(),
		RowsAffected:  res.RowsAffected,
		Route:         res.RouteKind.String(),
		Generation:    res.Generation,
		ShardsFanned:  res.ShardsFanned,
		Retries:       res.Retries,
		TransactionID: res.TransactionID,
		Committed:     res.TransactionID != (replication.ID128{}),
	}
	for _, col := range res.Columns {
		resp.Columns = append(resp.Columns, col.Name)
	}
	if res.Rows.Len() > 0 {
		resp.Rows = make([][]serveRawValue, res.Rows.Len())
		for i := range resp.Rows {
			resp.Rows[i] = make([]serveRawValue, res.Rows.Columns())
			for c := range resp.Rows[i] {
				resp.Rows[i][c] = res.Rows.Column(c)[i].JSON()
			}
		}
	}
	return resp
}
