package pgwire

import (
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/thesyncim/vibedb/internal/nodemem"
	"github.com/thesyncim/vibedb/internal/settings"
)

// reportStartupFailure tells the client why the connection is being closed,
// when there is a client left to tell.
func (s *session) reportStartupFailure(err error) {
	var pg *pgError
	if !errors.As(err, &pg) {
		// A transport failure has no client to report to.
		return
	}
	s.w.errorResponse(pg)
	_ = s.flush()
}

// startup negotiates the connection: optional TLS, GSS refusal, the startup
// packet, authentication, the parameter report, and the backend key.
func (s *session) startup() error {
	var sawSSLRequest, sawGSSENCRequest, tlsActive bool
	for {
		deadline(s.conn, s.conn.SetReadDeadline, s.server.opts.ReadTimeout)
		code, body, err := s.r.startup()
		if err != nil {
			return err
		}
		switch code {
		case codeSSLRequest, codeGSSENCRequest:
			if len(body) != 0 {
				return protocolError(errTrailing)
			}
			requestName := "SSLRequest"
			seen := &sawSSLRequest
			if code == codeGSSENCRequest {
				requestName = "GSSENCRequest"
				seen = &sawGSSENCRequest
			}
			if *seen {
				return fatal(sqlstateProtocolViolation,
					requestName+" may be sent at most once during startup")
			}
			*seen = true
			if tlsActive {
				return fatal(sqlstateProtocolViolation,
					requestName+" cannot be sent after TLS is established")
			}
			if code == codeSSLRequest && s.server.opts.TLSConfig != nil {
				// The SSLRequest packet and the TLS ClientHello are separate
				// request/response steps. Refusing already-buffered bytes prevents
				// plaintext selected by the old reader from crossing the transport
				// boundary or disappearing when that reader is replaced.
				if s.r.br.Buffered() != 0 {
					return fatal(sqlstateProtocolViolation,
						"SSLRequest must not be pipelined with a TLS handshake")
				}
				s.w.write([]byte{'S'})
				if err := s.flush(); err != nil {
					return err
				}
				tlsConn := tls.Server(s.conn, s.server.opts.TLSConfig)
				deadline(tlsConn, tlsConn.SetDeadline, s.server.opts.ReadTimeout)
				if err := tlsConn.Handshake(); err != nil {
					return fmt.Errorf("pgwire: TLS handshake: %w", err)
				}
				_ = tlsConn.SetDeadline(time.Time{})
				s.setTransport(tlsConn)
				tlsActive = true
				continue
			}
			// A single byte, not a framed message: this reply is read before
			// the client has agreed on a framing. 'N' means "not available",
			// after which a conforming client continues in the clear or gives
			// up. A server that answered 'S' without a TLS handshake behind it
			// would hang every client that asked.
			//
			// PostgreSQL permits one fallback from SSL to GSS after an 'N'
			// response (and the reverse order), so each mechanism gets one
			// attempt rather than imposing one combined attempt. That also makes
			// the number of deadline resets finite for an unauthenticated peer.
			s.w.write([]byte{'N'})
			if err := s.flush(); err != nil {
				return err
			}
			continue

		case codeCancelRequest:
			if s.server.opts.RequireTLS && !tlsActive {
				// CancelRequest never receives a reply. Closing without one also
				// avoids revealing whether the supplied backend key was valid.
				return errors.New("pgwire: plaintext CancelRequest rejected: TLS is required")
			}
			f := fields{b: body}
			pid := f.int32()
			secret := f.int32()
			if err := f.end(); err != nil {
				return protocolError(err)
			}
			s.server.cancelRequest(pid, secret)
			// The protocol specifies no reply to a cancel request at all, and
			// the connection is closed. Answering would let a peer probe for
			// valid backend keys.
			s.terminated = true
			return nil

		case protocolVersion30:
			if s.server.opts.RequireTLS && !tlsActive {
				return fatal(sqlstateInvalidAuthorization,
					"TLS is required for this server")
			}
			return s.negotiate(body)

		default:
			major := code >> 16
			return fatal(sqlstateFeatureNotSupported, fmt.Sprintf(
				"unsupported frontend protocol %d.%d; this server speaks 3.0",
				major, code&0xffff))
		}
	}
}

// reserveConnMem reserves this session's baseline connection memory from the
// node connection share. CancelRequest never enters negotiate and is therefore
// never blocked by connection memory exhaustion.
func (s *session) reserveConnMem() error {
	ledger := nodemem.Installed()
	if ledger == nil {
		return nil
	}
	if !ledger.Connections.TryReserve(SessionBaseBytes) {
		return fatal(sqlstateOutOfMemory, nodemem.ErrConnectionMemory.Error())
	}
	s.connMemShare = ledger.Connections
	s.connMemReserved = SessionBaseBytes
	return nil
}

// syncConnMem reconciles the session's dynamic statement + portal buffer charge
// with the node connection share, refusing growth with SQLSTATE 53200 when the
// share is full.
func (s *session) syncConnMem() error {
	if s.connMemShare == nil {
		return nil
	}
	desired := int64(SessionBaseBytes) + int64(s.statementBytes) + int64(s.portalBytes)
	if desired < int64(SessionBaseBytes) {
		desired = int64(SessionBaseBytes)
	}
	delta := desired - s.connMemReserved
	if delta > 0 {
		if !s.connMemShare.TryReserve(delta) {
			return asPGError(nodemem.ErrConnectionMemory)
		}
		s.connMemReserved = desired
	} else if delta < 0 {
		s.connMemShare.Release(-delta)
		s.connMemReserved = desired
	}
	return nil
}

// negotiate consumes the startup packet's parameter list and authenticates.
func (s *session) negotiate(body []byte) error {
	if err := s.reserveConnMem(); err != nil {
		return err
	}
	for name, p := range parameters {
		initial := s.initialParam(name, p)
		s.params[name] = initial
		s.updateCachedParam(name, initial)
	}
	f := fields{b: body}
	for {
		name := f.cstring()
		if f.bad() {
			return protocolError(errTruncated)
		}
		if name == "" {
			break
		}
		value := f.cstring()
		if f.bad() {
			return protocolError(errTruncated)
		}
		if err := s.startupParameter(name, value); err != nil {
			return err
		}
	}
	if err := f.end(); err != nil {
		return protocolError(err)
	}
	if s.user == "" {
		return fatal(sqlstateInvalidAuthorization,
			"no PostgreSQL user name was specified in the startup packet")
	}
	if s.server.opts.Database != "" && s.database != s.server.opts.Database {
		return fatal(sqlstateInvalidAuthorization, fmt.Sprintf(
			"database %q does not exist; this server serves %q",
			s.database, s.server.opts.Database))
	}
	if s.database == "" {
		s.database = s.user
	}

	// The backend key is generated before the session enters the registry.
	// After registration another goroutine may read secret to match a cancel
	// request, and writing it afterwards would be a data race with a reader
	// that is by construction on another connection.
	secret, err := randomKey()
	if err != nil {
		return err
	}
	s.secret = secret
	s.startedAt = time.Now().UTC()
	if s.conn != nil && s.conn.RemoteAddr() != nil {
		s.clientAddr = s.conn.RemoteAddr().String()
	}
	s.activityAppName = s.params["application_name"]
	s.activityState = "idle"
	// Admission happens before authentication, not after. SCRAM costs a PBKDF2
	// round per attempt, so a limit enforced afterwards would bound the sessions
	// that succeeded while leaving the work an unauthenticated peer can demand
	// unbounded. serve unregisters on every exit path, so a connection admitted
	// here and refused below frees its slot.
	if !s.server.register(s) {
		return fatal(sqlstateTooManyConnections,
			"this server is closed or has reached its connection limit")
	}
	if err := s.server.opts.Auth.authenticate(s, s.user); err != nil {
		return err
	}
	runtime, err := s.server.backend.NewSession(s.operationContext(), SessionIdentity{User: s.user, Database: s.database})
	if err != nil {
		return fatal(sqlstateOr(err, sqlstateInternalError),
			"could not open this connection's SQL session: "+err.Error())
	}
	if runtime == nil {
		return fatal(sqlstateInternalError, "execution backend returned a nil session")
	}
	if err := runtime.SetCancelFlag(&s.queryCancel); err != nil {
		_ = runtime.Close()
		return fatal(sqlstateInternalError,
			"could not configure this connection's SQL session: "+err.Error())
	}
	if err := runtime.SetResultLimits(
		s.server.opts.MaxResultRows,
		int64(s.server.opts.MaxResultBytes),
	); err != nil {
		_ = runtime.Close()
		return fatal(sqlstateInternalError,
			"could not configure this connection's result limits: "+err.Error())
	}
	if err := runtime.SetIntermediateLimit(
		s.server.opts.MaxIntermediateBytes,
	); err != nil {
		_ = runtime.Close()
		return fatal(sqlstateInternalError,
			"could not configure this connection's intermediate limit: "+err.Error())
	}
	s.sql = runtime
	if s.txWriteKeys != 0 || s.txWriteBytes != 0 {
		s.pushWriteLimits()
	}
	s.pushTempFileLimit()
	if s.resultRows != 0 || s.resultBytes != 0 {
		s.pushResultLimits()
	}
	s.bindRate()
	if provider, ok := runtime.(BackendActiveRoleProvider); ok {
		s.activeRoleSet = provider.ActiveRole() != ""
	}
	if err := s.applyCatalogDefaults(s.operationContext()); err != nil {
		e := asPGError(err)
		return fatal(e.code, e.message).withHint(e.hint)
	}
	if err := s.admitRoleConnection(); err != nil {
		return err
	}
	if err := s.checkStartupPrivileges(); err != nil {
		return err
	}
	// The bound first, so a stale policy is never live with a bound the
	// backend has not accepted.
	if err := s.applyReadStaleness(s.readStaleness); err != nil {
		e := asPGError(err)
		return fatal(e.code, e.message).withHint(e.hint)
	}
	if err := s.applyReadPolicy(s.readPolicy); err != nil {
		e := asPGError(err)
		return fatal(e.code, e.message).withHint(e.hint)
	}
	if waiter, ok := runtime.(BackendReplyWaiter); ok {
		waiter.DeferReplies()
		s.replyWaiter = waiter
	}
	if remote, ok := runtime.(interface{ Cancel() }); ok {
		s.cancelMu.Lock()
		s.cancelBackend = remote.Cancel
		s.cancelMu.Unlock()
	}
	s.w.authenticationOK()

	s.reportParameters()
	s.w.backendKeyData(s.pid, s.secret)
	s.w.readyForQuery(s.transactionStatus())
	if err := s.flush(); err != nil {
		return err
	}
	if wireMode := s.params[SOTAWireParam]; wireMode != "" {
		s.terminated = true
		return s.serveSOTAWireUpgrade(wireMode)
	}
	return nil
}

func (s *session) serveSOTAWireUpgrade(wireMode string) error {
	if s.r.br.Buffered() != 0 {
		return ErrSOTAWireProtocol
	}
	id := SessionIdentity{User: s.user, Database: s.database}
	switch wireMode {
	case SOTAWireVBP:
		exec := s.server.opts.VBPExec
		if s.server.opts.VBPExecFactory != nil {
			var err error
			exec, err = s.server.opts.VBPExecFactory(id)
			if err != nil {
				return err
			}
			if closer, ok := exec.(io.Closer); ok {
				defer func() { _ = closer.Close() }()
			}
		}
		if exec == nil {
			return ErrSOTAWireUnsupported
		}
		return HandlePipelinedOrVBP(s.conn, SOTAWireModeVBP, SOTAWireConfig{
			ReadTimeout:   s.server.opts.IdleSessionTimeout,
			WriteTimeout:  s.server.opts.WriteTimeout,
			VBPExec:       exec,
			RequireCRC32C: s.server.opts.RequireVBPCRC32C,
		})
	case SOTAWireVZW1:
		if s.server.opts.VZW1Handler == nil {
			return ErrSOTAWireUnsupported
		}
		return s.server.opts.VZW1Handler(s.conn, id, s.server.opts.VZW1Budget, s.server.opts.VZW1Dicts)
	default:
		return ErrSOTAWireUnsupported
	}
}

// startupParameter applies one startup-packet parameter.
//
// The four protocol-level names are handled here; everything else goes through
// the same policy as a SET, and a refusal is fatal because a client that could
// not have its connection configured the way it asked has not connected. That
// is PostgreSQL's own behaviour for an unrecognized parameter at startup, and
// it is the behaviour this package's refuse-rather-than-ignore rule implies:
// accepting a startup parameter and ignoring it is the same mistake as
// accepting a SET and ignoring it, made once per connection instead of once per
// statement.
func (s *session) startupParameter(name, value string) error {
	if !utf8.ValidString(name) || !utf8.ValidString(value) {
		return fatal(sqlstateCharacterNotInRepertoire,
			"startup parameter names and values must be valid UTF-8")
	}
	switch asciiLowerIfUpper(name) {
	case "user":
		s.user = value
		return nil
	case "database":
		s.database = value
		return nil
	case "options":
		if trimSpaceExact(value) == "" {
			return nil
		}
		return fatal(sqlstateFeatureNotSupported,
			"the startup 'options' parameter is not supported: it carries command-line "+
				"settings this server has no equivalent for")
	case "replication":
		if strings.EqualFold(value, "false") || value == "" {
			return nil
		}
		return fatal(sqlstateFeatureNotSupported,
			"this server does not implement the replication protocol")
	case "client_encoding", "datestyle", "intervalstyle", "timezone",
		"application_name", "extra_float_digits", "standard_conforming_strings",
		"bytea_output", "search_path":
		// Fall through to the shared policy below.
	case SOTAWireParam:
		switch value {
		case "", SOTAWirePGv3:
			delete(s.params, SOTAWireParam)
			return nil
		case SOTAWireVBP:
			if s.server.opts.VBPExec == nil && s.server.opts.VBPExecFactory == nil {
				return fatal(sqlstateFeatureNotSupported,
					"_vibedb_wire=vbp is not enabled on this server")
			}
			s.params[SOTAWireParam] = SOTAWireVBP
			return nil
		case SOTAWireVZW1:
			if s.server.opts.VZW1Handler == nil {
				return fatal(sqlstateFeatureNotSupported,
					"_vibedb_wire=vzw1 is not enabled on this server")
			}
			s.params[SOTAWireParam] = SOTAWireVZW1
			return nil
		default:
			return fatal(sqlstateFeatureNotSupported,
				fmt.Sprintf("unsupported _vibedb_wire mode %q; expected %q, %q, or %q",
					value, SOTAWirePGv3, SOTAWireVBP, SOTAWireVZW1))
		}
	}
	setting, refusal := resolveSettable(name)
	if refusal != nil {
		return fatal(refusal.code, refusal.message).withHint(refusal.hint).withDetail(refusal.detail)
	}
	canonical, p := setting.name, setting.p
	if p.check != nil {
		if err := p.check(value); err != nil {
			return fatal(sqlstateInvalidParameterValue, err.Error())
		}
	}
	if canonical == readPolicyParameter {
		// The backend session does not exist yet; negotiate applies the
		// policy once it does, and a refusal there is fatal like this one.
		s.readPolicy, _ = parseReadPolicy(value)
		value = readPolicyName(s.readPolicy)
	}
	if canonical == readStalenessParameter {
		// Applied by negotiate like the policy.
		s.readStaleness, _ = parseReadStaleness(value)
	}
	s.params[canonical] = value
	s.updateCachedParam(canonical, value)
	s.setResetValue(canonical, value, settings.SourceClient)
	return nil
}

// reportParameters sends the ParameterStatus messages a client reads at
// startup. The reported set is PostgreSQL's GUC_REPORT set restricted to the
// parameters that mean anything here, plus the two server_version spellings
// every client library looks for.
func (s *session) reportParameters() {
	s.w.parameterStatus("server_version", serverVersion)
	s.w.parameterStatus("server_version_num", serverVersionNum)
	s.w.parameterStatus("server_encoding", "UTF8")
	s.w.parameterStatus("integer_datetimes", "on")
	s.w.parameterStatus("is_superuser", "off")
	s.w.parameterStatus("session_authorization", s.user)
	if wireMode := s.params[SOTAWireParam]; wireMode != "" {
		s.w.parameterStatus(SOTAWireParam, wireMode)
	}
	for name, p := range parameters {
		if p.report {
			s.w.parameterStatus(name, s.params[name])
		}
	}
}

// nextAuthReply reads the client's next authentication message.
func (s *session) nextAuthReply() ([]byte, error) {
	deadline(s.conn, s.conn.SetReadDeadline, s.server.opts.ReadTimeout)
	tag, body, err := s.r.next(maxStartupPacket)
	if err != nil {
		if isTimeout(err) {
			// The startup packet named a protocol the client speaks, so it
			// is told why it is being closed.
			return nil, fatal(sqlstateProtocolViolation, fmt.Sprintf(
				"terminating connection: authentication did not complete within %s", s.server.opts.ReadTimeout))
		}
		return nil, err
	}
	if tag != msgPasswordOrSASL {
		return nil, fatal(sqlstateProtocolViolation, fmt.Sprintf(
			"expected an authentication response, got message type %q", string(rune(tag))))
	}
	return body, nil
}
