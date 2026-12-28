package pgwire

import (
	"fmt"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/thesyncim/vibejson/x/byteview"
)

func (s *session) commitTxNotifications() {
	if len(s.txPendingListens) == 0 && len(s.txPendingNotifies) == 0 {
		if len(s.txNotifySavepoints) > 0 {
			clear(s.txNotifySavepoints)
			s.txNotifySavepoints = s.txNotifySavepoints[:0]
		}
		return
	}
	var hub *notifyHub
	if s.server != nil {
		hub = s.server.notifyHub
	}
	if len(s.txPendingListens) > 0 {
		if hub != nil {
			for _, op := range s.txPendingListens {
				switch op.kind {
				case txListenAdd:
					s.notifyListenCount = hub.subscribe(s, op.channel)
				case txListenRemove:
					s.notifyListenCount = hub.unsubscribe(s, op.channel)
				case txListenRemoveAll:
					hub.unsubscribeAll(s)
					s.notifyListenCount = 0
				}
			}
		}
		clear(s.txPendingListens)
		s.txPendingListens = s.txPendingListens[:0]
	}

	pending := s.txPendingNotifies
	if len(pending) == 0 {
		if len(s.txNotifySavepoints) > 0 {
			clear(s.txNotifySavepoints)
			s.txNotifySavepoints = s.txNotifySavepoints[:0]
		}
		return
	}
	if s.server != nil && hub != nil {
		ctx := s.operationContext()
		if len(pending) == 1 {
			s.server.publishNotification(ctx, s.pid, pending[0].channel, pending[0].payload)
		} else if len(pending) <= 8 {
			for i, n := range pending {
				dup := false
				for j := 0; j < i; j++ {
					if pending[j] == n {
						dup = true
						break
					}
				}
				if !dup {
					s.server.publishNotification(ctx, s.pid, n.channel, n.payload)
				}
			}
		} else {
			slots := make([]uint32, pgNextPow2(len(pending)*2))
			mask := len(slots) - 1
			for i, n := range pending {
				h := pgMixString(fnvOffset64, n.channel)
				h = pgMixString(h^0xff, n.payload)
				idx := int(pgMix64(h)) & mask
				dup := false
				for slots[idx] != 0 {
					if pending[slots[idx]-1] == n {
						dup = true
						break
					}
					idx = (idx + 1) & mask
				}
				if dup {
					continue
				}
				slots[idx] = uint32(i + 1)
				s.server.publishNotification(ctx, s.pid, n.channel, n.payload)
			}
		}
	}
	clear(s.txPendingNotifies)
	s.txPendingNotifies = s.txPendingNotifies[:0]
	clear(s.txNotifySavepoints)
	s.txNotifySavepoints = s.txNotifySavepoints[:0]
}

// discardTxNotifications drops all LISTEN/UNLISTEN operations and notifications
// queued in the current transaction.
func (s *session) discardTxNotifications() {
	if len(s.txPendingListens) > 0 {
		clear(s.txPendingListens)
		s.txPendingListens = s.txPendingListens[:0]
	}
	if len(s.txPendingNotifies) > 0 {
		clear(s.txPendingNotifies)
		s.txPendingNotifies = s.txPendingNotifies[:0]
	}
	if len(s.txNotifySavepoints) > 0 {
		clear(s.txNotifySavepoints)
		s.txNotifySavepoints = s.txNotifySavepoints[:0]
	}
}

func (s *session) recordNotifySavepoint(name string) {
	s.txNotifySavepoints = append(s.txNotifySavepoints, txNotifySavepoint{
		name:        name,
		notifyCount: len(s.txPendingNotifies),
		listenCount: len(s.txPendingListens),
		readOnly:    s.transactionReadOnly,
		paramCount:  len(s.txParamUndo),
	})
}

// releaseNotifySavepoint pops name and every later savepoint, reporting the
// access mode in force when name was created.
func (s *session) releaseNotifySavepoint(name string) (readOnly, found bool) {
	for i := len(s.txNotifySavepoints) - 1; i >= 0; i-- {
		if strings.EqualFold(s.txNotifySavepoints[i].name, name) {
			readOnly = s.txNotifySavepoints[i].readOnly
			clear(s.txNotifySavepoints[i:])
			s.txNotifySavepoints = s.txNotifySavepoints[:i]
			return readOnly, true
		}
	}
	return false, false
}

// rollbackNotifySavepoint discards what followed name, keeping name itself,
// and reports the access mode in force when name was created.
func (s *session) rollbackNotifySavepoint(name string) (readOnly, found bool) {
	for i := len(s.txNotifySavepoints) - 1; i >= 0; i-- {
		if strings.EqualFold(s.txNotifySavepoints[i].name, name) {
			readOnly = s.txNotifySavepoints[i].readOnly
			s.rollbackTxParams(s.txNotifySavepoints[i].paramCount)
			keepNotifies := s.txNotifySavepoints[i].notifyCount
			if keepNotifies < len(s.txPendingNotifies) {
				clear(s.txPendingNotifies[keepNotifies:])
				s.txPendingNotifies = s.txPendingNotifies[:keepNotifies]
			}
			keepListens := s.txNotifySavepoints[i].listenCount
			if keepListens < len(s.txPendingListens) {
				clear(s.txPendingListens[keepListens:])
				s.txPendingListens = s.txPendingListens[:keepListens]
			}
			// PostgreSQL keeps the target savepoint itself active after ROLLBACK TO.
			if i+1 < len(s.txNotifySavepoints) {
				clear(s.txNotifySavepoints[i+1:])
				s.txNotifySavepoints = s.txNotifySavepoints[:i+1]
			}
			return readOnly, true
		}
	}
	return false, false
}

func (s *session) executeListen(cmd *notifyCommand) error {
	if s.takeCancel() {
		return s.queryCanceledError()
	}
	if s.transactionStatus() != statusIdle {
		if len(s.txPendingListens) >= maxTxPendingNotifies {
			return newError(sqlstateProgramLimitExceeded,
				"too many LISTEN/UNLISTEN operations queued in a single transaction")
		}
		s.txPendingListens = append(s.txPendingListens, txListenOp{
			kind:    txListenAdd,
			channel: strings.Clone(cmd.channel),
		})
	} else if s.server != nil && s.server.notifyHub != nil {
		s.notifyListenCount = s.server.notifyHub.subscribe(s, cmd.channel)
	}
	_ = s.takeCancel()
	s.w.commandComplete("LISTEN")
	return nil
}

func (s *session) executeUnlisten(cmd *notifyCommand) error {
	if s.takeCancel() {
		return s.queryCanceledError()
	}
	if s.transactionStatus() != statusIdle {
		if len(s.txPendingListens) >= maxTxPendingNotifies {
			return newError(sqlstateProgramLimitExceeded,
				"too many LISTEN/UNLISTEN operations queued in a single transaction")
		}
		if cmd.all {
			s.txPendingListens = append(s.txPendingListens, txListenOp{kind: txListenRemoveAll})
		} else {
			s.txPendingListens = append(s.txPendingListens, txListenOp{
				kind:    txListenRemove,
				channel: strings.Clone(cmd.channel),
			})
		}
	} else if s.server != nil && s.server.notifyHub != nil {
		if cmd.all {
			s.server.notifyHub.unsubscribeAll(s)
			s.notifyListenCount = 0
		} else {
			s.notifyListenCount = s.server.notifyHub.unsubscribe(s, cmd.channel)
		}
	}
	_ = s.takeCancel()
	s.w.commandComplete("UNLISTEN")
	return nil
}

func (s *session) executeNotify(cmd *notifyCommand) error {
	if s.takeCancel() {
		return s.queryCanceledError()
	}
	if err := s.emitNotification(cmd.channel, cmd.payload); err != nil {
		return err
	}
	_ = s.takeCancel()
	s.w.commandComplete("NOTIFY")
	return nil
}

func (s *session) executePGNotify(p *portal, limit int32) error {
	if s.takeCancel() {
		return s.queryCanceledError()
	}
	stmt := p.stmt
	if p.row == 0 {
		ch, chNull, err := resolvePGNotifyArg(stmt.pgNotify.channel, p.wireArgs)
		if err != nil {
			return err
		}
		if chNull || ch == "" {
			return newError(sqlstateInvalidParameterValue, "channel name cannot be empty")
		}
		payload, payloadNull, err := resolvePGNotifyArg(stmt.pgNotify.payload, p.wireArgs)
		if err != nil {
			return err
		}
		if payloadNull {
			payload = ""
		}
		if err := s.emitNotification(ch, payload); err != nil {
			return err
		}
		var empty [1]string
		if err := s.w.fixedRow(stmt.cols, empty[:], nil, 0, p.formats); err != nil {
			return err
		}
		p.row = 1
	}
	_ = s.takeCancel()
	s.w.commandComplete(stmt.tag)
	return nil
}

func resolvePGNotifyArg(arg pgNotifyArg, wireArgs []any) (string, bool, error) {
	if !arg.isParam {
		return arg.literal, arg.isNull, nil
	}
	idx := arg.param - 1
	if idx < 0 || idx >= len(wireArgs) {
		return "", false, newError(sqlstateProtocolViolation,
			fmt.Sprintf("missing bound parameter $%d for pg_notify", arg.param))
	}
	v := wireArgs[idx]
	if v == nil {
		return "", true, nil
	}
	switch x := v.(type) {
	case *string:
		if x == nil {
			return "", true, nil
		}
		return *x, false, nil
	case string:
		return x, false, nil
	case []byte:
		return byteview.String(x), false, nil
	case *[]byte:
		if x == nil {
			return "", true, nil
		}
		return byteview.String(*x), false, nil
	default:
		return fmt.Sprint(x), false, nil
	}
}

const maxNotifyChannelBytes = 63

func validateNotifyChannel(channel string) error {
	if channel == "" {
		return newError(sqlstateInvalidParameterValue, "channel name cannot be empty")
	}
	if len(channel) > maxNotifyChannelBytes {
		return newError(sqlstateInvalidParameterValue, "channel name too long")
	}
	if !utf8.ValidString(channel) {
		return newError(sqlstateCharacterNotInRepertoire, "channel name is not valid UTF-8")
	}
	if strings.IndexByte(channel, 0) >= 0 {
		return newError(sqlstateInvalidParameterValue, "channel name must not contain NUL byte")
	}
	return nil
}

func validateNotifyPayload(payload string) error {
	if len(payload) > maxNotifyPayloadBytes {
		return newError(sqlstateInvalidParameterValue, "payload string too long")
	}
	if !utf8.ValidString(payload) {
		return newError(sqlstateCharacterNotInRepertoire, "payload is not valid UTF-8")
	}
	if strings.IndexByte(payload, 0) >= 0 {
		return newError(sqlstateInvalidParameterValue, "payload must not contain NUL byte")
	}
	return nil
}

// parseChannelIdent parses one PostgreSQL channel identifier: unquoted
// identifiers fold ASCII uppercase to lowercase, while double-quoted
// identifiers preserve case and unescape doubled "".
func (s *scanner) parseChannelIdent() (string, error) {
	s.skip()
	if s.cancelErr != nil {
		return "", s.cancelErr
	}
	if s.malformed {
		return "", newError(sqlstateSyntaxError, "unterminated block comment")
	}
	if s.pos >= len(s.src) {
		return "", newError(sqlstateSyntaxError, "expected channel name")
	}
	if s.src[s.pos] == '"' {
		var out strings.Builder
		i := s.pos + 1
		for i < len(s.src) {
			if s.canceledAt(i) {
				return "", s.cancelErr
			}
			if s.src[i] != '"' {
				out.WriteByte(s.src[i])
				i++
				continue
			}
			if i+1 < len(s.src) && s.src[i+1] == '"' {
				out.WriteByte('"')
				i += 2
				continue
			}
			s.pos = i + 1
			name := out.String()
			if name == "" {
				return "", newError(sqlstateSyntaxError, "zero-length delimited identifier")
			}
			if strings.IndexByte(name, 0) >= 0 {
				return "", newError(sqlstateInvalidParameterValue, "channel name must not contain NUL byte")
			}
			return name, nil
		}
		return "", newError(sqlstateSyntaxError, "unterminated quoted identifier")
	}
	start := s.pos
	first := s.src[s.pos]
	if !(first == '_' || (first >= 'a' && first <= 'z') || (first >= 'A' && first <= 'Z') || first >= 0x80) {
		return "", newError(sqlstateSyntaxError, "expected channel identifier")
	}
	s.pos++
	for s.pos < len(s.src) {
		if s.canceledAt(s.pos) {
			return "", s.cancelErr
		}
		c := s.src[s.pos]
		if isWordByte(c) || c == '$' || c >= 0x80 {
			s.pos++
			continue
		}
		break
	}
	raw := s.src[start:s.pos]
	return foldASCIIIdentifier(raw), nil
}

// foldASCIIIdentifier folds ASCII A-Z to a-z without allocating when already lowercase.
func foldASCIIIdentifier(s string) string {
	return asciiLowerIfUpper(s)
}

func parseListenCancelable(src string, check func() error) (cmd *notifyCommand, err error) {
	s := newScanner(src, check)
	defer func() {
		if s.cancelErr != nil {
			cmd = nil
			err = s.cancelErr
		}
	}()
	if !strings.EqualFold(s.word(), "LISTEN") {
		return nil, newError(sqlstateSyntaxError, "expected LISTEN")
	}
	ch, err := s.parseChannelIdent()
	if err != nil {
		return nil, err
	}
	if !s.atEnd() {
		return nil, newError(sqlstateSyntaxError, "malformed LISTEN command")
	}
	if err := validateNotifyChannel(ch); err != nil {
		return nil, err
	}
	return &notifyCommand{channel: ch}, nil
}

func parseUnlistenCancelable(src string, check func() error) (cmd *notifyCommand, err error) {
	s := newScanner(src, check)
	defer func() {
		if s.cancelErr != nil {
			cmd = nil
			err = s.cancelErr
		}
	}()
	if !strings.EqualFold(s.word(), "UNLISTEN") {
		return nil, newError(sqlstateSyntaxError, "expected UNLISTEN")
	}
	if s.symbol('*') {
		if !s.atEnd() {
			return nil, newError(sqlstateSyntaxError, "malformed UNLISTEN command")
		}
		return &notifyCommand{all: true}, nil
	}
	ch, err := s.parseChannelIdent()
	if err != nil {
		return nil, err
	}
	if !s.atEnd() {
		return nil, newError(sqlstateSyntaxError, "malformed UNLISTEN command")
	}
	if err := validateNotifyChannel(ch); err != nil {
		return nil, err
	}
	return &notifyCommand{channel: ch}, nil
}

func parseNotifyCancelable(src string, check func() error) (cmd *notifyCommand, err error) {
	s := newScanner(src, check)
	defer func() {
		if s.cancelErr != nil {
			cmd = nil
			err = s.cancelErr
		}
	}()
	if !strings.EqualFold(s.word(), "NOTIFY") {
		return nil, newError(sqlstateSyntaxError, "expected NOTIFY")
	}
	ch, err := s.parseChannelIdent()
	if err != nil {
		return nil, err
	}
	payload := ""
	if s.symbol(',') {
		p, ok := s.quoted()
		if !ok {
			if s.cancelErr != nil {
				return nil, s.cancelErr
			}
			return nil, newError(sqlstateSyntaxError, "NOTIFY payload must be a string literal")
		}
		payload = p
	}
	if !s.atEnd() {
		return nil, newError(sqlstateSyntaxError, "malformed NOTIFY command")
	}
	if err := validateNotifyPayload(payload); err != nil {
		return nil, err
	}
	return &notifyCommand{channel: ch, payload: payload}, nil
}

// parsePGNotifySelectCancelable recognizes SELECT [pg_catalog.]pg_notify(arg1, arg2) [AS alias].
// Returns (cmd, wireParams, recognized, err).
func parsePGNotifySelectCancelable(
	src string,
	check func() error,
) (cmd *pgNotifyCommand, wireParams int, recognized bool, err error) {
	s := newScanner(src, check)
	defer func() {
		if s.cancelErr != nil {
			cmd = nil
			wireParams = 0
			recognized = false
			err = s.cancelErr
		}
	}()
	if !strings.EqualFold(s.word(), "SELECT") {
		return nil, 0, false, nil
	}
	word := s.word()
	if word == "" {
		return nil, 0, false, nil
	}
	if strings.EqualFold(word, "pg_catalog") && s.symbol('.') {
		word = s.word()
	}
	if !strings.EqualFold(word, "pg_notify") {
		return nil, 0, false, nil
	}
	if !s.symbol('(') {
		return nil, 0, false, nil
	}
	nextPositional := 0
	arg1, sawDollar1, sawQ1, err := s.parsePGNotifyArg(&nextPositional)
	if err != nil {
		return nil, 0, true, err
	}
	if !s.symbol(',') {
		return nil, 0, true, newError(sqlstateSyntaxError, "pg_notify requires two arguments: (channel, payload)")
	}
	arg2, sawDollar2, sawQ2, err := s.parsePGNotifyArg(&nextPositional)
	if err != nil {
		return nil, 0, true, err
	}
	if !s.symbol(')') {
		return nil, 0, true, newError(sqlstateSyntaxError, "pg_notify requires two arguments: (channel, payload)")
	}
	if (sawDollar1 || sawDollar2) && (sawQ1 || sawQ2) {
		return nil, 0, true, errMixedPlaceholders
	}
	alias := "pg_notify"
	if a, ok := s.parseAlias(); ok {
		alias = a
	}
	if !s.atEnd() {
		return nil, 0, false, nil
	}
	highest := 0
	if arg1.isParam && arg1.param > highest {
		highest = arg1.param
	}
	if arg2.isParam && arg2.param > highest {
		highest = arg2.param
	}
	return &pgNotifyCommand{
		channel: arg1,
		payload: arg2,
		alias:   alias,
	}, highest, true, nil
}

func (s *scanner) parsePGNotifyArg(nextPositional *int) (pgNotifyArg, bool, bool, error) {
	s.skip()
	if s.cancelErr != nil {
		return pgNotifyArg{}, false, false, s.cancelErr
	}
	if s.pos >= len(s.src) {
		return pgNotifyArg{}, false, false, newError(sqlstateSyntaxError, "expected pg_notify argument")
	}
	var arg pgNotifyArg
	var sawDollar, sawQ bool
	switch s.src[s.pos] {
	case '\'':
		lit, ok := s.quoted()
		if !ok {
			if s.cancelErr != nil {
				return pgNotifyArg{}, false, false, s.cancelErr
			}
			return pgNotifyArg{}, false, false, newError(sqlstateSyntaxError, "unterminated string literal in pg_notify")
		}
		arg = pgNotifyArg{literal: lit}
	case '$':
		s.pos++
		if s.pos >= len(s.src) || s.src[s.pos] < '0' || s.src[s.pos] > '9' {
			return pgNotifyArg{}, false, false, newError(sqlstateSyntaxError, "invalid parameter reference in pg_notify")
		}
		num, ok := s.number()
		if !ok {
			return pgNotifyArg{}, false, false, newError(sqlstateSyntaxError, "invalid parameter reference in pg_notify")
		}
		idx, err := strconv.Atoi(num)
		if err != nil || idx <= 0 || idx > maxParameters {
			return pgNotifyArg{}, false, false, newError(sqlstateSyntaxError, "parameter number out of range in pg_notify")
		}
		arg = pgNotifyArg{isParam: true, param: idx}
		sawDollar = true
	case '?':
		s.pos++
		*nextPositional++
		arg = pgNotifyArg{isParam: true, param: *nextPositional}
		sawQ = true
	default:
		w := s.word()
		if !strings.EqualFold(w, "NULL") {
			return pgNotifyArg{}, false, false, newError(sqlstateSyntaxError,
				"pg_notify arguments must be string literals, NULL, or parameters ($1, $2)")
		}
		arg = pgNotifyArg{isNull: true}
	}
	if err := s.skipOptionalPGNotifyCast(); err != nil {
		return pgNotifyArg{}, false, false, err
	}
	return arg, sawDollar, sawQ, nil
}

// skipOptionalPGNotifyCast accepts optional PostgreSQL string type casts
// such as ::text, ::varchar, ::character varying, ::bpchar, or ::name.
func (s *scanner) skipOptionalPGNotifyCast() error {
	s.skip()
	if s.cancelErr != nil {
		return s.cancelErr
	}
	if s.pos+1 >= len(s.src) || s.src[s.pos] != ':' || s.src[s.pos+1] != ':' {
		return nil
	}
	s.pos += 2
	typ := s.word()
	if typ == "" {
		if s.cancelErr != nil {
			return s.cancelErr
		}
		return newError(sqlstateSyntaxError, "expected type name after :: in pg_notify")
	}
	if strings.EqualFold(typ, "pg_catalog") && s.symbol('.') {
		typ = s.word()
	}
	if strings.EqualFold(typ, "character") {
		saved := s.pos
		if strings.EqualFold(s.word(), "varying") {
			typ = "varchar"
		} else {
			s.pos = saved
		}
	}
	switch {
	case strings.EqualFold(typ, "text"),
		strings.EqualFold(typ, "varchar"),
		strings.EqualFold(typ, "bpchar"),
		strings.EqualFold(typ, "name"),
		strings.EqualFold(typ, "character"):
		return nil
	default:
		return newError(sqlstateDatatypeMismatch,
			fmt.Sprintf("pg_notify argument cast ::%s is not a text type", typ))
	}
}
