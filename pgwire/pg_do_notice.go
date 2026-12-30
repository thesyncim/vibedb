package pgwire

import (
	"encoding/json"
	"strconv"
	"strings"

	sqldriver "github.com/thesyncim/vibedb/sql/driver"
	"github.com/thesyncim/vibekit/pgscan"
)

// tryDoNotice handles anonymous PL/pgSQL DO blocks containing RAISE NOTICE
// statements that vibeexpr/sqlfunc does not yet compile, evaluating variable
// assignments through the SQL engine and emitting real NoticeResponse frames.
func (s *session) tryDoNotice(text string) (*fixedResult, bool) {
	if s.sql != nil && s.sql.State() == sqldriver.SessionFailedTransaction {
		return nil, false
	}
	sc := newScanner(text, s.cancelCheck)
	if !eqUpperASCII(sc.word(), "DO") {
		return nil, false
	}
	sc.skip()
	start := sc.pos
	end, ok, _ := skipDollarQuotedCancelable(sc.src, start, nil)
	if !ok || end < 0 {
		return nil, false
	}
	tagLen := strings.IndexByte(sc.src[start+1:], '$') + 2
	sc.pos = end
	if !sc.atEnd() {
		return nil, false
	}
	notices, ok := s.evalDoNoticeBody(sc.src[start+tagLen : end-tagLen])
	if !ok {
		return nil, false
	}
	return &fixedResult{tag: "DO", notices: notices}, true
}

func (s *session) evalDoNoticeBody(body string) ([]string, bool) {
	sc := newScanner(body, s.cancelCheck)
	vars := map[string][]string{}
	w := sc.word()
	if eqUpperASCII(w, "DECLARE") {
		for {
			name := sc.word()
			if eqUpperASCII(name, "BEGIN") {
				w = name
				break
			}
			if name == "" || !eqUpperASCII(sc.word(), "TEXT") || !sc.symbol('[') || !sc.symbol(']') || !sc.symbol(';') {
				return nil, false
			}
			vars[strings.ToLower(name)] = nil
		}
	}
	if !eqUpperASCII(w, "BEGIN") {
		return nil, false
	}
	var notices []string
	for {
		w = sc.word()
		if eqUpperASCII(w, "END") {
			_ = sc.symbol(';')
			return notices, sc.atEnd() && len(notices) > 0
		}
		if eqUpperASCII(w, "RAISE") {
			if !eqUpperASCII(sc.word(), "NOTICE") {
				return nil, false
			}
			spec, ok := sc.quoted()
			if !ok {
				return nil, false
			}
			args, ok := s.evalDoNoticeArgs(&sc, vars, ';')
			if !ok {
				return nil, false
			}
			msg, ok := pgFormatSpec(spec, args, true)
			if !ok {
				return nil, false
			}
			notices = append(notices, msg)
			continue
		}
		key := strings.ToLower(w)
		if _, isVar := vars[key]; !isVar || !sc.symbol(':') || !sc.symbol('=') {
			return nil, false
		}
		semi, err := pgscan.IndexByteCancelable(sc.src[sc.pos:], ';', s.cancelCheck)
		if err != nil || semi < 0 {
			return nil, false
		}
		expr := strings.TrimSpace(sc.src[sc.pos : sc.pos+semi])
		sc.pos += semi + 1
		vals, ok := s.evalSQLTextArray(expr)
		if !ok {
			return nil, false
		}
		vars[key] = vals
	}
}

func (s *session) evalDoNoticeArgs(sc *scanner, vars map[string][]string, term byte) ([]string, bool) {
	var args []string
	for sc.symbol(',') {
		var arg string
		if q, ok := sc.quoted(); ok {
			arg = q
		} else if w := sc.word(); eqUpperASCII(w, "FORMAT") && sc.symbol('(') {
			spec, ok := sc.quoted()
			if !ok {
				return nil, false
			}
			sub, ok := s.evalDoNoticeArgs(sc, vars, ')')
			if !ok {
				return nil, false
			}
			if arg, ok = pgFormatSpec(spec, sub, false); !ok {
				return nil, false
			}
		} else if vals, ok := vars[strings.ToLower(w)]; ok && sc.symbol('[') {
			num, ok := sc.number()
			if !ok || !sc.symbol(']') {
				return nil, false
			}
			idx, err := strconv.Atoi(num)
			if err != nil || idx < 1 || idx > len(vals) {
				return nil, false
			}
			arg = vals[idx-1]
		} else {
			return nil, false
		}
		args = append(args, arg)
	}
	return args, sc.symbol(term)
}

func (s *session) evalSQLTextArray(expr string) ([]string, bool) {
	stmt, err := s.sql.Prepare(s.operationContext(), "SELECT "+expr)
	if err != nil {
		return nil, false
	}
	defer stmt.Close()
	var rows BackendRows
	if err := stmt.QueryInto(s.operationContext(), nil, &rows); err != nil {
		return nil, false
	}
	defer rows.Close()
	if !rows.Next() {
		return nil, false
	}
	cell := rows.Cell(0)
	raw := cell.JSON()
	if txt, ok := cell.Text(); ok {
		raw = []byte(txt)
	}
	var out []string
	return out, json.Unmarshal(raw, &out) == nil
}

func pgFormatSpec(spec string, args []string, raiseMode bool) (string, bool) {
	var b strings.Builder
	next := 0
	for i := 0; i < len(spec); i++ {
		if spec[i] != '%' {
			b.WriteByte(spec[i])
			continue
		}
		if i+1 < len(spec) && spec[i+1] == '%' {
			b.WriteByte('%')
			i++
			continue
		}
		if next >= len(args) {
			return "", false
		}
		val := args[next]
		next++
		if raiseMode {
			b.WriteString(val)
			continue
		}
		if i+1 >= len(spec) {
			return "", false
		}
		i++
		switch spec[i] {
		case 's':
			b.WriteString(val)
		case 'I':
			if val == "" || strings.ContainsFunc(val, func(r rune) bool { return !(r >= 'a' && r <= 'z' || r == '_' || r >= '0' && r <= '9' || r == '$') }) || (val[0] >= '0' && val[0] <= '9') || val[0] == '$' {
				b.WriteString(quoteIdentPG(val))
			} else {
				b.WriteString(val)
			}
		case 'L':
			b.WriteByte('\'')
			b.WriteString(strings.ReplaceAll(val, "'", "''"))
			b.WriteByte('\'')
		default:
			return "", false
		}
	}
	return b.String(), !raiseMode || next == len(args)
}
