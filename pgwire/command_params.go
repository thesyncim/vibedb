package pgwire

import (
	"fmt"
	"github.com/thesyncim/vibekit/pgscan"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/thesyncim/vibekit/settings"
)

// A parameter is one run-time setting this server recognizes.
type parameter struct {
	// report marks a parameter PostgreSQL flags GUC_REPORT, meaning a change
	// must be announced with a ParameterStatus message. Clients cache these and
	// a change they are not told about is a change they act on wrongly.
	report bool
	// initial is the value a fresh session has.
	initial string
	// check validates a proposed value, or is nil to accept any. It exists for
	// the parameters whose safety argument depends on the value: this server
	// really does emit UTF-8 and really does treat backslashes literally, so a
	// client setting either the other way must be told no rather than allowed
	// to misdecode every string it receives.
	check func(string) error
	// fixed marks a parameter PostgreSQL defines as internal: SHOW reports
	// it and SET and RESET are refused with 55P02.
	fixed bool
	// setting is the registry definition of this parameter: its type,
	// context, category and description for pg_settings, and the privilege
	// SET needs. See registry.go.
	setting *settings.Setting
	// why records the argument that makes ignoring this parameter safe. It is a
	// field rather than a comment because the table is the place someone will
	// look when adding an entry, and "why is it safe to ignore this one" is the
	// question they have to answer.
	why string
}

// initialParameters is the base set of run-time settings this server provides.
// registry.go merges settings.All() into parameters and indexes it in
// paramIndexTable for O(1) case-insensitive lookup. resolveSetting (settings.go)
// classifies every other name: a custom placeholder, a PostgreSQL parameter
// this server does not provide, or an unknown name.
var initialParameters = []paramIndexEntry{
	{canonical: "search_path", p: &parameter{initial: "public", check: requirePublicSearchPath, why: "public is the only namespace; qualification resolves to the same catalog"}},
	{canonical: "application_name", p: &parameter{report: true, initial: "", why: "a label carried for the client's own logs; nothing here reads it"}},
	{canonical: "client_encoding", p: &parameter{report: true, initial: "UTF8", check: requireEncoding, why: "this server emits UTF-8 and only UTF-8, so the only accepted value is the one already in effect"}},
	{canonical: "DateStyle", p: &parameter{report: true, initial: "ISO, MDY", why: "no column this server produces is a date or a timestamp, so output formatting cannot be affected"}},
	{canonical: "IntervalStyle", p: &parameter{report: true, initial: "postgres", check: requireEnumGUC("IntervalStyle", "postgres", "postgres_verbose", "sql_standard", "iso_8601"), why: "no column this server produces is an interval"}},
	{canonical: "TimeZone", p: &parameter{report: true, initial: "UTC", why: "no column this server produces carries a time zone"}},
	{canonical: "extra_float_digits", p: &parameter{initial: "1", check: requirePositiveRangeGUC("extra_float_digits", -15, 3), why: "this server formats no floats: a projected number is sent as the document's own decimal digits and an aggregate as the engine's own rendering"}},
	{canonical: "standard_conforming_strings", p: &parameter{report: true, initial: "on", check: requireOn, why: "this dialect's lexer treats a backslash in a string literal as an ordinary byte, which is what 'on' means; 'off' would change how the client escapes what it sends"}},
	{canonical: "bytea_output", p: &parameter{initial: "hex", check: requireEnumGUC("bytea_output", "hex", "escape"), why: "no column this server produces is a bytea"}},
	{canonical: "statement_timeout", p: &parameter{initial: "0", check: requireDurationGUC, why: "enforced per statement via session context timeout when > 0; a session starts at the server's StatementTimeout"}},
	{canonical: "lock_timeout", p: &parameter{initial: "0", check: requireDurationGUC, why: "enforced on pessimistic row-lock waits (SELECT ... FOR UPDATE/SHARE) returning SQLSTATE 55P03 when > 0"}},
	{canonical: "idle_in_transaction_session_timeout", p: &parameter{initial: "0", check: requireDurationGUC, why: "enforced on idle open transactions via socket read deadline and FATAL 25P03 termination when > 0; a session starts at the server's IdleInTransactionSessionTimeout"}},
	{canonical: "idle_session_timeout", p: &parameter{initial: "0", check: requireDurationGUC, why: "enforced on idle sessions outside a transaction block via socket read deadline and FATAL 57P05 termination when > 0; a session starts at the server's IdleSessionTimeout"}},
	{canonical: "default_transaction_isolation", p: &parameter{initial: "read committed", check: requireIsolationGUC, why: "applied to BEGIN statements that do not specify an explicit isolation level"}},
	{canonical: "default_transaction_read_only", p: &parameter{initial: "off", check: requireBoolGUC, why: "applied to BEGIN statements that do not specify READ ONLY or READ WRITE"}},
	{canonical: "default_transaction_deferrable", p: &parameter{initial: "off", check: requireBoolGUC, why: "applied to BEGIN statements that do not specify DEFERRABLE or NOT DEFERRABLE"}},
	{canonical: "client_min_messages", p: &parameter{initial: "notice", check: requireEnumGUC("client_min_messages", "debug5", "debug4", "debug3", "debug2", "debug1", "log", "notice", "warning", "error"), why: "advisory client message severity threshold"}},
	{canonical: "check_function_bodies", p: &parameter{initial: "on", check: requireBoolGUC, why: "accepted for pg_dump compatibility; function body validation runs at CREATE FUNCTION time"}},
	{canonical: "xmloption", p: &parameter{initial: "content", check: requireEnumGUC("xmloption", "content", "document"), why: "accepted for pg_dump preamble compatibility"}},
	{canonical: "row_security", p: &parameter{initial: "on", check: requireBoolGUC, why: "accepted for pg_dump preamble compatibility"}},
	{canonical: "default_tablespace", p: &parameter{initial: "", why: "accepted for pg_dump preamble compatibility; VibeDB stores all tables in the single database directory"}},
	{canonical: "default_table_access_method", p: &parameter{initial: "heap", why: "accepted for pg_dump preamble compatibility"}},
	{canonical: "transaction_timeout", p: &parameter{initial: "0", check: requireDurationGUC, why: "enforced on every transaction, explicit or implicit, with FATAL 25P04 termination when > 0"}},
	{canonical: "synchronous_commit", p: &parameter{initial: "on", check: requireSynchronousCommit, why: "durable sync-journal commit profile is active"}},
	{canonical: "work_mem", p: &parameter{initial: "64MB", check: requireWorkMem, why: "advisory workspace memory setting"}},
	{canonical: "server_encoding", p: &parameter{initial: "UTF8", fixed: true, why: "this server always uses UTF-8 encoding"}},
	{canonical: "server_version", p: &parameter{initial: serverVersion, fixed: true, why: "the version version() and the startup ParameterStatus report"}},
	{canonical: "server_version_num", p: &parameter{initial: serverVersionNum, fixed: true, why: "server_version as an integer"}},
	{canonical: "integer_datetimes", p: &parameter{initial: "on", fixed: true, why: "standard PostgreSQL integer datetimes flag"}},
	{canonical: "max_prepared_transactions", p: &parameter{initial: "0", fixed: true, setting: &settings.Setting{Name: "max_prepared_transactions", Kind: settings.KindInt, Context: settings.ContextInternal, Default: "0", Category: "Resource Usage / Memory", Short: "Sets the maximum number of simultaneously prepared transactions."}, why: "two-phase commit (PREPARE TRANSACTION) is not supported, matching PostgreSQL's default 0"}},
	{canonical: readPolicyParameter, p: &parameter{initial: "strong", check: requireReadPolicy, why: "applied by the backend to read-only statements outside explicit transaction blocks; a backend that cannot serve follower or stale reads refuses the value"}},
	{canonical: readStalenessParameter, p: &parameter{initial: "3s", check: requireReadStaleness, why: "the bound vibedb.read_policy = stale reads at; validated and applied by the backend, which refuses a bound below its servable minimum"}},
	{canonical: typedResultsParameter, p: &parameter{initial: "off", check: requireBoolGUC, why: "when on, plain column projections on declared tables emit native PostgreSQL column OIDs (text, int8, float8, bool, date, time, timestamp, timestamptz, uuid, bytea, numeric) instead of json"}},
	{canonical: copyChunkRowsParameter, p: &parameter{initial: "0", check: requireCopyChunkRows, why: "when positive and outside an explicit transaction block, COPY FROM commits in streaming chunks of at most this many rows instead of one atomic transaction"}},
	{canonical: hnswEfSearchParameter, p: &parameter{initial: "40", check: requirePositiveRangeGUC(hnswEfSearchParameter, 1, 65536), why: "controls HNSW beam width (ef_search) for vector ANN index searches"}},
	{canonical: ivfflatProbesParameter, p: &parameter{initial: "1", check: requirePositiveRangeGUC(ivfflatProbesParameter, 1, 65536), why: "controls IVFFlat probe count for vector ANN index searches"}},
	{canonical: pgTrgmSimThresholdParameter, p: &parameter{initial: "0.3", check: requireUnitFloatGUC(pgTrgmSimThresholdParameter), why: "minimum trigram similarity threshold for the pg_trgm % operator"}},
	{canonical: pgTrgmWordSimThresholdParameter, p: &parameter{initial: "0.6", check: requireUnitFloatGUC(pgTrgmWordSimThresholdParameter), why: "minimum trigram word similarity threshold for pg_trgm <% and %> operators"}},
}

// readPolicyParameter, readStalenessParameter, typedResultsParameter, and
// copyChunkRowsParameter are the dot-qualified VibeDB session parameters.
const (
	readPolicyParameter             = "vibedb.read_policy"
	readStalenessParameter          = "vibedb.read_staleness"
	typedResultsParameter           = "vibedb.typed_results"
	copyChunkRowsParameter          = "vibedb.copy_chunk_rows"
	hnswEfSearchParameter           = "hnsw.ef_search"
	ivfflatProbesParameter          = "ivfflat.probes"
	pgTrgmSimThresholdParameter     = "pg_trgm.similarity_threshold"
	pgTrgmWordSimThresholdParameter = "pg_trgm.word_similarity_threshold"
)

func requirePositiveRangeGUC(name string, minVal, maxVal int) func(string) error {
	return func(v string) error {
		n, err := strconv.Atoi(trimGUCQuoted(v))
		if err != nil || n < minVal || n > maxVal {
			return newError(sqlstateInvalidParameterValue,
				fmt.Sprintf("%s must be an integer between %d and %d", name, minVal, maxVal))
		}
		return nil
	}
}

func requireUnitFloatGUC(name string) func(string) error {
	return func(v string) error {
		f, err := strconv.ParseFloat(trimGUCQuoted(v), 64)
		if err != nil || f < 0 || f > 1 {
			return newError(sqlstateInvalidParameterValue,
				fmt.Sprintf("%s must be a number between 0 and 1", name))
		}
		return nil
	}
}

var requireCopyChunkRows = requirePositiveRangeGUC("vibedb.copy_chunk_rows", 0, 100000)

func requireEnumGUC(name string, allowed ...string) func(string) error {
	return func(v string) error {
		if matchLower(trimGUCQuoted(v), allowed...) != "" {
			return nil
		}
		return fmt.Errorf("invalid value for parameter %q: %q", name, v)
	}
}

func requireSynchronousCommit(v string) error {
	s := trimGUCQuoted(v)
	if _, ok := parseBoolSetting(s); ok || matchLower(s, "local", "remote_write", "remote_apply") != "" {
		return nil
	}
	return fmt.Errorf("invalid value for parameter \"synchronous_commit\": %q", v)
}

func requireWorkMem(v string) error {
	if _, ok := parsePGMemoryBytes(v); !ok {
		return fmt.Errorf("invalid value for parameter \"work_mem\": %q", v)
	}
	return nil
}

// parseReadPolicy decodes a vibedb.read_policy value case-insensitively.
func parseReadPolicy(v string) (ReadPolicy, bool) {
	switch s := trimGUCQuoted(v); {
	case eqUpperASCII(s, "STRONG"):
		return ReadPolicyStrong, true
	case eqUpperASCII(s, "FOLLOWER"):
		return ReadPolicyFollower, true
	case eqUpperASCII(s, "STALE"):
		return ReadPolicyStale, true
	}
	return ReadPolicyStrong, false
}

func readPolicyName(policy ReadPolicy) string {
	switch policy {
	case ReadPolicyFollower:
		return "follower"
	case ReadPolicyStale:
		return "stale"
	}
	return "strong"
}

func requireReadPolicy(v string) error {
	if _, ok := parseReadPolicy(v); ok {
		return nil
	}
	return fmt.Errorf("invalid value for parameter %q: %q (accepted values: strong, follower, stale)",
		readPolicyParameter, v)
}

// maxReadStalenessMillis keeps a vibedb.read_staleness representable as a
// time.Duration; a larger value would wrap into an arbitrary bound.
const maxReadStalenessMillis = math.MaxInt64 / int64(time.Millisecond)

// parseReadStaleness decodes a vibedb.read_staleness value with the
// statement_timeout syntax: an integer with an optional ms, s, min, h, or d
// unit, milliseconds when bare. Only a positive, representable bound parses;
// the servable minimum is the backend's to enforce.
func parseReadStaleness(v string) (time.Duration, bool) {
	ms, err := parsePGDurationMillis(v)
	if err != nil || ms <= 0 || ms > maxReadStalenessMillis {
		return 0, false
	}
	return time.Duration(ms) * time.Millisecond, true
}

func requireReadStaleness(v string) error {
	if _, ok := parseReadStaleness(v); ok {
		return nil
	}
	return fmt.Errorf("invalid value for parameter %q: %q (a positive duration is required, such as 3s or 3000ms)",
		readStalenessParameter, v)
}

// refusalHint gives a longer answer for the parameters clients most often try
// to set and this server refuses.
func refusalHint(name string) (string, bool) {
	if eqUpperASCII(name, "ROLE") || eqUpperASCII(name, "SESSION_AUTHORIZATION") {
		return "there is no role system", true
	}
	return "", false
}

func requireDurationGUC(v string) error {
	_, err := parsePGDurationMillis(v)
	return err
}

func parsePGDurationMillis(v string) (int64, error) {
	s := trimGUCQuoted(v)
	if s == "" {
		return 0, fmt.Errorf("invalid duration value %q", v)
	}
	mult, micros := int64(1), false
	switch {
	case strings.HasSuffix(s, "us"):
		micros, s = true, strings.TrimSpace(s[:len(s)-2])
	case strings.HasSuffix(s, "ms"):
		s = strings.TrimSpace(s[:len(s)-2])
	case strings.HasSuffix(s, "min"):
		mult, s = 60*1000, strings.TrimSpace(s[:len(s)-3])
	case strings.HasSuffix(s, "s"):
		mult, s = 1000, strings.TrimSpace(s[:len(s)-1])
	case strings.HasSuffix(s, "h"):
		mult, s = 3600*1000, strings.TrimSpace(s[:len(s)-1])
	case strings.HasSuffix(s, "d"):
		mult, s = 86400*1000, strings.TrimSpace(s[:len(s)-1])
	}
	n, err := strconv.ParseInt(s, 10, 64)
	limit := maxReadStalenessMillis / mult
	if micros {
		limit = maxReadStalenessMillis * 1000
	}
	// A product past maxReadStalenessMillis (MaxInt64/Millisecond) would wrap
	// time.Duration(ms)*time.Millisecond into an arbitrary, possibly small,
	// duration.
	if err != nil || n < 0 || n > limit {
		return 0, fmt.Errorf("invalid duration value %q", v)
	}
	if micros {
		return (n + 999) / 1000, nil
	}
	return n * mult, nil
}

func requireIsolationGUC(v string) error {
	if _, _, ok := parseIsolationName(v); ok {
		return nil
	}
	return fmt.Errorf("unsupported default_transaction_isolation %q", v)
}

func requireBoolGUC(v string) error {
	if _, ok := parseBoolSetting(trimGUCQuoted(v)); ok {
		return nil
	}
	return fmt.Errorf("invalid boolean parameter value %q", v)
}

func requireEncoding(v string) error {
	if matchLower(strings.Trim(v, "'\""), "utf8", "unicode", "utf-8") != "" {
		return nil
	}
	return fmt.Errorf("this server emits UTF-8 only, and cannot serve client_encoding %s", v)
}

func requireOn(v string) error {
	if eqUpperASCII(strings.Trim(v, "'\""), "ON") {
		return nil
	}
	return fmt.Errorf("this server's lexer conforms to the standard; %s cannot be turned off", v)
}

// lookupParameter finds a parameter by its case-insensitive name, returning the
// canonical spelling. PostgreSQL folds parameter names to lower case, so
// "DateStyle" and "datestyle" are one setting, and a session map keyed by the
// spelling the client happened to use would answer SHOW with whichever it set
// last.
func lookupParameter(name string) (string, *parameter, bool) {
	return lookupParameterFast(name)
}

// unsupportedParameter builds the 0A000 for a setting this server will not
// accept.
func unsupportedParameter(name string) *pgError {
	e := newError(sqlstateFeatureNotSupported,
		fmt.Sprintf("unrecognized or unsupported run-time parameter %q", name))
	if hint, ok := refusalHint(name); ok {
		return e.withHint(hint)
	}
	return e.withHint(
		"this server refuses a parameter it would only ignore, because a setting the client " +
			"believes is in effect and is not is how results get misread")
}

// A setCommand is a decoded SET.
type setCommand struct {
	name  string
	value string
	// local marks SET LOCAL, whose value reverts at transaction end.
	local bool
	// reset marks SET name = DEFAULT and RESET name, which restore the initial
	// value rather than assigning one.
	reset bool
	// all marks RESET ALL.
	all bool
	// args is the number of comma-separated arguments the value spells.
	// Only a list parameter (settings.FlagListInput) takes more than one.
	args int
	// transaction is set for SET TRANSACTION and SET SESSION CHARACTERISTICS
	// AS TRANSACTION, which name transaction modes rather than a parameter.
	transaction *setTransaction
}

// setTransaction is one SET TRANSACTION (session false) or SET SESSION
// CHARACTERISTICS AS TRANSACTION (session true). Only the modes it names
// change; isolation and access record which ones those are.
type setTransaction struct {
	mode      transactionMode
	isolation bool
	access    bool
	session   bool
	// parameter marks SET [LOCAL] transaction_isolation, transaction_read_only
	// or transaction_deferrable: outside a transaction block PostgreSQL
	// accepts it silently, where SET TRANSACTION warns. local marks SET LOCAL.
	parameter bool
	local     bool
}

// parseSetTransactionModes reads the mode list after SET TRANSACTION or SET
// SESSION CHARACTERISTICS AS TRANSACTION with BEGIN's grammar, so SET admits
// exactly the modes BEGIN admits. SET TRANSACTION SNAPSHOT names a snapshot
// export this server does not have.
func (s *scanner) parseSetTransactionModes(session bool) (setCommand, error) {
	if eqUpperASCII(s.peekWord(), "SNAPSHOT") {
		return setCommand{}, newError(sqlstateFeatureNotSupported,
			"SET TRANSACTION SNAPSHOT is not supported: there are no exported snapshots")
	}
	cmd := &setTransaction{session: session}
	statement := "SET TRANSACTION"
	if session {
		statement = "SET SESSION CHARACTERISTICS"
	}
	isolation, access, err := s.parseTransactionModes(&cmd.mode, statement)
	if err != nil {
		return setCommand{}, err
	}
	if !isolation && !access && !cmd.mode.deferrableSet {
		return setCommand{}, newError(sqlstateSyntaxError, statement+" requires a transaction mode")
	}
	cmd.isolation, cmd.access = isolation, access
	return setCommand{transaction: cmd}, nil
}

// transactionParameterSet turns SET [LOCAL] transaction_isolation,
// transaction_read_only and transaction_deferrable into the SET TRANSACTION
// they are in PostgreSQL, so both spellings pass the same transaction-state
// checks. ok is false for any other parameter. PostgreSQL refuses RESET (and
// SET ... DEFAULT) of these three outright.
func transactionParameterSet(cmd setCommand) (result setCommand, ok bool, err error) {
	if cmd.all || cmd.transaction != nil {
		return cmd, false, nil
	}
	name := matchLower(cmd.name, "transaction_isolation", "transaction_read_only", "transaction_deferrable")
	if name == "" {
		return cmd, false, nil
	}
	if cmd.reset {
		return setCommand{}, true, newError(sqlstateFeatureNotSupported,
			fmt.Sprintf("parameter %q cannot be reset", name))
	}
	value := strings.TrimSpace(cmd.value)
	tx := &setTransaction{parameter: true, local: cmd.local}
	switch name {
	case "transaction_isolation":
		tx.isolation = true
		level, uncommitted, ok := parseIsolationName(value)
		tx.mode.isolation, tx.mode.uncommitted = level, uncommitted
		if !ok {
			return setCommand{}, true, newError(sqlstateInvalidParameterValue,
				fmt.Sprintf("invalid value for parameter %q: %q", name, value)).
				withHint("Available values: serializable, repeatable read, read committed, read uncommitted.")
		}
	case "transaction_read_only", "transaction_deferrable":
		on, valid := parseBoolSetting(value)
		if !valid {
			return setCommand{}, true, newError(sqlstateInvalidParameterValue,
				fmt.Sprintf("parameter %q requires a Boolean value", name))
		}
		if name == "transaction_read_only" {
			tx.access, tx.mode.readOnly = true, on
		} else {
			tx.mode.deferrableSet, tx.mode.deferrable = true, on
		}
	}
	return setCommand{transaction: tx}, true, nil
}

// parseBoolSetting reads a Boolean run-time parameter value the way
// PostgreSQL's parse_bool does: any unique prefix of true, false, yes, no,
// on (at least "on"), off (at least "of"), and 1 or 0.
func parseBoolSetting(value string) (on, ok bool) {
	var buf [len("false")]byte
	if len(value) > len(buf) {
		return false, false
	}
	switch string(appendASCIILower(buf[:0], value)) {
	case "1", "t", "tr", "tru", "true", "y", "ye", "yes", "on":
		return true, true
	case "0", "f", "fa", "fal", "fals", "false", "n", "no", "of", "off":
		return false, true
	default:
		return false, false
	}
}

// parseSetCancelable decodes "SET [SESSION|LOCAL] name [=|TO] value" and
// PostgreSQL's special forms: SET TIME ZONE, SET NAMES, SET SCHEMA, SET XML
// OPTION, SET [LOCAL] TRANSACTION and SET SESSION CHARACTERISTICS. SET SESSION
// AUTHORIZATION and SET CONSTRAINTS are refused as unsupported features.
//
// SET LOCAL lasts until the end of the transaction block; outside one it
// warns and changes nothing (see applySet).
func parseSetCancelable(
	src string,
	check func() error,
) (cmdResult setCommand, err error) {
	s := newScanner(src, check)
	defer func() {
		if s.CancelErr != nil {
			cmdResult = setCommand{}
			err = s.CancelErr
		}
	}()
	s.word() // SET
	local := false
	switch next := s.peekWord(); {
	case eqUpperASCII(next, "SESSION"):
		s.word()
		if eqUpperASCII(s.peekWord(), "CHARACTERISTICS") {
			s.word()
			if !eqUpperASCII(s.word(), "AS") || !eqUpperASCII(s.word(), "TRANSACTION") {
				return setCommand{}, newError(sqlstateSyntaxError,
					"SET SESSION CHARACTERISTICS must be followed by AS TRANSACTION")
			}
			return s.parseSetTransactionModes(true)
		}
		if eqUpperASCII(s.peekWord(), "AUTHORIZATION") {
			return setCommand{}, newError(sqlstateFeatureNotSupported,
				"SET SESSION AUTHORIZATION is not supported").
				withHint("use SET ROLE to change the active role")
		}
	case eqUpperASCII(next, "LOCAL"):
		local = true
		s.word()
	case eqUpperASCII(next, "CONSTRAINTS"):
		return setCommand{}, newError(sqlstateFeatureNotSupported,
			"SET CONSTRAINTS is not supported: constraints are not deferrable")
	}
	name := s.parameterName()
	if name == "" {
		return setCommand{}, newError(sqlstateSyntaxError, "SET requires a parameter name")
	}
	if eqUpperASCII(name, "TRANSACTION") {
		// SET LOCAL TRANSACTION is SET TRANSACTION: its modes are
		// transaction-scoped either way.
		return s.parseSetTransactionModes(false)
	}
	parseSetValue := func(param string, allowDefault bool, errMsg string) (setCommand, error) {
		value, ok := s.rest()
		if !ok || value == "" {
			return setCommand{}, newError(sqlstateSyntaxError, errMsg)
		}
		if allowDefault && (eqUpperASCII(value, "DEFAULT") || param == "TimeZone" && eqUpperASCII(value, "LOCAL")) {
			return setCommand{name: param, local: local, reset: true}, nil
		}
		args, err := countSetArgs(value, check)
		if err != nil {
			return setCommand{}, err
		}
		value, err = unquoteCancelable(value, check)
		if err != nil {
			return setCommand{}, err
		}
		return setCommand{name: param, value: value, local: local, args: args}, nil
	}
	// SET SCHEMA 'name' is search_path, and SET XML OPTION is xmloption.
	if eqUpperASCII(name, "SCHEMA") {
		cmd, err := parseSetValue("search_path", false, "SET SCHEMA requires a schema name")
		cmd.args = 0
		return cmd, err
	}
	if eqUpperASCII(name, "XML") && eqUpperASCII(s.peekWord(), "OPTION") {
		s.word()
		value := matchLower(s.word(), "document", "content")
		if !s.atEnd() || value == "" {
			return setCommand{}, newError(sqlstateSyntaxError, "SET XML OPTION requires DOCUMENT or CONTENT")
		}
		return setCommand{name: "xmloption", value: value, local: local}, nil
	}
	// SET TIME ZONE and SET NAMES are PostgreSQL's two spellings that do not
	// name their parameter directly. Clients do send them.
	if eqUpperASCII(name, "TIME") && eqUpperASCII(s.peekWord(), "ZONE") {
		s.word()
		cmd, err := parseSetValue("TimeZone", true, "SET TIME ZONE requires a value")
		cmd.args = 0
		return cmd, err
	}
	if eqUpperASCII(name, "NAMES") {
		cmd, err := parseSetValue("client_encoding", true, "SET NAMES requires a value")
		cmd.args = 0
		return cmd, err
	}
	if !s.symbol('=') {
		if !eqUpperASCII(s.peekWord(), "TO") {
			return setCommand{}, newError(sqlstateSyntaxError,
				"SET requires '=' or TO between the parameter name and its value")
		}
		s.word()
	}
	return parseSetValue(name, true, "SET requires a value")
}

// countSetArgs counts the comma-separated arguments of a SET value, outside
// single-quoted strings and double-quoted identifiers.
func countSetArgs(value string, check func() error) (int, error) {
	args, next := 1, 0
	var quote byte
	for i := 0; i < len(value); i++ {
		if err := pgscan.CancellationAt(check, i, &next); err != nil {
			return 0, err
		}
		c := value[i]
		switch {
		case quote != 0:
			if c == quote {
				if i+1 < len(value) && value[i+1] == quote {
					i++
				} else {
					quote = 0
				}
			}
		case c == '\'' || c == '"':
			quote = c
		case c == ',':
			args++
		}
	}
	return args, nil
}

// parseResetCancelable decodes "RESET name" and "RESET ALL".
func parseResetCancelable(
	src string,
	check func() error,
) (cmdResult setCommand, err error) {
	s := newScanner(src, check)
	defer func() {
		if s.CancelErr != nil {
			cmdResult = setCommand{}
			err = s.CancelErr
		}
	}()
	s.word() // RESET
	name := s.parameterName()
	var cmd setCommand
	switch {
	case name == "":
		return setCommand{}, newError(sqlstateSyntaxError, "RESET requires a parameter name or ALL")
	case eqUpperASCII(name, "ALL"):
		cmd = setCommand{all: true, reset: true}
	case eqUpperASCII(name, "TIME") && eqUpperASCII(s.peekWord(), "ZONE"):
		s.word()
		cmd = setCommand{name: "TimeZone", reset: true}
	default:
		cmd = setCommand{name: name, reset: true}
	}
	if !s.atEnd() {
		return setCommand{}, newError(sqlstateSyntaxError,
			"RESET has unexpected tokens after the parameter name")
	}
	return cmd, nil
}

// parseShowCancelable decodes "SHOW name", "SHOW ALL", and "SHOW TIME ZONE".
func parseShowCancelable(
	src string,
	check func() error,
) (nameResult string, err error) {
	s := newScanner(src, check)
	defer func() {
		if s.CancelErr != nil {
			nameResult = ""
			err = s.CancelErr
		}
	}()
	s.word() // SHOW
	name := s.parameterName()
	var result string
	switch {
	case name == "":
		return "", newError(sqlstateSyntaxError, "SHOW requires a parameter name or ALL")
	case eqUpperASCII(name, "TIME") && eqUpperASCII(s.peekWord(), "ZONE"):
		s.word()
		result = "TimeZone"
	case eqUpperASCII(name, "TRANSACTION") && eqUpperASCII(s.word(), "ISOLATION") && eqUpperASCII(s.word(), "LEVEL"):
		result = "transaction_isolation"
	default:
		result = name
	}
	if !s.atEnd() {
		return "", newError(sqlstateSyntaxError,
			"SHOW has unexpected tokens after the parameter name")
	}
	return result, nil
}

func parseDiscardCancelable(src string, check func() error) (err error) {
	s := newScanner(src, check)
	defer func() {
		if s.CancelErr != nil {
			err = s.CancelErr
		}
	}()
	s.word() // DISCARD
	if !eqUpperASCII(s.word(), "ALL") || !s.atEnd() {
		return newError(sqlstateSyntaxError,
			"this server supports DISCARD ALL and no other DISCARD form")
	}
	return nil
}

func parseDeallocateCancelable(src string, check func() error) (nameResult string, allResult bool, err error) {
	s := newScanner(src, check)
	defer func() {
		if s.CancelErr != nil {
			nameResult = ""
			allResult = false
			err = s.CancelErr
		}
	}()
	s.word() // DEALLOCATE
	if eqUpperASCII(s.peekWord(), "PREPARE") {
		s.word()
	}
	s.skip()
	if s.CancelErr != nil {
		return "", false, s.CancelErr
	}
	if s.Malformed || s.Pos >= len(s.Src) {
		return "", false, newError(sqlstateSyntaxError,
			"DEALLOCATE requires a prepared statement name or ALL")
	}
	if s.Src[s.Pos] == '"' {
		name, ok := s.readDoubleQuoted()
		if s.CancelErr != nil {
			return "", false, s.CancelErr
		}
		if !ok || len(name) == 0 {
			return "", false, newError(sqlstateSyntaxError,
				"malformed quoted statement name in DEALLOCATE")
		}
		if !s.atEnd() {
			return "", false, newError(sqlstateSyntaxError,
				"DEALLOCATE has unexpected tokens after the statement name")
		}
		return name, false, nil
	}
	tok := s.word()
	if tok == "" || !s.atEnd() {
		return "", false, newError(sqlstateSyntaxError,
			"DEALLOCATE requires a prepared statement name or ALL")
	}
	if eqUpperASCII(tok, "ALL") {
		return "", true, nil
	}
	return asciiLowerIfUpper(tok), false, nil
}

// appendUnquoteCancelable strips one layer of single quotes from a SET value
// into dst, reporting whether dst was populated (false means v or its inner
// substring can be returned without copying).
func appendUnquoteCancelable(dst []byte, v string, check func() error) ([]byte, string, bool, error) {
	if len(v) < 2 || v[0] != '\'' || v[len(v)-1] != '\'' {
		return dst, v, false, nil
	}
	inner := v[1 : len(v)-1]
	next := 0
	first := -1
	for i := 0; i+1 < len(inner); i++ {
		if check != nil {
			if err := pgscan.CancellationAt(check, i, &next); err != nil {
				return dst, "", false, err
			}
		}
		if inner[i] == '\'' && inner[i+1] == '\'' {
			first = i
			break
		}
	}
	if first < 0 {
		return dst, inner, false, nil
	}
	dst = append(dst, inner[:first]...)
	next = 0
	for i := first; i < len(inner); {
		if check != nil {
			if err := pgscan.CancellationAt(check, i-first, &next); err != nil {
				return dst, "", false, err
			}
		}
		if i+1 < len(inner) && inner[i] == '\'' && inner[i+1] == '\'' {
			dst = append(dst, '\'')
			i += 2
			continue
		}
		dst = append(dst, inner[i])
		i++
	}
	return dst, "", true, nil
}

func unquoteCancelable(v string, check func() error) (string, error) {
	var stack [128]byte
	buf, raw, usedBuf, err := appendUnquoteCancelable(stack[:0], v, check)
	if err != nil {
		return "", err
	}
	if !usedBuf {
		return raw, nil
	}
	return string(buf), nil
}
