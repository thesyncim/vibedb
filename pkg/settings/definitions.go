package settings

// Categories, as pg_settings.category spells them.
const (
	catClientStatement = "Client Connection Defaults / Statement Behavior"
	catClientLocale    = "Client Connection Defaults / Locale and Formatting"
	catClientOther     = "Client Connection Defaults / Other Defaults"
	catCompat          = "Version and Platform Compatibility / Previous PostgreSQL Versions"
	catResourceMem     = "Resource Usage / Memory"
	catResourceTxn     = "Resource Usage / Transactions"
	catResourceRate    = "Resource Usage / Rates"
	catResourceDisk    = "Resource Usage / Disk"
	catWAL             = "Write-Ahead Log / Settings"
	catPreset          = "Preset Options"
	catLock            = "Lock Management"
	catVibeDB          = "VibeDB / Reads"
	catExtension       = "Customized Options"
)

// definitions is the registry's source table. Keep it sorted by name within
// each group; Lookup is case-insensitive.
var definitions = []Setting{
	// Client connection defaults.
	{Name: "application_name", Kind: KindString, Context: ContextUser, Flags: FlagReport,
		Category: catClientOther, Short: "Sets the application name to be reported in statistics and logs."},
	{Name: "bytea_output", Kind: KindEnum, Context: ContextUser, Default: "hex", Enum: []string{"escape", "hex"},
		Category: catClientStatement, Short: "Sets the output format for bytea."},
	{Name: "check_function_bodies", Kind: KindBool, Context: ContextUser, Default: "on",
		Category: catClientStatement, Short: "Check routine bodies during CREATE FUNCTION and CREATE PROCEDURE."},
	{Name: "client_encoding", Kind: KindString, Context: ContextUser, Flags: FlagReport, Default: "UTF8",
		Check: requireUTF8, Category: catClientLocale, Short: "Sets the client's character set encoding."},
	{Name: "client_min_messages", Kind: KindEnum, Context: ContextUser, Default: "notice",
		Enum:     []string{"debug5", "debug4", "debug3", "debug2", "debug1", "log", "notice", "warning", "error"},
		Category: catClientOther, Short: "Sets the message levels that are sent to the client."},
	{Name: "DateStyle", Kind: KindString, Context: ContextUser, Flags: FlagReport | FlagListInput, Default: "ISO, MDY",
		Category: catClientLocale, Short: "Sets the display format for date and time values."},
	{Name: "default_table_access_method", Kind: KindString, Context: ContextUser, Default: "heap",
		Category: catClientStatement, Short: "Sets the default table access method for new tables."},
	{Name: "default_tablespace", Kind: KindString, Context: ContextUser,
		Category: catClientStatement, Short: "Sets the default tablespace to create tables and indexes in."},
	{Name: "default_transaction_deferrable", Kind: KindBool, Context: ContextUser, Default: "off",
		Category: catClientStatement, Short: "Sets the default deferrable status of new transactions."},
	{Name: "default_transaction_isolation", Kind: KindEnum, Context: ContextUser, Default: "read committed",
		Enum:     []string{"serializable", "repeatable read", "read committed", "read uncommitted"},
		Category: catClientStatement, Short: "Sets the transaction isolation level of each new transaction."},
	{Name: "default_transaction_read_only", Kind: KindBool, Context: ContextUser, Default: "off",
		Category: catClientStatement, Short: "Sets the default read-only status of new transactions."},
	{Name: "extra_float_digits", Kind: KindInt, Context: ContextUser, Default: "1", Min: -15, Max: 3,
		Category: catClientLocale, Short: "Sets the number of digits displayed for floating-point values."},
	{Name: "IntervalStyle", Kind: KindEnum, Context: ContextUser, Flags: FlagReport, Default: "postgres",
		Enum:     []string{"postgres", "postgres_verbose", "sql_standard", "iso_8601"},
		Category: catClientLocale, Short: "Sets the display format for interval values."},
	{Name: "row_security", Kind: KindBool, Context: ContextUser, Default: "on",
		Category: catClientStatement, Short: "Enable row security."},
	{Name: "search_path", Kind: KindString, Context: ContextUser, Flags: FlagListInput, Default: "public",
		Category: catClientStatement, Short: "Sets the schema search order for names that are not schema-qualified."},
	{Name: "standard_conforming_strings", Kind: KindBool, Context: ContextUser, Flags: FlagReport, Default: "on",
		Check: requireOn, Category: catCompat, Short: "Causes '...' strings to treat backslashes literally."},
	{Name: "synchronous_commit", Kind: KindEnum, Context: ContextUser, Default: "on",
		Enum:     []string{"local", "remote_write", "remote_apply", "on", "off"},
		Category: catWAL, Short: "Sets the current transaction's synchronization level."},
	{Name: "TimeZone", Kind: KindString, Context: ContextUser, Flags: FlagReport, Default: "UTC",
		Category: catClientLocale, Short: "Sets the time zone for displaying and interpreting time stamps."},
	{Name: "xmloption", Kind: KindEnum, Context: ContextUser, Default: "content", Enum: []string{"content", "document"},
		Category: catClientStatement, Short: "Sets whether XML data in implicit parsing and serialization operations is to be considered as documents or content fragments."},

	// Timeouts. Each is an operator limit: zero disables it.
	{Name: "idle_in_transaction_session_timeout", Kind: KindInt, Unit: UnitMillisecond, Context: ContextUser,
		Flags: FlagLimit, Default: "0", Min: 0, Max: maxIntSetting,
		Category: catClientStatement, Short: "Sets the maximum allowed idle time between queries, when in a transaction."},
	{Name: "idle_session_timeout", Kind: KindInt, Unit: UnitMillisecond, Context: ContextUser,
		Flags: FlagLimit, Default: "0", Min: 0, Max: maxIntSetting,
		Category: catClientStatement, Short: "Sets the maximum allowed idle time between queries, when not in a transaction."},
	{Name: "lock_timeout", Kind: KindInt, Unit: UnitMillisecond, Context: ContextUser,
		Flags: FlagLimit, Default: "0", Min: 0, Max: maxIntSetting,
		Category: catClientStatement, Short: "Sets the maximum allowed duration of any wait for a lock."},
	{Name: "statement_timeout", Kind: KindInt, Unit: UnitMillisecond, Context: ContextUser,
		Flags: FlagLimit, Default: "0", Min: 0, Max: maxIntSetting,
		Category: catClientStatement, Short: "Sets the maximum allowed duration of any statement."},
	{Name: "transaction_timeout", Kind: KindInt, Unit: UnitMillisecond, Context: ContextUser,
		Flags: FlagLimit, Default: "0", Min: 0, Max: maxIntSetting,
		Category: catClientStatement, Short: "Sets the maximum allowed duration of any transaction within a session (not a prepared transaction)."},

	// Transaction size. Superuser context: a governed role cannot lift them.
	{Name: MaxTransactionWriteBytes, Kind: KindInt, Unit: UnitByte, Context: ContextSuperuser,
		Flags: FlagLimit, Default: "0", Min: 0, Max: maxInt64,
		Category: catResourceTxn, Short: "Sets the maximum staged key and value bytes one cluster transaction may write (0 is unlimited)."},
	{Name: MaxTransactionWriteKeys, Kind: KindInt, Context: ContextSuperuser,
		Flags: FlagLimit, Default: "0", Min: 0, Max: maxInt64,
		Category: catResourceTxn, Short: "Sets the maximum distinct keys one cluster transaction may write (0 is unlimited)."},

	// Rates, per role on each gateway: every session of the role draws on one
	// bucket. Superuser context for the same reason as the size limits.
	{Name: MaxStatementsPerSecond, Kind: KindInt, Context: ContextSuperuser,
		Flags: FlagLimit, Default: "0", Min: 0, Max: maxInt64,
		Category: catResourceRate, Short: "Sets the maximum statements per second all sessions of the role may start on this gateway (0 is unlimited)."},
	{Name: MaxBytesPerSecond, Kind: KindInt, Unit: UnitByte, Context: ContextSuperuser,
		Flags: FlagLimit, Default: "0", Min: 0, Max: maxInt64,
		Category: catResourceRate, Short: "Sets the maximum protocol bytes per second, sent and received, all sessions of the role may use on this gateway (0 is unlimited)."},

	// Disk. Superuser context, as in PostgreSQL.
	{Name: TempFileLimit, Kind: KindInt, Unit: UnitKilobyte, Context: ContextSuperuser,
		Flags: FlagLimit, Default: "-1", Min: -1, Max: maxInt64 / 1024,
		Category: catResourceDisk, Short: "Limits the total size of all temporary files used by each statement (-1 is unlimited)."},

	// Results. A streamed result is never limited; these bound a result the
	// server must materialize before sending it.
	{Name: MaxResultRows, Kind: KindInt, Context: ContextUser,
		Flags: FlagLimit, Default: "0", Min: 0, Max: maxIntSetting,
		Category: catResourceMem, Short: "Limits the rows of one materialized result (0 is unlimited)."},
	{Name: MaxResultBytes, Kind: KindInt, Unit: UnitByte, Context: ContextUser,
		Flags: FlagLimit, Default: "0", Min: 0, Max: maxInt64,
		Category: catResourceMem, Short: "Limits the bytes of one materialized result (0 is unlimited)."},

	// Memory.
	{Name: "work_mem", Kind: KindInt, Unit: UnitKilobyte, Context: ContextUser, Default: "64MB",
		Min: 64, Max: maxInt64 / 1024,
		Category: catResourceMem, Short: "Sets the maximum memory to be used for query workspaces before spilling."},

	// Preset facts.
	{Name: "integer_datetimes", Kind: KindBool, Context: ContextInternal, Default: "on",
		Category: catPreset, Short: "Shows whether datetimes are integer based."},
	{Name: "server_encoding", Kind: KindString, Context: ContextInternal, Default: "UTF8",
		Category: catPreset, Short: "Shows the server (database) character set encoding."},
	{Name: "server_version", Kind: KindString, Context: ContextInternal, Flags: FlagReport, Default: "16.0",
		Category: catPreset, Short: "Shows the server version."},
	{Name: "server_version_num", Kind: KindInt, Context: ContextInternal, Default: "160000", Min: 0, Max: maxIntSetting,
		Category: catPreset, Short: "Shows the server version as an integer."},

	// VibeDB.
	{Name: "vibedb.copy_chunk_rows", Kind: KindInt, Context: ContextUser, Default: "0", Min: 0, Max: 100000,
		Category: catVibeDB, Short: "Commits COPY FROM outside a transaction block in chunks of at most this many rows (0 commits it atomically)."},
	{Name: "vibedb.read_policy", Kind: KindEnum, Context: ContextUser, Default: "strong",
		Enum:     []string{"strong", "follower", "stale"},
		Category: catVibeDB, Short: "Sets which replica serves read-only statements outside a transaction block."},
	{Name: "vibedb.read_staleness", Kind: KindInt, Unit: UnitMillisecond, Context: ContextUser, Default: "3s",
		Min: 1, Max: maxIntSetting,
		Category: catVibeDB, Short: "Sets the staleness bound for vibedb.read_policy = stale."},
	{Name: "vibedb.typed_results", Kind: KindBool, Context: ContextUser, Default: "off",
		Category: catVibeDB, Short: "Sends native PostgreSQL column types for plain projections of declared tables."},

	// Extensions.
	{Name: "hnsw.ef_search", Kind: KindInt, Context: ContextUser, Default: "40", Min: 1, Max: 65536,
		Category: catExtension, Short: "Sets the HNSW search beam width."},
	{Name: "ivfflat.probes", Kind: KindInt, Context: ContextUser, Default: "1", Min: 1, Max: 65536,
		Category: catExtension, Short: "Sets the number of IVFFlat lists probed."},
	{Name: "pg_trgm.similarity_threshold", Kind: KindReal, Context: ContextUser, Default: "0.3", Min: 0, Max: 1,
		Category: catExtension, Short: "Sets the threshold used by the % operator."},
	{Name: "pg_trgm.word_similarity_threshold", Kind: KindReal, Context: ContextUser, Default: "0.6", Min: 0, Max: 1,
		Category: catExtension, Short: "Sets the threshold used by the <% and %> operators."},
}

func requireUTF8(v Value) error {
	switch v.Str {
	case "UTF8", "utf8", "UNICODE", "unicode", "UTF-8", "utf-8":
		return nil
	}
	return &Error{Code: SQLStateInvalidParameterValue,
		Message: "this server emits UTF-8 only, and cannot serve client_encoding " + v.Str}
}

func requireOn(v Value) error {
	if v.Int == 1 {
		return nil
	}
	return &Error{Code: SQLStateInvalidParameterValue,
		Message: "this server's lexer conforms to the standard; standard_conforming_strings cannot be turned off"}
}

// Names of the settings enforcement sites refer to by constant.
const (
	MaxTransactionWriteBytes = "vibedb.max_transaction_write_bytes"
	MaxTransactionWriteKeys  = "vibedb.max_transaction_write_keys"
	MaxStatementsPerSecond   = "vibedb.max_statements_per_second"
	MaxBytesPerSecond        = "vibedb.max_bytes_per_second"
	TempFileLimit            = "temp_file_limit"
	MaxResultRows            = "vibedb.max_result_rows"
	MaxResultBytes           = "vibedb.max_result_bytes"
)
