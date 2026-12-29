package pgwire

import "github.com/thesyncim/vibekit/pgcopy"

type copyDirection = pgcopy.Direction

const (
	copyFromStdin = pgcopy.FromStdin
	copyToStdout  = pgcopy.ToStdout
)

type copyFormat = pgcopy.Format

const (
	copyFormatText   = pgcopy.FormatText
	copyFormatCSV    = pgcopy.FormatCSV
	copyFormatBinary = pgcopy.FormatBinary
)

type copyCommand struct {
	dir          copyDirection
	schema       string
	table        string
	columns      []string
	query        string
	format       copyFormat
	delimiter    byte
	quote        byte
	escape       byte
	nullStr      string
	header       bool
	forceNull    []string
	forceNotNull []string
	forceQuote   []string
}

func parseCopyCommand(src string) (*copyCommand, error) {
	cmd, err := pgcopy.ParseCommand(src)
	if err != nil {
		return nil, mapPGProtoError(err)
	}
	return &copyCommand{
		dir:          cmd.Dir,
		schema:       cmd.Schema,
		table:        cmd.Table,
		columns:      cmd.Columns,
		query:        cmd.Query,
		format:       cmd.Format,
		delimiter:    cmd.Delimiter,
		quote:        cmd.Quote,
		escape:       cmd.Escape,
		nullStr:      cmd.NullStr,
		header:       cmd.Header,
		forceNull:    cmd.ForceNull,
		forceNotNull: cmd.ForceNotNull,
		forceQuote:   cmd.ForceQuote,
	}, nil
}

func resolveCopyForceFlags(cols []string, names []string) ([]bool, error) {
	flags, err := pgcopy.ResolveForceFlags(cols, names)
	return flags, mapPGProtoError(err)
}
