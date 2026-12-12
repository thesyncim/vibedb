package ext

const pgSuperuserOID int64 = 10

// PGExtensionRow matches PostgreSQL's pg_catalog.pg_extension row shape so
// virtual catalog queries can project rows directly without translation.
type PGExtensionRow struct {
	OID            int64
	ExtName        string
	ExtOwner       int64
	ExtNamespace   int64
	ExtRelocatable bool
	ExtVersion     string
	ExtConfig      []string
	ExtCondition   []string
	SchemaName     string
}

// PGAvailableExtensionRow matches PostgreSQL's pg_catalog.pg_available_extensions
// view row shape.
type PGAvailableExtensionRow struct {
	Name             string
	DefaultVersion   string
	InstalledVersion string
	Installed        bool
	Comment          string
}

// PGExtensionRows returns deterministic rows for pg_catalog.pg_extension
// reflecting all extensions currently enabled in m.
func (m *Manager) PGExtensionRows() []PGExtensionRow {
	installed := m.Installed()
	rows := make([]PGExtensionRow, len(installed))
	for i, inst := range installed {
		schema := inst.Schema
		if schema == "" {
			schema = "public"
		}
		rows[i] = PGExtensionRow{
			OID:            inst.OID,
			ExtName:        inst.Name,
			ExtOwner:       pgSuperuserOID,
			ExtNamespace:   schemaNamespaceOID(schema),
			ExtRelocatable: inst.Relocatable,
			ExtVersion:     inst.Version,
			SchemaName:     schema,
		}
	}
	return rows
}

// PGAvailableExtensionRows returns deterministic rows for
// pg_catalog.pg_available_extensions reflecting all registered extensions and
// their installation status in m.
func (m *Manager) PGAvailableExtensionRows() []PGAvailableExtensionRow {
	avail := m.Available()
	rows := make([]PGAvailableExtensionRow, len(avail))
	for i, a := range avail {
		rows[i] = PGAvailableExtensionRow{
			Name:             a.Name,
			DefaultVersion:   a.DefaultVersion,
			InstalledVersion: a.InstalledVersion,
			Installed:        a.Installed,
			Comment:          a.Comment,
		}
	}
	return rows
}

// PGExtensionRows returns pg_catalog.pg_extension rows for m (nil-safe).
func PGExtensionRows(m *Manager) []PGExtensionRow {
	if m == nil {
		return nil
	}
	return m.PGExtensionRows()
}

// PGAvailableExtensionRows returns pg_catalog.pg_available_extensions rows for m.
// If m is nil, returns all DefaultRegistry extensions marked uninstalled.
func PGAvailableExtensionRows(m *Manager) []PGAvailableExtensionRow {
	if m == nil {
		registered := DefaultRegistry().List()
		rows := make([]PGAvailableExtensionRow, len(registered))
		for i, ext := range registered {
			rows[i] = PGAvailableExtensionRow{
				Name:           ext.Name,
				DefaultVersion: ext.Version,
				Comment:        ext.Comment,
			}
		}
		return rows
	}
	return m.PGAvailableExtensionRows()
}
