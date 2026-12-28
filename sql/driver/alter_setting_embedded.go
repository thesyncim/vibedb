package driver

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/thesyncim/vibejson"

	"github.com/thesyncim/vibedb/internal/settings"
	sqlast "github.com/thesyncim/vibedb/sql"
)

// encodeSettingsCatalog renders the catalog's setting defaults. The catalog is
// small and written only by ALTER ... SET, so encoding/json is adequate; the
// type has no field that can fail to encode.
func encodeSettingsCatalog(c settings.Catalog) []byte {
	raw, err := json.Marshal(c)
	if err != nil {
		panic("vibedb: encode setting defaults: " + err.Error())
	}
	return raw
}

func decodeSettingsCatalog(c *vibejson.DecodeCursor, dst *settings.Catalog) error {
	raw, err := c.Raw()
	if err != nil {
		return err
	}
	var decoded settings.Catalog
	if err := json.Unmarshal(raw.Src, &decoded); err != nil {
		return fmt.Errorf("vibedb: SQL catalog settings: %w", err)
	}
	if err := decoded.Validate(); err != nil {
		return fmt.Errorf("vibedb: SQL catalog settings: %w", err)
	}
	*dst = decoded
	return nil
}

// settingsCatalogSizeBound bounds the encoded size of c without allocating.
func settingsCatalogSizeBound(c settings.Catalog) int {
	size := 64
	for _, e := range c.System {
		size += encodedJSONStringBytes(e.Name) + encodedJSONStringBytes(e.Value) + 32
	}
	for _, row := range c.DBRole {
		size += encodedJSONStringBytes(row.Database) + encodedJSONStringBytes(row.Role) + 64
		for _, e := range row.Config {
			size += encodedJSONStringBytes(e.Name) + encodedJSONStringBytes(e.Value) + 32
		}
	}
	return size
}

// execAlterSetting runs ALTER SYSTEM / DATABASE / ROLE ... SET or RESET
// against the embedded catalog. The embedded database has no database name of
// its own, so ALTER DATABASE and IN DATABASE are refused.
func (c *conn) execAlterSetting(ctx context.Context, st *sqlast.AlterSettingStmt) error {
	if st == nil {
		return errors.New("vibedb: internal ALTER ... SET statement is nil")
	}
	if c.db == nil {
		return &settings.Error{Code: "0A000",
			Message: st.Tag() + " needs a file catalog; an in-memory session has no catalog to persist it in"}
	}
	if err := lockContext(ctx, &c.db.mu); err != nil {
		return err
	}
	defer c.db.mu.Unlock()
	if c.db.closed {
		return ErrDatabaseClosed
	}
	active := c.activeRole
	isSuper := func(name string) bool {
		if name == "" {
			return true
		}
		meta := c.db.catalog.Roles.get(name)
		return meta != nil && meta.Superuser
	}
	auth := AlterSettingAuthority{
		Superuser: isSuper(active),
		CanAlterRole: func(role string) bool {
			if role == active || isSuper(active) {
				return true
			}
			meta := c.db.catalog.Roles.get(active)
			return meta != nil && meta.CreateRole && !isSuper(role)
		},
		RoleExists: func(role string) bool {
			_, ok := c.db.catalog.Roles.find(role)
			return ok
		},
		DatabaseExists: func(string) bool { return false },
	}
	prev := c.db.catalog.Settings.Clone()
	changed, err := ApplyAlterSettingCatalog(&c.db.catalog.Settings, st, auth)
	if err != nil || !changed {
		c.db.catalog.Settings = prev
		return err
	}
	published, err := c.db.persistCatalogLocked()
	if err != nil {
		if !published {
			c.db.catalog.Settings = prev
		} else {
			c.db.publishRBACSnapshotLocked()
		}
		return err
	}
	c.db.publishRBACSnapshotLocked()
	return nil
}

// applySettingDefaults gives a new connection the catalog's setting defaults.
// A default the connection cannot apply is skipped, as PostgreSQL skips an
// invalid stored default with a warning instead of refusing the connection.
func (c *conn) applySettingDefaults() {
	if c.db == nil {
		return
	}
	snap := c.db.rbac.Load()
	if snap == nil {
		return
	}
	for _, d := range snap.settingDefaults {
		_, _ = c.execSetConfig(&sqlast.SetConfigStmt{Name: d.Name, Value: d.Value})
	}
}
