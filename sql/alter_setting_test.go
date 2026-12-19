package sql

import "testing"

func TestParseAlterSetting(t *testing.T) {
	for _, tc := range []struct {
		src  string
		want AlterSettingStmt
	}{
		{"ALTER SYSTEM SET statement_timeout = '5s'", AlterSettingStmt{Scope: AlterSettingSystem, Name: "statement_timeout", Value: "5s"}},
		{"alter system set work_mem to 4096", AlterSettingStmt{Scope: AlterSettingSystem, Name: "work_mem", Value: "4096"}},
		{"ALTER SYSTEM RESET ALL", AlterSettingStmt{Scope: AlterSettingSystem, Reset: true, ResetAll: true}},
		{"ALTER SYSTEM SET lock_timeout TO DEFAULT", AlterSettingStmt{Scope: AlterSettingSystem, Name: "lock_timeout", Reset: true}},
		{"ALTER DATABASE app SET search_path = public", AlterSettingStmt{Scope: AlterSettingDatabase, Database: "app", Name: "search_path", Value: "public"}},
		{"ALTER DATABASE \"App\" RESET statement_timeout", AlterSettingStmt{Scope: AlterSettingDatabase, Database: "App", Name: "statement_timeout", Reset: true}},
		{"ALTER ROLE alice SET myapp.tenant = 'acme'", AlterSettingStmt{Scope: AlterSettingRole, Role: "alice", Name: "myapp.tenant", Value: "acme"}},
		{"ALTER ROLE alice IN DATABASE app SET statement_timeout = 1000", AlterSettingStmt{Scope: AlterSettingRole, Role: "alice", Database: "app", Name: "statement_timeout", Value: "1000"}},
		{"ALTER USER ALL SET idle_session_timeout = '1min'", AlterSettingStmt{Scope: AlterSettingRole, Name: "idle_session_timeout", Value: "1min"}},
		{"ALTER ROLE ALL IN DATABASE app RESET ALL", AlterSettingStmt{Scope: AlterSettingRole, Database: "app", Reset: true, ResetAll: true}},
		{"ALTER ROLE alice SET temp_file_limit = -1", AlterSettingStmt{Scope: AlterSettingRole, Role: "alice", Name: "temp_file_limit", Value: "-1"}},
	} {
		st, err := ParseStatement(tc.src)
		if err != nil {
			t.Fatalf("%s: %v", tc.src, err)
		}
		if st.Kind != KindAlterSetting || st.AlterSetting == nil {
			t.Fatalf("%s: kind %v", tc.src, st.Kind)
		}
		got := *st.AlterSetting
		got.Pos = 0
		if got != tc.want {
			t.Errorf("%s:\n got %+v\nwant %+v", tc.src, got, tc.want)
		}
	}
	// Role options still parse as ALTER ROLE.
	st, err := ParseStatement("ALTER ROLE alice WITH LOGIN CONNECTION LIMIT 3")
	if err != nil || st.Kind != KindAlterRole {
		t.Fatalf("role options: %v %v", st, err)
	}
	for _, bad := range []string{"ALTER SYSTEM SET", "ALTER DATABASE app OWNER TO bob", "ALTER ROLE alice SET x FROM CURRENT", "ALTER SYSTEM SET a = 1 extra"} {
		if _, err := ParseStatement(bad); err == nil {
			t.Errorf("%s: parsed", bad)
		}
	}
}
