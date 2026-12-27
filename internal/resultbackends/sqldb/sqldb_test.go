package sqldb

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"strings"
	"testing"
)

func TestQuoteIdentifier(t *testing.T) {
	for _, tc := range []struct{ db, name, want string }{
		{dbTypePostgres, `results_a"; DROP TABLE x; --`, `"results_a""; DROP TABLE x; --"`},
		{dbTypeMysql, "results_a`; DROP TABLE x; --", "`results_a``; DROP TABLE x; --`"},
		{dbTypePostgres, "plain", `"plain"`},
		{dbTypeMysql, "plain", "`plain`"},
	} {
		s := &SqlDB{opt: Opt{DBType: tc.db}}
		if got := s.quoteIdentifier(tc.name); got != tc.want {
			t.Errorf("%s: got %q, want %q", tc.db, got, tc.want)
		}
		schema := s.createTableSchema([]string{"value%"}, []*sql.ColumnType{{}})
		for _, query := range []string{schema.dropTable, schema.createTable, schema.insertRow} {
			got := strings.Replace(query, "%s", s.quoteIdentifier(tc.name), 1)
			if !strings.Contains(got, tc.want) {
				t.Errorf("table not safely quoted: %s", got)
			}
			if strings.Contains(got, "%!") {
				t.Errorf("corrupted column name: %s", got)
			}
		}
	}
}

func TestRejectLongTableName(t *testing.T) {
	s, err := NewSQLBackend(nil, Opt{DBType: dbTypePostgres}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.NewResultSet(strings.Repeat("a", 56), "task", 0); err == nil {
		t.Fatal("accepted a table name PostgreSQL would truncate")
	}
}

// varcharConn is a stub driver connection whose queries return no rows and a single VARCHAR column.
type varcharConn struct{ driver.Conn }

func (c varcharConn) Connect(context.Context) (driver.Conn, error) { return c, nil }
func (c varcharConn) Driver() driver.Driver                        { return nil }
func (c varcharConn) Close() error                                 { return nil }
func (c varcharConn) QueryContext(context.Context, string, []driver.NamedValue) (driver.Rows, error) {
	return varcharRows{}, nil
}

type varcharRows struct{ driver.Rows }

func (varcharRows) Columns() []string                     { return []string{"remarks"} }
func (varcharRows) Close() error                          { return nil }
func (varcharRows) ColumnTypeDatabaseTypeName(int) string { return "VARCHAR" }

// VARCHAR columns can be longer than any fixed length picked for the results table.
func TestVarcharColumnHasNoLengthLimit(t *testing.T) {
	db := sql.OpenDB(varcharConn{})
	defer db.Close()

	rows, err := db.Query("SELECT remarks")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()

	colTypes, err := rows.ColumnTypes()
	if err != nil {
		t.Fatal(err)
	}

	for _, dbType := range []string{dbTypePostgres, dbTypeMysql} {
		s := &SqlDB{opt: Opt{DBType: dbType}}
		got := s.createTableSchema([]string{"remarks"}, colTypes).createTable
		if want := s.quoteIdentifier("remarks") + " TEXT"; !strings.Contains(got, want) {
			t.Errorf("%s: got %q, want it to contain %q", dbType, got, want)
		}
	}
}

// Two source databases can return different column orders for the same task.
// A result set must register its own columns rather than reuse another job's
// schema, including when both jobs are active at once.
func TestColTypesRegisteredPerResultSet(t *testing.T) {
	backend, err := NewSQLBackend(nil, Opt{DBType: dbTypePostgres}, nil)
	if err != nil {
		t.Fatal(err)
	}
	first := &SQLDBResultSet{backend: backend, taskName: "sales"}
	second := &SQLDBResultSet{backend: backend, taskName: "sales"}
	types := []*sql.ColumnType{{}, {}}
	if err := first.RegisterColTypes([]string{"credit", "debit"}, types); err != nil {
		t.Fatal(err)
	}
	if second.IsColTypesRegistered() {
		t.Fatal("second job reused first job's schema")
	}
	if err := second.RegisterColTypes([]string{"debit", "credit"}, types); err != nil {
		t.Fatal(err)
	}
	if !first.IsColTypesRegistered() || !second.IsColTypesRegistered() {
		t.Fatal("both jobs must retain their own registrations")
	}
	if err := first.RegisterColTypes([]string{"credit", "debit"}, types); err == nil {
		t.Fatal("accepted duplicate registration within one job")
	}
}
