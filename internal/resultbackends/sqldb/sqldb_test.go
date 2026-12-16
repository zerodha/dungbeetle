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

// typeConn is a stub driver connection whose queries return no rows and a single column of the given type.
type typeConn struct {
	driver.Conn
	typ string
}

func (c typeConn) Connect(context.Context) (driver.Conn, error) { return c, nil }
func (c typeConn) Driver() driver.Driver                        { return nil }
func (c typeConn) Close() error                                 { return nil }
func (c typeConn) QueryContext(context.Context, string, []driver.NamedValue) (driver.Rows, error) {
	return typeRows{typ: c.typ}, nil
}

type typeRows struct {
	driver.Rows
	typ string
}

func (typeRows) Columns() []string                       { return []string{"value"} }
func (typeRows) Close() error                            { return nil }
func (r typeRows) ColumnTypeDatabaseTypeName(int) string { return r.typ }

func TestColumnTypes(t *testing.T) {
	for _, tc := range []struct{ db, typ, want string }{
		// VARCHAR columns can be longer than any fixed length picked for the results table.
		{dbTypePostgres, "VARCHAR", "TEXT"},
		{dbTypeMysql, "VARCHAR", "TEXT"},
		// MySQL rounds a bare DECIMAL to a whole number.
		{dbTypePostgres, "FLOAT4", "DECIMAL"},
		{dbTypePostgres, "FLOAT8", "DECIMAL"},
		{dbTypePostgres, "FLOAT", "DECIMAL"},
		{dbTypePostgres, "DOUBLE", "DECIMAL"},
		{dbTypeMysql, "FLOAT4", "FLOAT"},
		{dbTypeMysql, "FLOAT8", "DOUBLE"},
		{dbTypeMysql, "FLOAT", "FLOAT"},
		{dbTypeMysql, "DOUBLE", "DOUBLE"},
	} {
		db := sql.OpenDB(typeConn{typ: tc.typ})
		rows, err := db.Query("SELECT value")
		if err != nil {
			t.Fatal(err)
		}
		colTypes, err := rows.ColumnTypes()
		if err != nil {
			t.Fatal(err)
		}
		rows.Close()
		db.Close()

		s := &SqlDB{opt: Opt{DBType: tc.db}}
		got := s.createTableSchema([]string{"value"}, colTypes).createTable
		if want := "(" + s.quoteIdentifier("value") + " " + tc.want + ")"; !strings.Contains(got, want) {
			t.Errorf("%s %s: got %q, want it to contain %q", tc.db, tc.typ, got, want)
		}
	}
}
