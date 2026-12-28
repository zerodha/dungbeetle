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

// timeConn is a stub driver connection whose queries return no rows and a single date and time column.
type timeConn struct {
	driver.Conn
	typ   string
	scale int64
}

func (c timeConn) Connect(context.Context) (driver.Conn, error) { return c, nil }
func (c timeConn) Driver() driver.Driver                        { return nil }
func (c timeConn) Close() error                                 { return nil }
func (c timeConn) QueryContext(context.Context, string, []driver.NamedValue) (driver.Rows, error) {
	return timeRows{typ: c.typ, scale: c.scale}, nil
}

type timeRows struct {
	driver.Rows
	typ   string
	scale int64
}

func (timeRows) Columns() []string                       { return []string{"at"} }
func (timeRows) Close() error                            { return nil }
func (r timeRows) ColumnTypeDatabaseTypeName(int) string { return r.typ }
func (r timeRows) ColumnTypePrecisionScale(int) (int64, int64, bool) {
	return r.scale, r.scale, r.scale >= 0
}

// A MySQL results table must hold every value a source DATETIME or TIMESTAMP can have.
func TestDateTimeColumn(t *testing.T) {
	for _, tc := range []struct {
		db, typ string
		scale   int64 // -1 when the driver doesn't report it.
		want    string
	}{
		{dbTypeMysql, "DATETIME", 0, "(`at` DATETIME)"},
		{dbTypeMysql, "DATETIME", 6, "(`at` DATETIME(6))"},
		{dbTypeMysql, "TIMESTAMP", 0, "(`at` TIMESTAMP)"},
		{dbTypeMysql, "TIMESTAMP", 3, "(`at` TIMESTAMP(3))"},
		{dbTypeMysql, "TIMESTAMP", -1, "(`at` TIMESTAMP)"},
		{dbTypePostgres, "DATETIME", 6, `("at" TIMESTAMP)`},
		{dbTypePostgres, "TIMESTAMP", -1, `("at" TIMESTAMP)`},
	} {
		db := sql.OpenDB(timeConn{typ: tc.typ, scale: tc.scale})
		defer db.Close()

		rows, err := db.Query("SELECT at")
		if err != nil {
			t.Fatal(err)
		}
		defer rows.Close()

		colTypes, err := rows.ColumnTypes()
		if err != nil {
			t.Fatal(err)
		}

		s := &SqlDB{opt: Opt{DBType: tc.db}}
		if got := s.createTableSchema([]string{"at"}, colTypes).createTable; !strings.Contains(got, tc.want) {
			t.Errorf("%s, %s with scale %d: got %q, want it to contain %q", tc.db, tc.typ, tc.scale, got, tc.want)
		}
	}
}
