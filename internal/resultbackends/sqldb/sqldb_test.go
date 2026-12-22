package sqldb

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"io"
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

// typedConn is a stub driver connection whose queries return no rows and one column for each of the given types.
type typedConn struct {
	driver.Conn
	types typedRows
}

func (c typedConn) Connect(context.Context) (driver.Conn, error) { return c, nil }
func (c typedConn) Driver() driver.Driver                        { return nil }
func (c typedConn) Close() error                                 { return nil }
func (c typedConn) QueryContext(context.Context, string, []driver.NamedValue) (driver.Rows, error) {
	return c.types, nil
}

type typedRows []string

func (r typedRows) Columns() []string                       { return r }
func (r typedRows) Close() error                            { return nil }
func (r typedRows) Next([]driver.Value) error               { return io.EOF }
func (r typedRows) ColumnTypeDatabaseTypeName(i int) string { return r[i] }

func columnTypes(t *testing.T, types ...string) []*sql.ColumnType {
	t.Helper()
	db := sql.OpenDB(typedConn{types: types})
	defer db.Close()

	rows, err := db.Query("SELECT 1")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()

	colTypes, err := rows.ColumnTypes()
	if err != nil {
		t.Fatal(err)
	}
	return colTypes
}

// VARCHAR columns can be longer than any fixed length picked for the results table.
func TestVarcharColumnHasNoLengthLimit(t *testing.T) {
	colTypes := columnTypes(t, "VARCHAR")
	for _, dbType := range []string{dbTypePostgres, dbTypeMysql} {
		s := &SqlDB{opt: Opt{DBType: dbType}}
		got := s.createTableSchema([]string{"remarks"}, colTypes).createTable
		if want := s.quoteIdentifier("remarks") + " TEXT"; !strings.Contains(got, want) {
			t.Errorf("%s: got %q, want it to contain %q", dbType, got, want)
		}
	}
}

func TestUnsignedAndBoolColumns(t *testing.T) {
	colTypes := columnTypes(t, "UNSIGNED TINYINT", "UNSIGNED SMALLINT", "UNSIGNED MEDIUMINT", "UNSIGNED INT", "UNSIGNED BIGINT", "BOOL")
	for _, tc := range []struct{ db, want string }{
		{dbTypeMysql, "(`a` BIGINT,`b` BIGINT,`c` BIGINT,`d` BIGINT,`e` BIGINT UNSIGNED,`f` BOOLEAN)"},
		{dbTypePostgres, `("a" BIGINT,"b" BIGINT,"c" BIGINT,"d" BIGINT,"e" DECIMAL,"f" BOOLEAN)`},
	} {
		s := &SqlDB{opt: Opt{DBType: tc.db}}
		got := s.createTableSchema([]string{"a", "b", "c", "d", "e", "f"}, colTypes).createTable
		if !strings.Contains(got, tc.want) {
			t.Errorf("%s: got %s, want it to contain %s", tc.db, got, tc.want)
		}
	}
}
