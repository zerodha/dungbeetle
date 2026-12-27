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

// alignmentConn is a stub driver connection whose query returns columns of
// mixed types, for the column-ordering tests.
type alignmentConn struct{ driver.Conn }

func (c alignmentConn) Connect(context.Context) (driver.Conn, error) { return c, nil }
func (c alignmentConn) Driver() driver.Driver                        { return nil }
func (c alignmentConn) Close() error                                 { return nil }
func (c alignmentConn) QueryContext(context.Context, string, []driver.NamedValue) (driver.Rows, error) {
	return alignmentRows{}, nil
}

var (
	alignmentCols  = []string{"note", "created_at", "count", "active", "payload"}
	alignmentTypes = []string{"VARCHAR", "TIMESTAMP", "INT8", "BOOLEAN", "JSONB"}
)

type alignmentRows struct{ driver.Rows }

func (alignmentRows) Columns() []string                       { return alignmentCols }
func (alignmentRows) Close() error                            { return nil }
func (alignmentRows) ColumnTypeDatabaseTypeName(i int) string { return alignmentTypes[i] }

func alignmentColumnTypes(t *testing.T) []*sql.ColumnType {
	t.Helper()

	db := sql.OpenDB(alignmentConn{})
	t.Cleanup(func() { db.Close() })

	rows, err := db.Query("SELECT note, created_at, count, active, payload")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { rows.Close() })

	colTypes, err := rows.ColumnTypes()
	if err != nil {
		t.Fatal(err)
	}

	return colTypes
}

// assertColumnOrder fails unless every column in want appears in table, in the
// given order.
func assertColumnOrder(t *testing.T, table string, want []string) {
	t.Helper()

	prev := -1
	for _, col := range want {
		idx := strings.Index(table, col)
		if idx < 0 {
			t.Fatalf("%q missing from %q", col, table)
		}
		if idx < prev {
			t.Fatalf("%q is out of order in %q", col, table)
		}
		prev = idx
	}
}

// Postgres pads a row so every column starts on its alignment boundary, so the
// result table puts the wide fixed-width columns first and the variable-length
// ones last (#64).
func TestPostgresCreateTableOrdersColumnsByAlignment(t *testing.T) {
	s := &SqlDB{opt: Opt{DBType: dbTypePostgres}}
	schema := s.createTableSchema(alignmentCols, alignmentColumnTypes(t))

	// Columns of the same width keep the query's order, so the two 8-byte
	// columns stay as they were.
	assertColumnOrder(t, schema.createTable, []string{
		`"created_at" TIMESTAMP`,
		`"count" BIGINT`,
		`"active" BOOLEAN`,
		`"note" TEXT`,
		`"payload" JSONB`,
	})

	// The INSERT names its columns, so it keeps the query's order.
	if want := `("note","created_at","count","active","payload")`; !strings.Contains(schema.insertRow, want) {
		t.Errorf("insert lost the query order: %s", schema.insertRow)
	}
}

// MySQL's row formats don't gain from column ordering, so its result tables
// keep the query's order (#64).
func TestMysqlCreateTableKeepsColumnOrder(t *testing.T) {
	s := &SqlDB{opt: Opt{DBType: dbTypeMysql}}
	schema := s.createTableSchema(alignmentCols, alignmentColumnTypes(t))

	assertColumnOrder(t, schema.createTable, []string{
		"`note` TEXT",
		"`created_at` TIMESTAMP",
		"`count` BIGINT",
		"`active` BOOLEAN",
		"`payload` JSON",
	})
}
