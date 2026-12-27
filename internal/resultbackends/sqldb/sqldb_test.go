package sqldb

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	_ "github.com/lib/pq"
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

// TestNewResultSetDoesNotHoldAConnection pins the sequencing that stalled jobs
// when the result pool is capped at max_active = 1: the result set must not
// occupy a pool connection before it has a row to write, otherwise WriteCols
// asks the same pool for a second connection and the writer waits forever.
// See zerodha/dungbeetle#96.
func TestNewResultSetDoesNotHoldAConnection(t *testing.T) {
	// sql.Open does not dial, so no server is needed to exercise the ordering.
	db, err := sql.Open("postgres", "postgres://user:pass@127.0.0.1:1/db?sslmode=disable")
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer db.Close()

	s := &SqlDB{
		db:              db,
		opt:             Opt{DBType: dbTypePostgres, ResultsTable: "results_%s"},
		resTableSchemas: make(map[string]insertSchema),
		logger:          slog.New(slog.NewTextHandler(io.Discard, nil)),
	}

	rs, err := s.NewResultSet("job1", "task1", time.Hour)
	if err != nil {
		t.Fatalf("new result set: %v", err)
	}
	defer rs.Close()

	w, ok := rs.(*SQLDBResultSet)
	if !ok {
		t.Fatalf("unexpected result set type %T", rs)
	}
	if w.tx != nil {
		t.Fatalf("NewResultSet opened a row transaction, so it holds a pool connection before any row is written")
	}

	// Flushing a result set that never received a row must be a no-op, not a
	// panic on a nil transaction.
	if err := w.Flush(); err != nil {
		t.Fatalf("flush without rows: %v", err)
	}
}
