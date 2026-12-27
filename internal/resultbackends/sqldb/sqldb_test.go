package sqldb

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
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

// Refuse a second connection immediately instead of hanging the test on a
// saturated pool. database/sql can reuse the first connection after Commit.
type singleConn struct {
	driver.Conn
	opened    bool
	commits   int
	rollbacks int
}

func (c *singleConn) Connect(context.Context) (driver.Conn, error) {
	if c.opened {
		return nil, errors.New("result writer requested a second connection")
	}
	c.opened = true
	return c, nil
}
func (*singleConn) Driver() driver.Driver       { return nil }
func (*singleConn) Close() error                { return nil }
func (c *singleConn) Begin() (driver.Tx, error) { return c, nil }
func (c *singleConn) Commit() error             { c.commits++; return nil }
func (c *singleConn) Rollback() error           { c.rollbacks++; return nil }
func (*singleConn) ExecContext(context.Context, string, []driver.NamedValue) (driver.Result, error) {
	return driver.RowsAffected(1), nil
}

func TestResultWriterReusesConnection(t *testing.T) {
	conn := &singleConn{}
	db := sql.OpenDB(conn)
	defer db.Close()
	backend, err := NewSQLBackend(db, Opt{DBType: dbTypePostgres}, nil)
	if err != nil {
		t.Fatal(err)
	}
	cols := []string{"answer"}
	for _, job := range []string{"empty", "populated", "aborted"} {
		w, err := backend.NewResultSet(job, "sample", 0)
		if err != nil {
			t.Fatal(err)
		}
		if !w.IsColTypesRegistered() {
			if err := w.RegisterColTypes(cols, []*sql.ColumnType{{}}); err != nil {
				t.Fatal(err)
			}
		}
		if err := w.WriteCols(cols); err != nil {
			w.Close()
			t.Fatal(err)
		}
		if job != "empty" {
			if err := w.WriteRow([]any{"42"}); err != nil {
				w.Close()
				t.Fatal(err)
			}
		}
		if job != "aborted" {
			if err := w.Flush(); err != nil {
				t.Fatal(err)
			}
		}
		w.Close()
		if db.Stats().InUse != 0 {
			t.Fatalf("%s retained a connection", job)
		}
	}
	// Three table creations, two completed row transactions, one abandoned.
	if conn.commits != 5 || conn.rollbacks != 1 {
		t.Fatalf("got %d commits and %d rollbacks", conn.commits, conn.rollbacks)
	}
}
