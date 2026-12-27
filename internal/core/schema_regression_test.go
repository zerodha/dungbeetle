package core

import (
	"database/sql"
	"fmt"
	"io"
	"log/slog"
	"os"
	"testing"
	"time"

	_ "github.com/lib/pq"
	"github.com/zerodha/dungbeetle/v2/internal/resultbackends/sqldb"
)

// Run against an isolated PostgreSQL server with DUNG_TEST_POSTGRES set.
func TestResultSchemaFollowsEachSource(t *testing.T) {
	dsn := os.Getenv("DUNG_TEST_POSTGRES")
	if dsn == "" {
		t.Skip("set DUNG_TEST_POSTGRES to an isolated PostgreSQL database")
	}
	admin, err := sql.Open("postgres", dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = admin.Close() })
	prefix := fmt.Sprintf("dung_schema_%d", time.Now().UnixNano())
	sourceA, sourceB, resultSchema := prefix+"_a", prefix+"_b", prefix+"_result"
	exec := func(stmt string) {
		t.Helper()
		if _, err := admin.Exec(stmt); err != nil {
			t.Fatal(err)
		}
	}
	for _, name := range []string{sourceA, sourceB, resultSchema} {
		exec("CREATE SCHEMA " + name)
		t.Cleanup(func() {
			if _, err := admin.Exec("DROP SCHEMA " + name + " CASCADE"); err != nil {
				t.Error(err)
			}
		})
	}
	exec("CREATE TABLE " + sourceA + ".sales (credit BIGINT, debit BIGINT)")
	exec("CREATE TABLE " + sourceB + ".sales (debit BIGINT, credit BIGINT)")
	exec("INSERT INTO " + sourceA + ".sales(credit,debit) VALUES (600,100)")
	exec("INSERT INTO " + sourceB + ".sales(credit,debit) VALUES (700,200)")
	result, err := sql.Open("postgres", dsn+" search_path="+resultSchema)
	if err != nil {
		t.Fatal(err)
	}
	defer result.Close()

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	backend, err := sqldb.NewSQLBackend(result, sqldb.Opt{DBType: "postgres"}, logger)
	if err != nil {
		t.Fatal(err)
	}
	task := Task{Name: "sales", Raw: "SELECT * FROM sales", ResultBackends: ResultBackends{"result": backend}}
	co := &Core{lo: logger}
	for _, tc := range []struct {
		job, source   string
		credit, debit int64
	}{
		{"a", sourceA, 600, 100},
		{"control", sourceA, 600, 100},
		{"b", sourceB, 700, 200},
	} {
		t.Run(tc.job, func(t *testing.T) {
			db, err := sql.Open("postgres", dsn+" search_path="+tc.source)
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			rows, err := db.Query(task.Raw)
			if err != nil {
				t.Fatal(err)
			}
			defer rows.Close()
			count, err := co.writeResults(tc.job, task, 0, rows)
			if err != nil || count != 1 {
				t.Fatalf("writeResults count=%d err=%v", count, err)
			}
			var credit, debit int64
			err = result.QueryRow("SELECT credit, debit FROM results_"+tc.job).Scan(&credit, &debit)
			if err != nil {
				t.Fatal(err)
			}
			t.Logf("credit=%d debit=%d", credit, debit)
			if credit != tc.credit || debit != tc.debit {
				t.Errorf("got (%d,%d), want (%d,%d)", credit, debit, tc.credit, tc.debit)
			}
		})
	}
}
