package core

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"io"
	"log/slog"
	"sync/atomic"
	"testing"
	"time"

	broker "github.com/kalbhor/tasqueue/v2/brokers/in-memory"
	results "github.com/kalbhor/tasqueue/v2/results/in-memory"
	"github.com/stretchr/testify/require"
	"github.com/zerodha/dungbeetle/v2/internal/dbpool"
	"github.com/zerodha/dungbeetle/v2/models"
)

// fakeDB is an SQL source that counts the queries it gets.
type fakeDB struct {
	queries atomic.Int32
	query   func(ctx context.Context) (driver.Rows, error)
}

func (f *fakeDB) Connect(context.Context) (driver.Conn, error) { return fakeConn{f}, nil }
func (f *fakeDB) Driver() driver.Driver                        { return nil }

type fakeConn struct{ db *fakeDB }

func (fakeConn) Prepare(string) (driver.Stmt, error) { return nil, errors.New("not supported") }
func (fakeConn) Begin() (driver.Tx, error)           { return nil, errors.New("not supported") }
func (fakeConn) Close() error                        { return nil }

func (c fakeConn) QueryContext(ctx context.Context, _ string, _ []driver.NamedValue) (driver.Rows, error) {
	c.db.queries.Add(1)
	return c.db.query(ctx)
}

// slowRows blocks on the first row until the query is canceled.
type slowRows struct{ ctx context.Context }

func (slowRows) Columns() []string { return []string{"id"} }
func (slowRows) Close() error      { return nil }
func (r slowRows) Next([]driver.Value) error {
	<-r.ctx.Done()
	return r.ctx.Err()
}

// nopBackend is a result backend that discards everything.
type nopBackend struct{}

func (nopBackend) NewResultSet(string, string, time.Duration) (models.ResultSet, error) {
	return nopBackend{}, nil
}
func (nopBackend) RegisterColTypes([]string, []*sql.ColumnType) error { return nil }
func (nopBackend) IsColTypesRegistered() bool                         { return true }
func (nopBackend) WriteCols([]string) error                           { return nil }
func (nopBackend) WriteRow([]interface{}) error                       { return nil }
func (nopBackend) Flush() error                                       { return nil }
func (nopBackend) Close() error                                       { return nil }

// runTestJob starts a worker and queues a job with the given number of retries.
func runTestJob(t *testing.T, db *fakeDB, retries int) *Core {
	t.Helper()

	src := sql.OpenDB(db)
	t.Cleanup(func() { src.Close() })

	co := New(Opt{Broker: broker.New(), Results: results.New()}, nil, nil, slog.New(slog.NewTextHandler(io.Discard, nil)))
	co.tasks["test"] = Task{
		Name:           "test",
		Queue:          "test",
		Conc:           1,
		Raw:            "SELECT",
		DBs:            dbpool.Pool{"src": src},
		ResultBackends: ResultBackends{"res": nopBackend{}},
	}

	q, err := co.initQueue()
	require.NoError(t, err)
	co.q = q

	// Queue the job before starting the worker. The in-memory broker can lose
	// the first job if a queue's producer and consumer start at the same time.
	_, err = co.NewJob(models.JobReq{JobID: "job", Retries: retries}, "test")
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go q.Start(ctx)

	return co
}

func waitForFailure(t *testing.T, co *Core) models.JobStatusResp {
	t.Helper()

	var st models.JobStatusResp
	require.Eventually(t, func() bool {
		var err error
		st, err = co.GetJobStatus("job")
		return err == nil && st.State == StatusFailure
	}, 10*time.Second, 10*time.Millisecond)

	return st
}

// A canceled job must not run its query again, even if it has retries left.
func TestCanceledJobIsNotRetried(t *testing.T) {
	tests := map[string]func(ctx context.Context) (driver.Rows, error){
		"during query": func(ctx context.Context) (driver.Rows, error) {
			<-ctx.Done()
			return nil, errors.New("canceling statement due to user request")
		},
		"while reading rows": func(ctx context.Context) (driver.Rows, error) {
			return slowRows{ctx}, nil
		},
	}

	for name, query := range tests {
		t.Run(name, func(t *testing.T) {
			db := &fakeDB{query: query}
			co := runTestJob(t, db, 3)
			require.Eventually(t, func() bool { return db.queries.Load() == 1 }, 10*time.Second, 10*time.Millisecond)

			// Cancel the running query like CancelJob() does, but keep the job's
			// state so that the test can wait for all the attempts to finish.
			co.mu.RLock()
			cancel := co.jobCtx["job"]
			co.mu.RUnlock()
			cancel()

			st := waitForFailure(t, co)
			require.Equal(t, errJobCanceled.Error(), st.Error)
			require.EqualValues(t, 1, db.queries.Load())

			canceled := co.metrics.GetOrCreateCounter(metricName(metricJobAttempts, "task_name", "test", "outcome", "canceled"))
			require.EqualValues(t, 1, canceled.Get())
		})
	}
}

// Failures that aren't cancellations are still retried.
func TestFailedJobIsRetried(t *testing.T) {
	db := &fakeDB{query: func(context.Context) (driver.Rows, error) {
		return nil, errors.New("query failed")
	}}
	co := runTestJob(t, db, 3)

	waitForFailure(t, co)
	require.EqualValues(t, 4, db.queries.Load())
}
