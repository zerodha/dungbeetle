package core

import (
	"io"
	"log/slog"
	"testing"
	"time"

	membroker "github.com/kalbhor/tasqueue/v2/brokers/in-memory"
	memresults "github.com/kalbhor/tasqueue/v2/results/in-memory"
	"github.com/zerodha/dungbeetle/v2/models"
)

// newTestCore returns a Core wired to the in-memory broker and results backend,
// with a single task registered and the queue initialised, but no workers
// started. Jobs submitted to it stay queued, which is the state a job is in
// while it waits behind others on a busy worker.
func newTestCore(t *testing.T) *Core {
	t.Helper()

	co := New(Opt{
		DefaultQueue:  "default",
		DefaultJobTTL: time.Minute,
		Broker:        membroker.New(),
		Results:       memresults.New(),
	}, nil, nil, slog.New(slog.NewTextHandler(io.Discard, nil)))

	co.tasks["q"] = Task{
		Name:  "q",
		Queue: "default",
		Conc:  1,
		Raw:   "SELECT 1",
	}

	qs, err := co.initQueue()
	if err != nil {
		t.Fatalf("init queue: %v", err)
	}
	co.q = qs

	return co
}

// TestDuplicateJobIDWhileQueued submits a job ID twice while the first
// submission is still queued. The second submission must be refused: it would
// otherwise put a second message in the queue for the same job ID, and both
// runs would share one state key and one result set.
func TestDuplicateJobIDWhileQueued(t *testing.T) {
	co := newTestCore(t)

	if _, err := co.NewJob(models.JobReq{TaskName: "q", JobID: "dup"}, "q"); err != nil {
		t.Fatalf("first submission of job 'dup': %v", err)
	}

	if _, err := co.NewJob(models.JobReq{TaskName: "q", JobID: "dup"}, "q"); err == nil {
		t.Errorf("second submission of job 'dup' was accepted while the first is still queued")
	}

	pending, err := co.GetPendingJobs("default")
	if err != nil {
		t.Fatalf("get pending jobs: %v", err)
	}

	if len(pending) != 1 {
		t.Errorf("got %d queued messages for job 'dup', want 1", len(pending))
	}
}
