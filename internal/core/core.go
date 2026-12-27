package core

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"regexp"
	"strconv"
	"sync"
	"time"

	"github.com/VictoriaMetrics/metrics"
	uuid "github.com/gofrs/uuid/v5"
	"github.com/kalbhor/tasqueue/v2"
	"github.com/vmihailenco/msgpack"
	"github.com/zerodha/dungbeetle/v2/internal/dbpool"
	"github.com/zerodha/dungbeetle/v2/models"
)

var reJobID = regexp.MustCompile(`^[a-zA-Z0-9_:-]+$`)

// Opt represents core options.
type Opt struct {
	DefaultQueue            string
	DefaultGroupConcurrency int
	DefaultJobTTL           time.Duration

	// DSNs for connecting to the broker backend and the broker state backend.
	Broker  tasqueue.Broker
	Results tasqueue.Results
}

type Core struct {
	opt Opt

	// Named SQL query tasks.
	tasks Tasks

	// Pool of source data DBs.
	srcDBs dbpool.Pool

	// Named map of one or more result backend DBs.
	resultBackends ResultBackends

	// Distributed queue system.
	q *tasqueue.Server

	// Job states for cancellation.
	jobCtx map[string]context.CancelFunc
	mu     sync.RWMutex

	// Prometheus/VictoriaMetrics metrics.
	metrics *metrics.Set

	lo *slog.Logger
}

// New returns a new instance of Core.
func New(o Opt, srcDBs dbpool.Pool, res ResultBackends, lo *slog.Logger) *Core {
	return &Core{
		opt:            o,
		tasks:          make(Tasks),
		srcDBs:         srcDBs,
		resultBackends: res,
		jobCtx:         make(map[string]context.CancelFunc),
		mu:             sync.RWMutex{},
		metrics:        metrics.NewSet(),
		lo:             lo,
	}
}

// Metrics returns the core's Prometheus/VictoriaMetrics metrics set.
func (co *Core) Metrics() *metrics.Set {
	return co.metrics
}

// Start is a blocking function that spawns the queue workers and starts processing jobs.
// This should be invoked last after all other initializations are done.
func (co *Core) Start(ctx context.Context, workerName string, concurrency int) error {
	// Initialize the distributed queue system.
	qs, err := co.initQueue()
	if err != nil {
		return err
	}
	co.q = qs
	qs.Start(ctx)

	return nil
}

// GetTasks returns the registered tasks map.
func (co *Core) GetTasks() Tasks {
	return co.tasks
}

// NewJob creates a new job out of a given task and registers it.
func (co *Core) NewJob(j models.JobReq, taskName string) (models.JobResp, error) {
	sig, err := co.makeJob(j, taskName)
	if err != nil {
		return models.JobResp{}, err
	}

	// Create the job.
	uuid, err := co.q.Enqueue(context.Background(), sig)
	if err != nil {
		return models.JobResp{}, err
	}
	co.metrics.GetOrCreateCounter(metricName(metricJobsEnqueued, "task_name", taskName)).Inc()

	return models.JobResp{
		JobID:    uuid,
		TaskName: sig.Task,
		Queue:    sig.Opts.Queue,
		Retries:  int(sig.Opts.MaxRetries),
		ETA:      &sig.Opts.ETA,
	}, nil
}

func (co *Core) NewJobGroup(req models.GroupReq) (models.GroupResp, error) {
	// Create job signatures for all the jobs in the group.
	sigs := make([]tasqueue.Job, 0, len(req.Jobs))
	for _, j := range req.Jobs {
		sig, err := co.makeJob(j, j.TaskName)
		if err != nil {
			return models.GroupResp{}, err
		}

		sigs = append(sigs, sig)
	}

	// Create the group and queue it.
	g, err := tasqueue.NewGroup(sigs, tasqueue.GroupOpts{
		ID: req.GroupID,
	})
	if err != nil {
		return models.GroupResp{}, err
	}

	gID, err := co.q.EnqueueGroup(context.Background(), g)
	if err != nil {
		return models.GroupResp{}, err
	}

	jobs := make([]models.JobResp, len(sigs))
	for i, r := range sigs {
		co.metrics.GetOrCreateCounter(metricName(metricJobsEnqueued, "task_name", r.Task)).Inc()

		jobs[i] = models.JobResp{
			JobID:    r.Opts.ID,
			TaskName: r.Task,
			Queue:    r.Opts.Queue,
			Retries:  int(r.Opts.MaxRetries),
			ETA:      &r.Opts.ETA,
		}
	}

	return models.GroupResp{
		GroupID: gID,
		Jobs:    jobs,
	}, nil
}

// GetPendingJobs returns jobs pending execution.
func (co *Core) GetPendingJobs(queue string) ([]tasqueue.JobMessage, error) {
	out, err := co.q.GetPending(context.Background(), queue)
	if err != nil {
		co.lo.Error("error fetching pending tasks", "error", err)
		return nil, err
	}
	jLen := len(out)
	for i := 0; i < jLen/2; i++ {
		out[i], out[jLen-i-1] = out[jLen-i-1], out[i]
	}

	return out, nil
}

// GetJobStatus returns the status of a job.
func (co *Core) GetJobStatus(jobID string) (models.JobStatusResp, error) {
	ctx := context.Background()
	out, err := co.q.GetJob(ctx, jobID)
	if err == tasqueue.ErrNotFound {
		return models.JobStatusResp{}, fmt.Errorf("job not found")
	} else if err != nil {
		co.lo.Error("error fetching job status", "error", err)
		return models.JobStatusResp{}, err
	}

	// Try fetching the job's result and ignore in case
	// the result is not found (job could be processing)
	res, err := co.q.GetResult(ctx, jobID)
	if err != nil && !errors.Is(err, tasqueue.ErrNotFound) {
		co.lo.Error("error fetching job results", "error", err)
		return models.JobStatusResp{}, err
	}

	var rowCount int
	if string(res) != "" {
		rowCount, err = strconv.Atoi(string(res))
		if err != nil {
			co.lo.Error("error converting row count to int", "error", err)
			return models.JobStatusResp{}, err
		}
	}

	state, err := getState(out.Status)
	if err != nil {
		co.lo.Error("error fetching job status mapping", "error", err)
		return models.JobStatusResp{}, err
	}

	return models.JobStatusResp{
		JobID: out.ID,
		State: state,
		Error: out.PrevErr,
		Count: rowCount,
	}, nil
}

// GetJobGroupStatus returns the status of a job group including statuses of individual jobs in it.
func (co *Core) GetJobGroupStatus(groupID string) (models.GroupStatusResp, error) {
	ctx := context.Background()

	groupMsg, err := co.q.GetGroup(ctx, groupID)
	if err == tasqueue.ErrNotFound {
		return models.GroupStatusResp{}, fmt.Errorf("group not found")
	} else if err != nil {
		co.lo.Error("error fetching group status", "error", err)
		return models.GroupStatusResp{}, err
	}

	var jobs []models.JobStatusResp
	for uuid := range groupMsg.JobStatus {
		jobResp, err := co.GetJobStatus(uuid)
		if err != nil {
			co.lo.Error("error fetching group job status", "error", err)
			return models.GroupStatusResp{}, err
		}

		jobs = append(jobs, jobResp)

	}

	state, err := getState(groupMsg.Status)
	if err != nil {
		co.lo.Error("error fetching group status mapping", "error", err)
		return models.GroupStatusResp{}, err
	}

	return models.GroupStatusResp{
		GroupID: groupID,
		State:   state,
		Jobs:    jobs,
	}, nil
}

// CancelJob cancels a given pending/processing job.
func (co *Core) CancelJob(jobID string, purge bool) error {
	s, err := co.GetJobStatus(jobID)
	if err != nil {
		co.lo.Error("error fetching job", "error", err)
		return errors.New("error fetching job")
	}

	// If the job is already complete, no go.
	if !purge && (s.State == "SUCCESS" || s.State == "FAILURE") {
		return errors.New("can't cancel completed job")
	}

	// Stop the job if it's running.
	co.mu.RLock()
	cancel, ok := co.jobCtx[jobID]
	co.mu.RUnlock()
	if ok {
		cancel()
	}

	// Delete the job.
	if err := co.q.DeleteJob(context.Background(), jobID); err != nil {
		co.lo.Error("error deleting job", "error", err)
		return fmt.Errorf("error deleting job: %v", err)
	}

	return nil
}

// CancelJobGroup cancels a pending group job by individually cancelling all pending jobs in it.
func (co *Core) CancelJobGroup(groupID string, purge bool) error {
	// Get state of group.
	res, err := co.GetJobGroupStatus(groupID)
	if err != nil {
		co.lo.Error("error fetching group status", "error", err)
		return errors.New("error fetching group status")
	}

	// If purge is set to false, delete job only if isn't completed yet.
	if !purge {
		// Get state of group ID to check if it has been completed or not.
		s, err := co.q.GetGroup(context.Background(), groupID)
		if err == tasqueue.ErrNotFound {
			return fmt.Errorf("group not found")
		} else if err != nil {
			co.lo.Error("error fetching group status", "error", err)
			return err
		}

		// If the job is already complete, no go.
		if s.Status == tasqueue.StatusDone || s.Status == tasqueue.StatusFailed {
			return errors.New("can't delete group as it's already complete")
		}
	}

	// Loop through every job of the group and purge them.
	for _, j := range res.Jobs {
		if err != nil {
			co.lo.Error("error fetching job", "error", err)
			return errors.New("error fetching job from group")
		}

		// Stop the job if it's running.
		co.mu.RLock()
		cancel, ok := co.jobCtx[j.JobID]
		co.mu.RUnlock()
		if ok {
			cancel()
		}

		// Delete the job.
		if err := co.q.DeleteJob(context.Background(), j.JobID); err != nil {
			co.lo.Error("error deleting job", "error", err)
			return fmt.Errorf("error deleting job: %v", err)
		}
	}

	return nil
}

// makeJob creates and returns a tasqueue job (tasqueue.Job{}) from the given job params.
func (co *Core) makeJob(j models.JobReq, taskName string) (tasqueue.Job, error) {
	if j.JobID != "" && !reJobID.MatchString(j.JobID) {
		return tasqueue.Job{}, errors.New("invalid characters in the `job_id`")
	}

	task, ok := co.tasks[taskName]
	if !ok {
		return tasqueue.Job{}, fmt.Errorf("unrecognized task: %s", taskName)
	}

	if j.JobID != "" {
		// Check if a job with the same ID is already running.
		msg, err := co.q.GetJob(context.Background(), j.JobID)
		if err != nil && !errors.Is(err, tasqueue.ErrNotFound) {
			return tasqueue.Job{}, fmt.Errorf("error fetching job status (id='%s')", j.JobID)
		}

		if msg.Status == tasqueue.StatusProcessing || msg.Status == tasqueue.StatusRetrying {
			return tasqueue.Job{}, fmt.Errorf("job '%s' is already running", j.JobID)
		}
	} else {
		// Generate an ID when none is provided.
		uid, err := uuid.NewV4()
		if err != nil {
			return tasqueue.Job{}, fmt.Errorf("error generating uuid: %v", err)
		}

		j.JobID = fmt.Sprintf("job_%v", uid)
	}

	ttl := co.opt.DefaultJobTTL
	if j.TTL > 0 {
		ttl = time.Duration(j.TTL) * time.Second
	}

	var eta time.Time
	if j.ETA != "" {
		e, err := time.Parse("2006-01-02 15:04:05", j.ETA)
		if err != nil {
			return tasqueue.Job{}, fmt.Errorf("error parsing ETA: %v", err)
		}

		eta = e
	}

	// If there's no queue in the request, use the one attached to the task,
	// if there's any (Machinery will use the default queue otherwise).
	if j.Queue == "" {
		j.Queue = task.Queue
	}

	var args = make([]interface{}, len(j.Args))
	for i := range j.Args {
		args[i] = j.Args[i]
	}

	readyAt := time.Now()
	if eta.After(readyAt) {
		readyAt = eta
	}

	b, err := msgpack.Marshal(taskMeta{
		Args:    args,
		DB:      j.DB,
		TTL:     int(ttl),
		ReadyAt: readyAt,
	})
	if err != nil {
		return tasqueue.Job{}, err
	}

	return tasqueue.NewJob(taskName, b, tasqueue.JobOpts{
		ID:         j.JobID,
		Queue:      j.Queue,
		MaxRetries: uint32(j.Retries),
		ETA:        eta,
	})
}

type taskMeta struct {
	Args []interface{} `json:"args"`
	DB   string        `json:"db"`
	TTL  int           `json:"ttl"`

	// ReadyAt is when the job became runnable (enqueue time or ETA). Zero for jobs enqueued by older versions.
	ReadyAt time.Time `json:"ready_at"`
}

// initQueue creates and returns a distributed queue system (Tasqueue) and registers
// Tasks (SQL queries) to be executed. The queue system uses a broker (eg: Kafka) and stores
// job states in a state store (eg: Redis)
func (co *Core) initQueue() (*tasqueue.Server, error) {
	var err error
	// TODO: set log level
	qs, err := tasqueue.NewServer(tasqueue.ServerOpts{
		Broker:  co.opt.Broker,
		Results: co.opt.Results,
		Logger:  co.lo.Handler(),
	})
	if err != nil {
		return nil, err
	}

	// Register every SQL ready tasks in the queue system as a job function.
	for name := range co.tasks {
		query := co.tasks[name]
		co.registerQueueMetrics(query.Queue, query.Conc)

		var (
			running   = co.metrics.GetOrCreateGauge(metricName(metricJobsRunning, "task_name", name), nil)
			succeeded = co.metrics.GetOrCreateCounter(metricName(metricJobAttempts, "task_name", name, "outcome", "success"))
			errored   = co.metrics.GetOrCreateCounter(metricName(metricJobAttempts, "task_name", name, "outcome", "error"))
			canceled  = co.metrics.GetOrCreateCounter(metricName(metricJobAttempts, "task_name", name, "outcome", "canceled"))
			execTime  = co.metrics.GetOrCreatePrometheusHistogramExt(metricName(metricJobExecDuration, "task_name", name), durationBuckets)
		)

		err := qs.RegisterTask(string(name), func(b []byte, jctx tasqueue.JobCtx) (err error) {
			// tasqueue retries every failed attempt, including canceled ones.
			// If the last attempt was canceled, don't run the query again.
			if jctx.Meta.PrevErr == errJobCanceled.Error() {
				return errJobCanceled
			}

			running.Inc()
			defer func() {
				running.Dec()
				switch {
				case err == nil:
					succeeded.Inc()
				// A deleted job's state is gone from the store, so GetJob returns ErrNotFound.
				case errors.Is(err, errJobCanceled), errors.Is(err, tasqueue.ErrNotFound):
					canceled.Inc()
				default:
					errored.Inc()
				}
			}()

			if _, err = qs.GetJob(context.Background(), jctx.Meta.ID); err != nil {
				return err
			}

			var args taskMeta
			if err = msgpack.Unmarshal(b, &args); err != nil {
				return fmt.Errorf("could not unmarshal args : %w", err)
			}

			// Retries are re-enqueued right after a failed attempt, so only the first attempt measures queue wait.
			if jctx.Meta.Retried == 0 && !args.ReadyAt.IsZero() {
				wait := max(time.Since(args.ReadyAt), 0)
				co.metrics.GetOrCreatePrometheusHistogramExt(
					metricName(metricJobQueueWait, "task_name", name, "queue", jctx.Meta.Queue),
					durationBuckets,
				).Update(wait.Seconds())
			}

			var count int64
			start := time.Now()
			count, err = co.execJob(jctx.Meta.ID, name, args.DB, time.Duration(args.TTL)*time.Second, args.Args, query)
			execTime.UpdateDuration(start)
			if errors.Is(err, errJobCanceled) {
				// Return this as-is. The check on PrevErr above relies on it.
				return errJobCanceled
			}
			if err != nil {
				return fmt.Errorf("could not execute job : %w", err)
			}

			return jctx.Save([]byte(strconv.Itoa(int(count))))
		}, tasqueue.TaskOpts{
			Concurrency: uint32(query.Conc),
			Queue:       query.Queue,
		})
		if err != nil {
			return nil, err
		}
	}

	return qs, nil
}

// errJobCanceled is returned when a job is deleted or canceled before or during execution.
var errJobCanceled = errors.New("the job was canceled")

// execJob executes an SQL statement job and inserts the results into the result backend.
func (co *Core) execJob(jobID, taskName, dbName string, ttl time.Duration, args []interface{}, task Task) (int64, error) {
	// If the job's deleted, stop.
	if _, err := co.q.GetJob(context.Background(), jobID); errors.Is(err, tasqueue.ErrNotFound) {
		return 0, errJobCanceled
	} else if err != nil {
		return 0, fmt.Errorf("error fetching job: %w", err)
	}

	// Execute the query.
	ctx, cancel := context.WithCancel(context.Background())
	defer func() {
		cancel()

		co.mu.Lock()
		delete(co.jobCtx, jobID)
		co.mu.Unlock()
	}()

	co.mu.Lock()
	co.jobCtx[jobID] = cancel
	co.mu.Unlock()

	var (
		db  *sql.DB
		err error
	)
	if dbName != "" {
		db, err = task.DBs.Get(dbName)
		if err != nil {
			return 0, fmt.Errorf("task execution failed: %s: %v", task.Name, err)
		}
	} else {
		_, db = task.DBs.GetRandom()
	}
	if db == nil {
		return 0, fmt.Errorf("task execution failed: %s: no source DBs available", task.Name)
	}

	rows, err := db.QueryContext(ctx, task.Raw, args...)
	if err != nil {
		// Drivers report cancellation differently (eg: pq returns its own error), so check the context instead.
		if ctx.Err() != nil {
			return 0, errJobCanceled
		}

		return 0, fmt.Errorf("task execution failed: %s: %v", task.Name, err)
	}
	defer rows.Close()

	// Write the results to the results backend.
	n, err := co.writeResults(jobID, task, ttl, rows)
	if err != nil && ctx.Err() != nil {
		// Canceled while the rows were being read.
		return n, errJobCanceled
	}

	return n, err
}

// writeResults writes results from an SQL query to a result backend.
func (co *Core) writeResults(jobID string, task Task, ttl time.Duration, rows *sql.Rows) (int64, error) {
	var numRows int64

	// Get the results backend.
	name, backend := task.ResultBackends.GetRandom()
	co.lo.Info("sending results form", "job_id", jobID, "name", name)
	w, err := backend.NewResultSet(jobID, task.Name, ttl)
	if err != nil {
		return numRows, fmt.Errorf("error writing columns to result backend: %v", err)
	}
	defer w.Close()

	// Get the columns in the results.
	cols, err := rows.Columns()
	if err != nil {
		return numRows, err
	}
	numCols := len(cols)

	// If the column types for this particular taskName
	// have not been registered, do it.
	if !w.IsColTypesRegistered() {
		colTypes, err := rows.ColumnTypes()
		if err != nil {
			return numRows, err
		}

		w.RegisterColTypes(cols, colTypes)
	}

	// Write the results columns / headers.
	if err := w.WriteCols(cols); err != nil {
		return numRows, fmt.Errorf("error writing columns to result backend: %v", err)
	}

	// Gymnastics to read arbitrary types from the row.
	var (
		resCols     = make([]interface{}, numCols)
		resPointers = make([]interface{}, numCols)
	)
	for i := 0; i < numCols; i++ {
		resPointers[i] = &resCols[i]
	}

	// Scan each row and write to the results backend.
	for rows.Next() {
		if err := rows.Scan(resPointers...); err != nil {
			return numRows, err
		}
		if err := w.WriteRow(resCols); err != nil {
			return numRows, fmt.Errorf("error writing row to result backend: %v", err)
		}

		numRows++
	}

	if err := rows.Err(); err != nil {
		return numRows, fmt.Errorf("error reading source rows: %w", err)
	}

	if err := w.Flush(); err != nil {
		return numRows, fmt.Errorf("error flushing results to result backend: %v", err)
	}

	return numRows, nil
}

const (
	StatusPending = "PENDING"
	StatusStarted = "STARTED"
	StatusFailure = "FAILURE"
	StatusSuccess = "SUCCESS"
	StatusRetry   = "RETRY"
)

// getState helps keep compatibility between different status conventions
// of the job servers (tasqueue/machinery).
func getState(st string) (string, error) {
	switch st {
	case tasqueue.StatusStarted:
		return StatusPending, nil
	case tasqueue.StatusProcessing:
		return StatusStarted, nil
	case tasqueue.StatusFailed:
		return StatusFailure, nil
	case tasqueue.StatusDone:
		return StatusSuccess, nil
	case tasqueue.StatusRetrying:
		return StatusRetry, nil
	}

	return "", fmt.Errorf("invalid status not found in mapping")
}
