package core

import (
	"encoding/json"
	"log/slog"
	"testing"
	"time"

	bmem "github.com/kalbhor/tasqueue/v2/brokers/in-memory"
	rmem "github.com/kalbhor/tasqueue/v2/results/in-memory"
	"github.com/zerodha/dungbeetle/v2/models"
)

func newTestCore(t *testing.T) *Core {
	t.Helper()
	co := New(Opt{
		Broker:       bmem.New(),
		Results:      rmem.New(),
		DefaultQueue: "test",
	}, nil, nil, slog.Default())
	co.tasks["test_task"] = Task{Name: "test_task", Queue: "test"}

	qs, err := co.initQueue()
	if err != nil {
		t.Fatalf("initQueue: %v", err)
	}
	co.q = qs
	return co
}

// A job created without an ETA should report a null ETA, not the zero time.
func TestNewJobWithoutETAReturnsNullETA(t *testing.T) {
	co := newTestCore(t)

	for i := 0; i < 2; i++ {
		out, err := co.NewJob(models.JobReq{}, "test_task")
		if err != nil {
			t.Fatalf("NewJob: %v", err)
		}
		if out.ETA != nil {
			t.Fatalf("expected nil ETA, got %v", out.ETA)
		}
		b, err := json.Marshal(out)
		if err != nil {
			t.Fatalf("marshal: %v", err)
		}
		var decoded map[string]interface{}
		if err := json.Unmarshal(b, &decoded); err != nil {
			t.Fatalf("unmarshal: %v", err)
		}
		if decoded["eta"] != nil {
			t.Fatalf("expected eta to serialize as null, got %s", b)
		}
	}
}

func TestNewJobGroupWithoutETAReturnsNullETA(t *testing.T) {
	co := newTestCore(t)

	out, err := co.NewJobGroup(models.GroupReq{
		GroupID: "test_group",
		Jobs:    []models.JobReq{{TaskName: "test_task"}},
	})
	if err != nil {
		t.Fatalf("NewJobGroup: %v", err)
	}
	if len(out.Jobs) != 1 {
		t.Fatalf("expected 1 job, got %d", len(out.Jobs))
	}
	if out.Jobs[0].ETA != nil {
		t.Fatalf("expected nil ETA, got %v", out.Jobs[0].ETA)
	}
}

func TestEtaPtr(t *testing.T) {
	if etaPtr(time.Time{}) != nil {
		t.Fatal("expected nil for zero ETA")
	}
	eta := time.Date(2030, 1, 2, 3, 4, 5, 0, time.UTC)
	got := etaPtr(eta)
	if got == nil || !got.Equal(eta) {
		t.Fatalf("expected %v, got %v", eta, got)
	}
}
