package worker

import (
	"context"
	"sync"
	"testing"
	"time"

	"goflow/internal/job"
	"goflow/internal/store"
)

func TestRunPollingProcessesClaimedJob(t *testing.T) {
	service := job.NewService(store.NewMemoryStore())
	created, err := service.Submit(context.Background(), "compute", map[string]any{"value": 10})
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan struct{})
	go func() {
		RunPolling(ctx, 2, time.Millisecond, service.ClaimPending, service.RenewLease, service.RecoverExpired, func(ctx context.Context, claimed job.Job) (job.Job, error) {
			completed, err := job.Execute(ctx, claimed)
			if err != nil {
				return service.MarkFailed(ctx, claimed, err.Error())
			}
			completed, err = service.MarkSucceeded(ctx, completed, completed.Result)
			if err == nil {
				cancel()
			}
			return completed, err
		})
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("polling worker did not stop after processing the job")
	}

	got, err := service.GetByID(context.Background(), created.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.Status != job.StatusSuccess {
		t.Fatalf("job status = %q; want %q", got.Status, job.StatusSuccess)
	}
}

// Two RunPolling calls stand in for two containers: each has workers 0 and 1,
// and every worker must claim under a different lease owner.
func TestRunPollingUsesUniqueLeaseOwners(t *testing.T) {
	const workersPerInstance = 2
	const instances = 2

	var mu sync.Mutex
	owners := map[string]bool{}
	allSeen := make(chan struct{})
	claim := func(ctx context.Context, owner string, _ time.Duration) (job.Job, bool, error) {
		mu.Lock()
		defer mu.Unlock()
		if !owners[owner] {
			owners[owner] = true
			if len(owners) == workersPerInstance*instances {
				close(allSeen)
			}
		}
		return job.Job{}, false, nil
	}
	renew := func(context.Context, job.Job, time.Duration) (job.Job, error) { return job.Job{}, nil }
	recoverExpired := func(context.Context) ([]job.Job, error) { return nil, nil }
	handler := func(context.Context, job.Job) (job.Job, error) { return job.Job{}, nil }

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var wg sync.WaitGroup
	for i := 0; i < instances; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			RunPolling(ctx, workersPerInstance, time.Millisecond, claim, renew, recoverExpired, handler)
		}()
	}

	select {
	case <-allSeen:
	case <-time.After(2 * time.Second):
		mu.Lock()
		t.Errorf("saw %d distinct lease owners, want %d: %v", len(owners), workersPerInstance*instances, owners)
		mu.Unlock()
	}
	cancel()
	wg.Wait()
}
