package store

import (
	"context"
	"sync"
	"testing"
	"time"

	"goflow/internal/job"
)

func TestMemoryStoreClaimsPendingJobsOnceConcurrently(t *testing.T) {
	ctx := context.Background()
	const jobCount = 20
	s := NewMemoryStore()

	for i := 0; i < jobCount; i++ {
		j, err := job.NewJob("compute", map[string]any{"value": i})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := s.Create(ctx, j); err != nil {
			t.Fatal(err)
		}
	}

	claimedIDs := make(chan string, jobCount)
	errs := make(chan error, jobCount)
	var wg sync.WaitGroup
	for i := 0; i < jobCount; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			j, claimed, err := s.ClaimPending(ctx, "test-worker", time.Minute)
			if err != nil {
				errs <- err
				return
			}
			if claimed {
				claimedIDs <- j.ID
			}
		}()
	}
	wg.Wait()
	close(claimedIDs)
	close(errs)

	for err := range errs {
		t.Fatal(err)
	}

	seen := make(map[string]bool, jobCount)
	for id := range claimedIDs {
		if seen[id] {
			t.Fatalf("job %s was claimed more than once", id)
		}
		seen[id] = true
	}
	if len(seen) != jobCount {
		t.Fatalf("claimed %d jobs; want %d", len(seen), jobCount)
	}
}

func TestMemoryStoreRecoverExpiredUsesRetryLimit(t *testing.T) {
	ctx := context.Background()

	t.Run("retry", func(t *testing.T) {
		s := NewMemoryStore()
		j, err := job.NewJob("compute", map[string]any{"value": 1})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := s.Create(ctx, j); err != nil {
			t.Fatal(err)
		}

		claimed, claimedOK, err := s.ClaimPending(ctx, "worker-a", time.Minute)
		if err != nil || !claimedOK {
			t.Fatalf("ClaimPending() = claimed %v, err %v", claimedOK, err)
		}
		setMemoryLeaseUntil(s, claimed.ID, time.Now().UTC().Add(-time.Second))

		recovered, err := s.RecoverExpired(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if len(recovered) != 1 {
			t.Fatalf("recovered %d jobs; want 1", len(recovered))
		}
		if recovered[0].Status != job.StatusPending {
			t.Fatalf("status = %q; want %q", recovered[0].Status, job.StatusPending)
		}
		if recovered[0].NextRetryAt == nil {
			t.Fatal("retry time must be set")
		}
	})

	t.Run("dead letter", func(t *testing.T) {
		s := NewMemoryStore()
		j, err := job.NewJob("compute", map[string]any{"value": 1})
		if err != nil {
			t.Fatal(err)
		}
		j.MaxAttempts = 1
		if _, err := s.Create(ctx, j); err != nil {
			t.Fatal(err)
		}

		claimed, claimedOK, err := s.ClaimPending(ctx, "worker-a", time.Minute)
		if err != nil || !claimedOK {
			t.Fatalf("ClaimPending() = claimed %v, err %v", claimedOK, err)
		}
		setMemoryLeaseUntil(s, claimed.ID, time.Now().UTC().Add(-time.Second))

		recovered, err := s.RecoverExpired(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if len(recovered) != 1 {
			t.Fatalf("recovered %d jobs; want 1", len(recovered))
		}
		if recovered[0].Status != job.StatusDeadLetter {
			t.Fatalf("status = %q; want %q", recovered[0].Status, job.StatusDeadLetter)
		}
		if recovered[0].NextRetryAt != nil {
			t.Fatal("dead-lettered job must not have a retry time")
		}
	})
}

func TestMemoryStoreRejectsStatusUpdateFromPreviousLeaseOwner(t *testing.T) {
	ctx := context.Background()
	s := NewMemoryStore()
	j, err := job.NewJob("compute", map[string]any{"value": 1})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Create(ctx, j); err != nil {
		t.Fatal(err)
	}

	staleClaim, claimed, err := s.ClaimPending(ctx, "worker-a", time.Minute)
	if err != nil || !claimed {
		t.Fatalf("ClaimPending(worker-a) = claimed %v, err %v", claimed, err)
	}
	setMemoryLeaseUntil(s, staleClaim.ID, time.Now().UTC().Add(-time.Second))

	recovered, err := s.RecoverExpired(ctx)
	if err != nil || len(recovered) != 1 {
		t.Fatalf("RecoverExpired() returned %d jobs, err %v", len(recovered), err)
	}

	service := job.NewService(s)
	if _, err := service.MarkFailed(ctx, staleClaim, "late failure"); err == nil {
		t.Fatal("stale worker update should be rejected after recovery")
	}
	current, err := s.GetByID(ctx, j.ID)
	if err != nil {
		t.Fatal(err)
	}
	if current.Status != job.StatusPending {
		t.Fatalf("stale update changed recovered job status to %q", current.Status)
	}

	recovered[0].NextRetryAt = nil
	if _, err := s.UpdateStatus(ctx, recovered[0], ""); err != nil {
		t.Fatal(err)
	}

	if _, claimed, err = s.ClaimPending(ctx, "worker-b", time.Minute); err != nil || !claimed {
		t.Fatalf("ClaimPending(worker-b) = claimed %v, err %v", claimed, err)
	}
	if _, err := service.MarkFailed(ctx, staleClaim, "late failure"); err == nil {
		t.Fatal("stale worker update should be rejected")
	}

	current, err = s.GetByID(ctx, j.ID)
	if err != nil {
		t.Fatal(err)
	}
	if current.Status != job.StatusRunning || current.LeaseOwner != "worker-b" {
		t.Fatalf("stale update changed current job: status=%q lease_owner=%q", current.Status, current.LeaseOwner)
	}
}

func TestMemoryStoreRejectsStatusUpdateWithExpiredLeaseBeforeRecovery(t *testing.T) {
	ctx := context.Background()
	s := NewMemoryStore()
	j, err := job.NewJob("compute", map[string]any{"value": 1})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Create(ctx, j); err != nil {
		t.Fatal(err)
	}

	claimed, ok, err := s.ClaimPending(ctx, "worker-a", time.Minute)
	if err != nil || !ok {
		t.Fatalf("ClaimPending() = claimed %v, err %v", ok, err)
	}
	setMemoryLeaseUntil(s, claimed.ID, time.Now().UTC().Add(-time.Second))

	claimed.Status = job.StatusSuccess
	if _, err := s.UpdateStatus(ctx, claimed, claimed.LeaseOwner); err == nil {
		t.Fatal("status update with expired lease should be rejected before recovery")
	}
	current, err := s.GetByID(ctx, j.ID)
	if err != nil {
		t.Fatal(err)
	}
	if current.Status != job.StatusRunning {
		t.Fatalf("stale update changed job status to %q; want %q", current.Status, job.StatusRunning)
	}
}

func setMemoryLeaseUntil(s *MemoryStore, id string, leaseUntil time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	current := s.jobs[id]
	current.LeaseUntil = &leaseUntil
	s.jobs[id] = current
}
