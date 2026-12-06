package store

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"goflow/internal/job"

	"github.com/joho/godotenv"
)

func TestMemoryStorePersistsJobs(t *testing.T) {
	store := NewMemoryStore()
	j, err := job.NewJob("sleep", map[string]any{"duration_ms": 10})
	if err != nil {
		t.Fatal(err)
	}

	if _, err = store.Create(context.Background(), j); err != nil {
		t.Fatal(err)
	}

	got, err := store.GetByID(context.Background(), j.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.Type != "sleep" {
		t.Fatalf("unexpected type: %s", got.Type)
	}

	now := time.Now().UTC()
	got.Status = job.StatusRunning
	got.StartedAt = &now
	if _, err = store.UpdateStatus(context.Background(), got, got.LeaseOwner); err != nil {
		t.Fatal(err)
	}

	listed, err := store.List(context.Background(), job.StatusRunning)
	if err != nil {
		t.Fatal(err)
	}
	if len(listed) != 1 {
		t.Fatalf("expected one running job, got %d", len(listed))
	}
}

func TestPostgresRejectsStatusUpdateWithExpiredLeaseBeforeRecovery(t *testing.T) {
	env, err := godotenv.Read(filepath.Join("..", "..", ".env.test"))
	if errors.Is(err, os.ErrNotExist) {
		t.Skip(".env.test is not present")
	}
	if err != nil {
		t.Fatalf("read .env.test: %v", err)
	}
	// dsn := strings.TrimSpace(env["GOFLOW_TEST_DATABASE_URL"])
	dsn := strings.TrimSpace(env["GOFLOW_DSN"])
	if dsn == "" {
		t.Fatal(".env.test must define GOFLOW_DSN")
	}

	ctx := context.Background()
	store, err := OpenPostgres(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	j, err := job.NewJob("compute", map[string]any{"value": 1})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.Create(ctx, j); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if _, err := store.db.ExecContext(ctx, `DELETE FROM jobs WHERE id = $1`, j.ID); err != nil {
			t.Errorf("delete test job: %v", err)
		}
	}()

	claimed, ok, err := store.ClaimPending(ctx, "test-worker", time.Minute)
	if err != nil || !ok {
		t.Fatalf("ClaimPending() = claimed %v, err %v", ok, err)
	}
	if _, err := store.db.ExecContext(ctx,
		`UPDATE jobs SET lease_until = NOW() - INTERVAL '1 second' WHERE id = $1`, j.ID); err != nil {
		t.Fatal(err)
	}

	service := job.NewService(store)
	if _, err := service.MarkSucceeded(ctx, claimed, map[string]any{"value": 1}); err == nil {
		t.Fatal("status update with expired lease should be rejected before recovery")
	}

	current, err := store.GetByID(ctx, j.ID)
	if err != nil {
		t.Fatal(err)
	}
	if current.Status != job.StatusRunning || current.LeaseOwner != claimed.LeaseOwner {
		t.Fatalf("stale update changed job: status=%q lease_owner=%q", current.Status, current.LeaseOwner)
	}
}

// Two worker containers both run GoFlow as PID 1, so worker 0 in each gets the
// same lease owner ("goflow-1-0"). A stalled worker from the first attempt must
// not be able to finish the job after another container has reclaimed it.
func TestPostgresRejectsStaleWriteFromEarlierAttemptWithSameLeaseOwner(t *testing.T) {
	env, err := godotenv.Read(filepath.Join("..", "..", ".env.test"))
	if errors.Is(err, os.ErrNotExist) {
		t.Skip(".env.test is not present")
	}
	if err != nil {
		t.Fatalf("read .env.test: %v", err)
	}
	// dsn := strings.TrimSpace(env["GOFLOW_TEST_DATABASE_URL"])
	dsn := strings.TrimSpace(env["GOFLOW_DSN"])
	if dsn == "" {
		t.Fatal(".env.test must define GOFLOW_DSN")
	}

	ctx := context.Background()
	store, err := OpenPostgres(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	j, err := job.NewJob("compute", map[string]any{"value": 1})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.Create(ctx, j); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if _, err := store.db.ExecContext(ctx, `DELETE FROM jobs WHERE id = $1`, j.ID); err != nil {
			t.Errorf("delete test job: %v", err)
		}
	}()

	const sharedOwner = "goflow-1-0" // same ID in every container (PID 1, worker 0)
	service := job.NewService(store)

	// Container A claims the job (attempt 1), then stalls.
	stale, ok, err := store.ClaimPending(ctx, sharedOwner, time.Minute)
	if err != nil || !ok {
		t.Fatalf("first ClaimPending() = claimed %v, err %v", ok, err)
	}
	if stale.ID != j.ID {
		t.Fatalf("first claim picked job %s, want %s (test database has other pending jobs)", stale.ID, j.ID)
	}

	// A's lease expires and recovery puts the job back to pending.
	if _, err := store.db.ExecContext(ctx,
		`UPDATE jobs SET lease_until = NOW() - INTERVAL '1 second' WHERE id = $1`, j.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := store.RecoverExpired(ctx); err != nil {
		t.Fatal(err)
	}
	// Skip the retry backoff so the job can be claimed again right away.
	if _, err := store.db.ExecContext(ctx,
		`UPDATE jobs SET next_retry_at = NULL WHERE id = $1`, j.ID); err != nil {
		t.Fatal(err)
	}

	// Container B, with the same owner ID, claims the job (attempt 2).
	current, ok, err := store.ClaimPending(ctx, sharedOwner, time.Minute)
	if err != nil || !ok {
		t.Fatalf("second ClaimPending() = claimed %v, err %v", ok, err)
	}
	if current.ID != j.ID {
		t.Fatalf("second claim picked job %s, want %s", current.ID, j.ID)
	}
	if current.AttemptCount <= stale.AttemptCount {
		t.Fatalf("second claim attempt_count = %d, want > %d", current.AttemptCount, stale.AttemptCount)
	}

	// A wakes up and tries to finish with its old attempt. This must be rejected.
	if _, err := service.MarkSucceeded(ctx, stale, map[string]any{"from": "stale attempt"}); err == nil {
		t.Errorf("stale write from attempt %d was accepted while attempt %d holds the lease",
			stale.AttemptCount, current.AttemptCount)
	}

	row, err := store.GetByID(ctx, j.ID)
	if err != nil {
		t.Fatal(err)
	}
	if row.Status != job.StatusRunning || row.AttemptCount != current.AttemptCount {
		t.Errorf("stale write changed job: status=%q attempt_count=%d result=%v, want status=%q attempt_count=%d",
			row.Status, row.AttemptCount, row.Result, job.StatusRunning, current.AttemptCount)
	}

	// B, the real current holder, must still be able to finish the job.
	if _, err := service.MarkSucceeded(ctx, current, map[string]any{"from": "current attempt"}); err != nil {
		t.Errorf("current attempt %d could not finish the job: %v", current.AttemptCount, err)
	}
}
