package store

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/joho/godotenv"

	"goflow/internal/job"
)

func TestMemoryStoreIdempotencyKey(t *testing.T) {
	testIdempotencyKey(t, NewMemoryStore(), uuid.NewString())
}

func TestPostgresIdempotencyKey(t *testing.T) {
	ctx := context.Background()
	store := openTestPostgres(t)
	key := uuid.NewString()
	defer func() {
		if _, err := store.db.ExecContext(ctx, `DELETE FROM jobs WHERE idempotency_key = $1`, key); err != nil {
			t.Errorf("delete test job: %v", err)
		}
	}()
	testIdempotencyKey(t, store, key)
}

// A missing key must be stored as NULL. An empty string would be unique, so
// every submission without a key would return the first such job.
func TestPostgresCreatesSeparateJobsWithoutIdempotencyKey(t *testing.T) {
	ctx := context.Background()
	store := openTestPostgres(t)
	service := job.NewService(store)

	ids := make(map[string]bool)
	for i := range 2 {
		j, isNew, err := service.SubmitWithKey(ctx, "", "compute", map[string]any{"value": 5})
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			if _, err := store.db.ExecContext(ctx, `DELETE FROM jobs WHERE id = $1`, j.ID); err != nil {
				t.Errorf("delete test job: %v", err)
			}
		}()
		if !isNew {
			t.Errorf("submit %d without a key returned existing job %s", i, j.ID)
		}
		if _, err := store.GetByID(ctx, j.ID); err != nil {
			t.Errorf("submit %d: job %s was not saved: %v", i, j.ID, err)
		}
		ids[j.ID] = true
	}
	if len(ids) != 2 {
		t.Errorf("2 submits without a key created %d jobs, want 2", len(ids))
	}
}

func openTestPostgres(t *testing.T) *PostgresStore {
	t.Helper()
	env, err := godotenv.Read(filepath.Join("..", "..", ".env.test"))
	if errors.Is(err, os.ErrNotExist) {
		t.Skip(".env.test is not present")
	}
	if err != nil {
		t.Fatalf("read .env.test: %v", err)
	}
	dsn := strings.TrimSpace(env["GOFLOW_DSN"])
	if dsn == "" {
		t.Fatal(".env.test must define GOFLOW_DSN")
	}
	store, err := OpenPostgres(context.Background(), dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	return store
}

func testIdempotencyKey(t *testing.T, store job.JobStore, key string) {
	t.Helper()
	ctx := context.Background()
	service := job.NewService(store)
	payload := map[string]any{"value": 5}

	const submits = 20
	jobs := make([]job.Job, submits)
	isNew := make([]bool, submits)
	errs := make([]error, submits)
	var wg sync.WaitGroup
	for i := range submits {
		wg.Add(1)
		go func() {
			defer wg.Done()
			jobs[i], isNew[i], errs[i] = service.SubmitWithKey(ctx, key, "compute", payload)
		}()
	}
	wg.Wait()

	created := 0
	for i := range submits {
		if errs[i] != nil {
			t.Fatalf("submit %d: %v", i, errs[i])
		}
		if jobs[i].ID != jobs[0].ID {
			t.Errorf("submit %d returned job %s, want %s", i, jobs[i].ID, jobs[0].ID)
		}
		if isNew[i] {
			created++
		}
	}
	if created != 1 {
		t.Errorf("%d submits reported a new job, want 1", created)
	}

	if _, _, err := service.SubmitWithKey(ctx, key, "compute", map[string]any{"value": 6}); !errors.Is(err, job.ErrIdempotencyConflict) {
		t.Errorf("different payload: err = %v, want ErrIdempotencyConflict", err)
	}

	// The key must survive the job's lifecycle, so a late retry finds the result.
	claimed, ok, err := store.ClaimPending(ctx, "test-worker", time.Minute)
	if err != nil || !ok {
		t.Fatalf("ClaimPending() = claimed %v, err %v", ok, err)
	}
	if claimed.ID != jobs[0].ID {
		t.Fatalf("claimed job %s, want %s (test database has other pending jobs)", claimed.ID, jobs[0].ID)
	}
	if claimed.IdempotencyKey != key {
		t.Errorf("claimed job key = %q, want %q", claimed.IdempotencyKey, key)
	}
	if _, err := service.MarkSucceeded(ctx, claimed, map[string]any{"fib": 5}); err != nil {
		t.Fatal(err)
	}
	late, lateIsNew, err := service.SubmitWithKey(ctx, key, "compute", payload)
	if err != nil {
		t.Fatal(err)
	}
	if lateIsNew || late.ID != claimed.ID || late.Status != job.StatusSuccess {
		t.Errorf("late retry = job %s, new %v, status %q; want job %s, false, %q",
			late.ID, lateIsNew, late.Status, claimed.ID, job.StatusSuccess)
	}
}
