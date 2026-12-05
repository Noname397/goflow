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
	dsn := strings.TrimSpace(env["GOFLOW_TEST_DATABASE_URL"])
	if dsn == "" {
		t.Fatal(".env.test must define GOFLOW_TEST_DATABASE_URL")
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
