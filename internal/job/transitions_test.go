package job

import (
	"testing"
	"time"
)

func TestAfterSuccessClearsLease(t *testing.T) {
	now := time.Now().UTC()
	leaseUntil := now.Add(time.Minute)
	j := Job{
		Status:     StatusRunning,
		LeaseOwner: "worker-1",
		LeaseUntil: &leaseUntil,
	}
	result := map[string]any{"answer": 42}

	got := j.AfterSuccess(result, now)

	if got.Status != StatusSuccess {
		t.Fatalf("status = %q; want %q", got.Status, StatusSuccess)
	}
	if got.Result == nil {
		t.Fatal("result was not set")
	}
	if got.CompletedAt == nil || !got.CompletedAt.Equal(now) {
		t.Fatalf("completed at = %v; want %v", got.CompletedAt, now)
	}
	if got.LeaseOwner != "" || got.LeaseUntil != nil {
		t.Fatalf("lease not cleared: owner=%q until=%v", got.LeaseOwner, got.LeaseUntil)
	}
}

func TestAfterFailureSchedulesRetryAndClearsLease(t *testing.T) {
	now := time.Date(2026, time.January, 2, 3, 4, 5, 0, time.UTC)
	leaseUntil := now.Add(time.Minute)
	j := Job{
		Status:       StatusRunning,
		AttemptCount: 2,
		MaxAttempts:  3,
		LeaseOwner:   "worker-1",
		LeaseUntil:   &leaseUntil,
	}

	got := j.AfterFailure("temporary error", now)

	if got.Status != StatusPending {
		t.Fatalf("status = %q; want %q", got.Status, StatusPending)
	}
	if got.LastError != "temporary error" || got.ErrorMessage != "temporary error" {
		t.Fatalf("failure message not recorded: last=%q error=%q", got.LastError, got.ErrorMessage)
	}
	if got.NextRetryAt == nil || !got.NextRetryAt.Equal(now.Add(2*time.Second)) {
		t.Fatalf("next retry = %v; want %v", got.NextRetryAt, now.Add(2*time.Second))
	}
	if got.LeaseOwner != "" || got.LeaseUntil != nil {
		t.Fatalf("lease not cleared: owner=%q until=%v", got.LeaseOwner, got.LeaseUntil)
	}
	if got.CompletedAt == nil || !got.CompletedAt.Equal(now) {
		t.Fatalf("completed at = %v; want %v", got.CompletedAt, now)
	}
}

func TestAfterFailureDeadLettersAtAttemptLimit(t *testing.T) {
	now := time.Now().UTC()
	j := Job{Status: StatusRunning, AttemptCount: 3, MaxAttempts: 3}

	got := j.AfterFailure("permanent error", now)

	if got.Status != StatusDeadLetter {
		t.Fatalf("status = %q; want %q", got.Status, StatusDeadLetter)
	}
	if got.NextRetryAt != nil {
		t.Fatalf("dead-lettered job has retry time %v", got.NextRetryAt)
	}
}

func TestAfterLeaseExpiryAppliesRetryLimit(t *testing.T) {
	now := time.Date(2026, time.January, 2, 3, 4, 5, 0, time.UTC)
	leaseUntil := now.Add(-time.Second)
	startedAt := now.Add(-time.Minute)
	j := Job{
		Status:       StatusRunning,
		AttemptCount: 1,
		MaxAttempts:  2,
		LeaseOwner:   "worker-1",
		LeaseUntil:   &leaseUntil,
		StartedAt:    &startedAt,
	}

	got := j.AfterLeaseExpiry(now)

	if got.Status != StatusPending {
		t.Fatalf("status = %q; want %q", got.Status, StatusPending)
	}
	if got.LastError != "lease expired" {
		t.Fatalf("last error = %q; want lease expired", got.LastError)
	}
	if got.NextRetryAt == nil || !got.NextRetryAt.Equal(now.Add(time.Second)) {
		t.Fatalf("next retry = %v; want %v", got.NextRetryAt, now.Add(time.Second))
	}
	if got.StartedAt != nil || got.LeaseOwner != "" || got.LeaseUntil != nil {
		t.Fatalf("expired lease state was not cleared: %+v", got)
	}

	j.AttemptCount = 2
	got = j.AfterLeaseExpiry(now)
	if got.Status != StatusDeadLetter || got.NextRetryAt != nil {
		t.Fatalf("at attempt limit: status=%q next_retry_at=%v", got.Status, got.NextRetryAt)
	}
}
