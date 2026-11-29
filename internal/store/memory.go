package store

import (
    "context"
    "fmt"
    "sort"
    "sync"
    "time"

    "goflow/internal/job"
)

// MemoryStore is an in-memory implementation used for tests and local development.
type MemoryStore struct {
    mu   sync.RWMutex
    jobs map[string]job.Job
}

func NewMemoryStore() *MemoryStore {
    return &MemoryStore{jobs: make(map[string]job.Job)}
}

func (s *MemoryStore) Create(ctx context.Context, j job.Job) (job.Job, error) {
    s.mu.Lock()
    defer s.mu.Unlock()
    if _, ok := s.jobs[j.ID]; ok {
        return job.Job{}, fmt.Errorf("job %s already exists", j.ID)
    }
    s.jobs[j.ID] = j
    return j, nil
}

func (s *MemoryStore) GetByID(ctx context.Context, id string) (job.Job, error) {
    s.mu.RLock()
    defer s.mu.RUnlock()
    j, ok := s.jobs[id]
    if !ok {
        return job.Job{}, fmt.Errorf("job %s not found", id)
    }
    return j, nil
}

func (s *MemoryStore) List(ctx context.Context, status ...job.JobStatus) ([]job.Job, error) {
    s.mu.RLock()
    defer s.mu.RUnlock()

    var jobs []job.Job
    for _, j := range s.jobs {
        if len(status) == 0 || matchesStatus(j.Status, status) {
            jobs = append(jobs, j)
        }
    }
    sort.Slice(jobs, func(i, j int) bool {
        return jobs[i].CreatedAt.After(jobs[j].CreatedAt)
    })
    return jobs, nil
}

func (s *MemoryStore) UpdateStatus(ctx context.Context, j job.Job) (job.Job, error) {
    s.mu.Lock()
    defer s.mu.Unlock()
    current, ok := s.jobs[j.ID]
    if !ok {
        return job.Job{}, fmt.Errorf("job %s not found", j.ID)
    }
    if current.Status == job.StatusRunning && j.LeaseOwner != "" && current.LeaseOwner != j.LeaseOwner {
        return job.Job{}, fmt.Errorf("job %s lease is owned by %s", j.ID, current.LeaseOwner)
    }
    if j.Status != job.StatusRunning {
        j.LeaseOwner = ""
        j.LeaseUntil = nil
    }
    s.jobs[j.ID] = j
    return j, nil
}

func (s *MemoryStore) ClaimPending(ctx context.Context, leaseOwner string, leaseDuration time.Duration) (job.Job, bool, error) {
    s.mu.Lock()
    defer s.mu.Unlock()
    if leaseOwner == "" {
        return job.Job{}, false, fmt.Errorf("lease owner is required")
    }
    if leaseDuration <= 0 {
        leaseDuration = 30 * time.Second
    }

    var candidate job.Job
    found := false
    now := time.Now().UTC()
    for _, current := range s.jobs {
        if current.Status != job.StatusPending {
            continue
        }
        if current.NextRetryAt != nil && current.NextRetryAt.After(now) {
            continue
        }
        if !found || current.CreatedAt.Before(candidate.CreatedAt) {
            candidate = current
            found = true
        }
    }
    if !found {
        return job.Job{}, false, nil
    }

    candidate.Status = job.StatusRunning
    candidate.StartedAt = &now
    candidate.LeaseOwner = leaseOwner
    candidate.AttemptCount++
    leaseUntil := now.Add(leaseDuration)
    candidate.LeaseUntil = &leaseUntil
    candidate.NextRetryAt = nil
    s.jobs[candidate.ID] = candidate
    return candidate, true, nil
}

func (s *MemoryStore) RenewLease(ctx context.Context, j job.Job, leaseDuration time.Duration) (job.Job, error) {
    s.mu.Lock()
    defer s.mu.Unlock()
    current, ok := s.jobs[j.ID]
    if !ok {
        return job.Job{}, fmt.Errorf("job %s not found", j.ID)
    }
    if current.Status != job.StatusRunning || current.LeaseOwner != j.LeaseOwner {
        return job.Job{}, fmt.Errorf("job %s lease is not owned by %s", j.ID, j.LeaseOwner)
    }
    if leaseDuration <= 0 {
        leaseDuration = 30 * time.Second
    }
    leaseUntil := time.Now().UTC().Add(leaseDuration)
    current.LeaseUntil = &leaseUntil
    s.jobs[j.ID] = current
    return current, nil
}

func (s *MemoryStore) RecoverExpired(ctx context.Context) ([]job.Job, error) {
    s.mu.Lock()
    defer s.mu.Unlock()
    var recovered []job.Job
    now := time.Now().UTC()
    for _, j := range s.jobs {
        if j.Status == job.StatusRunning && j.LeaseUntil != nil && !j.LeaseUntil.After(now) {
            j.Status = job.StatusPending
            j.StartedAt = nil
            j.LeaseOwner = ""
            j.LeaseUntil = nil
            j.LastError = "lease expired"
            j.ErrorMessage = "lease expired"
            j.NextRetryAt = &now
            s.jobs[j.ID] = j
            recovered = append(recovered, j)
        }
    }
    sort.Slice(recovered, func(i, j int) bool {
        return recovered[i].CreatedAt.After(recovered[j].CreatedAt)
    })
    return recovered, nil
}

func matchesStatus(current job.JobStatus, wanted []job.JobStatus) bool {
    for _, s := range wanted {
        if s == "" || current == s {
            return true
        }
    }
    return false
}
