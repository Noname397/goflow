package worker

import (
	"context"
	"fmt"
	"log"
	"os"
	"sync"
	"time"

	"github.com/google/uuid"

	"goflow/internal/job"
)

type ClaimFunc func(context.Context) (job.Job, bool, error)
type LeaseClaimFunc func(context.Context, string, time.Duration) (job.Job, bool, error)
type RenewLeaseFunc func(context.Context, job.Job, time.Duration) (job.Job, error)
type RecoverExpiredFunc func(context.Context) ([]job.Job, error)

// RunPolling starts workers that claim jobs from a shared store until ctx ends.
func RunPolling(ctx context.Context, workerCount int, pollInterval time.Duration, claim LeaseClaimFunc, renew RenewLeaseFunc, recover RecoverExpiredFunc, handler Handler) {
	if workerCount <= 0 {
		workerCount = 1
	}
	if pollInterval <= 0 {
		pollInterval = 500 * time.Millisecond
	}
	if claim == nil || renew == nil || recover == nil || handler == nil {
		log.Printf("worker polling requires claim, renew, recover, and handler functions")
		return
	}

	go func() {
		ticker := time.NewTicker(pollInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				if _, err := recover(ctx); err != nil && ctx.Err() == nil {
					log.Printf("failed to recover expired jobs: %v", err)
				}
			}
		}
	}()

	instance := newInstanceID()
	var wg sync.WaitGroup
	for i := 0; i < workerCount; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			runPollingWorker(ctx, instance, id, pollInterval, claim, renew, handler)
		}(i)
	}
	wg.Wait()
}

// newInstanceID returns "<hostname>-<uuid>", unique for every RunPolling call.
// The process ID is not enough: in containers GoFlow runs as PID 1, so it
// repeats across containers and across restarts of the same container.
func newInstanceID() string {
	hostname, err := os.Hostname()
	if err != nil || hostname == "" {
		hostname = "goflow"
	}
	return fmt.Sprintf("%s-%s", hostname, uuid.NewString())
}

func runPollingWorker(ctx context.Context, instance string, id int, pollInterval time.Duration, claim LeaseClaimFunc, renew RenewLeaseFunc, handler Handler) {
	const leaseDuration = 30 * time.Second
	leaseOwner := fmt.Sprintf("%s-%d", instance, id)
	for {
		if ctx.Err() != nil {
			return
		}

		j, claimed, err := claim(ctx, leaseOwner, leaseDuration)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			log.Printf("worker %d failed to claim job: %v", id, err)
			if !waitForPoll(ctx, pollInterval) {
				return
			}
			continue
		}
		if !claimed {
			if !waitForPoll(ctx, pollInterval) {
				return
			}
			continue
		}
		renewCtx, cancelRenew := context.WithCancel(ctx)
		renewDone := make(chan struct{})
		go func() {
			defer close(renewDone)
			ticker := time.NewTicker(10 * time.Second)
			defer ticker.Stop()
			for {
				select {
				case <-renewCtx.Done():
					return
				case <-ticker.C:
					if _, err := renew(ctx, j, leaseDuration); err != nil && ctx.Err() == nil {
						log.Printf("worker %d failed to renew lease for job %s: %v", id, j.ID, err)
						return
					}
				}
			}
		}()

		_, err = handler(ctx, j)
		cancelRenew()
		<-renewDone
		if err != nil {
			log.Printf("worker %d failed to process job %s: %v", id, j.ID, err)
		}
	}
}

func waitForPoll(ctx context.Context, interval time.Duration) bool {
	timer := time.NewTimer(interval)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}
