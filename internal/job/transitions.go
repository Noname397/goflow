package job

import "time"

func (j Job) AfterSuccess(result any, now time.Time) Job {
	j.Status = StatusSuccess
	j.Result = result
	j.CompletedAt = timePointer(now)
	j.NextRetryAt = nil
	j.clearLease()
	return j
}

func (j Job) AfterFailure(errMsg string, now time.Time) Job {
	j.ErrorMessage = errMsg
	j.LastError = errMsg
	j.CompletedAt = timePointer(now)
	j.clearLease()

	if j.AttemptCount >= j.MaxAttempts {
		j.Status = StatusDeadLetter
		j.NextRetryAt = nil
		return j
	}

	j.Status = StatusPending
	retryAt := now.Add(retryDelay(j.AttemptCount))
	j.NextRetryAt = &retryAt
	return j
}

func (j Job) AfterLeaseExpiry(now time.Time) Job {
	j.ErrorMessage = "lease expired"
	j.LastError = "lease expired"
	j.clearLease()

	if j.AttemptCount >= j.MaxAttempts {
		j.Status = StatusDeadLetter
		j.CompletedAt = timePointer(now)
		j.NextRetryAt = nil
		return j
	}

	j.Status = StatusPending
	j.StartedAt = nil
	retryAt := now.Add(retryDelay(j.AttemptCount))
	j.NextRetryAt = &retryAt
	return j
}

func (j *Job) clearLease() {
	j.LeaseOwner = ""
	j.LeaseUntil = nil
}

func retryDelay(attemptCount int) time.Duration {
	if attemptCount < 1 {
		attemptCount = 1
	}
	exponent := min(attemptCount-1, 4)
	return time.Second * time.Duration(1<<exponent)
}

func timePointer(t time.Time) *time.Time {
	return &t
}
