package api

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"goflow/internal/job"
	"goflow/internal/store"
)

func TestCreateAndListJobs(t *testing.T) {
	svc := job.NewService(store.NewMemoryStore())
	h := NewHandler(svc)

	req := httptest.NewRequest(http.MethodPost, "/jobs", strings.NewReader(`{"type":"sleep","payload":{"duration_ms":5}}`))
	res := httptest.NewRecorder()
	h.ServeHTTP(res, req)
	if res.Code != http.StatusCreated {
		t.Fatalf("unexpected create status: %d body=%s", res.Code, res.Body.String())
	}

	var created job.Job
	if err := json.Unmarshal(res.Body.Bytes(), &created); err != nil {
		t.Fatal(err)
	}
	if created.ID == "" {
		t.Fatal("expected job ID")
	}

	listReq := httptest.NewRequest(http.MethodGet, "/jobs?status=pending", nil)
	listRes := httptest.NewRecorder()
	h.ServeHTTP(listRes, listReq)
	if listRes.Code != http.StatusOK {
		t.Fatalf("unexpected list status: %d body=%s", listRes.Code, listRes.Body.String())
	}

	getReq := httptest.NewRequest(http.MethodGet, "/jobs/"+created.ID, nil)
	getRes := httptest.NewRecorder()
	h.ServeHTTP(getRes, getReq)
	if getRes.Code != http.StatusOK {
		t.Fatalf("unexpected get status: %d body=%s", getRes.Code, getRes.Body.String())
	}
}

func TestCreateJobIdempotencyKey(t *testing.T) {
	h := NewHandler(job.NewService(store.NewMemoryStore()))
	const body = `{"type":"compute","payload":{"value":5}}`
	post := func(key, body string) (int, string) {
		t.Helper()
		req := httptest.NewRequest(http.MethodPost, "/jobs", strings.NewReader(body))
		if key != "" {
			req.Header.Set("Idempotency-Key", key)
		}
		res := httptest.NewRecorder()
		h.ServeHTTP(res, req)
		var created job.Job
		if res.Code < 300 {
			if err := json.Unmarshal(res.Body.Bytes(), &created); err != nil {
				t.Fatal(err)
			}
		}
		return res.Code, created.ID
	}

	code, firstID := post("key-1", body)
	if code != http.StatusCreated {
		t.Fatalf("first submit status = %d, want 201", code)
	}

	tests := []struct {
		name, key, body string
		wantCode        int
		wantFirst       bool
	}{
		{"same request", "key-1", body, http.StatusOK, true},
		{"different payload", "key-1", `{"type":"compute","payload":{"value":6}}`, http.StatusConflict, false},
		{"different type", "key-1", `{"type":"sleep","payload":{"value":5}}`, http.StatusConflict, false},
		{"new key", "key-2", body, http.StatusCreated, false},
		{"no key", "", body, http.StatusCreated, false},
		{"no key again", "", body, http.StatusCreated, false},
		{"longest key", strings.Repeat("k", 255), body, http.StatusCreated, false},
		{"key too long", strings.Repeat("k", 256), body, http.StatusBadRequest, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			code, id := post(tt.key, tt.body)
			if code != tt.wantCode {
				t.Errorf("status = %d, want %d", code, tt.wantCode)
			}
			if (id == firstID) != tt.wantFirst {
				t.Errorf("job ID = %q, first job ID = %q, want same = %v", id, firstID, tt.wantFirst)
			}
		})
	}
}
