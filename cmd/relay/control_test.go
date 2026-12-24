package main

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/bluesky-social/indigo/cmd/relay/relay/models"
	"github.com/stretchr/testify/require"
)

func TestPrivateControlAuthenticationAndSourceLifecycle(t *testing.T) {
	svc, r, _ := newSourceHandlerService(t)
	r.HostChecker = &countingHostChecker{}
	token := strings.Repeat("x", 32)
	handler, err := svc.controlHandler(token)
	require.NoError(t, err)
	call := func(method, path, body, auth string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(method, path, strings.NewReader(body))
		req.Header.Set("Authorization", auth)
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		return rec
	}
	require.Equal(t, 401, call("PUT", "/hypercerts/v1/source", `{"pds":"https://managed.example","state":"enabled"}`, "").Code)
	for _, state := range []string{"enabled", "disabled", "enabled", "removed"} {
		rec := call("PUT", "/hypercerts/v1/source", `{"pds":"https://managed.example","state":"`+state+`"}`, "Bearer "+token)
		require.Equal(t, 200, rec.Code, rec.Body.String())
		require.Contains(t, rec.Body.String(), `"DesiredState":"`+state+`"`)
	}
	require.Equal(t, 400, call("PUT", "/hypercerts/v1/limits", `{"scope":"global","eventsPerSecond":0}`, "Bearer "+token).Code)
	require.Equal(t, 200, call("PUT", "/hypercerts/v1/limits", `{"scope":"global","eventsPerSecond":10}`, "Bearer "+token).Code)
	require.Contains(t, call("GET", "/hypercerts/v1/limits", "", "Bearer "+token).Body.String(), `"eventsPerSecond":10`)
}

// TestRecoveryReceiptAcceptance proves the Relay receiver only. The submitted
// coordinate is synthetic: Plan 006 owns proving a completed Jetstream job
// actually submits it after its durable boundary.
func TestRecoveryReceiptAcceptance(t *testing.T) {
	svc, r, _ := newSourceHandlerService(t)
	r.HostChecker = &countingHostChecker{}
	token := strings.Repeat("x", 32)
	handler, err := svc.controlHandler(token)
	require.NoError(t, err)
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	call := func(method, path string, value any, authenticated bool) (int, []byte) {
		t.Helper()
		body, err := json.Marshal(value)
		require.NoError(t, err)
		req, err := http.NewRequest(method, server.URL+path, bytes.NewReader(body))
		require.NoError(t, err)
		req.Header.Set("Content-Type", "application/json")
		if authenticated {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		response, err := http.DefaultClient.Do(req)
		require.NoError(t, err)
		defer response.Body.Close()
		result, err := io.ReadAll(response.Body)
		require.NoError(t, err)
		return response.StatusCode, result
	}

	type sourceView struct {
		Revision         uint64 `json:"Revision"`
		RecoveryRequired bool   `json:"RecoveryRequired"`
	}
	decodeSource := func(body []byte) sourceView {
		t.Helper()
		var source sourceView
		require.NoError(t, json.Unmarshal(body, &source))
		return source
	}

	status, body := call("PUT", "/hypercerts/v1/source", map[string]string{"pds": "https://receipt-control.example", "state": "enabled"}, true)
	require.Equal(t, http.StatusOK, status, string(body))
	first := decodeSource(body)
	require.True(t, first.RecoveryRequired)
	receipt := map[string]any{
		"pds":             "https://receipt-control.example",
		"sourceRevision":  first.Revision,
		"policyRevision":  2,
		"jobId":           "0123456789abcdef0123456789abcdef",
		"durableBoundary": "completed:2026-09-16T12:00:00Z",
	}
	status, _ = call("POST", "/hypercerts/v1/source/recovery-receipt", receipt, false)
	require.Equal(t, http.StatusUnauthorized, status)
	status, body = call("POST", "/hypercerts/v1/source/recovery-receipt", receipt, true)
	require.Equal(t, http.StatusOK, status, string(body))
	require.False(t, decodeSource(body).RecoveryRequired)

	advance := map[string]any{
		"pds":            "https://receipt-control.example",
		"sourceRevision": first.Revision,
		"policyRevision": 3,
	}
	status, _ = call("POST", "/hypercerts/v1/source/recovery-policy", advance, false)
	require.Equal(t, http.StatusUnauthorized, status)
	status, body = call("POST", "/hypercerts/v1/source/recovery-policy", advance, true)
	require.Equal(t, http.StatusOK, status, string(body))
	require.True(t, decodeSource(body).RecoveryRequired)
	status, _ = call("POST", "/hypercerts/v1/source/recovery-receipt", receipt, true)
	require.Equal(t, http.StatusConflict, status)
	receipt["policyRevision"] = 3
	receipt["jobId"] = "abcdef0123456789abcdef0123456789"
	status, body = call("POST", "/hypercerts/v1/source/recovery-receipt", receipt, true)
	require.Equal(t, http.StatusOK, status, string(body))
	require.False(t, decodeSource(body).RecoveryRequired)

	status, body = call("PUT", "/hypercerts/v1/source", map[string]string{"pds": "https://receipt-control.example", "state": "disabled"}, true)
	require.Equal(t, http.StatusOK, status, string(body))
	require.True(t, decodeSource(body).RecoveryRequired)
	status, body = call("PUT", "/hypercerts/v1/source", map[string]string{"pds": "https://receipt-control.example", "state": "enabled"}, true)
	require.Equal(t, http.StatusOK, status, string(body))
	current := decodeSource(body)
	require.True(t, current.RecoveryRequired)
	status, _ = call("POST", "/hypercerts/v1/source/recovery-receipt", receipt, true)
	require.Equal(t, http.StatusConflict, status)
	receipt["sourceRevision"] = current.Revision
	receipt["durableBoundary"] = "completed:2026-09-16T12:01:00Z"
	status, body = call("POST", "/hypercerts/v1/source/recovery-receipt", receipt, true)
	require.Equal(t, http.StatusOK, status, string(body))
	require.False(t, decodeSource(body).RecoveryRequired)
}

func TestControlSourceViewExposesLatestContinuityLoss(t *testing.T) {
	svc, r, db := newSourceHandlerService(t)
	r.HostChecker = &countingHostChecker{}
	token := strings.Repeat("x", 32)
	handler, err := svc.controlHandler(token)
	require.NoError(t, err)
	call := func(method, path, body string) *httptest.ResponseRecorder {
		t.Helper()
		req := httptest.NewRequest(method, path, strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer "+token)
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		return rec
	}
	rec := call("PUT", "/hypercerts/v1/source", `{"pds":"https://continuity-control.example","state":"enabled"}`)
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	var created struct {
		HostID uint64 `json:"HostID"`
	}
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &created))
	now := time.Now().UTC()
	loss := &models.ContinuityLoss{
		HostID:          created.HostID,
		PDS:             "https://continuity-control.example",
		SourceRevision:  2,
		RequestedCursor: 42,
		ObservedAt:      now,
		LastObservedAt:  now,
		Notice:          "cursor older than retained history",
		NoticeCount:     2,
		FirstResumedSeq: 100,
	}
	require.NoError(t, db.Create(loss).Error)

	type continuityView struct {
		ContinuityLoss *struct {
			ID              uint64    `json:"ID"`
			PDS             string    `json:"PDS"`
			RequestedCursor int64     `json:"RequestedCursor"`
			ObservedAt      time.Time `json:"ObservedAt"`
			Notice          string    `json:"Notice"`
			NoticeCount     uint64    `json:"NoticeCount"`
			FirstResumedSeq int64     `json:"FirstResumedSeq"`
		} `json:"ContinuityLoss"`
	}
	rec = call("GET", "/hypercerts/v1/source?pds=https://continuity-control.example", "")
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	var view continuityView
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &view))
	require.NotNil(t, view.ContinuityLoss)
	require.Equal(t, loss.ID, view.ContinuityLoss.ID)
	require.Equal(t, "https://continuity-control.example", view.ContinuityLoss.PDS)
	require.Equal(t, int64(42), view.ContinuityLoss.RequestedCursor)
	require.Equal(t, "cursor older than retained history", view.ContinuityLoss.Notice)
	require.Equal(t, uint64(2), view.ContinuityLoss.NoticeCount)
	require.Equal(t, int64(100), view.ContinuityLoss.FirstResumedSeq)
	require.False(t, view.ContinuityLoss.ObservedAt.IsZero())

	rec = call("GET", "/hypercerts/v1/sources", "")
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	var page struct {
		Sources []continuityView `json:"Sources"`
	}
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &page))
	require.Len(t, page.Sources, 1)
	require.NotNil(t, page.Sources[0].ContinuityLoss)
	require.Equal(t, loss.ID, page.Sources[0].ContinuityLoss.ID)
	require.Equal(t, int64(42), page.Sources[0].ContinuityLoss.RequestedCursor)
}

// Launched only by the cross-language management acceptance harness.
func TestControlPlaneAcceptanceFixture(t *testing.T) {
	ready := os.Getenv("CONTROL_ACCEPTANCE_READY")
	if ready == "" {
		t.Skip("cross-language fixture")
	}
	svc, r, _ := newSourceHandlerService(t)
	r.Logger = slog.Default()
	r.HostChecker = &countingHostChecker{}
	h, err := svc.controlHandler("fixture-service-credential-32-bytes-minimum")
	require.NoError(t, err)
	mux := http.NewServeMux()
	mux.Handle("/", h)
	mux.HandleFunc("POST /_test/configure-handoff", func(w http.ResponseWriter, req *http.Request) {
		var input struct {
			TargetURL string `json:"targetURL"`
			Token     string `json:"token"`
		}
		if err := json.NewDecoder(req.Body).Decode(&input); err != nil || input.TargetURL == "" || input.Token == "" {
			http.Error(w, "invalid handoff fixture configuration", http.StatusBadRequest)
			return
		}
		r.Config.JetstreamControlURL, r.Config.JetstreamControlToken = input.TargetURL, input.Token
		go r.RunSourceHandoffWorker(context.Background())
		w.WriteHeader(http.StatusNoContent)
	})
	server := httptest.NewServer(mux)
	defer server.Close()
	require.NoError(t, os.WriteFile(ready, []byte(server.URL), 0600))
	deadline := time.NewTimer(2 * time.Minute)
	defer deadline.Stop()
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-deadline.C:
			t.Fatal("acceptance harness did not shut down")
		case <-ticker.C:
			if _, err := os.Stat(ready + ".stop"); err == nil {
				return
			}
		}
	}
}
