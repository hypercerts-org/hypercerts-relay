// Package control exposes the private Jetstream service contract for the
// separate administration control plane. It owns no user login or browser UI.
package control

import (
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/bluesky-social/jetstream/internal/hypercerts/archivekeys"
	statusmodel "github.com/bluesky-social/jetstream/internal/hypercerts/coverage"
	"github.com/bluesky-social/jetstream/internal/hypercerts/jobs"
	"github.com/bluesky-social/jetstream/internal/hypercerts/selection"
)

const Prefix = "/hypercerts/v1"

const sourcesPath = Prefix + "/sources"

const (
	maxSnapshotRejectionAfterLength = 8 << 10
	maxSnapshotRejectionPDSFilters  = 200
	maxSnapshotRejectionPDSLength   = 2048
)

type Handler struct {
	jobs        *jobs.Manager
	policy      *selection.Manager
	token       [32]byte
	mux         *http.ServeMux
	archiveKeys *archivekeys.Manager
}

// New requires a nonempty service credential. Only mount on a private listener.
func New(token string, manager *jobs.Manager, policy *selection.Manager) (*Handler, error) {
	return NewWithArchiveKeys(token, manager, policy, nil)
}

func NewWithArchiveKeys(token string, manager *jobs.Manager, policy *selection.Manager, keys *archivekeys.Manager) (*Handler, error) {
	if len(token) < 32 || strings.TrimSpace(token) != token {
		return nil, errors.New("control token must contain at least 32 bytes and no surrounding whitespace")
	}
	if manager == nil || policy == nil {
		return nil, errors.New("control interface requires managed collection policy and jobs")
	}
	h := &Handler{jobs: manager, policy: policy, archiveKeys: keys, token: sha256.Sum256([]byte(token)), mux: http.NewServeMux()}
	h.mux.HandleFunc("GET "+Prefix+"/policy", func(w http.ResponseWriter, r *http.Request) { reply(w, http.StatusOK, h.policy.Current()) })
	h.mux.HandleFunc("PUT "+Prefix+"/policy", h.setPolicy)
	h.mux.HandleFunc("GET "+sourcesPath, func(w http.ResponseWriter, r *http.Request) {
		reply(w, http.StatusOK, map[string]any{"sources": h.jobs.Sources()})
	})
	h.mux.HandleFunc("POST "+sourcesPath, h.addSource)
	h.mux.HandleFunc("DELETE "+sourcesPath, h.removeSource)
	h.mux.HandleFunc("GET "+Prefix+"/jobs", h.listJobs)
	h.mux.HandleFunc("GET "+Prefix+"/snapshot-rejections", h.listSnapshotRejections)
	h.mux.HandleFunc("GET "+Prefix+"/coverage", h.listCoverage)
	h.mux.HandleFunc("GET "+Prefix+"/jobs/{id}", h.getJob)
	h.mux.HandleFunc("GET "+Prefix+"/jobs/{id}/repositories", h.listRepositoryDetails)
	h.mux.HandleFunc("POST "+Prefix+"/jobs", h.requestJob)
	h.mux.HandleFunc("POST "+Prefix+"/jobs/{id}/cancel", h.cancelJob)
	h.mux.HandleFunc("POST "+Prefix+"/jobs/{id}/retry", h.retryJob)
	if keys != nil {
		h.mux.HandleFunc("GET "+Prefix+"/archive-keys", h.listArchiveKeys)
		h.mux.HandleFunc("POST "+Prefix+"/archive-keys", h.createArchiveKey)
		h.mux.HandleFunc("DELETE "+Prefix+"/archive-keys/{id}", h.revokeArchiveKey)
	}
	return h, nil
}
func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	value := r.Header.Get("Authorization")
	supplied := sha256.Sum256([]byte(strings.TrimPrefix(value, "Bearer ")))
	if !strings.HasPrefix(value, "Bearer ") || subtle.ConstantTimeCompare(supplied[:], h.token[:]) != 1 {
		w.Header().Set("WWW-Authenticate", "Bearer")
		reply(w, http.StatusUnauthorized, map[string]string{"error": "unauthorized"})
		return
	}
	h.mux.ServeHTTP(w, r)
}
func reply(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if value != nil {
		_ = json.NewEncoder(w).Encode(value)
	}
}
func decode(w http.ResponseWriter, r *http.Request, value any) bool {
	return decodeWithin(w, r, value, 64<<10)
}

func decodeWithin(w http.ResponseWriter, r *http.Request, value any, limit int64) bool {
	r.Body = http.MaxBytesReader(w, r.Body, limit)
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(value); err != nil {
		reply(w, 400, map[string]string{"error": "invalid_json"})
		return false
	}
	if err := dec.Decode(new(any)); !errors.Is(err, io.EOF) {
		reply(w, 400, map[string]string{"error": "invalid_json"})
		return false
	}
	return true
}
func failure(w http.ResponseWriter, err error) {
	status := http.StatusInternalServerError
	code := "persistence_error"
	switch {
	case errors.Is(err, jobs.ErrPolicyAdoptionNotReady):
		status = http.StatusServiceUnavailable
		code = "policy_adoption_not_ready"
	case errors.Is(err, jobs.ErrNotFound):
		status = 404
		code = "not_found"
	// A recovery request that meets ownership at another coordinate, or the
	// active-DID capacity, was never persisted: it is a retryable state conflict.
	case errors.Is(err, jobs.ErrConflict) || errors.Is(err, jobs.ErrRecoveryBusy) || errors.Is(err, selection.ErrRevision):
		status = 409
		code = "state_conflict"
	case errors.Is(err, jobs.ErrRepositoryDetailsSnapshotExpired):
		status = 410
		code = "repository_snapshot_expired"
	case errors.Is(err, jobs.ErrRepositoryDetailsSnapshotTooLarge):
		status = 413
		code = "repository_snapshot_too_large"
	case errors.Is(err, jobs.ErrInvalidInput):
		status = 400
		code = "invalid_input"
	case errors.Is(err, jobs.ErrPolicyMirrorRequired), errors.Is(err, jobs.ErrPolicyMirrorUnavailable):
		// A Relay mirror must acknowledge the new policy before Jetstream
		// commits it. Configuration or reachability failures are dependency
		// errors, not storage faults.
		status = 503
		code = "policy_mirror_unavailable"
	}
	reply(w, status, map[string]string{"error": code})
}
func (h *Handler) setPolicy(w http.ResponseWriter, r *http.Request) {
	var input struct {
		ExpectedRevision uint64    `json:"expectedRevision"`
		Collections      *[]string `json:"collections"`
	}
	if !decode(w, r, &input) {
		return
	}
	if input.Collections == nil {
		reply(w, 400, map[string]string{"error": "collections_required"})
		return
	}
	if _, err := selection.Normalize(*input.Collections); err != nil {
		reply(w, 400, map[string]string{"error": "invalid_collections"})
		return
	}
	policy, err := h.jobs.SetPolicy(r.Context(), input.ExpectedRevision, *input.Collections)
	if err != nil {
		failure(w, err)
		return
	}
	reply(w, 200, policy)
}
func (h *Handler) addSource(w http.ResponseWriter, r *http.Request) {
	var input struct {
		PDS            string `json:"pds"`
		SourceRevision uint64 `json:"sourceRevision,omitempty"`
	}
	if !decode(w, r, &input) {
		return
	}
	j, err := h.jobs.AddSourceWithRevision(input.PDS, input.SourceRevision)
	if err != nil {
		failure(w, err)
		return
	}
	job, viewErr := h.jobView(j)
	if viewErr != nil {
		failure(w, viewErr)
		return
	}
	reply(w, 202, job)
}
func (h *Handler) removeSource(w http.ResponseWriter, r *http.Request) {
	var input struct {
		PDS            string `json:"pds"`
		SourceRevision uint64 `json:"sourceRevision,omitempty"`
	}
	if !decode(w, r, &input) {
		return
	}
	if err := h.jobs.RemoveSourceWithRevision(input.PDS, input.SourceRevision); err != nil {
		failure(w, err)
		return
	}
	reply(w, 204, nil)
}
func (h *Handler) requestJob(w http.ResponseWriter, r *http.Request) {
	var input struct {
		PDS            string   `json:"pds"`
		Reason         string   `json:"reason"`
		RequestID      string   `json:"requestId,omitempty"`
		SourceRevision uint64   `json:"sourceRevision,omitempty"`
		DIDs           []string `json:"dids,omitempty"`
	}
	// A repository-recovery scope may carry up to 4,096 DIDs, which exceeds the
	// default control request limit.
	if !decodeWithin(w, r, &input, jobs.MaxRepositoryRecoveryRequestBytes) {
		return
	}
	// The recovery reason takes a DID scope and must never route through
	// RequestOnceWithSourceRevision, which rejects it for lacking one.
	var j jobs.Job
	var err error
	if input.Reason == jobs.ReasonRepositoryRecovery {
		j, err = h.jobs.RequestRepositoryRecovery(input.PDS, input.DIDs, input.RequestID)
	} else {
		j, err = h.jobs.RequestOnceWithSourceRevision(input.PDS, input.Reason, input.RequestID, input.SourceRevision)
	}
	if err != nil {
		failure(w, err)
		return
	}
	job, viewErr := h.jobView(j)
	if viewErr != nil {
		failure(w, viewErr)
		return
	}
	reply(w, 202, job)
}
func (h *Handler) cancelJob(w http.ResponseWriter, r *http.Request) {
	if err := h.jobs.TransitionOnce(r.PathValue("id"), jobs.Canceled, r.Header.Get("Idempotency-Key")); err != nil {
		failure(w, err)
		return
	}
	h.getJob(w, r)
}
func (h *Handler) retryJob(w http.ResponseWriter, r *http.Request) {
	if err := h.jobs.TransitionOnce(r.PathValue("id"), jobs.Pending, r.Header.Get("Idempotency-Key")); err != nil {
		failure(w, err)
		return
	}
	h.getJob(w, r)
}
func (h *Handler) listRepositoryDetails(w http.ResponseWriter, r *http.Request) {
	limit := 100
	if raw := r.URL.Query().Get("limit"); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < 1 || n > 200 {
			reply(w, http.StatusBadRequest, map[string]string{"error": "invalid_limit"})
			return
		}
		limit = n
	}
	snapshot, err := h.jobs.RepositoryDetails(r.PathValue("id"), r.URL.Query().Get("after"), limit)
	if err != nil {
		failure(w, err)
		return
	}
	detailJob := view(snapshot.Snapshot.Job, snapshot.Snapshot.CompletedRepos, snapshot.Snapshot.Diagnostics)
	reply(w, http.StatusOK, struct {
		Job          jobView                 `json:"job"`
		Repositories []jobs.RepositoryDetail `json:"repositories"`
		NextCursor   string                  `json:"nextCursor,omitempty"`
	}{detailJob, snapshot.Repositories, snapshot.NextCursor})
}

func (h *Handler) getJob(w http.ResponseWriter, r *http.Request) {
	job, err := h.jobViewByID(r.PathValue("id"))
	if err != nil {
		failure(w, err)
		return
	}
	reply(w, 200, job)
}

func (h *Handler) jobView(j jobs.Job) (jobView, error) {
	snapshots, err := h.jobs.DiagnosticSnapshots([]string{j.ID})
	if err != nil {
		return jobView{}, err
	}
	return view(snapshots[0].Job, snapshots[0].CompletedRepos, snapshots[0].Diagnostics), nil
}

func (h *Handler) jobViewByID(id string) (jobView, error) {
	snapshots, err := h.jobs.DiagnosticSnapshots([]string{id})
	if err != nil {
		return jobView{}, err
	}
	return view(snapshots[0].Job, snapshots[0].CompletedRepos, snapshots[0].Diagnostics), nil
}
func (h *Handler) listCoverage(w http.ResponseWriter, r *http.Request) {
	options, ok := parseCoverageOptions(r)
	if !ok {
		reply(w, 400, map[string]string{"error": "invalid_limit"})
		return
	}
	enabled, revisions, policy, history, diagnostics, err := h.jobs.StatusDiagnosticInputs()
	if err != nil {
		failure(w, err)
		return
	}
	snapshot := statusmodel.New(enabled, revisions, policy, history, diagnostics...)
	page, next := pageCoverageSources(snapshot.Items, options)
	items, err := h.coverageViews(page, diagnostics...)
	if err != nil {
		failure(w, err)
		return
	}
	snapshot.Items = nil
	snapshot.NextCursor = next
	if options.summary {
		summaries := make([]coverageSummaryView, 0, len(items))
		for _, item := range items {
			summaries = append(summaries, coverageSummary(item))
		}
		reply(w, 200, struct {
			Items         []coverageSummaryView `json:"items"`
			NextCursor    string                `json:"nextCursor,omitempty"`
			SchemaVersion int                   `json:"schemaVersion"`
			Scope         string                `json:"scope"`
			Policy        selection.Policy      `json:"policy"`
			Aggregate     statusmodel.Aggregate `json:"aggregate"`
		}{summaries, next, snapshot.SchemaVersion, snapshot.Scope, snapshot.Policy, snapshot.Aggregate})
		return
	}
	reply(w, 200, struct {
		Items         []coverageView        `json:"items"`
		NextCursor    string                `json:"nextCursor,omitempty"`
		SchemaVersion int                   `json:"schemaVersion"`
		Scope         string                `json:"scope"`
		Policy        selection.Policy      `json:"policy"`
		Aggregate     statusmodel.Aggregate `json:"aggregate"`
	}{items, next, snapshot.SchemaVersion, snapshot.Scope, snapshot.Policy, snapshot.Aggregate})
}

type coverageOptions struct {
	limit        int
	requestedPDS map[string]struct{}
	after        string
	summary      bool
}

func parseCoverageOptions(r *http.Request) (coverageOptions, bool) {
	limit := 100
	if raw := r.URL.Query().Get("limit"); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < 1 || n > 200 {
			return coverageOptions{}, false
		}
		limit = n
	}
	if len(r.URL.Query().Get("after")) > maxSnapshotRejectionPDSLength {
		return coverageOptions{}, false
	}
	requestedPDS, valid := snapshotRejectionPDSFilters(r.URL.Query()["pds"])
	if !valid {
		return coverageOptions{}, false
	}
	for _, pds := range r.URL.Query()["pds"] {
		if pds != "" {
			requestedPDS[pds] = struct{}{}
		}
	}
	return coverageOptions{
		limit:        limit,
		requestedPDS: requestedPDS,
		after:        r.URL.Query().Get("after"),
		summary:      r.URL.Query().Get("summary") == "1",
	}, true
}

// rejectionView deliberately contains only the bounded, non-payload fields in
// a durable snapshot rejection. It must not expose the ledger's storage keys.
type rejectionView struct {
	PDS            string    `json:"pds"`
	PolicyRevision uint64    `json:"policyRevision"`
	DID            string    `json:"did"`
	ListedRevision string    `json:"listedRevision"`
	Kind           string    `json:"kind"`
	Code           string    `json:"code"`
	RejectedAt     time.Time `json:"rejectedAt"`
}

type rejectionCursor rejectionView

func rejectionCursorFor(view rejectionView) string {
	encoded, _ := json.Marshal(rejectionCursor(view))
	return base64.RawURLEncoding.EncodeToString(encoded)
}

func parseRejectionCursor(value string) (rejectionCursor, bool) {
	if value == "" {
		return rejectionCursor{}, true
	}
	// Bound encoded input before base64 decoding can allocate its output.
	if len(value) > maxSnapshotRejectionAfterLength {
		return rejectionCursor{}, false
	}
	encoded, err := base64.RawURLEncoding.DecodeString(value)
	if err != nil {
		return rejectionCursor{}, false
	}
	var cursor rejectionCursor
	if json.Unmarshal(encoded, &cursor) != nil || cursor.PDS == "" || cursor.PolicyRevision == 0 || cursor.DID == "" || cursor.ListedRevision == "" || cursor.Kind == "" || cursor.Code == "" || cursor.RejectedAt.IsZero() {
		return rejectionCursor{}, false
	}
	return cursor, true
}

func compareRejection(a, b rejectionView) int {
	for _, values := range [][2]string{{a.PDS, b.PDS}, {a.DID, b.DID}, {a.ListedRevision, b.ListedRevision}, {a.Kind, b.Kind}} {
		if comparison := strings.Compare(values[0], values[1]); comparison != 0 {
			return comparison
		}
	}
	if a.PolicyRevision < b.PolicyRevision {
		return -1
	}
	if a.PolicyRevision > b.PolicyRevision {
		return 1
	}
	return 0
}

func snapshotRejectionView(rejection jobs.SnapshotRejection) rejectionView {
	return rejectionView{PDS: rejection.PDS, PolicyRevision: rejection.PolicyRevision, DID: rejection.DID, ListedRevision: rejection.ListedRevision, Kind: rejection.Kind, Code: rejection.Code, RejectedAt: rejection.RejectedAt}
}

type snapshotRejectionListOptions struct {
	limit        int
	after        rejectionCursor
	hasAfter     bool
	requestedPDS map[string]struct{}
}

func parseSnapshotRejectionListOptions(r *http.Request) (snapshotRejectionListOptions, string) {
	query := r.URL.Query()
	limit := 100
	if raw := query.Get("limit"); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < 1 || n > 200 {
			return snapshotRejectionListOptions{}, "invalid_limit"
		}
		limit = n
	}
	rawAfter := query.Get("after")
	cursor, ok := parseRejectionCursor(rawAfter)
	if !ok {
		return snapshotRejectionListOptions{}, "invalid_cursor"
	}
	requestedPDS, ok := snapshotRejectionPDSFilters(query["pds"])
	if !ok {
		return snapshotRejectionListOptions{}, "invalid_pds"
	}
	return snapshotRejectionListOptions{limit: limit, after: cursor, hasAfter: rawAfter != "", requestedPDS: requestedPDS}, ""
}

func snapshotRejectionViews(rejections []jobs.SnapshotRejection, requestedPDS map[string]struct{}) []rejectionView {
	all := make([]rejectionView, 0)
	for _, rejection := range rejections {
		if len(requestedPDS) > 0 {
			if _, found := requestedPDS[rejection.PDS]; !found {
				continue
			}
		}
		all = append(all, snapshotRejectionView(rejection))
	}
	sort.Slice(all, func(i, j int) bool { return compareRejection(all[i], all[j]) < 0 })
	return all
}

func pageSnapshotRejectionViews(all []rejectionView, after rejectionCursor, hasAfter bool, limit int) ([]rejectionView, string) {
	out := make([]rejectionView, 0, limit)
	for _, rejection := range all {
		if hasAfter && compareRejection(rejection, rejectionView(after)) <= 0 {
			continue
		}
		if len(out) == limit {
			return out, rejectionCursorFor(out[len(out)-1])
		}
		out = append(out, rejection)
	}
	return out, ""
}

func (h *Handler) listSnapshotRejections(w http.ResponseWriter, r *http.Request) {
	options, errorCode := parseSnapshotRejectionListOptions(r)
	if errorCode != "" {
		reply(w, 400, map[string]string{"error": errorCode})
		return
	}
	all := snapshotRejectionViews(h.jobs.ListSnapshotRejections(), options.requestedPDS)
	out, next := pageSnapshotRejectionViews(all, options.after, options.hasAfter, options.limit)
	reply(w, 200, struct {
		Rejections []rejectionView `json:"rejections"`
		NextCursor string          `json:"nextCursor,omitempty"`
	}{out, next})
}

func snapshotRejectionPDSFilters(values []string) (map[string]struct{}, bool) {
	// Validate the repeated query values before allocating a map sized by
	// caller-controlled input.
	if len(values) > maxSnapshotRejectionPDSFilters {
		return nil, false
	}
	for _, pds := range values {
		if len(pds) > maxSnapshotRejectionPDSLength {
			return nil, false
		}
	}
	requestedPDS := make(map[string]struct{}, len(values))
	for _, pds := range values {
		if pds != "" {
			requestedPDS[pds] = struct{}{}
		}
	}
	return requestedPDS, true
}

func (h *Handler) listJobs(w http.ResponseWriter, r *http.Request) {
	limit := 100
	if raw := r.URL.Query().Get("limit"); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < 1 || n > 200 {
			reply(w, 400, map[string]string{"error": "invalid_limit"})
			return
		}
		limit = n
	}
	states, ok := jobStateFilter(r.URL.Query().Get("state"))
	if !ok {
		reply(w, 400, map[string]string{"error": "invalid_state"})
		return
	}
	// Jobs are listed newest run first, so the cursor is resolved by the position
	// of the last returned job ID rather than by comparing IDs.
	all := h.jobs.ListForDiagnostics()
	start := 0
	if after := r.URL.Query().Get("after"); after != "" {
		position := slices.IndexFunc(all, func(j jobs.Job) bool { return j.ID == after })
		if position < 0 {
			reply(w, 400, map[string]string{"error": "invalid_cursor"})
			return
		}
		start = position + 1
	}
	pds := r.URL.Query().Get("pds")
	selected := make([]jobs.Job, 0, limit)
	next := ""
	for _, j := range all[start:] {
		if pds != "" && j.PDS != pds {
			continue
		}
		if states != nil && !states[j.State] {
			continue
		}
		if len(selected) == limit {
			next = selected[len(selected)-1].ID
			break
		}
		selected = append(selected, j)
	}
	ids := make([]string, 0, len(selected))
	for _, j := range selected {
		ids = append(ids, j.ID)
	}
	snapshots, err := h.jobs.DiagnosticSnapshots(ids)
	if err != nil {
		failure(w, err)
		return
	}
	// A job can be claimed or finish between the listing capture and the
	// diagnostic snapshot, so recheck the state filter on the snapshot. The page
	// may then be short; nextCursor still resolves by position.
	snapshots = snapshotsInStates(snapshots, states)
	out := make([]jobView, 0, len(snapshots))
	for _, snapshot := range snapshots {
		out = append(out, view(snapshot.Job, snapshot.CompletedRepos, snapshot.Diagnostics))
	}
	reply(w, 200, struct {
		Jobs       []jobView `json:"jobs"`
		NextCursor string    `json:"nextCursor,omitempty"`
	}{out, next})
}

// snapshotsInStates keeps the snapshots whose job state the filter selects. A nil
// filter selects every state.
func snapshotsInStates(snapshots []jobs.JobDiagnosticSnapshot, states map[jobs.State]bool) []jobs.JobDiagnosticSnapshot {
	if states == nil {
		return snapshots
	}
	return slices.DeleteFunc(snapshots, func(snapshot jobs.JobDiagnosticSnapshot) bool { return !states[snapshot.Job.State] })
}

// jobStateFilter maps the optional job-list state query to the durable job
// states it selects. An empty value selects every state (nil map); "active"
// selects work that can still be canceled. Unknown values are rejected.
func jobStateFilter(raw string) (map[jobs.State]bool, bool) {
	switch state := jobs.State(raw); state {
	case "":
		return nil, true
	case "active":
		return map[jobs.State]bool{jobs.Pending: true, jobs.Running: true}, true
	case jobs.Pending, jobs.Running, jobs.Failed, jobs.Canceled, jobs.Incomplete, jobs.Complete:
		return map[jobs.State]bool{state: true}, true
	default:
		return nil, false
	}
}

// jobView reports bounded progress counters instead of embedding every DID in
// each response. Current-state coverage and historical coverage stay separate.
type jobView struct {
	ID              string           `json:"id"`
	PDS             string           `json:"pds"`
	SourceRevision  uint64           `json:"sourceRevision"`
	PolicyRevision  uint64           `json:"policyRevision"`
	Policy          selection.Policy `json:"policy"`
	Reason          string           `json:"reason"`
	State           jobs.State       `json:"state"`
	Attempts        int              `json:"attempts"`
	CompletedRepos  int              `json:"completedRepos"`
	TotalRepos      int              `json:"totalRepos"`
	TotalReposKnown bool             `json:"totalReposKnown"`
	Cursor          string           `json:"cursor"`
	ErrorCode       string           `json:"errorCode,omitempty"`
	LastFailure     *jobs.JobFailure `json:"lastFailure,omitempty"`
	CreatedAt       time.Time        `json:"createdAt"`
	StartedAt       time.Time        `json:"startedAt"`
	FinishedAt      time.Time        `json:"finishedAt"`
	LastProgressAt  *time.Time       `json:"lastProgressAt,omitempty"`
	Coverage        string           `json:"coverage"`
	// RecoveryDIDCount reports a recovery job's scope as a bounded counter, like
	// CompletedRepos, rather than embedding the DID list in every response.
	RecoveryDIDCount int                 `json:"recoveryDidCount,omitempty"`
	Diagnostics      jobs.JobDiagnostics `json:"diagnostics"`
}

func view(j jobs.Job, completedRepos int, diagnostics jobs.JobDiagnostics) jobView {
	return jobView{ID: j.ID, PDS: j.PDS, SourceRevision: j.SourceRevision, PolicyRevision: j.Policy.Revision, Policy: j.Policy, Reason: j.Reason, State: j.State, Attempts: j.Attempts, CompletedRepos: completedRepos, TotalRepos: j.TotalRepos, TotalReposKnown: j.TotalReposKnown, Cursor: j.Cursor, ErrorCode: j.ErrorCode, LastFailure: j.LastFailure, CreatedAt: j.CreatedAt, StartedAt: j.StartedAt, FinishedAt: j.FinishedAt, LastProgressAt: j.LastProgressAt, Coverage: j.Coverage, RecoveryDIDCount: len(j.RecoveryDIDs), Diagnostics: diagnostics}
}

type coverageView struct {
	statusmodel.Source
	LastProgressAt *time.Time           `json:"lastProgressAt,omitempty"`
	LastFailure    *jobs.JobFailure     `json:"lastFailure,omitempty"`
	Diagnostics    *jobs.JobDiagnostics `json:"diagnostics,omitempty"`
}

type coverageSummaryView = coverageView

func coverageSummary(view coverageView) coverageSummaryView { return view }

func pageCoverageSources(rows []statusmodel.Source, options coverageOptions) ([]statusmodel.Source, string) {
	page := make([]statusmodel.Source, 0, options.limit)
	for _, row := range rows {
		if row.PDS <= options.after {
			continue
		}
		if len(options.requestedPDS) > 0 {
			if _, found := options.requestedPDS[row.PDS]; !found {
				continue
			}
		}
		if len(page) == options.limit {
			return page, page[len(page)-1].PDS
		}
		page = append(page, row)
	}
	return page, ""
}

func (h *Handler) coverageViews(rows []statusmodel.Source, snapshots ...jobs.JobDiagnosticSnapshot) ([]coverageView, error) {
	byID := make(map[string]jobs.JobDiagnosticSnapshot, len(snapshots))
	for _, snapshot := range snapshots {
		byID[snapshot.Job.ID] = snapshot
	}
	items := make([]coverageView, 0, len(rows))
	for _, row := range rows {
		item := coverageView{Source: row}
		if snapshot, found := byID[row.JobID]; found && matchingCoverageSnapshot(row, snapshot.Job) {
			item.LastProgressAt = snapshot.Job.LastProgressAt
			item.LastFailure = snapshot.Job.LastFailure
			item.Diagnostics = &snapshot.Diagnostics
		}
		items = append(items, item)
	}
	return items, nil
}

func matchingCoverageSnapshot(row statusmodel.Source, job jobs.Job) bool {
	return row.MatchingJob && row.JobID == job.ID && row.PDS == job.PDS && row.SourceRevision == job.SourceRevision && row.Policy.Revision == job.Policy.Revision
}

func (h *Handler) listArchiveKeys(w http.ResponseWriter, r *http.Request) {
	reply(w, http.StatusOK, map[string]any{"keys": h.archiveKeys.List()})
}
func (h *Handler) createArchiveKey(w http.ResponseWriter, r *http.Request) {
	var in struct {
		Name                      string `json:"name"`
		Owner                     string `json:"owner"`
		RequestsPerMinute         int    `json:"requestsPerMinute"`
		ArchiveMegabytesPerMinute int    `json:"archiveMegabytesPerMinute"`
	}
	if !decode(w, r, &in) {
		return
	}
	key, token, err := h.archiveKeys.Create(in.Name, in.Owner, in.RequestsPerMinute, in.ArchiveMegabytesPerMinute)
	if err != nil {
		if errors.Is(err, archivekeys.ErrInvalid) {
			reply(w, http.StatusBadRequest, map[string]string{"error": "invalid_input"})
		} else {
			reply(w, http.StatusInternalServerError, map[string]string{"error": "persistence_error"})
		}
		return
	}
	reply(w, 201, map[string]any{"key": key, "token": token})
}
func (h *Handler) revokeArchiveKey(w http.ResponseWriter, r *http.Request) {
	if err := h.archiveKeys.Revoke(r.PathValue("id")); err != nil {
		if errors.Is(err, archivekeys.ErrNotFound) {
			reply(w, http.StatusNotFound, map[string]string{"error": "not_found"})
		} else {
			reply(w, http.StatusInternalServerError, map[string]string{"error": "persistence_error"})
		}
		return
	}
	reply(w, 204, nil)
}
