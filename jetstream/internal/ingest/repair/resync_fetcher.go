package repair

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"regexp"
	"slices"
	"time"

	"github.com/bluesky-social/jetstream/internal/hypercerts/policygate"
	"github.com/bluesky-social/jetstream/segment"
	"github.com/jcalabro/atmos"
	"github.com/jcalabro/atmos/api/comatproto"
	"github.com/jcalabro/atmos/cbor"
	"github.com/jcalabro/atmos/identity"
	atmosrepo "github.com/jcalabro/atmos/repo"
	atmossync "github.com/jcalabro/atmos/sync"
	"github.com/jcalabro/atmos/xrpc"
)

// DefaultFetchTimeout bounds one repair getRepo download when the caller does
// not set ResyncNoteFetcherConfig.Timeout.
const DefaultFetchTimeout = 2 * time.Minute

// FetchedRepo is the successful result of one repair fetch. Rev and DataCID
// come from the fetched commit itself, not from the verifier's chain state, so
// a live commit arriving during the download cannot make the fetch stale. Ops
// is retained for staging re-projection under the current policy collections.
type FetchedRepo struct {
	Rev        string
	DataCID    string
	Ops        []atmossync.VerifierOp
	Rows       []segment.Event
	Projection ResyncProjectionStats
}

// ResyncNoteFetcherConfig configures the direct getRepo repair fetcher.
// Directory is the same identity directory the verifier uses; SyncClient is a
// plain atmos sync client for the relay URL that does not use the verifier's
// #sync intercepting transport. Collections explicitly fixes the selected set
// for a fetch with no coordinator policy; nil resolves the coordinator's active
// policy dynamically, or falls back to validation-only (read all blocks, emit no
// rows) when no policy is available. Staging always re-projects retained Ops
// with the policy current at staging.
type ResyncNoteFetcherConfig struct {
	Directory   *identity.Directory
	SyncClient  *atmossync.Client
	Coordinator *Coordinator
	Collections []string
	Timeout     time.Duration
	Now         func() time.Time
}

type ResyncNoteFetcher struct {
	directory      *identity.Directory
	syncClient     *atmossync.Client
	collections    []string
	hasCollections bool
	coordinator    *Coordinator
	timeout        time.Duration
	now            func() time.Time
}

// fetchSelection is the collection selection used for one fetch. known is false
// only for validation-only fetches with neither a coordinator policy nor
// explicit config collections. policyBacked means the coordinator owns the
// selection and it must be rechecked for policy changes before staging.
type fetchSelection struct {
	collections  []string
	known        bool
	policyBacked bool
}

func NewResyncNoteFetcher(cfg ResyncNoteFetcherConfig) (*ResyncNoteFetcher, error) {
	if cfg.Directory == nil {
		return nil, errors.New("repair: resync fetcher: Directory is required")
	}
	if cfg.SyncClient == nil {
		return nil, errors.New("repair: resync fetcher: SyncClient is required")
	}
	timeout := cfg.Timeout
	if timeout <= 0 {
		timeout = DefaultFetchTimeout
	}
	now := cfg.Now
	if now == nil {
		now = time.Now
	}
	return &ResyncNoteFetcher{
		directory: cfg.Directory, syncClient: cfg.SyncClient,
		collections:    append([]string(nil), cfg.Collections...),
		hasCollections: cfg.Collections != nil,
		coordinator:    cfg.Coordinator, timeout: timeout, now: now,
	}, nil
}

// Fetch downloads one repository directly through getRepo with its own
// timeout, validates DID/rev/data/signature, checks the note's rev bounds only,
// and builds replacement ops. It does not read or advance verifier chain state:
// newer live commits during the download are preserved by the snapshot
// publisher's merge and ratchet-only chain advancement.
func selectedCollectionSet(selection fetchSelection) map[string]struct{} {
	selected := make(map[string]struct{}, len(selection.collections))
	if selection.known {
		for _, collection := range selection.collections {
			selected[collection] = struct{}{}
		}
	}
	return selected
}

func (f *ResyncNoteFetcher) loadResyncRepo(ctx, fetchCtx context.Context, did string) (*atmosrepo.Repo, *atmosrepo.Commit, io.ReadCloser, FetchOutcome, error) {
	body, err := f.syncClient.GetRepoStream(fetchCtx, atmos.DID(did), "")
	if err != nil {
		return nil, nil, nil, classifyFetchError(ctx, fetchCtx, err), err
	}
	rp, commit, err := atmosrepo.LoadFromCAR(bufio.NewReader(body))
	if err != nil {
		_ = body.Close()
		if fetchCtx.Err() != nil && ctx.Err() == nil {
			return nil, nil, nil, FetchOutcome{Code: "timeout"}, err
		}
		return nil, nil, nil, FetchOutcome{Code: "resync_failed"}, err
	}
	return rp, commit, body, FetchOutcome{}, nil
}

func (f *ResyncNoteFetcher) validateFetchCommit(fetchCtx context.Context, did string, commit *atmosrepo.Commit) (FetchOutcome, error) {
	if err := f.validateFetchedCommit(fetchCtx, did, commit); err != nil {
		if _, ok := errors.AsType[*atmossync.SignatureError](err); ok {
			return FetchOutcome{Code: "signature", FixedDelay: FetchHardDelay}, err
		}
		return FetchOutcome{Code: "invalid_repo"}, err
	}
	return FetchOutcome{}, nil
}

func checkFetchRevBounds(need Need, did, rev string) (FetchOutcome, error) {
	if need.RequiredRev != "" && rev < need.RequiredRev {
		err := fmt.Errorf("repair: fetched rev %s for %s is older than required rev %s; retrying",
			rev, did, need.RequiredRev)
		return FetchOutcome{Code: "rev_too_old"}, err
	}
	if need.AfterRev != "" && rev <= need.AfterRev {
		err := fmt.Errorf("repair: fetched rev %s for %s is not after %s; retrying",
			rev, did, need.AfterRev)
		return FetchOutcome{Code: "rev_too_old"}, err
	}
	return FetchOutcome{}, nil
}

func (f *ResyncNoteFetcher) fetchVerifierOps(rp *atmosrepo.Repo, did, rev string, selection fetchSelection) ([]atmossync.VerifierOp, error) {
	selected := selectedCollectionSet(selection)
	ops := make([]atmossync.VerifierOp, 0)
	walkErr := rp.Tree.Walk(func(key string, val cbor.CID) error {
		col, rkey := atmosrepo.SplitMSTKey(key)
		op := atmossync.VerifierOp{
			Action:     atmos.ActionResync,
			Collection: atmos.NSID(col),
			RKey:       atmos.RecordKey(rkey),
			Repo:       atmos.DID(did),
			Rev:        atmos.TID(rev),
			CID:        val,
		}
		_, wanted := selected[col]
		if !selection.known || wanted {
			data, err := rp.Store.GetBlock(val)
			if err != nil {
				return fmt.Errorf("walk %w", err)
			}
			op.BlockData = data
		}
		ops = append(ops, op)
		return nil
	})
	if walkErr != nil {
		return nil, walkErr
	}
	return ops, nil
}

func projectFetchedResyncOps(ops []atmossync.VerifierOp, did, rev string, collections []string) ([]segment.Event, ResyncProjectionStats, error) {
	var rows []segment.Event
	opIter := retainedResyncOpsIter(ops)
	stats, projErr := ProjectResyncRows(opIter, ResyncProjectionConfig{
		DID: did, Rev: rev, Collections: collections,
	}, func(row segment.Event) error {
		rows = append(rows, row)
		return nil
	})
	if projErr != nil {
		return nil, stats, projErr
	}
	return rows, stats, nil
}

func retainedResyncOpsIter(ops []atmossync.VerifierOp) func(yield func(ResyncOp, error) bool) {
	return func(yield func(ResyncOp, error) bool) {
		for _, op := range ops {
			if !yield(ResyncOp{
				Action: op.Action, Collection: op.Collection, RKey: op.RKey,
				Repo: op.Repo, Rev: op.Rev, CID: op.CID, BlockData: op.BlockData,
			}, nil) {
				return
			}
		}
	}
}

func projectStagedResyncOps(did, rev string, witnessedAt int64, marker []byte, collections []string, retainedOps []atmossync.VerifierOp, emit func(segment.Event) error) error {
	_, err := ProjectResyncRows(retainedResyncOpsIter(retainedOps), ResyncProjectionConfig{
		DID: did, Rev: rev, WitnessedAt: witnessedAt,
		Collections: collections, MarkerPayload: marker,
	}, emit)
	return err
}

func repairNeedResyncRequest(need Need, did, rev string, token uint64, witnessedAt int64, marker []byte, fetched *FetchedRepo, selection fetchSelection, capturedCollections []string) ResyncRequest {
	return ResyncRequest{
		DID: did, Rev: rev, EnvelopePayload: marker,
		MarkerCursor: 0, Source: "repair_need", Reason: need.Reason,
		ChainDataCID: fetched.DataCID, UnblockChain: true,
		NoteToken: token, WitnessedAt: witnessedAt,
		Iterate: func(collections []string, emit func(segment.Event) error) error {
			if selection.policyBacked && !slices.Equal(unordered(collections), unordered(capturedCollections)) {
				return fmt.Errorf("%w: staging collections %v do not match fetched collections %v",
					policygate.ErrPolicyChanged, collections, capturedCollections)
			}
			return projectStagedResyncOps(did, rev, witnessedAt, marker, collections, fetched.Ops, emit)
		},
	}
}

func (f *ResyncNoteFetcher) verifySelectionAfterFetch(ctx context.Context, selection fetchSelection) (FetchOutcome, error) {
	err := f.checkSelectionUnchanged(ctx, selection)
	if err == nil {
		return FetchOutcome{}, nil
	}
	if errors.Is(err, policygate.ErrPolicyChanged) {
		return FetchOutcome{Code: "policy_changed"}, err
	}
	return classifyFetchError(ctx, ctx, err), err
}

func (f *ResyncNoteFetcher) stageFetchedNeed(ctx context.Context, req ResyncRequest, fetched *FetchedRepo) (FetchOutcome, error) {
	handled, err := f.coordinator.InterceptRepairNeed(ctx, req)
	if err != nil {
		if errors.Is(err, policygate.ErrPolicyChanged) {
			return FetchOutcome{Code: "policy_changed"}, err
		}
		return FetchOutcome{Code: "stage_failed"}, err
	}
	if !handled {
		// A gate appeared concurrently; leave the note and retry later.
		return FetchOutcome{Deferred: true}, nil
	}
	return FetchOutcome{Fetched: fetched}, nil
}

// Fetch downloads one repository directly through getRepo with its own
// timeout, validates DID/rev/data/signature, checks the note's rev bounds only,
// and builds replacement ops. It does not read or advance verifier chain state:
// newer live commits during the download are preserved by the snapshot
// publisher's merge and ratchet-only chain advancement.
func (f *ResyncNoteFetcher) Fetch(ctx context.Context, need Need, token uint64) (FetchOutcome, error) {
	did := need.DID
	fetchCtx := ctx
	if f.timeout > 0 {
		var cancel context.CancelFunc
		fetchCtx, cancel = context.WithTimeout(ctx, f.timeout)
		defer cancel()
	}
	selection, err := f.captureSelection(fetchCtx)
	if err != nil {
		return classifyFetchError(ctx, fetchCtx, err), err
	}
	rp, commit, body, outcome, err := f.loadResyncRepo(ctx, fetchCtx, did)
	if err != nil {
		return outcome, err
	}
	defer func() { _ = body.Close() }()
	if outcome, err := f.validateFetchCommit(fetchCtx, did, commit); err != nil {
		return outcome, err
	}
	rev := commit.Rev
	if outcome, err := checkFetchRevBounds(need, did, rev); err != nil {
		return outcome, err
	}
	ops, err := f.fetchVerifierOps(rp, did, rev, selection)
	if err != nil {
		return FetchOutcome{Code: "resync_failed"}, err
	}
	rows, stats, err := projectFetchedResyncOps(ops, did, rev, selection.collections)
	if err != nil {
		return FetchOutcome{Code: "invalid_resync_rows"}, err
	}
	if outcome, err := f.verifySelectionAfterFetch(ctx, selection); err != nil {
		return outcome, err
	}
	fetched := &FetchedRepo{
		Rev: rev, DataCID: commit.Data.String(),
		Ops: ops, Rows: rows, Projection: stats,
	}
	if f.coordinator == nil {
		return FetchOutcome{Fetched: fetched}, nil
	}
	if f.coordinator.FetchSkipped(did) {
		// A gate/job already owns this DID: leave the note for a later retry
		// and drop the fetched data rather than entering the inbox path.
		return FetchOutcome{Deferred: true}, nil
	}
	now := f.now()
	markerEvt := &comatproto.SyncSubscribeRepos_Sync{
		DID: did, Rev: rev, Time: now.UTC().Format(time.RFC3339Nano),
	}
	marker, err := markerEvt.MarshalCBOR()
	if err != nil {
		return FetchOutcome{Code: "invalid_marker"}, fmt.Errorf("repair: marshal repair need sync marker: %w", err)
	}
	capturedCollections := slices.Clone(selection.collections)
	req := repairNeedResyncRequest(need, did, rev, token, now.UnixMicro(), marker, fetched, selection, capturedCollections)
	return f.stageFetchedNeed(ctx, req, fetched)
}

func (f *ResyncNoteFetcher) captureSelection(ctx context.Context) (fetchSelection, error) {
	if f.coordinator != nil {
		policy, ok, err := f.coordinator.capturePolicy(ctx)
		if err != nil {
			return fetchSelection{}, err
		}
		if ok {
			return fetchSelection{
				collections: policy.Collections, known: true, policyBacked: true,
			}, nil
		}
	}
	if f.hasCollections {
		return fetchSelection{collections: slices.Clone(f.collections), known: true}, nil
	}
	return fetchSelection{}, nil
}

func (f *ResyncNoteFetcher) checkSelectionUnchanged(ctx context.Context, selection fetchSelection) error {
	if !selection.policyBacked || f.coordinator == nil {
		return nil
	}
	policy, ok, err := f.coordinator.capturePolicy(ctx)
	if err != nil {
		return err
	}
	if !ok {
		return fmt.Errorf("%w: collection policy unavailable after fetch", policygate.ErrPolicyChanged)
	}
	if !slices.Equal(unordered(policy.Collections), unordered(selection.collections)) {
		return fmt.Errorf("%w: fetched collections %v no longer match active policy %v",
			policygate.ErrPolicyChanged, selection.collections, policy.Collections)
	}
	return nil
}

func (f *ResyncNoteFetcher) validateFetchedCommit(ctx context.Context, did string, commit *atmosrepo.Commit) error {
	if commit == nil {
		return errors.New("repair: fetched repo has no commit")
	}
	if commit.DID != did {
		return fmt.Errorf("repair: fetched commit DID %q does not match requested DID %q", commit.DID, did)
	}
	if commit.Version != 3 {
		return fmt.Errorf("repair: fetched commit version %d is unsupported (expected 3)", commit.Version)
	}
	if _, err := atmos.ParseTID(commit.Rev); err != nil {
		return fmt.Errorf("repair: fetched commit has invalid rev %q: %w", commit.Rev, err)
	}
	if !commit.Data.Defined() {
		return errors.New("repair: fetched commit has no data root")
	}
	return f.verifyCommitSignature(ctx, atmos.DID(did), commit)
}

func (f *ResyncNoteFetcher) verifyCommitSignature(ctx context.Context, did atmos.DID, c *atmosrepo.Commit) error {
	id, err := f.directory.LookupDID(ctx, did)
	if err != nil {
		return fmt.Errorf("repair: resolve %s: %w", did, err)
	}
	pubkey, keyErr := id.PublicKey()
	if keyErr == nil {
		if c.VerifySignature(pubkey) == nil {
			return nil
		}
	}
	// First check failed; purge and retry once for key rotation, matching
	// atmos's verifier signature path.
	f.directory.Purge(ctx, did)
	id2, err := f.directory.LookupDID(ctx, did)
	if err != nil {
		return fmt.Errorf("repair: re-resolve %s after purge: %w", did, err)
	}
	pubkey2, keyErr2 := id2.PublicKey()
	if keyErr2 != nil {
		return &atmossync.SignatureError{DID: did, Rev: c.Rev, Cause: keyErr2}
	}
	if err := c.VerifySignature(pubkey2); err != nil {
		return &atmossync.SignatureError{DID: did, Rev: c.Rev, KeyDID: pubkey2.DIDKey(), Cause: err}
	}
	return nil
}

var repoNotFoundMessageRE = regexp.MustCompile(`(?i)\brepo not found\b`)

func classifyXRPCFetchError(err error) (FetchOutcome, bool) {
	xerr, ok := errors.AsType[*xrpc.Error](err)
	if !ok {
		return FetchOutcome{}, false
	}
	switch xerr.Name {
	case "RepoDeactivated":
		return FetchOutcome{Code: "repo_deactivated", FixedDelay: FetchHardDelay}, true
	case "RepoTakendown":
		return FetchOutcome{Code: "repo_takendown", FixedDelay: FetchHardDelay}, true
	case "RepoSuspended":
		return FetchOutcome{Code: "repo_suspended", FixedDelay: FetchHardDelay}, true
	case "RepoNotFound":
		return FetchOutcome{Code: "repo_not_found", FixedDelay: FetchHardDelay}, true
	case "NotFound":
		if repoNotFoundMessageRE.MatchString(xerr.Message) {
			return FetchOutcome{Code: "repo_not_found", FixedDelay: FetchHardDelay}, true
		}
	}
	if xerr.StatusCode == 429 {
		return FetchOutcome{Code: "rate_limited"}, true
	}
	return FetchOutcome{}, false
}

func classifyAtmosFetchError(err error) (FetchOutcome, bool) {
	if _, ok := errors.AsType[*atmossync.AccountInactiveError](err); ok {
		return FetchOutcome{Code: "account_inactive", FixedDelay: FetchHardDelay}, true
	}
	if _, ok := errors.AsType[*atmossync.ResyncRateLimitedError](err); ok {
		return FetchOutcome{Code: "rate_limited"}, true
	}
	if _, ok := errors.AsType[*atmossync.RevRegressionError](err); ok {
		return FetchOutcome{Code: "rev_regression"}, true
	}
	if _, ok := errors.AsType[*atmossync.SignatureError](err); ok {
		return FetchOutcome{Code: "signature", FixedDelay: FetchHardDelay}, true
	}
	return FetchOutcome{}, false
}

func classifyFetchError(parent, fetchCtx context.Context, err error) FetchOutcome {
	if err == nil {
		return FetchOutcome{}
	}
	if fetchCtx.Err() != nil && parent.Err() == nil && errors.Is(fetchCtx.Err(), context.DeadlineExceeded) {
		return FetchOutcome{Code: "timeout"}
	}
	if outcome, ok := classifyXRPCFetchError(err); ok {
		return outcome
	}
	if outcome, ok := classifyAtmosFetchError(err); ok {
		return outcome
	}
	if errors.Is(err, atmossync.ErrResyncTimeout) || errors.Is(err, context.DeadlineExceeded) {
		return FetchOutcome{Code: "timeout"}
	}
	if errors.Is(err, context.Canceled) {
		return FetchOutcome{Code: "canceled"}
	}
	return FetchOutcome{Code: "resync_failed"}
}

var _ NoteFetcher = (*ResyncNoteFetcher)(nil)
