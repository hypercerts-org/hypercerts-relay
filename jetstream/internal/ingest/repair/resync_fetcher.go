package repair

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"regexp"
	"time"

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
// #sync intercepting transport. Collections may be nil for a validation-only
// fetch; staging always re-projects retained Ops with the current policy.
type ResyncNoteFetcherConfig struct {
	Directory   *identity.Directory
	SyncClient  *atmossync.Client
	Coordinator *Coordinator
	Collections []string
	Timeout     time.Duration
	Now         func() time.Time
}

type ResyncNoteFetcher struct {
	directory   *identity.Directory
	syncClient  *atmossync.Client
	collections []string
	coordinator *Coordinator
	timeout     time.Duration
	now         func() time.Time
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
		collections: append([]string(nil), cfg.Collections...),
		coordinator: cfg.Coordinator, timeout: timeout, now: now,
	}, nil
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
	body, err := f.syncClient.GetRepoStream(fetchCtx, atmos.DID(did), "")
	if err != nil {
		return classifyFetchError(ctx, fetchCtx, err), err
	}
	defer func() { _ = body.Close() }()

	rp, commit, err := atmosrepo.LoadFromCAR(bufio.NewReader(body))
	if err != nil {
		if fetchCtx.Err() != nil && ctx.Err() == nil {
			return FetchOutcome{Code: "timeout"}, err
		}
		return FetchOutcome{Code: "resync_failed"}, err
	}
	if err := f.validateFetchedCommit(fetchCtx, did, commit); err != nil {
		if _, ok := errors.AsType[*atmossync.SignatureError](err); ok {
			return FetchOutcome{Code: "signature", FixedDelay: FetchHardDelay}, err
		}
		return FetchOutcome{Code: "invalid_repo"}, err
	}
	rev := commit.Rev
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

	ops := make([]atmossync.VerifierOp, 0)
	walkErr := rp.Tree.Walk(func(key string, val cbor.CID) error {
		col, rkey := atmosrepo.SplitMSTKey(key)
		data, err := rp.Store.GetBlock(val)
		if err != nil {
			return fmt.Errorf("walk %w", err)
		}
		ops = append(ops, atmossync.VerifierOp{
			Action:     atmos.ActionResync,
			Collection: atmos.NSID(col),
			RKey:       atmos.RecordKey(rkey),
			Repo:       atmos.DID(did),
			Rev:        atmos.TID(rev),
			CID:        val,
			BlockData:  data,
		})
		return nil
	})
	if walkErr != nil {
		return FetchOutcome{Code: "resync_failed"}, walkErr
	}

	var rows []segment.Event
	opIter := func(yield func(ResyncOp, error) bool) {
		for _, op := range ops {
			if !yield(ResyncOp{
				Action: op.Action, Collection: op.Collection, RKey: op.RKey,
				Repo: op.Repo, Rev: op.Rev, CID: op.CID, BlockData: op.BlockData,
			}, nil) {
				return
			}
		}
	}
	stats, projErr := ProjectResyncRows(opIter, ResyncProjectionConfig{
		DID: did, Rev: rev, Collections: f.collections,
	}, func(row segment.Event) error {
		rows = append(rows, row)
		return nil
	})
	if projErr != nil {
		return FetchOutcome{Code: "invalid_resync_rows"}, projErr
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
	witnessedAt := now.UnixMicro()
	retainedOps := ops
	req := ResyncRequest{
		DID: did, Rev: rev, EnvelopePayload: marker,
		MarkerCursor: 0, Source: "repair_need", Reason: need.Reason,
		ChainDataCID: fetched.DataCID, UnblockChain: true,
		NoteToken: token, WitnessedAt: witnessedAt,
		Iterate: func(collections []string, emit func(segment.Event) error) error {
			iter := func(yield func(ResyncOp, error) bool) {
				for _, op := range retainedOps {
					if !yield(ResyncOp{
						Action: op.Action, Collection: op.Collection, RKey: op.RKey,
						Repo: op.Repo, Rev: op.Rev, CID: op.CID, BlockData: op.BlockData,
					}, nil) {
						return
					}
				}
			}
			_, err := ProjectResyncRows(iter, ResyncProjectionConfig{
				DID: did, Rev: rev, WitnessedAt: witnessedAt,
				Collections: collections, MarkerPayload: marker,
			}, emit)
			return err
		},
	}
	handled, err := f.coordinator.InterceptRepairNeed(ctx, req)
	if err != nil {
		return FetchOutcome{Code: "stage_failed"}, err
	}
	if !handled {
		// A gate appeared concurrently; leave the note and retry later.
		return FetchOutcome{Deferred: true}, nil
	}
	return FetchOutcome{Fetched: fetched}, nil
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
		if sigErr := c.VerifySignature(pubkey); sigErr == nil {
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

func classifyFetchError(parent, fetchCtx context.Context, err error) FetchOutcome {
	if err == nil {
		return FetchOutcome{}
	}
	if fetchCtx.Err() != nil && parent.Err() == nil && errors.Is(fetchCtx.Err(), context.DeadlineExceeded) {
		return FetchOutcome{Code: "timeout"}
	}
	if xerr, ok := errors.AsType[*xrpc.Error](err); ok {
		switch xerr.Name {
		case "RepoDeactivated":
			return FetchOutcome{Code: "repo_deactivated", FixedDelay: FetchHardDelay}
		case "RepoTakendown":
			return FetchOutcome{Code: "repo_takendown", FixedDelay: FetchHardDelay}
		case "RepoSuspended":
			return FetchOutcome{Code: "repo_suspended", FixedDelay: FetchHardDelay}
		case "RepoNotFound":
			return FetchOutcome{Code: "repo_not_found", FixedDelay: FetchHardDelay}
		case "NotFound":
			if repoNotFoundMessageRE.MatchString(xerr.Message) {
				return FetchOutcome{Code: "repo_not_found", FixedDelay: FetchHardDelay}
			}
		}
		if xerr.StatusCode == 429 {
			return FetchOutcome{Code: "rate_limited"}
		}
	}
	if _, ok := errors.AsType[*atmossync.AccountInactiveError](err); ok {
		return FetchOutcome{Code: "account_inactive", FixedDelay: FetchHardDelay}
	}
	if _, ok := errors.AsType[*atmossync.ResyncRateLimitedError](err); ok {
		return FetchOutcome{Code: "rate_limited"}
	}
	if _, ok := errors.AsType[*atmossync.RevRegressionError](err); ok {
		return FetchOutcome{Code: "rev_regression"}
	}
	if _, ok := errors.AsType[*atmossync.SignatureError](err); ok {
		return FetchOutcome{Code: "signature", FixedDelay: FetchHardDelay}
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
