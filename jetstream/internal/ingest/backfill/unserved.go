// unserved.go repairs full-repo replacements whose serving PDS ships a
// getRepo CAR that omits record blocks its own MST still references. Such a
// CAR fails the completeness check forever, and the retry loop re-downloaded
// the whole repo at every interval without ever converging. The repair
// confirms each missing path against the PDS's own record API
// (com.atproto.repo.getRecord): a definitive RecordNotFound means the
// repository upstream serves is genuinely missing that record, so the
// replacement drops it — the reconciliation deletes any stale archived row,
// and the repo converges to what the PDS can actually serve (TECH-1011,
// porting alluvium c103e90's dropUnservedRecords for the fork-owned retry
// path; the atmos verifier's resync walk keeps its own handling).

package backfill

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/jcalabro/atmos"
	"github.com/jcalabro/atmos/api/comatproto"
	atmosbackfill "github.com/jcalabro/atmos/backfill"
	"github.com/jcalabro/atmos/cbor"
	"github.com/jcalabro/atmos/mst"
	atmosrepo "github.com/jcalabro/atmos/repo"
	"github.com/jcalabro/atmos/xrpc"
	"github.com/jcalabro/gt"
	"github.com/jcalabro/jttp"
)

// maxUnservedRecordConfirmations bounds how many missing record paths one
// repair may confirm via the PDS. A repo missing more than this is broken
// well past the point of a targeted repair: failing it keeps the ordinary
// retry classification (and its log line) instead of issuing dozens of
// record lookups per pass against a hostile upstream.
const maxUnservedRecordConfirmations = 32

// missingRecordPaths walks rp's MST and returns the record paths whose
// record block is absent from the served CAR (mst.ErrBlockNotFound on the
// value CID). A missing interior MST node fails the walk itself and is
// returned as an error: without the tree there is nothing to enumerate,
// let alone repair.
func missingRecordPaths(rp *atmosrepo.Repo) ([]string, error) {
	var missing []string
	err := rp.Tree.Walk(func(key string, val cbor.CID) error {
		if _, err := rp.Store.GetBlock(val); err != nil {
			if errors.Is(err, mst.ErrBlockNotFound) {
				missing = append(missing, key)
				return nil
			}
			return fmt.Errorf("backfill: read record block %s for %q: %w", val.String(), key, err)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return missing, nil
}

// recordExistsFunc reports whether the serving PDS's record API answers for
// one record path. exist=false must be a definitive RecordNotFound, not a
// transport failure.
type recordExistsFunc func(ctx context.Context, did atmos.DID, collection, rkey string) (bool, error)

// pdsRecordExists queries com.atproto.repo.getRecord against c.
func pdsRecordExists(c *xrpc.Client) recordExistsFunc {
	return func(ctx context.Context, did atmos.DID, collection, rkey string) (bool, error) {
		_, err := comatproto.RepoGetRecord(ctx, c, "", collection, string(did), rkey)
		if err == nil {
			return true, nil
		}
		var xErr *xrpc.Error
		if errors.As(err, &xErr) && xErr.Name == comatproto.ErrRepoGetRecord_RecordNotFound {
			return false, nil
		}
		if isRepoNotFoundError(err) || isRepoUnavailableError(err) {
			if xrpc.IsRateLimited(err) && xErr != nil {
				// Keep 429 rate-limit classification and Retry-After metadata
				// for host parking, while stripping any repo-state error name
				// so RecordRetryFailure never treats a rate-limited getRecord
				// response as terminal repo state.
				sanitized := *xErr
				sanitized.Name = "RateLimitExceeded"
				return false, &sanitized
			}
			// A getRecord confirmation error is not authoritative repo state;
			// strip terminal repo-state XRPC classification so RecordRetryFailure
			// keeps the DID retryable instead of marking an unrepaired repo
			// complete or unavailable.
			return false, errors.New(err.Error())
		}
		return false, err
	}
}

// resolveUnserved classifies missing record paths for one downloaded repo.
// It returns the set of MST keys the replacement may omit because the PDS
// itself confirms the records do not exist, or an error when the repair is
// not safe: too many missing paths, an MST node missing (unrepairable), a
// record the PDS still serves (its block omission is an upstream fault this
// must not paper over), or a failed confirmation (transient — the ordinary
// retry classification applies). Drop metrics and operator logging happen in
// tryRepo once the repaired replacement is durable and chain-advanced so
// deferred or failed attempts never double-count drops.
func (r *retryRunner) resolveUnserved(ctx context.Context, did atmos.DID, missing []string, exists recordExistsFunc) (map[string]struct{}, error) {
	if len(missing) > maxUnservedRecordConfirmations {
		r.cfg.Logger.WarnContext(ctx, "getRepo served too many missing record blocks to repair",
			"did", string(did),
			"missing", len(missing),
			"limit", maxUnservedRecordConfirmations,
		)
		return nil, fmt.Errorf("backfill: retry: getRepo served %d missing record blocks for %s (repair limit %d)", len(missing), string(did), maxUnservedRecordConfirmations)
	}

	unserved := make(map[string]struct{}, len(missing))
	for _, key := range missing {
		collection, rkey, reason := splitRecordPath(key)
		if reason != "" {
			return nil, fmt.Errorf("backfill: retry: missing block for unparseable MST path %q", key)
		}
		found, err := exists(ctx, did, collection, rkey)
		if err != nil {
			return nil, fmt.Errorf("backfill: retry: confirm missing record %s: %w", key, err)
		}
		if found {
			// The PDS serves the record but its CAR omits the block: a
			// sync/record API disagreement that dropping would corrupt.
			return nil, fmt.Errorf("backfill: retry: PDS serves record %s but the getRepo CAR omits its block", key)
		}
		unserved[key] = struct{}{}
	}
	return unserved, nil
}

// NewHostXRPCClientBuilder returns the direct-PDS xrpc client builder for the
// PDS-confirmed unserved-record check (com.atproto.repo.getRecord, TECH-1011).
// It mirrors NewHostClientBuilder's loopback dev-relay exception and keeps
// jttp's strict SSRF protection, no-proxy policy, and a pinned-address guarded
// dialer (matching atmos's default host client builder) to close DNS-rebinding
// TOCTOU.
func NewHostXRPCClientBuilder(relayURL string, httpClient *http.Client) func(string) (*xrpc.Client, error) {
	relayParsed, _ := url.Parse(relayURL)
	strict := jttp.New(append(xrpc.BulkDownloadOpts(),
		jttp.WithStrictSSRFProtection(),
		jttp.WithNoProxy(),
		jttp.WithDialContext(guardedDialContext),
	)...)
	return func(hostname string) (*xrpc.Client, error) {
		if relayParsed != nil && relayParsed.Scheme == "http" && strings.EqualFold(hostname, relayParsed.Host) && isLoopbackHost(relayParsed.Hostname()) {
			return &xrpc.Client{Host: (&url.URL{Scheme: relayParsed.Scheme, Host: hostname}).String(), HTTPClient: gt.Some(httpClient), Retry: gt.Some(xrpc.RetryPolicy{MaxAttempts: gt.Some(1)})}, nil
		}
		if err := atmosbackfill.ValidateHostname(hostname); err != nil {
			return nil, err
		}
		return &xrpc.Client{
			Host:       "https://" + strings.ToLower(hostname),
			HTTPClient: gt.Some(strict),
			Retry:      gt.Some(xrpc.RetryPolicy{MaxAttempts: gt.Some(1)}),
		}, nil
	}
}

func blockedDialIP(ip net.IP) bool {
	if ip == nil {
		return true
	}
	if ip.IsLoopback() || ip.IsLinkLocalUnicast() || ip.IsMulticast() ||
		ip.IsUnspecified() || ip.IsPrivate() {
		return true
	}
	if ip4 := ip.To4(); ip4 != nil {
		if ip4[0] == 0 || ip4.Equal(net.IPv4bcast) {
			return true
		}
		if ip4[0] == 100 && ip4[1]&0xc0 == 0x40 { // 100.64.0.0/10
			return true
		}
		if ip4[0] == 198 && ip4[1]&0xfe == 18 { // 198.18.0.0/15
			return true
		}
	}
	return false
}

func guardedDialContext(ctx context.Context, network, address string) (net.Conn, error) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	host, port, err := net.SplitHostPort(address)
	if err != nil {
		return nil, err
	}
	var addrs []net.IPAddr
	if ip := net.ParseIP(host); ip != nil {
		addrs = []net.IPAddr{{IP: ip}}
	} else {
		addrs, err = net.DefaultResolver.LookupIPAddr(ctx, host)
		if err != nil {
			return nil, err
		}
	}
	if len(addrs) == 0 {
		return nil, fmt.Errorf("backfill: resolve %s: no addresses", host)
	}
	for _, addr := range addrs {
		if blockedDialIP(addr.IP) {
			return nil, fmt.Errorf("backfill: refusing to dial %s: resolves to blocked address %s", host, addr.IP)
		}
	}
	dialer := net.Dialer{KeepAlive: 30 * time.Second}
	deadline, hasDeadline := ctx.Deadline()
	var lastErr error
	for i, addr := range addrs {
		dialCtx := ctx
		var dialCancel context.CancelFunc
		if hasDeadline {
			remaining := time.Until(deadline)
			if remaining <= 0 {
				if lastErr != nil {
					return nil, lastErr
				}
				return nil, ctx.Err()
			}
			if perAddr := remaining / time.Duration(len(addrs)-i); perAddr > 0 {
				dialCtx, dialCancel = context.WithTimeout(ctx, perAddr)
			}
		}
		conn, err := dialer.DialContext(dialCtx, network, net.JoinHostPort(addr.IP.String(), port))
		if dialCancel != nil {
			dialCancel()
		}
		if err == nil {
			return conn, nil
		}
		lastErr = err
	}
	return nil, lastErr
}

// incompleteCARError shapes a completeness failure the repair cannot handle
// (missing MST node, or a block-store read error) the way Repo.CheckComplete
// shaped it before: wrapped in io.ErrUnexpectedEOF so the existing transient
// download classification is preserved unchanged.
func incompleteCARError(cause error) error {
	if errors.Is(cause, mst.ErrBlockNotFound) && !errors.Is(cause, io.ErrUnexpectedEOF) {
		return fmt.Errorf("backfill: retry: getRepo CAR incomplete: %w: %w", io.ErrUnexpectedEOF, cause)
	}
	return cause
}
