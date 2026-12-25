package repair

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"

	"github.com/jcalabro/atmos"
	atmossync "github.com/jcalabro/atmos/sync"
)

// SyncBookingError aborts a #sync fetch after the request was intercepted and
// a durable repair need was booked. Unwrap yields a *RevRegressionError so
// atmos's resyncRetryable returns false and its async resync queue is never
// used.
type SyncBookingError struct {
	DID        string
	BookingErr error
}

func (e *SyncBookingError) Error() string {
	if e.BookingErr != nil {
		return fmt.Sprintf("repair: #sync fetch for %s was intercepted to book a durable repair note, but booking failed: %v", e.DID, e.BookingErr)
	}
	return fmt.Sprintf("repair: #sync fetch for %s was intercepted; a durable repair note is booked and repair workers fetch later", e.DID)
}

func (e *SyncBookingError) Unwrap() error {
	return &atmossync.RevRegressionError{DID: atmos.DID(e.DID)}
}

// IsBookedFailure reports whether err is one of the verification or #sync
// failures the coordinator books and reports through the summarised
// verification-failure log. Stream-error accounting must not double-count or
// log one line per such event as a decode error.
func IsBookedFailure(err error) bool {
	if err == nil {
		return false
	}
	if _, as := errors.AsType[*SyncBookingError](err); as {
		return true
	}
	_, _, _, ok := VerificationFailureNeed(err)
	return ok
}

// RequireSyncRepair books a #sync need with afterRev equal to the current
// durable chain rev (empty on first sighting). It always bumps the token.
func (c *Coordinator) RequireSyncRepair(did, reason string) error {
	afterRev := ""
	if c.cfg.SyncStateStore != nil {
		state, err := c.cfg.SyncStateStore.LoadChain(context.Background(), atmos.DID(did))
		if err != nil {
			bookingErr := c.needs.noteBookingFailure(did, reason, fmt.Errorf("load chain state: %w", err))
			c.blockChainAfterBookingFailure(did)
			return bookingErr
		}
		if state != nil {
			afterRev = state.Rev
		}
	}
	err := c.needs.RequireSyncRepair(did, reason, afterRev)
	if err != nil {
		c.blockChainAfterBookingFailure(did)
	}
	c.refreshNeedCount()
	return err
}

// SyncInterceptTransport is the verifier's outermost getRepo transport. When
// a coordinator is present, verifier-originated com.atproto.sync.getRepo calls
// do no network I/O: they book a durable repair need with afterRev set to the
// current chain rev, then return a *SyncBookingError. Other paths pass through
// to Base. Repair workers use their own plain sync client, not this transport.
type SyncInterceptTransport struct {
	Base  http.RoundTripper
	Coord *Coordinator
}

func NewSyncInterceptTransport(base http.RoundTripper, coord *Coordinator) *SyncInterceptTransport {
	if base == nil {
		base = http.DefaultTransport
	}
	return &SyncInterceptTransport{Base: base, Coord: coord}
}

func (t *SyncInterceptTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	base := t.Base
	if base == nil {
		base = http.DefaultTransport
	}
	if req == nil || req.URL == nil || t.Coord == nil ||
		!strings.HasSuffix(req.URL.Path, "/xrpc/com.atproto.sync.getRepo") {
		return base.RoundTrip(req)
	}
	did := req.URL.Query().Get("did")
	bookingErr := t.Coord.RequireSyncRepair(did, "sync_event")
	return nil, &SyncBookingError{DID: did, BookingErr: bookingErr}
}
