package live

import (
	"bytes"
	"context"

	"github.com/bluesky-social/jetstream/internal/ingest/repair"
	"github.com/bluesky-social/jetstream/segment"
	"github.com/jcalabro/atmos"
	"github.com/jcalabro/atmos/api/comatproto"
	"github.com/jcalabro/atmos/car"
	atmosrepo "github.com/jcalabro/atmos/repo"
	"github.com/jcalabro/atmos/streaming"
)

func evtDID(evt streaming.Event) string {
	switch {
	case evt.Commit != nil:
		return evt.Commit.Repo
	case evt.Identity != nil:
		return evt.Identity.DID
	case evt.Account != nil:
		return evt.Account.DID
	case evt.Sync != nil:
		return evt.Sync.DID
	default:
		return ""
	}
}

func (c *Consumer) captureGatedEvent(ctx context.Context, evt streaming.Event, segEvts []segment.Event, witnessedAt int64) (bool, error) {
	did := evtDID(evt)
	if did == "" {
		return false, nil
	}
	input := repair.InboxInput{DID: did, Seq: evt.Seq, WitnessedAt: witnessedAt}
	switch {
	case evt.Account != nil && len(segEvts) == 1 && segEvts[0].Kind == segment.KindAccount:
		input.Kind = "account"
		input.Rows = segEvts
	case evt.Identity != nil && len(segEvts) == 1 && segEvts[0].Kind == segment.KindIdentity:
		input.Kind = "identity"
		input.Rows = segEvts
	case evt.Commit != nil:
		input.Kind = "commit"
		input.Rev = evt.Commit.Rev
		input.DataCID = c.commitDataCID(ctx, evt.Commit)
		// Policy filtering happens in the coordinator under its captured
		// lease before any payload is written to a durable blob.
		input.Rows = append(input.Rows, segEvts...)
	default:
		return false, nil
	}
	outcome, err := c.cfg.Repair.TryEnqueueInbox(ctx, input)
	if err != nil {
		return false, err
	}
	switch outcome {
	case repair.InboxEnqueued:
		return true, nil
	case repair.InboxDuplicate:
		// The coordinator durably classified this event as a duplicate under
		// the same gate lock; do not re-derive that from a later IsGated read.
		switch input.Kind {
		case "account":
			c.cfg.Metrics.incReplayedAccountEventsDropped()
		case "identity":
			c.cfg.Metrics.incReplayedIdentityEventsDropped()
		}
		return true, nil
	case repair.InboxSkippedCommit:
		// The coordinator durably booked a note covering this commit before
		// returning, so the event is handled without entering the archive.
		return true, nil
	default:
		// Gate closed: fall back to the normal archive path safely.
		return false, nil
	}
}

func (c *Consumer) commitDataCID(ctx context.Context, commit *comatproto.SyncSubscribeRepos_Commit) string {
	if commit == nil {
		return ""
	}
	if c.cfg.SyncStateStore != nil {
		if state, err := c.cfg.SyncStateStore.LoadChain(ctx, atmos.DID(commit.Repo)); err == nil && state != nil && state.Rev == commit.Rev && state.Data.Defined() {
			return state.Data.String()
		}
	}
	if len(commit.Blocks) == 0 || commit.Commit.Link == "" {
		return ""
	}
	_, blocks, err := car.ReadAll(bytes.NewReader(commit.Blocks))
	if err != nil {
		return ""
	}
	for _, block := range blocks {
		if block.CID.String() != commit.Commit.Link {
			continue
		}
		decoded, err := atmosrepo.DecodeCommitCBOR(block.Data)
		if err != nil || decoded.Rev != commit.Rev || !decoded.Data.Defined() {
			continue
		}
		return decoded.Data.String()
	}
	return ""
}
