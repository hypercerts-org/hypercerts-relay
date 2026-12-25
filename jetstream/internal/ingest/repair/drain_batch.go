package repair

import (
	"context"
	"errors"
	"slices"

	"github.com/bluesky-social/jetstream/internal/hypercerts/attribution"
	"github.com/bluesky-social/jetstream/internal/hypercerts/policygate"
	"github.com/bluesky-social/jetstream/internal/hypercerts/selection"
	"github.com/bluesky-social/jetstream/internal/ingest"
	"github.com/bluesky-social/jetstream/internal/ingest/syncstate"
	"github.com/bluesky-social/jetstream/internal/store"
	"github.com/bluesky-social/jetstream/segment"
	"github.com/cockroachdb/pebble"
	"github.com/jcalabro/atmos"
	"github.com/jcalabro/atmos/cbor"
)

const maxDrainCommitBatchRecords = 64

// peekInboxRecords returns up to limit inbox records in drain order without
// removing them. The caller re-reads blobs through applyInboxRecord or the
// batch path.
func (c *Coordinator) peekInboxRecords(did string, limit int) ([]*InboxRecord, error) {
	it, err := c.cfg.Store.NewIter(&pebble.IterOptions{
		LowerBound: inboxDIDPrefix(did), UpperBound: store.PrefixUpperBound(inboxDIDPrefix(did)),
	})
	if err != nil {
		return nil, err
	}
	defer func() { _ = it.Close() }()
	out := make([]*InboxRecord, 0, limit)
	for it.First(); it.Valid() && len(out) < limit; it.Next() {
		val, err := it.ValueAndErr()
		if err != nil {
			return nil, err
		}
		rec, err := decodeInbox(append([]byte(nil), val...))
		if err != nil {
			return nil, err
		}
		out = append(out, rec)
	}
	if err := it.Error(); err != nil {
		return nil, err
	}
	return out, nil
}

// tryApplyInboxCommitBatch groups consecutive simple commit inbox records into
// one writer append/final batch. It returns handled=false when the records do
// not satisfy the simple path; the caller then applies the first record through
// applyInboxRecord (which handles skips, roll-forward discards, attempted
// retries, syncs, account/identity, and quarantine).
func (c *Coordinator) tryApplyInboxCommitBatch(ctx context.Context, job *Job, candidates []*InboxRecord, advanceChain bool) (bool, error) {
	writer, err := c.writer()
	if err != nil {
		return false, err
	}
	maxEvents := writer.MaxEventsPerBlock()
	if maxEvents <= 0 {
		maxEvents = 1
	}
	recs := make([]*InboxRecord, 0, len(candidates))
	rowsByRec := make([][]segment.Event, 0, len(candidates))
	totalRows := 0
	for _, rec := range candidates {
		if rec.Kind != "commit" || rec.Rev == "" || rec.Attempted {
			break
		}
		if rec.RowCount > 0 && totalRows+rec.RowCount > maxEvents {
			if len(recs) == 0 {
				return false, nil
			}
			break
		}
		if len(recs) > 0 && rec.Rev <= recs[len(recs)-1].Rev {
			break
		}
		recs = append(recs, rec)
		rowsByRec = append(rowsByRec, nil)
		totalRows += rec.RowCount
	}
	if len(recs) < 2 {
		return false, nil
	}
	// Cheap eligibility checks run before reading/hashing any inbox blob, so
	// a skipped/blocked/archived batch does not re-read up to 64 records.
	did := recs[0].DID
	c.mu.Lock()
	currentFailure := ""
	skippedRev := job.SkippedRev
	if live := c.jobs[did]; live != nil {
		currentFailure = live.FailureCode
		if currentFailure == "worker_error" {
			currentFailure = ""
		}
		skippedRev = maxRev(skippedRev, live.SkippedRev)
	}
	c.mu.Unlock()
	if currentFailure != "" || skippedRev != "" {
		return false, nil
	}
	if noteFloor := c.noteRequiredRev(did); noteFloor != "" && job.SnapshotRev < noteFloor {
		return false, nil
	}
	if job.SnapshotRev != "" && recs[0].Rev <= job.SnapshotRev {
		return false, nil
	}
	_, precheckPolicy, err := c.lease(ctx)
	if err != nil {
		return false, err
	}
	_, precheckArchivedMaxRev, err := c.archiveLatestForInbox(ctx, writer, did, precheckPolicy.Collections)
	if err != nil {
		if errors.Is(err, ingest.ErrSnapshotStale) {
			return false, nil
		}
		return false, err
	}
	if precheckArchivedMaxRev != "" && recs[0].Rev <= precheckArchivedMaxRev {
		return false, nil
	}
	for i, rec := range recs {
		if rec.BlobPath == "" {
			rowsByRec[i] = nil
			continue
		}
		rows, info, err := c.readInboxBlob(rec)
		if err != nil || info.Rows != rec.RowCount || info.Bytes != rec.BlobBytes || len(rows) != rec.RowCount {
			return false, nil
		}
		rowsByRec[i] = rows
	}

	attempted := false
	retried := false
	for {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		lease, policy, err := c.lease(ctx)
		if err != nil {
			return false, err
		}
		full, err := c.fullPolicy(policy.Revision)
		if err != nil {
			return false, err
		}
		c.mu.Lock()
		currentFailure = ""
		skippedRev = job.SkippedRev
		if live := c.jobs[did]; live != nil {
			currentFailure = live.FailureCode
			if currentFailure == "worker_error" {
				currentFailure = ""
			}
			skippedRev = maxRev(skippedRev, live.SkippedRev)
		}
		c.mu.Unlock()
		if currentFailure != "" || skippedRev != "" {
			if attempted {
				return false, errors.New("repair: commit batch eligibility changed after marking attempts")
			}
			return false, nil
		}
		if noteFloor := c.noteRequiredRev(did); noteFloor != "" && job.SnapshotRev < noteFloor {
			if attempted {
				return false, errors.New("repair: commit batch note floor changed after marking attempts")
			}
			return false, nil
		}
		if job.SnapshotRev != "" && recs[0].Rev <= job.SnapshotRev {
			if attempted {
				return false, errors.New("repair: commit batch snapshot boundary changed after marking attempts")
			}
			return false, nil
		}
		_, archivedMaxRev, err := c.archiveLatestForInbox(ctx, writer, did, policy.Collections)
		if err != nil {
			if errors.Is(err, ingest.ErrSnapshotStale) {
				continue
			}
			return false, err
		}
		if archivedMaxRev != "" && recs[0].Rev <= archivedMaxRev {
			if attempted {
				return false, errors.New("repair: commit batch archive state changed after marking attempts")
			}
			return false, nil
		}

		allRows := make([]segment.Event, 0, totalRows)
		for _, rows := range rowsByRec {
			for i := range rows {
				row := rows[i]
				if row.Kind.IsCommit() && !slices.Contains(policy.Collections, row.Collection) {
					continue
				}
				allRows = append(allRows, row)
			}
		}

		var chainFinish func(bool)
		var finalizeChain func(*pebble.Batch) error
		if advanceChain && c.cfg.SyncStateStore != nil && !c.cfg.SyncStateStore.IsChainPromotionBlocked(atmos.DID(recs[0].DID)) {
			var lastRev string
			var lastCID cbor.CID
			for _, rec := range recs {
				if rec.DataCID == "" {
					continue
				}
				cid, parseErr := cbor.ParseCIDString(rec.DataCID)
				if parseErr != nil {
					continue
				}
				lastRev, lastCID = rec.Rev, cid
			}
			if lastRev != "" {
				stage, finish, err := c.cfg.SyncStateStore.StageRepairedChain(ctx, atmos.DID(recs[0].DID), lastRev, lastCID, false)
				if err != nil && !errors.Is(err, syncstate.ErrChainPromotionBlocked) {
					return false, err
				}
				if err == nil {
					finalizeChain, chainFinish = stage, finish
				}
			}
		}

		skipAppend := false
		if retried {
			present, err := writer.ArchiveContainsEvents(ctx, recs[0].DID, allRows)
			if err != nil {
				if chainFinish != nil {
					chainFinish(false)
				}
				if errors.Is(err, ingest.ErrSnapshotStale) {
					retried = true
					continue
				}
				return false, err
			}
			skipAppend = present
		}
		if !attempted {
			for _, rec := range recs {
				if err := c.markInboxAttempted(rec); err != nil {
					if chainFinish != nil {
						chainFinish(false)
					}
					return false, err
				}
			}
			attempted = true
		}

		metadata := c.metadataFor(full, attribution.ProvenanceLive)
		finalize := func(b *pebble.Batch) error {
			for _, rec := range recs {
				if err := b.Delete(inboxKey(rec.DID, rec.Seq), nil); err != nil {
					return err
				}
			}
			if finalizeChain != nil {
				return finalizeChain(b)
			}
			return nil
		}
		committed := false
		events := allRows
		if skipAppend {
			events = nil
		}
		err = c.withPolicyCommit(ctx, lease, policy, func(selection.Policy) error {
			return writer.AppendBatchFinalized(ctx, events, metadata, finalize, func(ok bool) {
				if chainFinish != nil {
					chainFinish(ok)
				}
				committed = ok
			})
		})
		if err != nil {
			if chainFinish != nil {
				chainFinish(false)
			}
			if errors.Is(err, policygate.ErrPolicyChanged) {
				retried = true
				continue
			}
			return false, err
		}
		if committed {
			archiveScanCacheFromContext(ctx).applyRows(recs[0].DID, policy.Collections, allRows)
			c.drainBatches.Add(1)
			c.inboxRecordsRemoved(recs)
		}
		return true, nil
	}
}

func (c *Coordinator) inboxRecordsRemoved(recs []*InboxRecord) {
	if len(recs) == 0 {
		return
	}
	did := recs[0].DID
	c.mu.Lock()
	if job := c.jobs[did]; job != nil {
		for _, rec := range recs {
			job.InboxRows = max(job.InboxRows-rec.rowCharge(), 0)
			job.InboxBytes = max(job.InboxBytes-rec.BlobBytes, 0)
		}
		job.UpdatedAt = c.now()
		if err := c.putJobLocked(job); err != nil {
			c.cfg.Logger.Warn("repair: persist inbox drain progress", "did", did, "err", err)
		}
	}
	c.broadcastLocked(did)
	c.mu.Unlock()
	for _, rec := range recs {
		c.removeInboxBlob(rec)
	}
}
