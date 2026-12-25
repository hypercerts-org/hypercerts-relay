package repair

import (
	"context"
	"slices"
	"strings"

	"github.com/bluesky-social/jetstream/internal/ingest"
	"github.com/bluesky-social/jetstream/segment"
)

type archiveScanCacheKey struct{}

type archiveScanEntry struct {
	latest map[string]segment.Event
	maxRev string
}

// archiveScanCache shares one ArchiveLatestRecordRevs scan across a single
// inbox drain pass. Commit appends update the cached per-key newest rows
// incrementally; sync publishes invalidate the DID so the next record
// refreshes from the archive.
type archiveScanCache struct {
	entries map[string]*archiveScanEntry
}

func newArchiveScanCache() *archiveScanCache {
	return &archiveScanCache{entries: map[string]*archiveScanEntry{}}
}

func withArchiveScanCache(ctx context.Context, cache *archiveScanCache) context.Context {
	return context.WithValue(ctx, archiveScanCacheKey{}, cache)
}

func archiveScanCacheFromContext(ctx context.Context) *archiveScanCache {
	cache, _ := ctx.Value(archiveScanCacheKey{}).(*archiveScanCache)
	return cache
}

func archiveScanCacheKeyFor(did string, collections []string) string {
	cols := slices.Clone(collections)
	slices.Sort(cols)
	return did + "\x00" + strings.Join(cols, "\x00")
}

func (c *archiveScanCache) get(did string, collections []string) (map[string]segment.Event, string, bool) {
	if c == nil {
		return nil, "", false
	}
	entry, ok := c.entries[archiveScanCacheKeyFor(did, collections)]
	if !ok {
		return nil, "", false
	}
	return entry.latest, entry.maxRev, true
}

func (c *archiveScanCache) put(did string, collections []string, latest map[string]segment.Event, maxRev string) {
	if c == nil {
		return
	}
	c.entries[archiveScanCacheKeyFor(did, collections)] = &archiveScanEntry{latest: latest, maxRev: maxRev}
}

func (c *archiveScanCache) applyRows(did string, collections []string, rows []segment.Event) {
	if c == nil || len(rows) == 0 {
		return
	}
	entry, ok := c.entries[archiveScanCacheKeyFor(did, collections)]
	if !ok {
		return
	}
	for i := range rows {
		row := rows[i]
		if row.DID != did || !row.Kind.IsCommit() || !slices.Contains(collections, row.Collection) {
			continue
		}
		key := row.Collection + "/" + row.Rkey
		old, exists := entry.latest[key]
		if !exists || row.Rev > old.Rev || (row.Rev == old.Rev && row.Seq > old.Seq) {
			row.Payload = nil
			entry.latest[key] = row
		}
		if row.Rev > entry.maxRev {
			entry.maxRev = row.Rev
		}
	}
}

func (c *archiveScanCache) invalidate(did string) {
	if c == nil {
		return
	}
	prefix := did + "\x00"
	for key := range c.entries {
		if strings.HasPrefix(key, prefix) {
			delete(c.entries, key)
		}
	}
}

func (c *Coordinator) archiveLatestForInbox(ctx context.Context, writer *ingest.Writer, did string, collections []string) (map[string]segment.Event, string, error) {
	cache := archiveScanCacheFromContext(ctx)
	if latest, maxRev, ok := cache.get(did, collections); ok {
		return latest, maxRev, nil
	}
	c.archiveScans.Add(1)
	latest, err := writer.ArchiveLatestRecordRevs(ctx, did, collections)
	if err != nil {
		return nil, "", err
	}
	var maxRev string
	for _, row := range latest {
		if row.Rev > maxRev {
			maxRev = row.Rev
		}
	}
	cache.put(did, collections, latest, maxRev)
	return latest, maxRev, nil
}
