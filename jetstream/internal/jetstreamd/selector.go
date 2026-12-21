package jetstreamd

import (
	"context"
	"github.com/bluesky-social/jetstream/internal/ingest"
	"github.com/bluesky-social/jetstream/internal/manifest"
	"github.com/bluesky-social/jetstream/internal/repoexport"
)

// manifestSelector adapts the in-memory *manifest.Manifest to the
// repoexport.Selector interface the /status verification path consumes.
// The manifest already holds every sealed segment's DID blooms resident,
// so block pruning happens entirely in memory; reconstruction then opens
// only the few segments an account actually touches instead of every
// sealed segment on disk.
//
// Keeping repoexport behind an interface (rather than importing manifest
// directly) preserves the package boundary: manifest never depends on
// repoexport, and repoexport never depends on manifest.
type manifestSelector struct {
	m *manifest.Manifest
}

func newManifestSelector(m *manifest.Manifest) repoexport.Selector {
	return manifestSelector{m: m}
}

func (s manifestSelector) SelectBlocksForDID(did string) ([]repoexport.BlockSelection, error) {
	sel, err := s.m.SelectBlocksForDID(did)
	if err != nil {
		return nil, err
	}
	out := make([]repoexport.BlockSelection, len(sel))
	for i := range sel {
		out[i] = repoexport.BlockSelection{
			Path:   sel[i].Path,
			Blocks: sel[i].Blocks,
		}
	}
	return out, nil
}

func (s manifestSelector) ActiveSegmentPaths() ([]string, error) {
	return s.m.ActiveSegmentPaths()
}

// manifestSnapshotSelector adapts the manifest to the ingest snapshot
// reconciler's selector contract. Like manifestSelector, it converts resident
// bloom-derived block selections without opening segment files. During
// manifest warmup it reports the selector as unavailable instead of blocking,
// so snapshot reconciliation can fall back to a direct scan.
type manifestSnapshotSelector struct {
	m *manifest.Manifest
}

func newManifestSnapshotSelector(m *manifest.Manifest) ingest.SnapshotArchiveSelector {
	return manifestSnapshotSelector{m: m}
}

var _ ingest.SnapshotArchiveSelector = manifestSnapshotSelector{}

func (s manifestSnapshotSelector) SelectBlocksForDID(ctx context.Context, did string) ([]ingest.SnapshotBlockSelection, error) {
	if err := s.ready(ctx); err != nil {
		return nil, err
	}
	sel, err := s.m.SelectBlocksForDIDContext(ctx, did)
	if err != nil {
		return nil, err
	}
	out := make([]ingest.SnapshotBlockSelection, len(sel))
	for i := range sel {
		out[i] = ingest.SnapshotBlockSelection{
			Path:   sel[i].Path,
			Blocks: sel[i].Blocks,
		}
	}
	return out, nil
}

func (s manifestSnapshotSelector) ActiveSegmentPaths(ctx context.Context) ([]string, error) {
	if err := s.ready(ctx); err != nil {
		return nil, err
	}
	return s.m.ActiveSegmentPathsContext(ctx)
}

// ready keeps snapshot reconciliation non-blocking during manifest warmup.
// Once the load finishes, even with an error, the manifest queries return the
// loaded view or the load error and existing fallback behavior is unchanged.
func (s manifestSnapshotSelector) ready(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if !s.m.Ready() {
		return ingest.ErrSnapshotSelectorUnavailable
	}
	return nil
}
