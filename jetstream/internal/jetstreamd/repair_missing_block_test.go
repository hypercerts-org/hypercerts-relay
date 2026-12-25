package jetstreamd

import (
	"bytes"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/bluesky-social/jetstream/internal/ingest/repair"
	"github.com/jcalabro/atmos"
	"github.com/jcalabro/atmos/car"
	"github.com/jcalabro/atmos/crypto"
	"github.com/stretchr/testify/require"
)

const (
	mbActivity  = "org.hypercerts.claim.activity"
	mbCertified = "app.certified.actor.profile"
	mbFollow    = "app.bsky.graph.follow"
)

// carWithoutRecord drops one record block, leaving a dangling MST reference.
func carWithoutRecord(t *testing.T, repo *vrRepo, carBytes []byte, collection, rkey string) []byte {
	t.Helper()
	missing, _, err := repo.repo.Get(collection, rkey)
	require.NoError(t, err)
	cr, err := car.NewReader(bytes.NewReader(carBytes))
	require.NoError(t, err)
	var out bytes.Buffer
	cw, err := car.NewWriter(&out, cr.Header().Roots)
	require.NoError(t, err)
	dropped := false
	for {
		block, err := cr.Next()
		if err == io.EOF {
			break
		}
		require.NoError(t, err)
		if block.CID.Equal(missing) {
			dropped = true
			continue
		}
		require.NoError(t, cw.WriteBlock(block.CID, block.Data))
	}
	require.True(t, dropped)
	return out.Bytes()
}

func readStage(t *testing.T, env *needE2EEnv) string {
	t.Helper()
	files, err := filepath.Glob(filepath.Join(env.dir, "repair", "stage", "*.bin"))
	require.NoError(t, err)
	require.Len(t, files, 1)
	data, err := os.ReadFile(files[0])
	require.NoError(t, err)
	return string(data)
}

func TestNeedRepairSkipsMissingUnselectedBlock(t *testing.T) {
	t.Parallel()

	env := newNeedE2EEnvWithPolicy(t, []string{mbCertified, mbActivity}, nil)
	key, err := crypto.GenerateP256()
	require.NoError(t, err)
	did := atmos.DID("did:plc:needmissingunselected")
	repo := newVRRepo(t, did, key)
	_, _, carBytes := repo.commit(vrRev1,
		vrRec{mbActivity, "kept-activity"},
		vrRec{mbCertified, "kept-profile"},
		vrRec{mbFollow, "dangling-follow"},
		vrRec{mbFollow, "present-follow"},
	)
	srv := serveResyncCAR(t, carWithoutRecord(t, repo, carBytes, mbFollow, "dangling-follow"), nil)
	env.addKey(t, did, key)
	// nil Collections matches the steady runtime wiring.
	fetcher := env.fetcher(t, srv.URL, nil)

	require.NoError(t, env.coord.RequireRepair(string(did), "chain_break", vrRev1))
	need, _ := env.coord.Need(string(did))
	outcome, err := fetcher.Fetch(t.Context(), *need, need.Token)
	require.NoError(t, err)
	require.NotNil(t, outcome.Fetched)
	for _, op := range outcome.Fetched.Ops {
		if op.Collection == mbFollow {
			require.Nil(t, op.BlockData, "unselected payloads must not be retained")
		}
	}
	env.waitJobPhase(t, string(did), repair.PhaseStaged)
	stage := readStage(t, env)
	require.Contains(t, stage, "kept-activity")
	require.Contains(t, stage, "kept-profile")
	require.NotContains(t, stage, mbFollow)

	stop := env.startWorker(t)
	env.waitJobPhase(t, string(did), repair.PhaseComplete)
	stop()
	_, ok := env.coord.Need(string(did))
	require.False(t, ok, "completed repair must clear the note")
}

func TestNeedRepairMissingSelectedBlockKeepsNote(t *testing.T) {
	t.Parallel()

	env := newNeedE2EEnvWithPolicy(t, []string{mbFollow, mbActivity}, nil)
	key, err := crypto.GenerateP256()
	require.NoError(t, err)
	did := atmos.DID("did:plc:needmissingselected")
	repo := newVRRepo(t, did, key)
	_, _, carBytes := repo.commit(vrRev1, vrRec{mbActivity, "activity"}, vrRec{mbFollow, "dangling-follow"})
	srv := serveResyncCAR(t, carWithoutRecord(t, repo, carBytes, mbFollow, "dangling-follow"), nil)
	env.addKey(t, did, key)
	fetcher := env.fetcher(t, srv.URL, nil)

	require.NoError(t, env.coord.RequireRepair(string(did), "chain_break", vrRev1))
	need, _ := env.coord.Need(string(did))
	outcome, err := fetcher.Fetch(t.Context(), *need, need.Token)
	require.ErrorContains(t, err, "block not found")
	require.Equal(t, "resync_failed", outcome.Code)
	require.Empty(t, env.coord.Status(), "nothing may be staged")
	_, ok := env.coord.Need(string(did))
	require.True(t, ok)
}

func TestNeedRepairCollectionSetChangeDuringFetchRefetches(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name        string
		dropFollow  bool
		refetchCode string
	}{
		{name: "newly selected block present"},
		{name: "newly selected block missing", dropFollow: true, refetchCode: "resync_failed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			env := newNeedE2EEnvWithPolicy(t, []string{mbActivity}, nil)
			key, err := crypto.GenerateP256()
			require.NoError(t, err)
			did := atmos.DID("did:plc:needpolicyduringfetch")
			repo := newVRRepo(t, did, key)
			_, _, carBytes := repo.commit(vrRev1, vrRec{mbActivity, "activity"}, vrRec{mbFollow, "new-follow"})
			if tc.dropFollow {
				carBytes = carWithoutRecord(t, repo, carBytes, mbFollow, "new-follow")
			}
			var once sync.Once
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				once.Do(func() {
					_, err := env.policy.Update(1, []string{mbActivity, mbFollow}, nil)
					if err != nil {
						t.Error(err)
					}
				})
				_, _ = w.Write(carBytes)
			}))
			t.Cleanup(srv.Close)
			env.addKey(t, did, key)
			fetcher := env.fetcher(t, srv.URL, nil)

			require.NoError(t, env.coord.RequireRepair(string(did), "chain_break", vrRev1))
			need, _ := env.coord.Need(string(did))
			outcome, err := fetcher.Fetch(t.Context(), *need, need.Token)
			require.Error(t, err)
			require.Equal(t, "policy_changed", outcome.Code)
			require.Empty(t, env.coord.Status(), "the old fetch must not be staged")
			_, ok := env.coord.Need(string(did))
			require.True(t, ok)

			outcome, err = fetcher.Fetch(t.Context(), *need, need.Token)
			require.Equal(t, tc.refetchCode, outcome.Code)
			if tc.refetchCode != "" {
				require.ErrorContains(t, err, "block not found")
				require.Empty(t, env.coord.Status())
				return
			}
			require.NoError(t, err)
			env.waitJobPhase(t, string(did), repair.PhaseStaged)
			require.Contains(t, readStage(t, env), "new-follow")
		})
	}
}
