package jobs

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func gateInventory(count int) []ListedRepository {
	out := make([]ListedRepository, count)
	for i := range out {
		out[i] = ListedRepository{DID: fmt.Sprintf("did:web:repo%06d.example", i), Revision: journalRevision}
	}
	return out
}

type gateSource struct {
	mu        sync.Mutex
	inventory []ListedRepository
	calls     []string
	err       error
}

func (s *gateSource) page(afterDID string, limit int) ([]ListedRepository, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls = append(s.calls, afterDID)
	if s.err != nil {
		return nil, s.err
	}
	var out []ListedRepository
	for _, repository := range s.inventory {
		if repository.DID > afterDID && len(out) < limit {
			out = append(out, repository)
		}
	}
	return out, nil
}

func newTestGate(t *testing.T, workers int, source inventorySource) (*repoGate, context.CancelFunc) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	return newRepoGate(ctx, PDSProcessor{RepoWorkers: workers}, Job{PDS: "https://pds.example"}, source, cancel), cancel
}

// The gate holds one page of the inventory, not the listing: the next page is
// requested only once the current one is handed out.
func TestRepoGateReadsInventoryOnePageAtATime(t *testing.T) {
	source := &gateSource{inventory: gateInventory(2*inventoryPageSize + 300)}
	gate, cancel := newTestGate(t, 1, source.page)
	defer cancel()
	workers, err := gate.prime()
	require.NoError(t, err)
	require.Equal(t, 1, workers)
	require.Equal(t, []string{""}, source.calls, "priming reads the first page only")

	handed := 0
	for {
		index, repository, ok := gate.next()
		if !ok {
			break
		}
		require.Equal(t, handed, index)
		require.Equal(t, source.inventory[handed], repository, "repositories arrive in inventory order")
		handed++
		wantCalls := 1 + handed/inventoryPageSize
		if handed%inventoryPageSize == 0 {
			wantCalls = handed / inventoryPageSize // the next page loads on the next request
		}
		require.LessOrEqual(t, len(source.calls), wantCalls+1, "at most one page ahead of the repositories handed out")
		gate.finish(index, frozenRepositoryOutcome{completed: true}, nil)
	}
	require.Equal(t, len(source.inventory), handed)
	require.Equal(t, []string{"", source.inventory[inventoryPageSize-1].DID, source.inventory[2*inventoryPageSize-1].DID}, source.calls, "each page resumes after the last DID of the previous one")
	require.Empty(t, gate.finished)
	require.Equal(t, len(source.inventory), gate.merged)
}

func TestRepoGateExactMultipleOfPageSizeEndsOnEmptyPage(t *testing.T) {
	source := &gateSource{inventory: gateInventory(inventoryPageSize)}
	gate, cancel := newTestGate(t, 2, source.page)
	defer cancel()
	workers, err := gate.prime()
	require.NoError(t, err)
	require.Equal(t, 2, workers, "a full first page may be followed by more")
	for {
		index, _, ok := gate.next()
		if !ok {
			break
		}
		gate.finish(index, frozenRepositoryOutcome{completed: true}, nil)
	}
	require.Equal(t, gate.issued, inventoryPageSize)
	require.Len(t, source.calls, 2)
}

func TestRepoGatePrimeReportsUnreadableInventory(t *testing.T) {
	injected := errors.New("inventory unreadable")
	gate, cancel := newTestGate(t, 2, (&gateSource{err: injected}).page)
	defer cancel()
	_, err := gate.prime()
	require.ErrorIs(t, err, injected)

	source := &gateSource{inventory: gateInventory(inventoryPageSize + 1)}
	gate, cancel = newTestGate(t, 1, source.page)
	defer cancel()
	_, err = gate.prime()
	require.NoError(t, err)
	for range inventoryPageSize {
		index, _, ok := gate.next()
		require.True(t, ok)
		gate.finish(index, frozenRepositoryOutcome{completed: true}, nil)
	}
	source.mu.Lock()
	source.err = injected
	source.mu.Unlock()
	_, _, ok := gate.next()
	require.False(t, ok, "a failed page read stops the pass")
	require.ErrorIs(t, gate.err, injected)
	require.Error(t, gate.ctx.Err(), "and cancels the other workers")
}

// However repositories finish, the job outcome is the inventory-order merge of
// their outcomes: first code wins, the last attempt failure wins.
func TestRepoGateMergesOutcomesInInventoryOrder(t *testing.T) {
	failure := func(status int) *pdsAttemptFailure { return &pdsAttemptFailure{httpStatus: status} }
	outcomes := []frozenRepositoryOutcome{
		{completed: true},
		{unavailable: true, unavailableCode: "first_unavailable", attemptFailure: failure(500)},
		{permanentCode: "first_permanent"},
		{retryPending: true},
		{unavailable: true, unavailableCode: "later_unavailable", permanentCode: "later_permanent", attemptFailure: failure(503)},
		{completed: true},
	}
	var want frozenRepositoryOutcome
	for _, outcome := range outcomes {
		want = mergeFrozenRepositoryOutcome(want, outcome)
	}
	require.Equal(t, "first_unavailable", want.unavailableCode)
	require.Equal(t, 503, want.attemptFailure.httpStatus)

	for name, order := range map[string][]int{
		"in order":     {0, 1, 2, 3, 4, 5},
		"reversed":     {5, 4, 3, 2, 1, 0},
		"interleaved":  {2, 0, 4, 1, 5, 3},
		"last first":   {5, 0, 1, 2, 3, 4},
		"first second": {1, 0, 3, 2, 5, 4},
	} {
		t.Run(name, func(t *testing.T) {
			source := &gateSource{inventory: gateInventory(len(outcomes))}
			gate, cancel := newTestGate(t, len(outcomes), source.page)
			defer cancel()
			_, err := gate.prime()
			require.NoError(t, err)
			for range outcomes {
				_, _, ok := gate.next()
				require.True(t, ok)
			}
			for _, index := range order {
				gate.finish(index, outcomes[index], nil)
			}
			require.Equal(t, want, gate.outcome)
			require.Empty(t, gate.finished, "every outcome is merged once its predecessors finish")
		})
	}
}

func TestRepoGateStopsStartingAfterStoppingOutcome(t *testing.T) {
	source := &gateSource{inventory: gateInventory(10)}
	gate, cancel := newTestGate(t, 2, source.page)
	defer cancel()
	_, err := gate.prime()
	require.NoError(t, err)
	index, _, ok := gate.next()
	require.True(t, ok)
	gate.finish(index, frozenRepositoryOutcome{stop: true, retryPending: true}, nil)
	require.True(t, gate.isStopped())
	_, _, ok = gate.next()
	require.False(t, ok)
}

func TestRepoGateBoundsOutcomesWaitingBehindASlowRepository(t *testing.T) {
	source := &gateSource{inventory: gateInventory(maxUnmergedOutcomes + 10)}
	gate, cancel := newTestGate(t, 2, source.page)
	defer cancel()
	_, err := gate.prime()
	require.NoError(t, err)
	slow, _, ok := gate.next() // never finishes until the end
	require.True(t, ok)
	handed := 0
	released := make(chan struct{})
	go func() {
		defer close(released)
		for {
			index, _, ok := gate.next()
			if !ok {
				return
			}
			handed++
			gate.finish(index, frozenRepositoryOutcome{completed: true}, nil)
		}
	}()
	require.Eventually(t, func() bool {
		gate.mu.Lock()
		defer gate.mu.Unlock()
		return gate.issued-gate.merged >= maxUnmergedOutcomes
	}, 10*time.Second, time.Millisecond)
	time.Sleep(20 * time.Millisecond)
	gate.mu.Lock()
	require.LessOrEqual(t, len(gate.finished), maxUnmergedOutcomes, "finished outcomes behind the slow repository stay bounded")
	require.Equal(t, maxUnmergedOutcomes, gate.issued, "no repository starts once the window is full")
	gate.mu.Unlock()
	gate.finish(slow, frozenRepositoryOutcome{completed: true}, nil)
	<-released
	require.Equal(t, maxUnmergedOutcomes+10, gate.issued)
	require.Empty(t, gate.finished)
}
