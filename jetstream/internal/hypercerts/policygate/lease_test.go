package policygate

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/bluesky-social/jetstream/internal/hypercerts/selection"
)

type leaseDrainer struct{}

func (leaseDrainer) DrainDurability(context.Context) error { return nil }
func (leaseDrainer) NextSeq() uint64                       { return 1 }

func TestLeaseCommitRejectsChangedRevisionWithoutRunningCallback(t *testing.T) {
	policy := testPolicy(t)
	gate := New(policy, leaseDrainer{}, "domain")
	lease, err := gate.Lease(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if lease.Policy().Revision != 1 {
		t.Fatalf("lease revision = %d, want 1", lease.Policy().Revision)
	}
	// Adoption proceeds while the caller holds only a lease, not the token.
	if err := gate.Adopt(context.Background(), "domain", func(*uint64) error {
		_, updateErr := policy.Update(1, []string{"org.example.record"}, nil)
		return updateErr
	}); err != nil {
		t.Fatal(err)
	}
	called := false
	err = gate.Commit(context.Background(), lease, func(selection.Policy) error {
		called = true
		return nil
	})
	if !errors.Is(err, ErrPolicyChanged) || called {
		t.Fatalf("Commit() = %v, callback called %v; want ErrPolicyChanged and false", err, called)
	}
	fresh, err := gate.Lease(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if fresh.Policy().Revision != 2 {
		t.Fatalf("fresh lease revision = %d, want 2", fresh.Policy().Revision)
	}
	if err := gate.Commit(context.Background(), fresh, func(current selection.Policy) error {
		if current.Revision != 2 {
			t.Fatalf("commit policy revision = %d, want 2", current.Revision)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestLeaseCommitHoldsAdmissionTokenOnlyDuringCallback(t *testing.T) {
	policy := testPolicy(t)
	gate := New(policy, leaseDrainer{}, "domain")
	lease, err := gate.Lease(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	entered, release := make(chan struct{}), make(chan struct{})
	commitDone := make(chan error, 1)
	go func() {
		commitDone <- gate.Commit(context.Background(), lease, func(selection.Policy) error {
			close(entered)
			<-release
			return nil
		})
	}()
	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("commit callback did not start")
	}
	adoptDone := make(chan error, 1)
	go func() {
		adoptDone <- gate.Adopt(context.Background(), "domain", func(*uint64) error {
			_, updateErr := policy.Update(1, []string{"org.example.record"}, nil)
			return updateErr
		})
	}()
	select {
	case err := <-adoptDone:
		t.Fatalf("adoption crossed active lease commit: %v", err)
	case <-time.After(30 * time.Millisecond):
	}
	close(release)
	if err := <-commitDone; err != nil {
		t.Fatal(err)
	}
	if err := <-adoptDone; err != nil {
		t.Fatal(err)
	}
}
