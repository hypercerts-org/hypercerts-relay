package repair

import (
	"time"

	"github.com/jcalabro/atmos"
)

// RequireRepair books or merges a durable exact-rev repair need. It has no
// cancellable context: verification hooks can run during shutdown and the
// write must either land durably or set the sticky booking-failed latch.
func (c *Coordinator) RequireRepair(did, reason, requiredRev string) error {
	err := c.needs.RequireRepair(did, reason, requiredRev)
	if err != nil {
		c.blockChainAfterBookingFailure(did)
	}
	c.refreshNeedCount()
	return err
}

// blockChainAfterBookingFailure ensures no later durable batch commits chain
// state advanced past a failed booking. It runs before the verifier hook or
// #sync transport returns, while per-DID verification is still serialized, so
// a later commit for the DID cannot promote chain state past the failed event.
func (c *Coordinator) blockChainAfterBookingFailure(did string) {
	if did == "" || c.cfg.SyncStateStore == nil {
		return
	}
	c.cfg.SyncStateStore.BlockChainPromotion(atmos.DID(did))
}

// Needs returns the coordinator's durable need store for the fetch scheduler.
func (c *Coordinator) Needs() *NeedStore { return c.needs }

// Need returns a copy of the durable repair need for did, if present.
func (c *Coordinator) Need(did string) (*Need, bool) {
	return c.needs.Get(did)
}

// NeedCount returns the number of durable repair needs loaded.
func (c *Coordinator) NeedCount() int {
	return c.needs.Count()
}

// OldestNeedAge returns the age of the oldest durable repair need.
func (c *Coordinator) OldestNeedAge() time.Duration {
	return c.needs.OldestAge()
}

// BookingFailed returns the sticky first booking failure, if any.
func (c *Coordinator) BookingFailed() error {
	return c.needs.BookingFailed()
}

func (c *Coordinator) refreshNeedCount() {
	c.cfg.Metrics.set(c.cfg.Metrics.Needs, float64(c.needs.Count()))
}

func (c *Coordinator) refreshNeedMetrics() {
	c.refreshNeedCount()
	c.cfg.Metrics.set(c.cfg.Metrics.OldestNeedAge, c.needs.OldestAge().Seconds())
	c.cfg.Metrics.setParked(c.needs.ErrorCounts())
}

// refreshMetricsPeriodic is the 5s metrics refresh. It updates job gauges
// under c.mu and computes the full-scan oldest-note age outside c.mu so a
// large note set never blocks live IsGated/broadcast calls.
func (c *Coordinator) refreshMetricsPeriodic() {
	c.mu.Lock()
	c.refreshMetricsLocked()
	c.mu.Unlock()
	if c.needs != nil {
		c.cfg.Metrics.set(c.cfg.Metrics.OldestNeedAge, c.needs.OldestAge().Seconds())
		c.cfg.Metrics.setParked(c.needs.ErrorCounts())
	}
}
