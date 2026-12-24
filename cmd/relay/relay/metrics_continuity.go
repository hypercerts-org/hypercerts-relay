package relay

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

// hypercerts: count upstream OutdatedCursor continuity-loss notices per host
// and bounded outcome.
var continuityLossNotices = promauto.NewCounterVec(prometheus.CounterOpts{
	Name: "relay_continuity_loss_total",
	Help: "Upstream OutdatedCursor source continuity loss notices by host and outcome",
}, []string{"host", "outcome"})

// hypercerts: count continuity-loss persistence failures separately so a
// stopped connection is alertable.
var continuityLossPersistenceFailures = promauto.NewCounterVec(prometheus.CounterOpts{
	Name: "relay_continuity_loss_persistence_failures_total",
	Help: "Failed durable writes for upstream source continuity loss evidence",
}, []string{"host"})
