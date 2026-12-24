package repair

import (
	"github.com/prometheus/client_golang/prometheus"
)

// Metrics exposes bounded non-payload repair pipeline health: durable needs
// (Needs/OldestNeedAge), active jobs and gates, inbox/stage budgets, progress,
// completions, bounded failure reasons, policy changes, backpressure waits,
// recovered/stale jobs, and publishing progress.
type Metrics struct {
	ActiveGates        prometheus.Gauge
	QueueDepth         prometheus.Gauge
	QueueOldestAge     prometheus.Gauge
	InboxRows          prometheus.Gauge
	InboxBytes         prometheus.Gauge
	StageBytes         prometheus.Gauge
	JobsCompleted      prometheus.Counter
	JobsFailed         *prometheus.CounterVec
	ChunksPublished    prometheus.Counter
	PolicyChanges      prometheus.Counter
	BackpressureEvents prometheus.Counter
	StaleJobs          prometheus.Gauge
	RecoveredJobs      prometheus.Counter
	PublishingProgress prometheus.Gauge
	Needs              prometheus.Gauge
	OldestNeedAge      prometheus.Gauge
	Abandoned          *prometheus.CounterVec
	ParkedNeeds        *prometheus.GaugeVec
}

// NewMetrics registers the repair metrics on reg. Nil reg returns a nil-safe
// no-op handle.
func NewMetrics(reg prometheus.Registerer) *Metrics {
	if reg == nil {
		return &Metrics{}
	}
	m := &Metrics{
		ActiveGates: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: "jetstream", Subsystem: "repair", Name: "active_gates",
			Help: "DIDs currently gated by an active durable repair job and inbox.",
		}),
		QueueDepth: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: "jetstream", Subsystem: "repair", Name: "queue_depth",
			Help: "Non-terminal durable repair jobs waiting, publishing, or draining.",
		}),
		QueueOldestAge: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: "jetstream", Subsystem: "repair", Name: "queue_oldest_age_seconds",
			Help: "Age of the oldest non-terminal repair job.",
		}),
		InboxRows: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: "jetstream", Subsystem: "repair", Name: "inbox_rows",
			Help: "Durable gated live rows awaiting drain across active jobs; a record with no selected rows counts as one.",
		}),
		InboxBytes: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: "jetstream", Subsystem: "repair", Name: "inbox_bytes",
			Help: "Durable gated live payload bytes staged under the repair directory.",
		}),
		StageBytes: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: "jetstream", Subsystem: "repair", Name: "stage_bytes",
			Help: "Durable selected repair payload bytes staged under the repair directory.",
		}),
		JobsCompleted: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: "jetstream", Subsystem: "repair", Name: "jobs_completed_total",
			Help: "Repair jobs that published their snapshot, advanced chain state, and drained the inbox.",
		}),
		JobsFailed: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: "jetstream", Subsystem: "repair", Name: "failures_total",
			Help: "Repair jobs ending incomplete or failed, by bounded reason code.",
		}, []string{"reason"}),
		ChunksPublished: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: "jetstream", Subsystem: "repair", Name: "chunks_published_total",
			Help: "Bounded replacement-row chunks durably published by repair workers.",
		}),
		PolicyChanges: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: "jetstream", Subsystem: "repair", Name: "policy_changed_total",
			Help: "Repair jobs aborted or requeued because the collection policy revision changed.",
		}),
		BackpressureEvents: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: "jetstream", Subsystem: "repair", Name: "backpressure_total",
			Help: "Repair admission waits caused by job, stage, or inbox budget exhaustion.",
		}),
		StaleJobs: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: "jetstream", Subsystem: "repair", Name: "stale_jobs",
			Help: "Active repair jobs whose updated timestamp is older than the stale threshold.",
		}),
		RecoveredJobs: prometheus.NewCounter(prometheus.CounterOpts{
			Namespace: "jetstream", Subsystem: "repair", Name: "recovered_jobs_total",
			Help: "Active repair jobs recovered from durable state on startup.",
		}),
		PublishingProgress: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: "jetstream", Subsystem: "repair", Name: "publishing_progress_rows",
			Help: "Replacement rows durably published across currently publishing repair jobs.",
		}),
		Needs: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: "jetstream", Subsystem: "repair", Name: "needs",
			Help: "Durable payload-free per-DID repair need records awaiting a repair fetch.",
		}),
		OldestNeedAge: prometheus.NewGauge(prometheus.GaugeOpts{
			Namespace: "jetstream", Subsystem: "repair", Name: "oldest_need_age_seconds",
			Help: "Age in seconds of the oldest durable per-DID repair need record.",
		}),
		Abandoned: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: "jetstream", Subsystem: "repair", Name: "abandoned_total",
			Help: "Durable repair notes abandoned without a successful repair, by last failure code or cause.",
		}, []string{"reason"}),
		ParkedNeeds: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Namespace: "jetstream", Subsystem: "repair", Name: "parked_needs",
			Help: "Durable repair notes with a recorded last failure code, by code (long hard-delay retries and deterministic failures).",
		}, []string{"reason"}),
	}
	reg.MustRegister(
		m.ActiveGates, m.QueueDepth, m.QueueOldestAge, m.InboxRows, m.InboxBytes,
		m.StageBytes, m.JobsCompleted, m.JobsFailed, m.ChunksPublished,
		m.PolicyChanges, m.BackpressureEvents, m.StaleJobs, m.RecoveredJobs,
		m.PublishingProgress, m.Needs, m.OldestNeedAge, m.Abandoned, m.ParkedNeeds,
	)
	return m
}

func (m *Metrics) failed(reason string) {
	if m != nil && m.JobsFailed != nil {
		m.JobsFailed.WithLabelValues(reason).Inc()
	}
}

func (m *Metrics) setParked(counts map[string]int) {
	if m == nil || m.ParkedNeeds == nil {
		return
	}
	m.ParkedNeeds.Reset()
	for reason, n := range counts {
		if reason == "" || n <= 0 {
			continue
		}
		m.ParkedNeeds.WithLabelValues(reason).Set(float64(n))
	}
}

func (m *Metrics) abandoned(reason string) {
	if m != nil && m.Abandoned != nil {
		m.Abandoned.WithLabelValues(reason).Inc()
	}
}

func (m *Metrics) inc(c prometheus.Counter) {
	if m != nil && c != nil {
		c.Inc()
	}
}

func (m *Metrics) set(g prometheus.Gauge, v float64) {
	if m != nil && g != nil {
		g.Set(v)
	}
}
