package relay

import (
	"context"
	"log/slog"
	"net"
	"sync"

	"github.com/bluesky-social/indigo/atproto/identity"
	"github.com/bluesky-social/indigo/cmd/relay/relay/models"
	"github.com/bluesky-social/indigo/cmd/relay/stream/eventmgr"

	"github.com/RussellLuo/slidingwindow"
	lru "github.com/hashicorp/golang-lru/v2"
	"go.opentelemetry.io/otel"
	"gorm.io/gorm"
)

var tracer = otel.Tracer("relay")

// hypercerts: Context-aware lock so source stop and status callbacks cannot deadlock.
// contextMutex is a mutex whose acquisition can be abandoned when a context ends.
// The zero value is ready for use.
type contextMutex struct {
	mu    sync.Mutex
	token chan struct{}
}

func (m *contextMutex) ready() chan struct{} {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.token == nil {
		m.token = make(chan struct{}, 1)
		m.token <- struct{}{}
	}
	return m.token
}

func (m *contextMutex) Lock() {
	<-m.ready()
}

func (m *contextMutex) Unlock() {
	m.ready() <- struct{}{}
}

func (m *contextMutex) LockContext(ctx context.Context) error {
	select {
	case <-m.ready():
		if err := ctx.Err(); err != nil {
			m.ready() <- struct{}{}
			return err
		}
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

type Relay struct {
	db          *gorm.DB
	Dir         identity.Directory
	Logger      *slog.Logger
	Slurper     *Slurper
	Events      *eventmgr.EventManager
	HostChecker HostChecker
	Config      RelayConfig
	// hypercerts: Serialize each account across source connections during migration.
	eventLocks [256]sync.Mutex
	sourcesLk  contextMutex
	// hypercerts: Serialize continuity-loss bookkeeping with recovery receipts
	// without holding sourcesLk across source shutdown.
	recoveryLk    sync.Mutex
	publicChecks  map[uint64]struct{}
	publicCheckLk sync.Mutex
	rates         *ratePolicies // hypercerts: Durable source/global event admission policy.
	admission     rateAdmissionState
	// hypercerts: Host IDs with an open continuity-loss episode awaiting the lowest resumed sequence.
	continuityResume sync.Map

	// Management of Socket Consumers
	consumersLk    sync.RWMutex
	nextConsumerID uint64
	consumers      map[uint64]*SocketConsumer

	// Account cache
	accountCache *lru.Cache[string, *models.Account]

	HostPerDayLimiter *slidingwindow.Limiter
}

type RelayConfig struct {
	UserAgent             string
	DefaultRepoLimit      int64
	TrustedRepoLimit      int64
	ConcurrencyPerHost    int
	LenientSyncValidation bool
	TrustedDomains        []string
	HostPerDayLimit       int64
	// RequireRateAdmission fences source sockets and raw-frame admission to the
	// process holding D04's renewable single-active Relay lease.
	RequireRateAdmission  bool
	JetstreamControlURL   string
	JetstreamControlToken string
	// Test-only socket injection for local fixtures; nil keeps SSRF defenses enabled.
	TestDialContext func(context.Context, string, string) (net.Conn, error)

	// If true, skip validation that messages for a given account (DID) are coming from the expected upstream host (PDS). Currently only used in tests; might be used for intermediate relays in the future.
	SkipAccountHostCheck bool
}

func DefaultRelayConfig() *RelayConfig {
	// NOTE: many of these defaults are clobbered by CLI arguments
	return &RelayConfig{
		UserAgent:          "indigo-relay (atproto-relay)",
		DefaultRepoLimit:   100,
		TrustedRepoLimit:   10_000_000,
		ConcurrencyPerHost: 40,
		HostPerDayLimit:    50,
	}
}

func NewRelay(db *gorm.DB, evtman *eventmgr.EventManager, dir identity.Directory, config *RelayConfig) (*Relay, error) {

	if config == nil {
		config = DefaultRelayConfig()
	}

	uc, _ := lru.New[string, *models.Account](2_000_000)

	hc := NewHostClient(config.UserAgent)

	// NOTE: discarded second argument is not an `error` type

	r := &Relay{
		db:           db,
		Dir:          dir,
		Logger:       slog.Default().With("system", "relay"),
		Events:       evtman,
		HostChecker:  hc,
		Config:       *config,
		publicChecks: make(map[uint64]struct{}),

		consumers: make(map[uint64]*SocketConsumer),

		accountCache: uc,

		HostPerDayLimiter: perDayLimiter(config.HostPerDayLimit),
	}

	if err := r.MigrateDatabase(); err != nil {
		return nil, err
	}
	// hypercerts: Restore open continuity-loss episodes before connections bind resumed sequences.
	if err := r.loadPendingContinuityResumes(); err != nil {
		return nil, err
	}

	// hypercerts: Restore applied policies before any source socket starts.
	if err := r.loadRatePolicies(); err != nil {
		return nil, err
	}
	slurpConfig := DefaultSlurperConfig()
	slurpConfig.WaitRateCapacity = r.waitRateCapacity
	slurpConfig.RequireRateAdmission = r.requireRateAdmission
	slurpConfig.ConcurrencyPerHost = config.ConcurrencyPerHost
	slurpConfig.TestDialContext = config.TestDialContext

	// register callbacks to persist cursors and host state in database
	slurpConfig.PersistCursorCallback = r.PersistHostCursors
	slurpConfig.PersistHostStatusCallback = r.UpdateHostStatus
	// hypercerts: Wire durable continuity-loss recording and restored episode binding into the Slurper.
	slurpConfig.ContinuityLossCallback = r.handleContinuityLoss
	slurpConfig.ResolvePendingContinuityEpisode = r.pendingContinuityEpisode

	s, err := NewSlurper(r.processSourceEvent, slurpConfig)
	if err != nil {
		return nil, err
	}
	r.Slurper = s

	return r, nil
}

func (r *Relay) MigrateDatabase() error {
	if err := r.db.AutoMigrate(models.DomainBan{}); err != nil {
		return err
	}
	if err := r.db.AutoMigrate(models.Host{}); err != nil {
		return err
	}
	if err := r.db.AutoMigrate(models.Account{}); err != nil {
		return err
	}
	if err := r.db.AutoMigrate(models.AccountRepo{}); err != nil {
		return err
	}
	// hypercerts: Retain rejection outcomes before acknowledging invalid source events.
	if err := r.db.AutoMigrate(models.RejectedEvent{}); err != nil {
		return err
	}
	// hypercerts: Preserve source policy and the cross-service completion boundary separately from runtime host status.
	if err := r.db.AutoMigrate(models.Source{}, models.RecoveryReceipt{}, models.AccountSourceObservation{}, models.SourceHandoff{}, models.ContinuityLoss{}); err != nil {
		return err
	}
	// hypercerts: Seed managed source policy for existing hosts before reconciliation.
	if err := r.db.Exec(`INSERT INTO source (host_id, state, revision, validation_status, recovery_required, last_operation)
		SELECT id, CASE WHEN status = 'banned' THEN 'disabled' ELSE 'enabled' END, 1, 'passed', true, 'migration'
		FROM host WHERE true ON CONFLICT (host_id) DO NOTHING`).Error; err != nil {
		return err
	}
	// hypercerts: Startup reconciliation reflects disabled or removed source policy as offline unless banned.
	return r.db.Exec(`UPDATE host SET status = 'offline'
		WHERE status <> 'banned' AND EXISTS (
			SELECT 1 FROM source WHERE source.host_id = host.id AND source.state IN ('disabled', 'removed')
		)`).Error
}

// simple check of connection to database
func (r *Relay) Healthcheck(ctx context.Context) error {
	return r.db.WithContext(ctx).Exec("SELECT 1").Error
}
