package repair

import (
	"log/slog"
	"sync"
	"time"
)

const (
	terminalFailureLogWindow  = 5 * time.Minute
	terminalFailureLogMaxKeys = 10_000
)

// terminalFailureLog rate-limits "job ended incomplete" warnings per (DID,
// code) while keeping the map bounded. Terminal jobs are bounded by
// MaxTerminalJobs, but failures accumulate across the process lifetime.
type terminalFailureLog struct {
	logger  *slog.Logger
	window  time.Duration
	maxKeys int
	now     func() time.Time

	mu      sync.Mutex
	entries map[string]time.Time
}

func newTerminalFailureLog(logger *slog.Logger, now func() time.Time) *terminalFailureLog {
	if logger == nil {
		logger = slog.Default()
	}
	if now == nil {
		now = time.Now
	}
	return &terminalFailureLog{
		logger: logger, window: terminalFailureLogWindow, maxKeys: terminalFailureLogMaxKeys,
		now: now, entries: map[string]time.Time{},
	}
}

func (l *terminalFailureLog) log(did, code, msg string) {
	if l == nil {
		return
	}
	key := did + "\x00" + code
	now := l.now()
	l.mu.Lock()
	if last, ok := l.entries[key]; ok {
		if now.Sub(last) < l.window {
			l.mu.Unlock()
			return
		}
		l.entries[key] = now
		l.mu.Unlock()
	} else {
		if len(l.entries) >= l.maxKeys {
			for k, t := range l.entries {
				if now.Sub(t) >= l.window {
					delete(l.entries, k)
				}
			}
		}
		if len(l.entries) >= l.maxKeys {
			l.mu.Unlock()
			return
		}
		l.entries[key] = now
		l.mu.Unlock()
	}
	if len(msg) > 512 {
		msg = msg[:512]
	}
	l.logger.Warn("repair job ended incomplete", "did", did, "code", code, "err", msg)
}
