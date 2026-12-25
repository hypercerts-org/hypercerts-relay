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
	if !l.allowKey(key, l.now()) {
		return
	}
	if len(msg) > 512 {
		msg = msg[:512]
	}
	l.logger.Warn("repair job ended incomplete", "did", did, "code", code, "err", msg)
}

func (l *terminalFailureLog) allowKey(key string, now time.Time) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	if last, ok := l.entries[key]; ok {
		if now.Sub(last) < l.window {
			return false
		}
		l.entries[key] = now
		return true
	}
	if len(l.entries) >= l.maxKeys {
		for k, t := range l.entries {
			if now.Sub(t) >= l.window {
				delete(l.entries, k)
			}
		}
	}
	if len(l.entries) >= l.maxKeys {
		return false
	}
	l.entries[key] = now
	return true
}
