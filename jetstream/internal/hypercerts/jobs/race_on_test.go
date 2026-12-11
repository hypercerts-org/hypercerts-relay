//go:build race

package jobs

// millionRepositories is a tenth of the production scale: the race detector
// makes building a million-repository fixture take minutes. Latency budgets are
// unchanged.
const millionRepositories = 100_000
