//go:build race

package jetstreamd

// completedRepositoriesAtScale is a tenth of the PDS-sized job: the race
// detector makes building the fixture take minutes. Latency budgets are unchanged.
const completedRepositoriesAtScale = 100_000
