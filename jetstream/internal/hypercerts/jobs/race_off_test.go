//go:build !race

package jobs

// millionRepositories is the scale of the production PDS that motivated
// per-repository storage.
const millionRepositories = 1_000_000
