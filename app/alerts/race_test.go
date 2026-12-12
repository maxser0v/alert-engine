//go:build race

package alerts

// raceEnabled: the race detector slows the SQLite driver about 15x, so the
// throughput floor is only enforced in normal builds.
const raceEnabled = true
