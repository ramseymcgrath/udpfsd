//go:build race

package udprdma2

// raceEnabled: the race detector slows the in-process emulated transfers
// 5-10x, so throughput thresholds are only asserted without it.
const raceEnabled = true
