//go:build !windows

package main

import (
	"os"
	"syscall"
)

// statsSignals make the v2 server log its counters without stopping.
var statsSignals = []os.Signal{syscall.SIGUSR1}
