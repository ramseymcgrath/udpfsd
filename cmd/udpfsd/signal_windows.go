package main

import "os"

// Windows has no SIGUSR1: the counters are logged at shutdown only.
var statsSignals = []os.Signal{}
