//go:build !unix

package metrics

import "syscall"

func reuseAddrControl(network, address string, c syscall.RawConn) error { return nil }
