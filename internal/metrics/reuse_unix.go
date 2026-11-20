//go:build unix

package metrics

import "syscall"

// reuseAddrControl sets SO_REUSEADDR (not SO_REUSEPORT: see ListenNSTAT).
func reuseAddrControl(network, address string, c syscall.RawConn) error {
	var serr error
	if err := c.Control(func(fd uintptr) {
		serr = syscall.SetsockoptInt(int(fd), syscall.SOL_SOCKET, syscall.SO_REUSEADDR, 1)
	}); err != nil {
		return err
	}
	return serr
}
