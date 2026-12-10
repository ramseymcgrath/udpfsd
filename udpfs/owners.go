package udpfs

import (
	"net"
	"net/netip"
	"sync"
)

// HandleOwners records which client address opened each handle. Handles
// are server-wide and the EE loader hands its handles to the in-game
// module, which runs its own session, so ownership is per client IP rather
// than per session. Share one HandleOwners between every Connection of a
// server.
type HandleOwners struct {
	mu sync.Mutex
	m  map[int32]netip.Addr
}

func NewHandleOwners() *HandleOwners {
	return &HandleOwners{m: make(map[int32]netip.Addr)}
}

func clientIP(addr *net.UDPAddr) netip.Addr {
	if addr == nil {
		return netip.Addr{}
	}
	return addr.AddrPort().Addr().Unmap()
}

// set makes ip the owner of h.
func (o *HandleOwners) set(h int32, ip netip.Addr) {
	o.mu.Lock()
	o.m[h] = ip
	o.mu.Unlock()
}

// open runs the backend open and records ip as the owner of the new
// handle in one step. A slot the backend evicted and handed out again
// moves to its new opener, and no close or ownership check can run in
// between.
func (o *HandleOwners) open(ip netip.Addr, fn func() (int32, StatInfo, error)) (int32, StatInfo, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	h, st, err := fn()
	if err == nil && h > 0 {
		o.m[h] = ip
	}
	return h, st, err
}

// closeOwned closes h through closeFn and drops it, if ip owns it, in one
// step, so the slot can't be reused by someone else before it is closed.
func (o *HandleOwners) closeOwned(h int32, ip netip.Addr, closeFn func(int32) error) (owned bool, err error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if h == BlockDeviceHandle {
		return true, nil // shared, never closed by a client
	}
	if owner, ok := o.m[h]; !ok || owner != ip {
		return false, nil
	}
	delete(o.m, h)
	return true, closeFn(h)
}

// owns reports whether ip may use h. The block device handle is shared.
func (o *HandleOwners) owns(h int32, ip netip.Addr) bool {
	if h == BlockDeviceHandle {
		return true
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	owner, ok := o.m[h]
	return ok && owner == ip
}
