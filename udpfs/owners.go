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

// set makes ip the owner of h. A slot the backend evicted and handed out
// again moves to its new opener, so the old owner loses it.
func (o *HandleOwners) set(h int32, ip netip.Addr) {
	o.mu.Lock()
	o.m[h] = ip
	o.mu.Unlock()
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

// release drops h if ip owns it, and reports whether it did.
func (o *HandleOwners) release(h int32, ip netip.Addr) bool {
	if h == BlockDeviceHandle {
		return true
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	if owner, ok := o.m[h]; ok && owner == ip {
		delete(o.m, h)
		return true
	}
	return false
}
