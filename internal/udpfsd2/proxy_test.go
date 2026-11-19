package udpfsd2

import (
	"net"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/pcm720/udpfsd/internal/linkemu"
)

// proxy puts an emulated link between one client and the server. The client
// dials p.Disc() (in front of the server's discovery socket); packets the
// server sends come back to the client from the proxy's data socket, so the
// client learns that as the server's data address. The client address is
// the latest source seen, so a client Rebind is followed; like a NAT, a new
// client address gets a new upstream socket, so the server sees the rebind.
type proxy struct {
	disc, data       *net.UDPConn
	up               atomic.Pointer[net.UDPConn]
	ups              []*net.UDPConn // every upstream socket, closed at cleanup
	srvDisc, srvData *net.UDPAddr
	c2s, s2c         *linkemu.Link
	client           atomic.Pointer[net.UDPAddr]
	mu               sync.Mutex
	dropC2S, dropS2C func(b []byte) bool
	wg               sync.WaitGroup
}

const (
	toDisc = 0
	toData = 1
)

func newProxy(t *testing.T, srv *Server, c2s, s2c linkemu.Config) *proxy {
	t.Helper()
	listen := func() *net.UDPConn {
		c, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
		if err != nil {
			t.Fatal(err)
		}
		return c
	}
	p := &proxy{disc: listen(), data: listen(), srvDisc: srv.DiscoveryAddr(), srvData: srv.DataAddr()}
	upRead := func(up *net.UDPConn) {
		defer p.wg.Done()
		buf := make([]byte, 65536)
		for {
			n, _, err := up.ReadFromUDP(buf)
			if err != nil {
				return
			}
			p.mu.Lock()
			drop := p.dropS2C
			p.mu.Unlock()
			if drop != nil && drop(buf[:n]) {
				continue
			}
			p.s2c.Send(buf[:n])
		}
	}
	newUp := func() {
		up := listen()
		p.mu.Lock()
		p.ups = append(p.ups, up)
		p.mu.Unlock()
		p.up.Store(up)
		p.wg.Add(1)
		go upRead(up)
	}
	newUp()
	p.c2s = linkemu.New(c2s, func(b []byte) {
		dst := p.srvData
		if b[0] == toDisc {
			dst = p.srvDisc
		}
		p.up.Load().WriteToUDP(b[1:], dst)
	})
	p.s2c = linkemu.New(s2c, func(b []byte) {
		if a := p.client.Load(); a != nil {
			p.data.WriteToUDP(b, a)
		}
	})
	down := func(c *net.UDPConn, tag byte) {
		defer p.wg.Done()
		buf := make([]byte, 65536)
		for {
			n, a, err := c.ReadFromUDP(buf)
			if err != nil {
				return
			}
			if old := p.client.Swap(a); old != nil && old.String() != a.String() {
				newUp()
			}
			p.mu.Lock()
			drop := p.dropC2S
			p.mu.Unlock()
			if drop != nil && drop(buf[:n]) {
				continue
			}
			p.c2s.Send(append([]byte{tag}, buf[:n]...))
		}
	}
	p.wg.Add(2)
	go down(p.disc, toDisc)
	go down(p.data, toData)
	t.Cleanup(p.close)
	return p
}

func (p *proxy) Disc() string { return p.disc.LocalAddr().String() }

func (p *proxy) setDrop(c2s, s2c func(b []byte) bool) {
	p.mu.Lock()
	p.dropC2S, p.dropS2C = c2s, s2c
	p.mu.Unlock()
}

func (p *proxy) close() {
	p.disc.Close()
	p.data.Close()
	p.mu.Lock()
	for _, u := range p.ups {
		u.Close()
	}
	p.mu.Unlock()
	p.wg.Wait()
	p.c2s.Close()
	p.s2c.Close()
}

func dropAll([]byte) bool { return true }
