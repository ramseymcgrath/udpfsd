package udpfsd

import (
	"net"
	"net/netip"
	"testing"
)

func testServer(t *testing.T) *Server {
	t.Helper()
	conn, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	return &Server{dataConn: conn, cMap: make(map[netip.AddrPort]*peer)}
}

func TestMalformedPacketCreatesNoPeer(t *testing.T) {
	s := testServer(t)
	for port := 1000; port < 1100; port++ {
		addr := &net.UDPAddr{IP: net.IPv4(192, 0, 2, 1), Port: port}
		s.handleData([]byte{0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF}, addr)
	}
	if n := len(s.cMap); n != 0 {
		t.Fatalf("%d peers created from malformed packets", n)
	}
}

func TestPeerLimit(t *testing.T) {
	s := testServer(t)
	for i := range maxPeers {
		s.cMap[netip.AddrPortFrom(netip.AddrFrom4([4]byte{192, 0, 2, 1}), uint16(i+1))] = &peer{}
	}
	// Anything from a new address is dropped before a session is built.
	s.handleData([]byte{0, 0, 0, 0, 0, 0}, &net.UDPAddr{IP: net.IPv4(192, 0, 2, 2), Port: 1})
	if n := len(s.cMap); n != maxPeers {
		t.Fatalf("got %d peers, limit %d", n, maxPeers)
	}
}
