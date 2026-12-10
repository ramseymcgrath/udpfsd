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
		addr := &net.UDPAddr{IP: net.IPv4(10, 0, 0, 1), Port: port}
		s.handleData([]byte{0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF}, addr)
	}
	if n := len(s.cMap); n != 0 {
		t.Fatalf("%d peers created from malformed packets", n)
	}
}

func TestPeerLimit(t *testing.T) {
	s := testServer(t)
	for i := range maxPeers {
		s.cMap[netip.AddrPortFrom(netip.AddrFrom4([4]byte{10, 0, 0, 1}), uint16(i+1))] = &peer{}
	}
	// Anything from a new address is dropped before a session is built.
	s.handleData([]byte{0, 0, 0, 0, 0, 0}, &net.UDPAddr{IP: net.IPv4(10, 0, 0, 2), Port: 1})
	if n := len(s.cMap); n != maxPeers {
		t.Fatalf("got %d peers, limit %d", n, maxPeers)
	}
}

func TestPublicClientsIgnoredByDefault(t *testing.T) {
	s := testServer(t)
	for _, c := range []struct {
		ip string
		ok bool
	}{
		{"192.168.1.10", true},
		{"10.1.2.3", true},
		{"172.17.0.1", true}, // Docker bridge
		{"127.0.0.1", true},
		{"169.254.10.10", true},
		{"100.101.102.103", true}, // CGNAT / Tailscale
		{"fd00::1", true},
		{"8.8.8.8", false},
		{"203.0.113.5", false},
		{"2001:db8::1", false},
		{"::ffff:1.1.1.1", false},
	} {
		if got := s.allowed(&net.UDPAddr{IP: net.ParseIP(c.ip), Port: 1}); got != c.ok {
			t.Errorf("%s: allowed=%v, want %v", c.ip, got, c.ok)
		}
	}
	s.allowPublic = true
	if !s.allowed(&net.UDPAddr{IP: net.ParseIP("8.8.8.8"), Port: 1}) {
		t.Error("WithPublicClients didn't allow a public address")
	}
}
